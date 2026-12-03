//! 托盘图标（Windows 通知区域 / macOS 菜单栏）。图标颜色表示与已配对设备的连接状态：
//! 绿色正常、橙色不稳定、红色未连接、灰色未配对。关闭窗口时程序缩到这里继续运行，保持连接。
//!
//! 图标的更新不依赖界面刷新（窗口隐藏后 eframe 可能不再绘制）：
//! - Windows：托盘放在独立线程，自带消息循环，每秒检查一次状态。
//! - macOS：托盘必须在主线程；后台线程每秒检查状态，有变化时派发到主队列更新。

use crate::state::{Health, Shared};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

static AVAILABLE: AtomicBool = AtomicBool::new(false);

pub type QuitFn = Arc<dyn Fn() + Send + Sync>;

/// 托盘是否创建成功。失败时关闭窗口就直接退出，避免程序在后台“消失”。
pub fn available() -> bool {
    AVAILABLE.load(Ordering::SeqCst)
}

pub fn color(h: Health) -> [u8; 3] {
    match h {
        Health::Good => [46, 184, 96],
        Health::Unstable => [240, 160, 32],
        Health::Down => [216, 64, 64],
        Health::NoPeers => [150, 150, 150],
    }
}

/// 画一个带白色描边的实心圆点（抗锯齿）。连接正常时中间加一个白色对勾。
pub fn icon_rgba(h: Health, size: u32) -> Vec<u8> {
    let [r, g, b] = color(h);
    let s = size as f32;
    let c = s / 2.0;
    let radius = s * 0.46;
    let ring = (s * 0.07).max(1.0);
    let mut out = vec![0u8; (size * size * 4) as usize];
    for y in 0..size {
        for x in 0..size {
            let (fx, fy) = (x as f32 + 0.5, y as f32 + 0.5);
            let d = ((fx - c).powi(2) + (fy - c).powi(2)).sqrt();
            let alpha = (radius - d + 0.5).clamp(0.0, 1.0);
            if alpha <= 0.0 {
                continue;
            }
            let mut px = if d > radius - ring { [255.0, 255.0, 255.0] } else { [r as f32, g as f32, b as f32] };
            if h == Health::Good && check_mark(fx / s, fy / s) {
                px = [255.0, 255.0, 255.0];
            }
            let i = ((y * size + x) * 4) as usize;
            out[i] = px[0] as u8;
            out[i + 1] = px[1] as u8;
            out[i + 2] = px[2] as u8;
            out[i + 3] = (alpha * 255.0) as u8;
        }
    }
    out
}

/// 对勾：两段线段，坐标是 0..1 的相对位置。
fn check_mark(x: f32, y: f32) -> bool {
    let seg = |ax: f32, ay: f32, bx: f32, by: f32| {
        let (dx, dy) = (bx - ax, by - ay);
        let t = (((x - ax) * dx + (y - ay) * dy) / (dx * dx + dy * dy)).clamp(0.0, 1.0);
        ((x - ax - t * dx).powi(2) + (y - ay - t * dy).powi(2)).sqrt()
    };
    let w = 0.065;
    seg(0.30, 0.52, 0.44, 0.66) < w || seg(0.44, 0.66, 0.71, 0.36) < w
}

#[cfg(any(windows, target_os = "macos"))]
fn tray_icon(h: Health) -> Option<tray_icon::Icon> {
    const SIZE: u32 = 32;
    tray_icon::Icon::from_rgba(icon_rgba(h, SIZE), SIZE, SIZE).ok()
}

#[cfg(any(windows, target_os = "macos"))]
fn tooltip(text: &str) -> String {
    format!("PC Share：{text}")
}

#[cfg(any(windows, target_os = "macos"))]
const MENU_SHOW: &str = "show";
#[cfg(any(windows, target_os = "macos"))]
const MENU_QUIT: &str = "quit";

#[cfg(any(windows, target_os = "macos"))]
fn build_menu() -> tray_icon::menu::Menu {
    use tray_icon::menu::{Menu, MenuItem, PredefinedMenuItem};
    let menu = Menu::new();
    let _ = menu.append(&MenuItem::with_id(MENU_SHOW, "显示窗口", true, None));
    let _ = menu.append(&PredefinedMenuItem::separator());
    let _ = menu.append(&MenuItem::with_id(MENU_QUIT, "退出 PC Share", true, None));
    menu
}

#[cfg(any(windows, target_os = "macos"))]
fn status(shared: &Mutex<Shared>) -> (Health, String) {
    let s = shared.lock().unwrap().link_summary();
    (s.health, s.text)
}

// ---------------- Windows ----------------

#[cfg(windows)]
mod imp {
    use super::*;
    use std::sync::atomic::AtomicIsize;
    use std::time::{Duration, Instant};
    use tray_icon::menu::MenuEvent;
    use tray_icon::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
    use windows::Win32::Foundation::HWND;
    use windows::Win32::UI::WindowsAndMessaging::*;

    static HWND_MAIN: AtomicIsize = AtomicIsize::new(0);

    /// 界面第一帧时登记主窗口句柄，托盘线程用它显示/隐藏窗口。
    pub fn set_main_window(frame: &eframe::Frame) {
        use raw_window_handle::{HasWindowHandle, RawWindowHandle};
        if HWND_MAIN.load(Ordering::Relaxed) != 0 {
            return;
        }
        if let Ok(h) = frame.window_handle() {
            if let RawWindowHandle::Win32(w) = h.as_raw() {
                HWND_MAIN.store(w.hwnd.get(), Ordering::Relaxed);
            }
        }
    }

    fn hwnd() -> Option<HWND> {
        let h = HWND_MAIN.load(Ordering::Relaxed);
        (h != 0).then_some(HWND(h as *mut _))
    }

    pub fn hide_window() {
        if let Some(h) = hwnd() {
            unsafe {
                let _ = ShowWindow(h, SW_HIDE);
            }
        }
    }

    pub fn show_window() {
        if let Some(h) = hwnd() {
            unsafe {
                let _ = ShowWindow(h, if IsIconic(h).as_bool() { SW_RESTORE } else { SW_SHOW });
                let _ = SetForegroundWindow(h);
            }
        }
    }

    pub fn start(_ctx: &eframe::egui::Context, shared: Arc<Mutex<Shared>>, quit: QuitFn) {
        std::thread::Builder::new()
            .name("tray".into())
            .spawn(move || run(shared, quit))
            .expect("无法创建托盘线程");
    }

    fn run(shared: Arc<Mutex<Shared>>, quit: QuitFn) {
        let (mut health, mut text) = status(&shared);
        let tray = TrayIconBuilder::new()
            .with_menu(Box::new(build_menu()))
            .with_menu_on_left_click(false)
            .with_tooltip(tooltip(&text))
            .with_icon(match tray_icon(health) {
                Some(i) => i,
                None => return,
            })
            .build();
        let tray = match tray {
            Ok(t) => t,
            Err(e) => {
                shared.lock().unwrap().log(format!("无法创建托盘图标: {e}"));
                return;
            }
        };
        AVAILABLE.store(true, Ordering::SeqCst);
        let mut last_check = Instant::now();
        loop {
            unsafe {
                let mut msg = MSG::default();
                while PeekMessageW(&mut msg, None, 0, 0, PM_REMOVE).as_bool() {
                    let _ = TranslateMessage(&msg);
                    DispatchMessageW(&msg);
                }
            }
            while let Ok(ev) = MenuEvent::receiver().try_recv() {
                if ev.id == MENU_SHOW {
                    show_window();
                } else if ev.id == MENU_QUIT {
                    quit();
                }
            }
            while let Ok(ev) = TrayIconEvent::receiver().try_recv() {
                match ev {
                    TrayIconEvent::Click { button: MouseButton::Left, button_state: MouseButtonState::Up, .. }
                    | TrayIconEvent::DoubleClick { button: MouseButton::Left, .. } => show_window(),
                    _ => {}
                }
            }
            if last_check.elapsed() >= Duration::from_millis(1000) {
                last_check = Instant::now();
                let (h, t) = status(&shared);
                if h != health {
                    let _ = tray.set_icon(tray_icon(h));
                    health = h;
                }
                if t != text {
                    let _ = tray.set_tooltip(Some(tooltip(&t)));
                    text = t;
                }
            }
            unsafe {
                MsgWaitForMultipleObjects(None, false, 100, QS_ALLINPUT);
            }
        }
    }
}

// ---------------- macOS ----------------

#[cfg(target_os = "macos")]
mod imp {
    use super::*;
    use dispatch2::DispatchQueue;
    use objc2::MainThreadMarker;
    use objc2_app_kit::NSApplication;
    use std::cell::RefCell;
    use std::time::Duration;
    use tray_icon::menu::MenuEvent;
    use tray_icon::{TrayIcon, TrayIconBuilder};

    thread_local! {
        static TRAY: RefCell<Option<TrayIcon>> = const { RefCell::new(None) };
    }

    pub fn set_main_window(_frame: &eframe::Frame) {}

    /// 隐藏整个程序（⌘H 的效果）。点 Dock 图标或菜单栏图标里的“显示窗口”可以恢复。
    pub fn hide_window() {
        if let Some(mtm) = MainThreadMarker::new() {
            NSApplication::sharedApplication(mtm).hide(None);
        }
    }

    pub fn show_window() {
        if let Some(mtm) = MainThreadMarker::new() {
            let app = NSApplication::sharedApplication(mtm);
            app.unhide(None);
            #[allow(deprecated)]
            app.activateIgnoringOtherApps(true);
        }
    }

    /// 在主线程（eframe 创建应用时）调用。
    pub fn start(ctx: &eframe::egui::Context, shared: Arc<Mutex<Shared>>, quit: QuitFn) {
        let (health, text) = status(&shared);
        let Some(icon) = tray_icon(health) else { return };
        let tray = TrayIconBuilder::new()
            .with_menu(Box::new(build_menu()))
            .with_tooltip(tooltip(&text))
            .with_icon(icon)
            .build();
        match tray {
            Ok(t) => TRAY.with(|c| *c.borrow_mut() = Some(t)),
            Err(e) => {
                shared.lock().unwrap().log(format!("无法创建菜单栏图标: {e}"));
                return;
            }
        }
        AVAILABLE.store(true, Ordering::SeqCst);

        // 菜单事件在主线程上回调。
        let ctx = ctx.clone();
        MenuEvent::set_event_handler(Some(Arc::new(move |ev: MenuEvent| {
            if ev.id == MENU_SHOW {
                show_window();
                ctx.request_repaint();
            } else if ev.id == MENU_QUIT {
                quit();
            }
        })));

        std::thread::Builder::new()
            .name("tray-status".into())
            .spawn(move || {
                let (mut health, mut text) = (health, text);
                loop {
                    std::thread::sleep(Duration::from_secs(1));
                    let (h, t) = status(&shared);
                    if h == health && t == text {
                        continue;
                    }
                    let icon_changed = h != health;
                    health = h;
                    text = t.clone();
                    DispatchQueue::main().exec_async(move || {
                        TRAY.with(|c| {
                            if let Some(tray) = c.borrow().as_ref() {
                                if icon_changed {
                                    let _ = tray.set_icon(tray_icon(h));
                                }
                                let _ = tray.set_tooltip(Some(tooltip(&t)));
                            }
                        });
                    });
                }
            })
            .expect("无法创建托盘线程");
    }
}

#[cfg(not(any(windows, target_os = "macos")))]
mod imp {
    use super::*;
    pub fn set_main_window(_frame: &eframe::Frame) {}
    pub fn hide_window() {}
    pub fn show_window() {}
    pub fn start(_ctx: &eframe::egui::Context, _shared: Arc<Mutex<Shared>>, _quit: QuitFn) {}
}

pub use imp::{hide_window, set_main_window, start};

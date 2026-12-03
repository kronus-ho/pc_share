// Windows 发布版不弹出控制台窗口。
#![cfg_attr(all(windows, not(debug_assertions)), windows_subsystem = "windows")]

mod clipboard;
mod config;
mod discovery;
mod net;
mod proto;
mod state;
mod tray;
mod ui;

#[cfg(windows)]
mod clip_win;

#[cfg(target_os = "macos")]
mod clip_mac;

use anyhow::{Result, anyhow};
use std::sync::{Arc, Mutex};

fn main() -> Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let cfg = config::Config::load_or_create()?;
    let shared = Arc::new(Mutex::new(state::Shared {
        my_name: cfg.device_name.clone(),
        my_id: cfg.public_key.clone(),
        auto_sync: cfg.settings.auto_sync,
        mac_file_promise: cfg.settings.mac_file_promise,
        recv_dir: cfg.settings.recv_dir.clone(),
        trusted: cfg.trusted.iter().map(|t| (t.id.clone(), t.name.clone())).collect(),
        ..Default::default()
    }));

    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
    let (cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
    let (clip_ev_tx, clip_ev_rx) = tokio::sync::mpsc::unbounded_channel();
    let clip = clipboard::spawn(clip_ev_tx, shared.clone());
    let core = net::Core::new(cfg, shared.clone(), clip.clone(), rt.handle().clone())?;
    {
        let core = core.clone();
        rt.spawn(async move {
            if let Err(e) = net::run(core.clone(), cmd_rx, clip_ev_rx).await {
                core.log(format!("网络服务停止: {e:#}"));
            }
        });
    }

    // 从托盘菜单退出：先清掉剪贴板里的占位（程序退出后它已无法提供数据），再结束进程。
    let quit: tray::QuitFn = {
        let clip = clip.clone();
        Arc::new(move || {
            let _ = clip.send(clipboard::ClipCmd::Shutdown);
            std::thread::sleep(std::time::Duration::from_millis(300));
            std::process::exit(0);
        })
    };

    let options = eframe::NativeOptions {
        viewport: eframe::egui::ViewportBuilder::default()
            .with_title("PC Share")
            .with_icon(ui::window_icon(state::Health::NoPeers))
            .with_inner_size([820.0, 640.0])
            .with_min_inner_size([560.0, 440.0]),
        ..Default::default()
    };
    let result = eframe::run_native(
        "PC Share",
        options,
        Box::new(move |cc| Ok(Box::new(ui::App::new(cc, shared, cmd_tx, quit)))),
    );
    // 清掉剪贴板里的占位：程序退出后它已无法提供数据。
    let _ = clip.send(clipboard::ClipCmd::Shutdown);
    std::thread::sleep(std::time::Duration::from_millis(300));
    rt.shutdown_timeout(std::time::Duration::from_secs(1));
    result.map_err(|e| anyhow!("界面启动失败: {e}"))
}

//! 剪贴板线程。所有剪贴板读写都在这一个线程里做，这样“我们自己写入导致的变化”
//! 和“用户复制导致的变化”可以可靠区分，避免两台电脑互相回传。
//!
//! 对方复制的图片/文件不会立刻传输：这里放进剪贴板的是一个“占位”，
//! 只有当某个程序真正读取（粘贴）时，才向对方拉取数据。
//! - Windows：OLE 虚拟文件（FileGroupDescriptorW + FileContents/IStream），见 `clip_win`。
//! - macOS：NSPasteboard 延迟数据提供者 / 文件承诺，见 `clip_mac`。

use crate::net::Core;
use crate::proto::Offer;
use crate::state::Shared;
use arboard::Clipboard;
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc::UnboundedSender;

#[derive(Debug)]
pub enum ClipContent {
    Text(String),
    Image { width: usize, height: usize, rgba: Vec<u8> },
    Files(Vec<PathBuf>),
}

/// 对方复制的内容，放进本机剪贴板作为占位。
#[derive(Clone)]
pub struct RemoteClip {
    pub core: Arc<Core>,
    pub peer: String,
    pub id: u64,
    pub offer: Offer,
}

pub enum ClipCmd {
    SetText(String),
    SetRemote(RemoteClip),
    /// 立即读取当前剪贴板并发出（“发送当前剪贴板”按钮）。
    ReadNow,
    /// 退出前清掉剪贴板里的占位，避免留下无法粘贴的内容。
    Shutdown,
}

pub struct ClipEvent {
    pub content: ClipContent,
    /// 用户手动触发，不受“自动同步”开关影响。
    pub forced: bool,
}

pub fn spawn(events: UnboundedSender<ClipEvent>, shared: Arc<Mutex<Shared>>) -> Sender<ClipCmd> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("clipboard".into())
        .spawn(move || run(rx, events, shared))
        .expect("无法创建剪贴板线程");
    tx
}

fn run(rx: Receiver<ClipCmd>, events: UnboundedSender<ClipEvent>, shared: Arc<Mutex<Shared>>) {
    let log = |m: String| shared.lock().unwrap().log(m);
    platform::init();
    let mut cb = loop {
        match Clipboard::new() {
            Ok(c) => break c,
            Err(e) => {
                log(format!("无法打开剪贴板，1 秒后重试: {e}"));
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    };
    let watch = std::env::var_os("PCSHARE_NO_WATCH").is_none();
    // 启动时不发送已有内容。
    let mut last = platform::change_count();
    // 我们自己最后一次写入后的计数；剪贴板仍是它时，说明内容是对方的占位。
    let mut own = u64::MAX;
    let is_own = |c: u64, own: u64| c == own || platform::is_own(c);
    loop {
        // 剪贴板一变就立即返回（Windows 每 15 ms、macOS 每 50 ms 检查一次计数），不必等满 300 ms。
        let wake_on_change = (watch && !platform::busy()).then_some(last);
        match platform::next_cmd(&rx, wake_on_change) {
            Ok(ClipCmd::SetText(t)) => {
                if let Err(e) = set_text(&mut cb, &t) {
                    log(format!("写入剪贴板失败: {e}"));
                }
                last = platform::change_count();
                own = last;
            }
            Ok(ClipCmd::SetRemote(r)) => {
                let promise = shared.lock().unwrap().mac_file_promise;
                if let Err(e) = platform::set_remote(r, promise) {
                    log(format!("写入剪贴板失败: {e:#}"));
                }
                if !platform::ASYNC_SET {
                    last = platform::change_count();
                    own = last;
                }
            }
            Ok(ClipCmd::ReadNow) => {
                last = platform::change_count();
                if is_own(last, own) {
                    log("当前剪贴板的内容来自对方，无需发送".into());
                    continue;
                }
                match read(&mut cb) {
                    Some(content) => {
                        let _ = events.send(ClipEvent { content, forced: true });
                    }
                    None => log("剪贴板为空或格式不支持".into()),
                }
            }
            Ok(ClipCmd::Shutdown) => {
                if is_own(platform::change_count(), own) {
                    platform::clear_remote();
                }
                break;
            }
            Err(RecvTimeoutError::Timeout) => {
                if !watch || platform::change_count() == last || platform::busy() {
                    continue;
                }
                // 复制方往往分几次写入多种格式，稍等它写完再读。
                std::thread::sleep(Duration::from_millis(80));
                last = platform::change_count();
                // 不能读自己的占位：读取会触发向对方拉取数据。
                if is_own(last, own) {
                    continue;
                }
                if let Some(content) = read(&mut cb) {
                    let _ = events.send(ClipEvent { content, forced: false });
                }
            }
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    platform::uninit();
}

/// 优先级：文件 > 文本 > 图片。
/// 在 Finder 里复制文件时还会附带文件名文本和图标图片，所以文件要排第一；
/// Office 复制文字时会附带一张渲染图，所以文本排在图片前面。
fn read(cb: &mut Clipboard) -> Option<ClipContent> {
    if let Ok(files) = cb.get().file_list() {
        let files: Vec<PathBuf> = files.into_iter().filter(|p| p.exists()).collect();
        if !files.is_empty() {
            return Some(ClipContent::Files(files));
        }
    }
    if let Ok(text) = cb.get_text() {
        if !text.is_empty() {
            return Some(ClipContent::Text(text));
        }
    }
    if let Ok(img) = cb.get_image() {
        if img.width > 0 && img.height > 0 {
            return Some(ClipContent::Image { width: img.width, height: img.height, rgba: img.bytes.into_owned() });
        }
    }
    None
}

fn set_text(cb: &mut Clipboard, text: &str) -> Result<(), arboard::Error> {
    let mut attempt = 0;
    loop {
        match cb.set_text(text) {
            Err(arboard::Error::ClipboardOccupied) if attempt < 10 => {
                attempt += 1;
                std::thread::sleep(Duration::from_millis(100));
            }
            other => return other,
        }
    }
}

#[cfg(windows)]
use crate::clip_win as platform;

#[cfg(target_os = "macos")]
use crate::clip_mac as platform;

/// 其他平台：只同步文本，不支持占位。
#[cfg(not(any(windows, target_os = "macos")))]
mod platform {
    use super::*;
    pub const ASYNC_SET: bool = false;
    pub fn init() {}
    pub fn uninit() {}
    pub fn change_count() -> u64 {
        0
    }
    pub fn busy() -> bool {
        false
    }
    pub fn is_own(_: u64) -> bool {
        false
    }
    pub fn clear_remote() {}
    pub fn set_remote(_: RemoteClip, _: bool) -> anyhow::Result<()> {
        anyhow::bail!("此平台不支持")
    }
    pub fn next_cmd(rx: &Receiver<ClipCmd>, _wake_on_change: Option<u64>) -> Result<ClipCmd, RecvTimeoutError> {
        rx.recv_timeout(Duration::from_millis(300))
    }
}

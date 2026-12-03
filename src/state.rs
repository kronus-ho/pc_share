//! 后台与界面之间共享的展示状态，以及界面发给后台的命令。

use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Instant;

#[derive(Clone, Debug)]
pub struct DiscoveredPeer {
    pub name: String,
    pub os: String,
    pub addrs: Vec<SocketAddr>,
}

#[derive(Clone, Debug)]
pub struct ConnectedPeer {
    pub name: String,
    pub os: String,
    pub addr: SocketAddr,
}

#[derive(Clone, Debug)]
pub struct PairPrompt {
    pub conn_id: u64,
    pub peer_name: String,
    pub addr: SocketAddr,
    pub code: String,
    /// 本机已点确认，正在等对方。
    pub waiting: bool,
}

/// 对方最近一次复制的内容（图片或文件），可以在界面上“粘贴到文件夹”。
#[derive(Clone, Debug)]
pub struct RemoteInfo {
    pub peer_id: String,
    pub peer_name: String,
    pub id: u64,
    pub is_image: bool,
    pub desc: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Direction {
    Send,
    Recv,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Status {
    Running,
    Done,
    Failed(String),
    Cancelled(String),
}

#[derive(Clone, Debug)]
pub struct Transfer {
    pub peer_id: String,
    pub id: u64,
    pub dir: Direction,
    pub peer_name: String,
    pub title: String,
    pub total: u64,
    pub done: u64,
    pub status: Status,
    pub started: Instant,
    pub last_activity: Instant,
    pub finished: Option<Instant>,
    /// 粘贴到文件夹完成后的位置，方便“打开”。
    pub location: Option<PathBuf>,
}

impl Transfer {
    pub fn speed(&self) -> f64 {
        let end = self.finished.unwrap_or(self.last_activity);
        let secs = end.duration_since(self.started).as_secs_f64();
        if secs < 0.05 { 0.0 } else { self.done as f64 / secs }
    }
}

#[derive(Default)]
pub struct Shared {
    pub my_name: String,
    pub my_id: String,
    pub port: u16,
    pub peers: BTreeMap<String, DiscoveredPeer>,
    pub connected: BTreeMap<String, ConnectedPeer>,
    pub trusted: Vec<(String, String)>,
    pub prompts: Vec<PairPrompt>,
    pub remote: Option<RemoteInfo>,
    pub transfers: Vec<Transfer>,
    pub logs: VecDeque<String>,
    pub auto_sync: bool,
    pub mac_file_promise: bool,
    pub recv_dir: PathBuf,
}

impl Shared {
    pub fn log(&mut self, msg: impl Into<String>) {
        let line = format!("{} {}", chrono::Local::now().format("%H:%M:%S"), msg.into());
        log::info!("{line}");
        self.logs.push_front(line);
        self.logs.truncate(200);
    }

    pub fn transfer_mut(&mut self, peer_id: &str, id: u64, dir: Direction) -> Option<&mut Transfer> {
        self.transfers.iter_mut().rev().find(|t| t.id == id && t.dir == dir && t.peer_id == peer_id)
    }
}

pub enum Command {
    /// 连接（未配对时会触发配对）某个已发现的设备。
    Connect { peer_id: String },
    ConnectAddr { addr: String },
    PairReply { conn_id: u64, accept: bool },
    Unpair { peer_id: String },
    /// 把对方最近复制的图片/文件拉取到指定文件夹。
    PullToFolder { peer_id: String, id: u64, dest: PathBuf },
    Cancel { peer_id: String, id: u64, dir: Direction },
    SendClipboardNow,
    SetAutoSync(bool),
    SetMacFilePromise(bool),
}

pub fn human_bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut v = n as f64;
    let mut i = 0;
    while v >= 1024.0 && i < UNITS.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 { format!("{n} B") } else { format!("{v:.1} {}", UNITS[i]) }
}

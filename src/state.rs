//! 后台与界面之间共享的展示状态，以及界面发给后台的命令。

use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct DiscoveredPeer {
    pub name: String,
    pub os: String,
    /// 局域网广播里的版本号；0.0.2 及更早的版本不广播，为空。
    pub version: String,
    pub addrs: Vec<SocketAddr>,
}

#[derive(Clone, Debug)]
pub struct ConnectedPeer {
    pub name: String,
    pub os: String,
    pub arch: String,
    pub version: String,
    pub addr: SocketAddr,
    pub since: Instant,
    /// 最后一次收到对方任何消息的时间。
    pub last_seen: Instant,
    /// 最近一次心跳往返时间。
    pub rtt_ms: Option<f64>,
}

/// 超过这么久没收到对方的消息，就认为连接不稳定（心跳每 5 秒一次）。
pub const UNSTABLE_AFTER: Duration = Duration::from_secs(12);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Health {
    /// 已连接，心跳正常。
    Good,
    /// 已连接，但最近没收到心跳。
    Unstable,
    /// 已配对但没连上，正在重连。
    Down,
    /// 还没有配对任何设备。
    NoPeers,
}

/// 一个已配对设备的连接状态，供界面、窗口标题和托盘图标使用。
#[derive(Clone, Debug)]
pub struct PeerLink {
    pub id: String,
    pub name: String,
    pub health: Health,
    pub detail: String,
}

#[derive(Clone, Debug)]
pub struct LinkSummary {
    pub health: Health,
    pub links: Vec<PeerLink>,
    /// 一行文字，例如“已连接 MacBook（3 ms）”。
    pub text: String,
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
    /// 本机的局域网 IPv4 地址（每 10 秒刷新）。
    pub my_ips: Vec<String>,
    pub peers: BTreeMap<String, DiscoveredPeer>,
    pub connected: BTreeMap<String, ConnectedPeer>,
    pub trusted: Vec<(String, String)>,
    pub prompts: Vec<PairPrompt>,
    /// 已配对设备最近一次连接失败的原因。
    pub link_errors: BTreeMap<String, String>,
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

    pub fn link_summary(&self) -> LinkSummary {
        let now = Instant::now();
        let mut links = Vec::new();
        for (id, name) in &self.trusted {
            let link = match self.connected.get(id) {
                Some(c) => {
                    let quiet = now.duration_since(c.last_seen);
                    if quiet > UNSTABLE_AFTER {
                        PeerLink {
                            id: id.clone(),
                            name: c.name.clone(),
                            health: Health::Unstable,
                            detail: format!("{} 秒没有响应", quiet.as_secs()),
                        }
                    } else {
                        let rtt = c.rtt_ms.map(|r| format!("{r:.0} ms · ")).unwrap_or_default();
                        PeerLink {
                            id: id.clone(),
                            name: c.name.clone(),
                            health: Health::Good,
                            detail: format!(
                                "v{} · {} {} · {} · {rtt}已连接 {}",
                                c.version,
                                os_label(&c.os),
                                c.arch,
                                c.addr.ip(),
                                human_duration(now.duration_since(c.since))
                            ),
                        }
                    }
                }
                None => PeerLink {
                    id: id.clone(),
                    name: name.clone(),
                    health: Health::Down,
                    detail: match self.link_errors.get(id) {
                        Some(e) => format!("未连接，正在重连（{e}）"),
                        None => "未连接，正在重连".to_string(),
                    },
                },
            };
            links.push(link);
        }
        // 只要有一台连接正常就显示正常。
        let health = if links.is_empty() {
            Health::NoPeers
        } else if links.iter().any(|l| l.health == Health::Good) {
            Health::Good
        } else if links.iter().any(|l| l.health == Health::Unstable) {
            Health::Unstable
        } else {
            Health::Down
        };
        let names = |h: Health| links.iter().filter(|l| l.health == h).map(|l| l.name.as_str()).collect::<Vec<_>>().join("、");
        let text = match health {
            Health::Good => {
                let rtt = self
                    .connected
                    .values()
                    .filter_map(|c| c.rtt_ms)
                    .fold(None, |m: Option<f64>, r| Some(m.map_or(r, |m| m.min(r))));
                match rtt {
                    Some(r) => format!("已连接 {}（{r:.0} ms）", names(Health::Good)),
                    None => format!("已连接 {}", names(Health::Good)),
                }
            }
            Health::Unstable => format!("与 {} 的连接不稳定", names(Health::Unstable)),
            Health::Down => format!("未连接 {}，正在重连", names(Health::Down)),
            Health::NoPeers => "尚未配对设备".to_string(),
        };
        LinkSummary { health, links, text }
    }
}

pub fn os_label(os: &str) -> &str {
    match os {
        "windows" => "Windows",
        "macos" => "macOS",
        "linux" => "Linux",
        other => other,
    }
}

/// 本机局域网 IPv4 地址，排除回环和链路本地地址。
pub fn local_ipv4s() -> Vec<String> {
    let mut ips: Vec<String> = if_addrs::get_if_addrs()
        .unwrap_or_default()
        .into_iter()
        .filter(|i| i.is_oper_up() && !i.is_loopback() && !i.is_link_local())
        .filter_map(|i| match i.ip() {
            std::net::IpAddr::V4(v4) => Some(v4.to_string()),
            _ => None,
        })
        .collect();
    ips.sort();
    ips.dedup();
    ips
}

pub fn human_duration(d: Duration) -> String {
    let s = d.as_secs();
    match s {
        0..60 => format!("{s} 秒"),
        60..3600 => format!("{} 分钟", s / 60),
        3600..86400 => format!("{} 小时 {} 分钟", s / 3600, s % 3600 / 60),
        _ => format!("{} 天 {} 小时", s / 86400, s % 86400 / 3600),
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
    /// 立即重连所有已配对但未连接的设备。
    ReconnectNow,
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

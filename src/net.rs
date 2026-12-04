//! 连接管理、配对，以及“复制只通告、粘贴才传输”的按需拉取。
//!
//! 源端（复制的一方）把内容登记为 `Published`，只向对方发一条 `ClipOffer`。
//! 接收端把一个“占位”放进本机剪贴板；系统真正来取数据时（粘贴），才通过
//! `GetManifest` / `ReadFile` / `GetImage` 向源端请求。

use crate::clipboard::{ClipCmd, ClipContent, ClipEvent, RemoteClip};
use crate::config::{Config, TrustedPeer};
use crate::proto::{self, FileEntry, Msg, Offer, SecureReader, SecureWriter};
use crate::state::*;
use anyhow::{Context, Result, anyhow, bail};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::SeekFrom;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OnceCell, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

pub const PORT: u16 = 47823;
const CHUNK: usize = 256 * 1024;
/// 每个 ReadFile 请求的大小；同时保持两个请求在途，形成流水线。
const WINDOW: u64 = 4 * 1024 * 1024;
const PIPELINE: usize = 2;
const MAX_READ: u32 = 8 * 1024 * 1024;
const MAX_IMAGE: u64 = 512 * 1024 * 1024;
/// 超过这个大小的图片文件只当文件处理，不再额外提供成图片。
const MAX_IMAGE_FILE: u64 = 64 * 1024 * 1024;
const IMAGE_EXTS: &[&str] = &["png", "jpg", "jpeg", "gif", "bmp", "webp", "tif", "tiff"];
const MAX_TEXT: usize = 32 * 1024 * 1024;
const MAX_ENTRIES: usize = 200_000;
const MAX_TOP_ITEMS: usize = 10_000;
const KEEP_PUBLISHED: usize = 4;
const RESP_TIMEOUT: Duration = Duration::from_secs(30);
/// 心跳间隔；超过 DEAD_AFTER 没收到任何消息就断开重连。
/// 断线检测要快：断线期间的复制不会送达，检测越快重连越快。
const HEARTBEAT: Duration = Duration::from_secs(2);
const DEAD_AFTER: Duration = Duration::from_secs(8);

/// 进程内单调时钟（微秒），用于心跳往返计时。
fn now_us() -> u64 {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_micros() as u64
}

struct ConnHandle {
    conn_id: u64,
    name: String,
    tx: mpsc::Sender<Msg>,
    cancel: CancellationToken,
    /// 发起连接一方的 id。两边同时互连时，保留发起方 id 较小的那条，两端结论一致。
    initiator_id: String,
}

/// 本机复制、等待对方来取的内容。
enum Published {
    Image { width: usize, height: usize, rgba: Vec<u8>, png: OnceCell<Arc<Vec<u8>>> },
    /// 目录在对方第一次粘贴时才遍历。
    /// `png`：单个图片文件被对方当作图片粘贴时，转成的 PNG（只转一次）。
    Files { roots: Vec<PathBuf>, manifest: OnceCell<Arc<LocalManifest>>, png: OnceCell<Arc<Vec<u8>>> },
}

struct LocalManifest {
    entries: Vec<FileEntry>,
    /// 与 entries 一一对应，目录为 None。
    sources: Vec<Option<PathBuf>>,
    total: u64,
    title: String,
}

/// 对方发来的完整清单（已做路径校验）。
#[cfg_attr(not(windows), allow(dead_code))]
pub struct RemoteManifest {
    pub entries: Vec<FileEntry>,
    pub total: u64,
    pub title: String,
}

enum Resp {
    Start(u64),
    Data(Vec<u8>),
    End,
    Manifest(Vec<FileEntry>, u64),
    Err(String),
}

/// 粘贴到哪里。
pub enum PullDest {
    /// 放进目录，重名时自动改名。
    IntoDir(PathBuf),
    /// 只取一个顶层条目，写到指定路径（macOS 文件承诺）。
    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    Item { top: String, path: PathBuf },
}

type Key = (String, u64);
type TKey = (String, u64, Direction);
type StageResult = Option<Result<Vec<PathBuf>, String>>;

pub struct Core {
    pub shared: Arc<Mutex<Shared>>,
    pub my_id: String,
    pub my_name: String,
    pub rt: tokio::runtime::Handle,
    private_key: Vec<u8>,
    cfg: Mutex<Config>,
    conns: Mutex<HashMap<String, ConnHandle>>,
    connecting: Mutex<HashSet<String>>,
    /// 每个已配对设备的重连退避：下次尝试时间、连续失败次数。
    backoff: Mutex<HashMap<String, (Instant, u32)>>,
    pair_waiters: Mutex<HashMap<u64, oneshot::Sender<bool>>>,
    /// 所有进行中的传输：所属连接和取消令牌。
    active: Mutex<HashMap<TKey, (u64, CancellationToken)>>,
    published: Mutex<VecDeque<(u64, Arc<Published>)>>,
    /// 源端正在处理的请求，可被对方的 CancelReq 取消。
    serving: Mutex<HashMap<Key, CancellationToken>>,
    /// 本机发出、等待响应的请求：req -> (连接, 响应通道)。
    pending: Mutex<HashMap<u64, (u64, mpsc::UnboundedSender<Resp>)>>,
    remote_offers: Mutex<VecDeque<(Key, String, Offer)>>,
    manifests: Mutex<HashMap<Key, Arc<RemoteManifest>>>,
    images: Mutex<HashMap<Key, Arc<Vec<u8>>>>,
    staging: Mutex<HashMap<Key, watch::Receiver<StageResult>>>,
    clip: std::sync::mpsc::Sender<ClipCmd>,
    next_id: AtomicU64,
}

impl Core {
    pub fn new(
        cfg: Config,
        shared: Arc<Mutex<Shared>>,
        clip: std::sync::mpsc::Sender<ClipCmd>,
        rt: tokio::runtime::Handle,
    ) -> Result<Arc<Core>> {
        let private_key = hex::decode(&cfg.private_key).context("配置中的私钥无效")?;
        Ok(Arc::new(Core {
            shared,
            my_id: cfg.public_key.clone(),
            my_name: cfg.device_name.clone(),
            rt,
            private_key,
            cfg: Mutex::new(cfg),
            conns: Default::default(),
            connecting: Default::default(),
            backoff: Default::default(),
            pair_waiters: Default::default(),
            active: Default::default(),
            published: Default::default(),
            serving: Default::default(),
            pending: Default::default(),
            remote_offers: Default::default(),
            manifests: Default::default(),
            images: Default::default(),
            staging: Default::default(),
            clip,
            // 用启动时间做起点，避免重启后与对方缓存的旧编号冲突。
            next_id: AtomicU64::new((chrono::Local::now().timestamp_millis() as u64) << 8),
        }))
    }

    fn ui<R>(&self, f: impl FnOnce(&mut Shared) -> R) -> R {
        f(&mut self.shared.lock().unwrap())
    }

    pub fn log(&self, m: impl Into<String>) {
        self.ui(|s| s.log(m));
    }

    fn new_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    fn sync_trusted_to_ui(&self) {
        let list: Vec<(String, String)> =
            self.cfg.lock().unwrap().trusted.iter().map(|t| (t.id.clone(), t.name.clone())).collect();
        self.ui(|s| s.trusted = list);
    }

    fn is_trusted(&self, id: &str) -> bool {
        self.cfg.lock().unwrap().is_trusted(id)
    }

    fn conn_info(&self, peer: &str) -> Option<(u64, String, mpsc::Sender<Msg>)> {
        self.conns.lock().unwrap().get(peer).map(|c| (c.conn_id, c.name.clone(), c.tx.clone()))
    }

    // ---------- 发现与连接 ----------

    pub fn on_discovered(self: &Arc<Self>, id: String, name: String, os: String, version: String, addrs: Vec<SocketAddr>) {
        let new = self.ui(|s| {
            let new = !s.peers.contains_key(&id);
            s.peers.insert(id.clone(), DiscoveredPeer { name: name.clone(), os, version, addrs });
            new
        });
        if new {
            self.log(format!("发现设备 {name}"));
            // 已配对的设备重新出现（例如对方刚开机），立即重连，不等退避时间。
            self.backoff.lock().unwrap().remove(&id);
            self.auto_connect();
        }
    }

    /// 对方的监听地址变了就记下来，mDNS 失效时用它重连。
    fn remember_addr(&self, peer: &str, name: &str, addr: SocketAddr) {
        let mut cfg = self.cfg.lock().unwrap();
        let Some(t) = cfg.trusted.iter_mut().find(|t| t.id == peer) else { return };
        let a = addr.to_string();
        if t.last_addr.as_deref() == Some(a.as_str()) && t.name == name {
            return;
        }
        t.last_addr = Some(a);
        t.name = name.to_string();
        if let Err(e) = cfg.save() {
            log::warn!("保存配置失败: {e:#}");
        }
        drop(cfg);
        self.sync_trusted_to_ui();
    }

    pub fn on_lost(&self, id: &str) {
        self.ui(|s| s.peers.remove(id));
    }

    /// 保持与所有已配对设备的长连接：没连上的就重连。
    /// 地址来自 mDNS，发现不了时用上次记住的地址。失败后按 2、4、8、16、30 秒退避。
    /// id 小的一方先连，另一方晚 3 秒，减少两边同时互连。
    fn auto_connect(self: &Arc<Self>) {
        let trusted: Vec<(String, Option<String>)> =
            self.cfg.lock().unwrap().trusted.iter().map(|t| (t.id.clone(), t.last_addr.clone())).collect();
        let now = Instant::now();
        for (id, last) in trusted {
            if self.conns.lock().unwrap().contains_key(&id) || self.connecting.lock().unwrap().contains(&id) {
                continue;
            }
            let mut addrs: Vec<SocketAddr> = self.ui(|s| s.peers.get(&id).map(|p| p.addrs.clone())).unwrap_or_default();
            if let Some(a) = last.and_then(|a| a.parse::<SocketAddr>().ok()) {
                if !addrs.contains(&a) {
                    addrs.push(a);
                }
            }
            if addrs.is_empty() {
                continue;
            }
            {
                let mut bo = self.backoff.lock().unwrap();
                let first_delay = if self.my_id < id { Duration::ZERO } else { Duration::from_secs(3) };
                let entry = bo.entry(id.clone()).or_insert((now + first_delay, 0));
                if now < entry.0 {
                    continue;
                }
                entry.1 = entry.1.saturating_add(1);
                entry.0 = now + Duration::from_secs((1u64 << entry.1.min(5)).min(30));
            }
            self.spawn_connect(addrs, Some(id), true);
        }
    }

    fn set_link_error(&self, peer: &str, e: &anyhow::Error) {
        let msg = format!("{e:#}");
        let short = if msg.contains("版本不兼容") {
            msg.trim_start_matches("版本不兼容：").to_string()
        } else if msg.contains("需要重新配对") {
            "对方已取消配对，请重新配对".to_string()
        } else if msg.contains("10054") || msg.contains("reset") || msg.contains("强迫关闭") || msg.contains("early eof") || msg.contains("broken pipe") {
            "对方已断开（可能退出了程序或网络中断）".to_string()
        } else if msg.contains("心跳") {
            "对方没有响应（可能进入睡眠或网络中断）".to_string()
        } else if msg.contains("refused") || msg.contains("拒绝") || msg.contains("10061") {
            "对方没有运行 PC Share".to_string()
        } else if msg.contains("超时") || msg.contains("timed out") {
            "连接超时".to_string()
        } else {
            msg.chars().take(60).collect()
        };
        self.ui(|s| s.link_errors.insert(peer.to_string(), short));
    }

    fn spawn_connect(self: &Arc<Self>, addrs: Vec<SocketAddr>, expect: Option<String>, auto: bool) {
        if let Some(id) = &expect {
            if !self.connecting.lock().unwrap().insert(id.clone()) {
                return;
            }
        }
        let core = self.clone();
        tokio::spawn(async move {
            let mut last_err = anyhow!("没有可用地址");
            let mut connected = false;
            for addr in &addrs {
                match timeout(Duration::from_secs(4), TcpStream::connect(addr)).await {
                    Ok(Ok(stream)) => {
                        connected = true;
                        if let Some(id) = &expect {
                            core.connecting.lock().unwrap().remove(id);
                        }
                        if let Err(e) = core.clone().handle_conn(stream, *addr, true, expect.clone(), auto).await {
                            if let Some(id) = &expect {
                                core.set_link_error(id, &e);
                            }
                            if auto {
                                log::debug!("自动连接 {addr} 结束: {e:#}");
                            } else {
                                core.log(format!("与 {addr} 的连接结束: {e:#}"));
                            }
                        }
                        break;
                    }
                    Ok(Err(e)) => last_err = e.into(),
                    Err(_) => last_err = anyhow!("连接超时"),
                }
            }
            if let Some(id) = &expect {
                core.connecting.lock().unwrap().remove(id);
                if !connected {
                    core.set_link_error(id, &last_err);
                }
            }
            if !connected && !auto {
                core.log(format!("无法连接 {:?}: {last_err:#}", addrs));
            }
        });
    }

    pub(crate) async fn handle_conn(
        self: Arc<Self>,
        mut stream: TcpStream,
        addr: SocketAddr,
        initiator: bool,
        expect: Option<String>,
        auto: bool,
    ) -> Result<()> {
        stream.set_nodelay(true)?;
        proto::exchange_versions(&mut stream).await?;
        let hs = timeout(Duration::from_secs(10), proto::handshake(&mut stream, &self.private_key, initiator))
            .await
            .map_err(|_| anyhow!("握手超时"))??;
        let peer_id = hex::encode(&hs.remote_static);
        if peer_id == self.my_id {
            bail!("连接到了本机");
        }
        if let Some(e) = &expect {
            if *e != peer_id {
                bail!("对方身份与广播信息不一致");
            }
        }
        let code = proto::short_code(&hs.hash);
        let (mut reader, mut writer) = proto::split(stream, hs.transport);

        let i_trust = self.is_trusted(&peer_id);
        let my_interactive = !(initiator && auto);
        writer
            .send(&Msg::Hello {
                name: self.my_name.clone(),
                os: std::env::consts::OS.into(),
                arch: std::env::consts::ARCH.into(),
                version: proto::APP_VERSION.into(),
                trusts_you: i_trust,
                interactive: my_interactive,
                port: self.ui(|s| s.port),
            })
            .await?;
        let (name, os, arch, version, they_trust, their_interactive, their_port) =
            match timeout(Duration::from_secs(10), reader.recv()).await {
                Ok(Ok(Msg::Hello { name, os, arch, version, trusts_you, interactive, port })) => {
                    (name, os, arch, version, trusts_you, interactive, port)
                }
            Ok(Ok(_)) => bail!("协议错误：缺少 Hello"),
            Ok(Err(e)) => return Err(e),
            Err(_) => bail!("等待对方信息超时"),
        };
        let name: String = name.chars().filter(|c| !c.is_control()).take(64).collect();

        if !(i_trust && they_trust) {
            if !(my_interactive && their_interactive) {
                bail!("需要重新配对");
            }
            self.pair(&mut reader, &mut writer, &peer_id, &name, addr, &code).await?;
        }

        // ---- 登记连接 ----
        let conn_id = self.new_id();
        let (tx, rx) = mpsc::channel::<Msg>(16);
        let cancel = CancellationToken::new();
        let initiator_id = if initiator { self.my_id.clone() } else { peer_id.clone() };
        {
            let mut conns = self.conns.lock().unwrap();
            if let Some(old) = conns.get(&peer_id) {
                // 旧连接已经没有心跳（例如对方睡眠唤醒后断开了，但本机还没超时），直接换成新的。
                let stale = self.ui(|s| {
                    s.connected.get(&peer_id).is_none_or(|c| c.last_seen.elapsed() > UNSTABLE_AFTER)
                });
                let replace = stale || old.initiator_id == initiator_id || initiator_id < old.initiator_id;
                if !replace {
                    bail!("已存在到该设备的连接");
                }
                old.cancel.cancel();
            }
            conns.insert(
                peer_id.clone(),
                ConnHandle { conn_id, name: name.clone(), tx: tx.clone(), cancel: cancel.clone(), initiator_id },
            );
        }
        self.backoff.lock().unwrap().remove(&peer_id);
        if their_port != 0 {
            self.remember_addr(&peer_id, &name, SocketAddr::new(addr.ip(), their_port));
        }
        let now = Instant::now();
        self.ui(|s| {
            s.link_errors.remove(&peer_id);
            s.connected.insert(
                peer_id.clone(),
                ConnectedPeer {
                    name: name.clone(),
                    os,
                    arch: arch.chars().take(16).collect(),
                    version: version.chars().take(32).collect(),
                    addr,
                    since: now,
                    last_seen: now,
                    rtt_ms: None,
                },
            );
            s.log(format!("已连接 {name} ({addr})"));
        });

        let writer_task = tokio::spawn(writer_loop(writer, rx, cancel.clone()));
        let res = self.reader_loop(&mut reader, &peer_id, &name, conn_id, &tx, &cancel).await;
        cancel.cancel();
        writer_task.abort();

        let still_current = {
            let mut conns = self.conns.lock().unwrap();
            if conns.get(&peer_id).map(|c| c.conn_id) == Some(conn_id) {
                conns.remove(&peer_id);
                true
            } else {
                false
            }
        };
        if still_current {
            if let Err(e) = &res {
                self.set_link_error(&peer_id, e);
            }
            self.ui(|s| {
                s.connected.remove(&peer_id);
                s.log(format!("与 {name} 断开连接"));
            });
        }
        self.cleanup_conn(conn_id, &peer_id);
        res
    }

    async fn pair(
        &self,
        reader: &mut SecureReader,
        writer: &mut SecureWriter,
        peer_id: &str,
        name: &str,
        addr: SocketAddr,
        code: &str,
    ) -> Result<()> {
        let conn_id = self.new_id();
        let (otx, mut orx) = oneshot::channel();
        self.pair_waiters.lock().unwrap().insert(conn_id, otx);
        self.ui(|s| {
            s.prompts.push(PairPrompt { conn_id, peer_name: name.to_string(), addr, code: code.to_string(), waiting: false });
            s.log(format!("{name} 请求配对，请核对两台电脑上的数字"));
        });

        let result: Result<()> = async {
            const WAIT: Duration = Duration::from_secs(120);
            let recv_fut = timeout(WAIT, reader.recv());
            tokio::pin!(recv_fut);
            enum First {
                Local(bool),
                Remote(Result<Msg>),
            }
            let first = tokio::select! {
                l = &mut orx => First::Local(l.unwrap_or(false)),
                r = &mut recv_fut => First::Remote(r.map_err(|_| anyhow!("配对超时")).and_then(|x| x)),
            };
            let remote_ok = |m: Result<Msg>| -> Result<()> {
                match m? {
                    Msg::PairConfirm(true) => Ok(()),
                    Msg::PairConfirm(false) => bail!("对方拒绝了配对"),
                    _ => bail!("协议错误：配对阶段收到意外消息"),
                }
            };
            match first {
                First::Local(local) => {
                    writer.send(&Msg::PairConfirm(local)).await?;
                    if !local {
                        bail!("已拒绝配对");
                    }
                    self.ui(|s| {
                        if let Some(p) = s.prompts.iter_mut().find(|p| p.conn_id == conn_id) {
                            p.waiting = true;
                        }
                    });
                    let r = recv_fut.await.map_err(|_| anyhow!("等待对方确认超时")).and_then(|x| x);
                    remote_ok(r)
                }
                First::Remote(r) => {
                    remote_ok(r)?;
                    let local = timeout(WAIT, orx).await.map_err(|_| anyhow!("配对超时"))?.unwrap_or(false);
                    writer.send(&Msg::PairConfirm(local)).await?;
                    if !local {
                        bail!("已拒绝配对");
                    }
                    Ok(())
                }
            }
        }
        .await;

        self.pair_waiters.lock().unwrap().remove(&conn_id);
        self.ui(|s| s.prompts.retain(|p| p.conn_id != conn_id));
        result?;

        {
            let mut cfg = self.cfg.lock().unwrap();
            cfg.trusted.retain(|t| t.id != peer_id);
            cfg.trusted.push(TrustedPeer { id: peer_id.to_string(), name: name.to_string(), last_addr: None });
            if let Err(e) = cfg.save() {
                log::warn!("保存配置失败: {e:#}");
            }
        }
        self.sync_trusted_to_ui();
        self.log(format!("已与 {name} 配对"));
        Ok(())
    }

    // ---------- 消息分发 ----------

    async fn reader_loop(
        self: &Arc<Self>,
        reader: &mut SecureReader,
        peer: &str,
        name: &str,
        conn_id: u64,
        tx: &mpsc::Sender<Msg>,
        cancel: &CancellationToken,
    ) -> Result<()> {
        loop {
            let msg = tokio::select! {
                _ = cancel.cancelled() => bail!("连接被替换或关闭"),
                m = timeout(DEAD_AFTER, reader.recv()) => m.map_err(|_| anyhow!("{} 秒没有收到对方的心跳，连接超时", DEAD_AFTER.as_secs()))??,
            };
            self.ui(|s| {
                if let Some(c) = s.connected.get_mut(peer) {
                    c.last_seen = Instant::now();
                }
            });
            match msg {
                Msg::Ping { t } => {
                    let tx = tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(Msg::Pong { t }).await;
                    });
                }
                Msg::Pong { t } => {
                    let rtt = now_us().saturating_sub(t) as f64 / 1000.0;
                    self.ui(|s| {
                        if let Some(c) = s.connected.get_mut(peer) {
                            // 平滑一下，避免数字跳动。
                            c.rtt_ms = Some(c.rtt_ms.map_or(rtt, |old| old * 0.7 + rtt * 0.3));
                        }
                    });
                }
                Msg::ClipText { text } => {
                    log::debug!("收到 {name} 的文本（{} 字）", text.chars().count());
                    self.ui(|s| s.remote = None);
                    let _ = self.clip.send(ClipCmd::SetText(text));
                }
                Msg::ClipOffer { id, offer } => self.on_remote_offer(peer, name, id, offer),
                m @ (Msg::GetImage { .. } | Msg::GetManifest { .. } | Msg::ReadFile { .. }) => {
                    let core = self.clone();
                    let (peer, name, tx) = (peer.to_string(), name.to_string(), tx.clone());
                    tokio::spawn(async move { core.serve(peer, name, conn_id, tx, m).await });
                }
                Msg::CancelReq { req } => {
                    if let Some(t) = self.serving.lock().unwrap().remove(&(peer.to_string(), req)) {
                        t.cancel();
                    }
                }
                Msg::DataStart { req, size } => self.resolve(tx, req, Resp::Start(size), false),
                Msg::Data { req, bytes } => self.resolve(tx, req, Resp::Data(bytes), false),
                Msg::DataEnd { req } => self.resolve(tx, req, Resp::End, true),
                Msg::Manifest { req, entries, total } => self.resolve(tx, req, Resp::Manifest(entries, total), true),
                Msg::ReqError { req, reason } => self.resolve(tx, req, Resp::Err(reason), true),
                Msg::Hello { .. } | Msg::PairConfirm(_) => {}
            }
        }
    }

    /// 把响应交给等待中的请求。请求方已放弃时通知源端停止。
    fn resolve(&self, tx: &mpsc::Sender<Msg>, req: u64, resp: Resp, last: bool) {
        let mut pending = self.pending.lock().unwrap();
        let Some((_, rtx)) = pending.get(&req) else { return };
        if rtx.send(resp).is_err() {
            pending.remove(&req);
            if !last {
                let _ = tx.try_send(Msg::CancelReq { req });
            }
        } else if last {
            pending.remove(&req);
        }
    }

    fn cleanup_conn(&self, conn_id: u64, peer: &str) {
        let keys: Vec<TKey> = {
            let mut active = self.active.lock().unwrap();
            let keys: Vec<TKey> = active.iter().filter(|(_, (c, _))| *c == conn_id).map(|(k, _)| k.clone()).collect();
            for k in &keys {
                if let Some((_, t)) = active.remove(k) {
                    t.cancel();
                }
            }
            keys
        };
        for (p, id, dir) in keys {
            self.mark(&p, id, dir, Status::Failed("连接断开".into()));
        }
        // 丢弃通道后，等待中的请求会立即收到“连接断开”。
        self.pending.lock().unwrap().retain(|_, (c, _)| *c != conn_id);
        let mut serving = self.serving.lock().unwrap();
        serving.retain(|(p, _), t| {
            if p == peer {
                t.cancel();
                false
            } else {
                true
            }
        });
    }

    // ---------- 收到对方的通告 ----------

    fn on_remote_offer(self: &Arc<Self>, peer: &str, name: &str, id: u64, offer: Offer) {
        let offer = match offer {
            Offer::Files { items, image } => {
                if items.is_empty() || items.len() > MAX_TOP_ITEMS {
                    return;
                }
                let image = image && items.len() == 1;
                let items = items
                    .into_iter()
                    .map(|e| FileEntry { path: sanitize_component(&e.path), ..e })
                    .collect();
                Offer::Files { items, image }
            }
            o @ Offer::Image { .. } => o,
        };
        let key = (peer.to_string(), id);
        {
            let mut offers = self.remote_offers.lock().unwrap();
            offers.push_back((key.clone(), name.to_string(), offer.clone()));
            while offers.len() > 8 {
                offers.pop_front();
            }
            let live: HashSet<Key> = offers.iter().map(|(k, _, _)| k.clone()).collect();
            self.manifests.lock().unwrap().retain(|k, _| live.contains(k));
            self.images.lock().unwrap().retain(|k, _| live.contains(k));
        }
        let desc = describe_offer(&offer);
        self.ui(|s| {
            s.remote = Some(RemoteInfo {
                peer_id: peer.to_string(),
                peer_name: name.to_string(),
                id,
                is_image: matches!(offer, Offer::Image { .. }),
                desc: desc.clone(),
            });
            s.log(format!("{name} 复制了 {desc}，在本机粘贴时才会传输"));
        });
        let _ = self.clip.send(ClipCmd::SetRemote(RemoteClip {
            core: self.clone(),
            peer: peer.to_string(),
            id,
            offer,
        }));
    }

    // ---------- 本机复制：只登记并通告 ----------

    pub(crate) async fn on_local_clip(self: &Arc<Self>, ev: ClipEvent) {
        let auto = self.ui(|s| s.auto_sync);
        if !auto && !ev.forced {
            return;
        }
        let peers: Vec<mpsc::Sender<Msg>> = self.conns.lock().unwrap().values().map(|c| c.tx.clone()).collect();
        if peers.is_empty() {
            if ev.forced {
                self.log("没有已连接的设备");
            }
            return;
        }
        let (msg_for, desc): (Box<dyn Fn() -> Msg + Send>, Option<String>) = match ev.content {
            ClipContent::Text(text) => {
                if text.len() > MAX_TEXT {
                    self.log("文本过大，未同步");
                    return;
                }
                (Box::new(move || Msg::ClipText { text: text.clone() }), None)
            }
            ClipContent::Image { width, height, rgba } => {
                let id = self.new_id();
                self.publish(id, Published::Image { width, height, rgba, png: OnceCell::new() });
                let offer = Offer::Image { width: width as u32, height: height as u32 };
                let desc = describe_offer(&offer);
                (Box::new(move || Msg::ClipOffer { id, offer: offer.clone() }), Some(desc))
            }
            ClipContent::Files(roots) => {
                // 只读顶层条目的元数据，不遍历目录，复制时几乎没有开销。
                let mut items = Vec::new();
                for r in &roots {
                    let Ok(meta) = std::fs::metadata(r) else { continue };
                    let name = r.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| "磁盘".into());
                    let size = if meta.is_file() { meta.len() } else { 0 };
                    items.push(FileEntry { path: name, is_dir: meta.is_dir(), size });
                }
                if items.is_empty() {
                    return;
                }
                // 单个图片文件（例如截图）：对方也能把它当图片粘贴到聊天窗口。
                let image = roots.len() == 1
                    && items.len() == 1
                    && !items[0].is_dir
                    && items[0].size <= MAX_IMAGE_FILE
                    && is_image_file(&roots[0]);
                let id = self.new_id();
                self.publish(id, Published::Files { roots, manifest: OnceCell::new(), png: OnceCell::new() });
                let offer = Offer::Files { items, image };
                let desc = describe_offer(&offer);
                (Box::new(move || Msg::ClipOffer { id, offer: offer.clone() }), Some(desc))
            }
        };
        if let Some(d) = desc {
            log::info!("已通告对方：{d}");
        }
        for tx in peers {
            let msg = msg_for();
            tokio::spawn(async move {
                let _ = tx.send(msg).await;
            });
        }
    }

    fn publish(&self, id: u64, p: Published) {
        let mut list = self.published.lock().unwrap();
        list.push_back((id, Arc::new(p)));
        while list.len() > KEEP_PUBLISHED {
            list.pop_front();
        }
    }

    fn published(&self, id: u64) -> Option<Arc<Published>> {
        self.published.lock().unwrap().iter().find(|(i, _)| *i == id).map(|(_, p)| p.clone())
    }

    // ---------- 源端：响应对方的请求 ----------

    async fn serve(self: Arc<Self>, peer: String, name: String, conn_id: u64, tx: mpsc::Sender<Msg>, msg: Msg) {
        let req = match &msg {
            Msg::GetImage { req, .. } | Msg::GetManifest { req, .. } | Msg::ReadFile { req, .. } => *req,
            _ => return,
        };
        let skey = (peer.clone(), req);
        log::debug!("收到 {name} 的请求: {msg:?}");
        let r: Result<()> = async {
            match msg {
                Msg::GetManifest { id, .. } => {
                    let m = self.local_manifest(id).await?;
                    self.ensure_transfer(&peer, &name, id, Direction::Send, &m.title, m.total, conn_id);
                    if m.total == 0 {
                        self.mark(&peer, id, Direction::Send, Status::Done);
                    }
                    tx.send(Msg::Manifest { req, entries: m.entries.clone(), total: m.total }).await?;
                }
                Msg::ReadFile { id, index, offset, len, .. } => {
                    let m = self.local_manifest(id).await?;
                    let idx = index as usize;
                    let (Some(e), Some(Some(src))) = (m.entries.get(idx), m.sources.get(idx)) else {
                        bail!("文件编号无效");
                    };
                    if offset > e.size {
                        bail!("读取位置超出文件大小");
                    }
                    let token = self.ensure_transfer(&peer, &name, id, Direction::Send, &m.title, m.total, conn_id);
                    let token = token.child_token();
                    self.serving.lock().unwrap().insert(skey.clone(), token.clone());
                    let end = (offset + len.min(MAX_READ) as u64).min(e.size);
                    let mut f = tokio::fs::File::open(src).await.with_context(|| format!("无法打开 {}", src.display()))?;
                    f.seek(SeekFrom::Start(offset)).await?;
                    let mut pos = offset;
                    let mut buf = vec![0u8; CHUNK];
                    while pos < end {
                        let want = ((end - pos) as usize).min(CHUNK);
                        let n = f.read(&mut buf[..want]).await?;
                        if n == 0 {
                            break; // 文件变短了，接收方会发现长度不符
                        }
                        pos += n as u64;
                        send_msg(&tx, &token, Msg::Data { req, bytes: buf[..n].to_vec() }).await?;
                        self.add_progress(&peer, id, Direction::Send, n as u64);
                    }
                    tx.send(Msg::DataEnd { req }).await?;
                }
                Msg::GetImage { id, .. } => {
                    let Some(p) = self.published(id) else { bail!("内容已过期（对方之后又复制了别的内容）") };
                    let (png_cell, title) = match &*p {
                        Published::Image { width, height, png, .. } => (png, format!("图片 {width}×{height}")),
                        Published::Files { roots, png, .. } if roots.len() == 1 && is_image_file(&roots[0]) => {
                            let name = roots[0].file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
                            (png, format!("图片 {name}"))
                        }
                        _ => bail!("内容类型不符"),
                    };
                    let png = png_cell
                        .get_or_try_init(|| {
                            let p = p.clone();
                            async move {
                                tokio::task::spawn_blocking(move || match &*p {
                                    Published::Image { width, height, rgba, .. } => encode_png(*width, *height, rgba).map(Arc::new),
                                    Published::Files { roots, .. } => image_file_to_png(&roots[0]).map(Arc::new),
                                })
                                .await?
                            }
                        })
                        .await?
                        .clone();
                    let token = self.begin_transfer(&peer, &name, id, Direction::Send, title, png.len() as u64, conn_id);
                    let token = token.child_token();
                    self.serving.lock().unwrap().insert(skey.clone(), token.clone());
                    tx.send(Msg::DataStart { req, size: png.len() as u64 }).await?;
                    for chunk in png.chunks(CHUNK) {
                        send_msg(&tx, &token, Msg::Data { req, bytes: chunk.to_vec() }).await?;
                        self.add_progress(&peer, id, Direction::Send, chunk.len() as u64);
                    }
                    tx.send(Msg::DataEnd { req }).await?;
                }
                _ => {}
            }
            Ok(())
        }
        .await;
        self.serving.lock().unwrap().remove(&skey);
        if let Err(e) = r {
            log::debug!("处理请求失败: {e:#}");
            let _ = tx.send(Msg::ReqError { req, reason: format!("{e:#}") }).await;
        }
    }

    async fn local_manifest(&self, id: u64) -> Result<Arc<LocalManifest>> {
        let Some(p) = self.published(id) else { bail!("内容已过期（对方之后又复制了别的内容）") };
        let Published::Files { manifest, .. } = &*p else { bail!("内容类型不符") };
        let m = manifest
            .get_or_try_init(|| {
                let p = p.clone();
                async move {
                    tokio::task::spawn_blocking(move || match &*p {
                        Published::Files { roots, .. } => build_manifest(roots).map(Arc::new),
                        _ => unreachable!(),
                    })
                    .await?
                }
            })
            .await?;
        Ok(m.clone())
    }

    // ---------- 接收端：粘贴时发请求 ----------

    async fn request(&self, peer: &str, make: impl FnOnce(u64) -> Msg) -> Result<(u64, mpsc::UnboundedReceiver<Resp>)> {
        let Some((conn_id, _, tx)) = self.conn_info(peer) else { bail!("对方未连接") };
        let req = self.new_id();
        let (rtx, rrx) = mpsc::unbounded_channel();
        self.pending.lock().unwrap().insert(req, (conn_id, rtx));
        if tx.send(make(req)).await.is_err() {
            self.pending.lock().unwrap().remove(&req);
            bail!("连接已断开");
        }
        Ok((req, rrx))
    }

    fn abandon(&self, peer: &str, req: u64) {
        if self.pending.lock().unwrap().remove(&req).is_some() {
            if let Some((_, _, tx)) = self.conn_info(peer) {
                let _ = tx.try_send(Msg::CancelReq { req });
            }
        }
    }

    pub async fn fetch_manifest(self: &Arc<Self>, peer: &str, id: u64) -> Result<Arc<RemoteManifest>> {
        let key = (peer.to_string(), id);
        if let Some(m) = self.manifests.lock().unwrap().get(&key) {
            return Ok(m.clone());
        }
        let (req, mut rx) = self.request(peer, |req| Msg::GetManifest { req, id }).await?;
        // 对方可能要遍历很大的目录，多给一点时间。
        let resp = timeout(Duration::from_secs(120), rx.recv()).await;
        let (entries, total) = match resp {
            Ok(Some(Resp::Manifest(e, t))) => (e, t),
            Ok(Some(Resp::Err(e))) => bail!("{e}"),
            Ok(Some(_)) => bail!("协议错误"),
            Ok(None) => bail!("连接已断开"),
            Err(_) => {
                self.abandon(peer, req);
                bail!("等待文件清单超时");
            }
        };
        let entries = sanitize_entries(entries, total)?;
        let title = summarize(&entries);
        let m = Arc::new(RemoteManifest { entries, total, title });
        self.manifests.lock().unwrap().insert(key, m.clone());
        Ok(m)
    }

    /// 返回 PNG 数据。
    pub async fn fetch_image(self: &Arc<Self>, peer: &str, id: u64) -> Result<Arc<Vec<u8>>> {
        let key = (peer.to_string(), id);
        if let Some(i) = self.images.lock().unwrap().get(&key) {
            return Ok(i.clone());
        }
        let (conn_id, name, _) = self.conn_info(peer).ok_or_else(|| anyhow!("对方未连接"))?;
        let (req, mut rx) = self.request(peer, |req| Msg::GetImage { req, id }).await?;
        let mut buf = Vec::new();
        let mut size = 0u64;
        let mut token: Option<CancellationToken> = None;
        let r: Result<()> = async {
            loop {
                let resp = match &token {
                    Some(t) => tokio::select! {
                        _ = t.cancelled() => bail!("已取消"),
                        r = timeout(RESP_TIMEOUT, rx.recv()) => r,
                    },
                    None => timeout(RESP_TIMEOUT, rx.recv()).await,
                };
                match resp.map_err(|_| anyhow!("等待数据超时"))? {
                    Some(Resp::Start(s)) => {
                        if s > MAX_IMAGE {
                            bail!("图片过大");
                        }
                        size = s;
                        buf.reserve(s as usize);
                        token = Some(self.begin_transfer(peer, &name, id, Direction::Recv, "图片".into(), s, conn_id));
                    }
                    Some(Resp::Data(b)) => {
                        if buf.len() as u64 + b.len() as u64 > size {
                            bail!("数据超出声明大小");
                        }
                        buf.extend_from_slice(&b);
                        self.add_progress(peer, id, Direction::Recv, b.len() as u64);
                    }
                    Some(Resp::End) => {
                        if buf.len() as u64 != size {
                            bail!("图片数据不完整");
                        }
                        return Ok(());
                    }
                    Some(Resp::Err(e)) => bail!("{e}"),
                    Some(Resp::Manifest(..)) => bail!("协议错误"),
                    None => bail!("连接已断开"),
                }
            }
        }
        .await;
        if let Err(e) = r {
            self.abandon(peer, req);
            self.mark(peer, id, Direction::Recv, Status::Failed(format!("{e:#}")));
            return Err(e);
        }
        let png = Arc::new(buf);
        self.images.lock().unwrap().insert(key, png.clone());
        Ok(png)
    }

    /// 读取对方文件的一段，进度计入 (peer, id, Recv)。
    async fn read_range(
        self: Arc<Self>,
        peer: String,
        id: u64,
        index: u32,
        offset: u64,
        len: u32,
        token: CancellationToken,
    ) -> Result<Vec<u8>> {
        let (req, mut rx) = self.request(&peer, |req| Msg::ReadFile { req, id, index, offset, len }).await?;
        let mut out = Vec::with_capacity(len as usize);
        let r: Result<()> = async {
            loop {
                let resp = tokio::select! {
                    _ = token.cancelled() => bail!("已取消"),
                    r = timeout(RESP_TIMEOUT, rx.recv()) => r.map_err(|_| anyhow!("等待数据超时"))?,
                };
                match resp {
                    Some(Resp::Data(b)) => {
                        if out.len() + b.len() > len as usize {
                            bail!("数据超出请求长度");
                        }
                        self.add_progress(&peer, id, Direction::Recv, b.len() as u64);
                        out.extend_from_slice(&b);
                    }
                    Some(Resp::End) => return Ok(()),
                    Some(Resp::Err(e)) => bail!("{e}"),
                    Some(_) => bail!("协议错误"),
                    None => bail!("连接已断开"),
                }
            }
        }
        .await;
        if let Err(e) = r {
            self.abandon(&peer, req);
            return Err(e);
        }
        Ok(out)
    }

    /// 粘贴（Windows 资源管理器读取虚拟文件）开始时调用，返回共享的取消令牌。
    #[cfg_attr(not(windows), allow(dead_code))]
    pub fn paste_token(&self, peer: &str, id: u64, m: &RemoteManifest) -> Result<CancellationToken> {
        let (conn_id, name, _) = self.conn_info(peer).ok_or_else(|| anyhow!("对方未连接"))?;
        Ok(self.ensure_transfer(peer, &name, id, Direction::Recv, &m.title, m.total, conn_id))
    }

    /// 把对方复制的文件拉到本地。返回顶层条目的本地路径。
    pub async fn pull_files(self: &Arc<Self>, peer: &str, id: u64, dest: PullDest) -> Result<Vec<PathBuf>> {
        let m = self.fetch_manifest(peer, id).await?;
        let (conn_id, name, _) = self.conn_info(peer).ok_or_else(|| anyhow!("对方未连接"))?;

        let mut tops: Vec<String> = Vec::new();
        for e in &m.entries {
            let t = top_of(&e.path);
            if !tops.iter().any(|x| x == t) {
                tops.push(t.to_string());
            }
        }
        let mapping: HashMap<String, PathBuf> = match &dest {
            PullDest::IntoDir(dir) => {
                tokio::fs::create_dir_all(dir).await.with_context(|| format!("无法创建 {}", dir.display()))?;
                tops.iter().map(|t| (t.clone(), unique_path(&dir.join(t)))).collect()
            }
            PullDest::Item { top, path } => {
                if !tops.contains(top) {
                    bail!("没有找到 {top}");
                }
                HashMap::from([(top.clone(), path.clone())])
            }
        };
        let selected: Vec<(u32, &FileEntry, PathBuf)> = m
            .entries
            .iter()
            .enumerate()
            .filter_map(|(i, e)| {
                let base = mapping.get(top_of(&e.path))?;
                let mut target = base.clone();
                for c in e.path.split('/').skip(1) {
                    target.push(c);
                }
                Some((i as u32, e, target))
            })
            .collect();
        let total: u64 = selected.iter().filter(|(_, e, _)| !e.is_dir).map(|(_, e, _)| e.size).sum();
        let title = match &dest {
            PullDest::Item { top, .. } => top.clone(),
            PullDest::IntoDir(_) => m.title.clone(),
        };
        let token = self.begin_transfer(peer, &name, id, Direction::Recv, title, total, conn_id);
        if total == 0 {
            self.mark(peer, id, Direction::Recv, Status::Done);
        }

        let r: Result<()> = async {
            let mut buf = vec![0u8; 1024 * 1024];
            for (index, e, target) in &selected {
                if e.is_dir {
                    tokio::fs::create_dir_all(target).await?;
                    continue;
                }
                if let Some(parent) = target.parent() {
                    tokio::fs::create_dir_all(parent).await?;
                }
                let mut f = tokio::fs::File::create(target).await.with_context(|| format!("无法创建 {}", target.display()))?;
                let mut reader = RemoteFileReader::new(self.clone(), peer, id, *index, e.size, token.clone());
                loop {
                    let n = reader.read(&mut buf).await?;
                    if n == 0 {
                        break;
                    }
                    f.write_all(&buf[..n]).await?;
                }
                f.flush().await?;
            }
            Ok(())
        }
        .await;
        let mut paths: Vec<PathBuf> = tops.iter().filter_map(|t| mapping.get(t).cloned()).collect();
        paths.dedup();
        match r {
            Ok(()) => {
                let loc = match &dest {
                    PullDest::IntoDir(d) => d.clone(),
                    PullDest::Item { path, .. } => path.parent().map(Path::to_path_buf).unwrap_or_default(),
                };
                self.mark(peer, id, Direction::Recv, Status::Done);
                self.set_location(peer, id, Direction::Recv, loc);
                Ok(paths)
            }
            Err(e) => {
                for p in &paths {
                    let _ = tokio::fs::remove_dir_all(p).await;
                    let _ = tokio::fs::remove_file(p).await;
                }
                let status = if token.is_cancelled() { Status::Cancelled("已取消".into()) } else { Status::Failed(format!("{e:#}")) };
                self.mark(peer, id, Direction::Recv, status);
                Err(e)
            }
        }
    }

    /// macOS“先下载再粘贴”：下载到临时目录。多次调用共享同一次下载。
    pub fn stage(self: &Arc<Self>, peer: &str, id: u64) -> watch::Receiver<StageResult> {
        let key = (peer.to_string(), id);
        let mut map = self.staging.lock().unwrap();
        if let Some(rx) = map.get(&key) {
            if !matches!(&*rx.borrow(), Some(Err(_))) {
                return rx.clone();
            }
        }
        let (tx, rx) = watch::channel(None);
        map.insert(key, rx.clone());
        let core = self.clone();
        let peer = peer.to_string();
        self.rt.spawn(async move {
            let dir = unique_dir(&crate::config::staging_dir());
            let r = core.pull_files(&peer, id, PullDest::IntoDir(dir)).await.map_err(|e| format!("{e:#}"));
            let _ = tx.send(Some(r));
        });
        rx
    }

    /// 在非 tokio 线程上等待暂存完成，最多等 `wait`。
    pub fn stage_blocking(self: &Arc<Self>, peer: &str, id: u64, wait: Duration) -> Result<Vec<PathBuf>> {
        let rx = self.stage(peer, id);
        let mut waiter = rx.clone();
        let outcome: Option<Option<Result<Vec<PathBuf>, String>>> = self.rt.block_on(async {
            match timeout(wait, waiter.wait_for(|v| v.is_some())).await {
                Ok(Ok(v)) => Some(v.clone()),
                Ok(Err(_)) => Some(None),
                Err(_) => None,
            }
        });
        match outcome {
            Some(Some(Ok(p))) => Ok(p),
            Some(Some(Err(e))) => Err(anyhow!("{e}")),
            Some(None) => bail!("下载任务已结束"),
            None => {
                self.log("文件较大，正在后台下载，完成后请再粘贴一次");
                let core = self.clone();
                let mut rx = rx;
                self.rt.spawn(async move {
                    if rx.wait_for(|v| v.is_some()).await.is_ok() {
                        core.log("文件已下载完成，现在可以粘贴了");
                    }
                });
                bail!("下载尚未完成")
            }
        }
    }

    // ---------- 进度 ----------

    #[allow(clippy::too_many_arguments)]
    fn begin_transfer(
        &self,
        peer: &str,
        name: &str,
        id: u64,
        dir: Direction,
        title: String,
        total: u64,
        conn_id: u64,
    ) -> CancellationToken {
        let token = CancellationToken::new();
        if let Some((_, old)) = self.active.lock().unwrap().insert((peer.to_string(), id, dir), (conn_id, token.clone())) {
            // 同一内容的旧传输（例如上一次粘贴）不取消，只是不再显示进度。
            drop(old);
        }
        let now = Instant::now();
        self.ui(|s| {
            s.transfers.push(Transfer {
                peer_id: peer.to_string(),
                id,
                dir,
                peer_name: name.to_string(),
                title,
                total,
                done: 0,
                status: Status::Running,
                started: now,
                last_activity: now,
                finished: None,
                location: None,
            });
            let excess = s.transfers.len().saturating_sub(100);
            if excess > 0 {
                let mut removed = 0;
                s.transfers.retain(|t| {
                    if removed < excess && t.status != Status::Running {
                        removed += 1;
                        false
                    } else {
                        true
                    }
                });
            }
        });
        token
    }

    /// 已有进行中的同一传输就复用，否则新建（例如对方再次粘贴）。
    #[allow(clippy::too_many_arguments)]
    fn ensure_transfer(
        &self,
        peer: &str,
        name: &str,
        id: u64,
        dir: Direction,
        title: &str,
        total: u64,
        conn_id: u64,
    ) -> CancellationToken {
        let key = (peer.to_string(), id, dir);
        let running = self.ui(|s| s.transfer_mut(peer, id, dir).is_some_and(|t| t.status == Status::Running));
        if running {
            if let Some((_, t)) = self.active.lock().unwrap().get(&key) {
                return t.clone();
            }
        }
        self.begin_transfer(peer, name, id, dir, title.to_string(), total, conn_id)
    }

    fn add_progress(&self, peer: &str, id: u64, dir: Direction, n: u64) {
        let complete = self.ui(|s| {
            let Some(t) = s.transfer_mut(peer, id, dir) else { return false };
            if t.status != Status::Running {
                return false;
            }
            t.done += n;
            t.last_activity = Instant::now();
            if t.done >= t.total {
                t.status = Status::Done;
                t.finished = Some(t.last_activity);
                true
            } else {
                false
            }
        });
        if complete {
            self.active.lock().unwrap().remove(&(peer.to_string(), id, dir));
        }
    }

    fn mark(&self, peer: &str, id: u64, dir: Direction, status: Status) {
        self.active.lock().unwrap().remove(&(peer.to_string(), id, dir));
        self.ui(|s| {
            if let Some(t) = s.transfer_mut(peer, id, dir) {
                if t.status == Status::Running {
                    t.status = status;
                    t.finished = Some(Instant::now());
                }
            }
        });
    }

    fn set_location(&self, peer: &str, id: u64, dir: Direction, loc: PathBuf) {
        self.ui(|s| {
            if let Some(t) = s.transfer_mut(peer, id, dir) {
                t.location = Some(loc);
            }
        });
    }

    /// 粘贴被目标程序中途放弃时不会有通知，长时间没有进展就标记为中止。
    fn sweep_stale(&self) {
        let stale: Vec<TKey> = self.ui(|s| {
            let now = Instant::now();
            s.transfers
                .iter()
                .filter(|t| t.status == Status::Running && now.duration_since(t.last_activity) > Duration::from_secs(120))
                .map(|t| (t.peer_id.clone(), t.id, t.dir))
                .collect()
        });
        for (p, id, dir) in stale {
            self.mark(&p, id, dir, Status::Cancelled("长时间没有进展，可能粘贴已中止".into()));
        }
    }

    // ---------- 界面命令 ----------

    async fn on_command(self: &Arc<Self>, cmd: Command) {
        match cmd {
            Command::Connect { peer_id } => {
                if self.conns.lock().unwrap().contains_key(&peer_id) {
                    return;
                }
                let addrs = self.ui(|s| s.peers.get(&peer_id).map(|p| p.addrs.clone()));
                if let Some(addrs) = addrs {
                    self.spawn_connect(addrs, Some(peer_id), false);
                }
            }
            Command::ConnectAddr { addr } => {
                let addr = addr.trim();
                let parsed: Option<SocketAddr> = addr
                    .parse()
                    .ok()
                    .or_else(|| addr.parse::<std::net::IpAddr>().ok().map(|ip| SocketAddr::new(ip, PORT)));
                match parsed {
                    Some(a) => self.spawn_connect(vec![a], None, false),
                    None => self.log(format!("地址格式不正确: {addr}（例如 192.168.1.20 或 192.168.1.20:{PORT}）")),
                }
            }
            Command::PairReply { conn_id, accept } => {
                if let Some(tx) = self.pair_waiters.lock().unwrap().remove(&conn_id) {
                    let _ = tx.send(accept);
                }
            }
            Command::Unpair { peer_id } => {
                {
                    let mut cfg = self.cfg.lock().unwrap();
                    cfg.trusted.retain(|t| t.id != peer_id);
                    if let Err(e) = cfg.save() {
                        log::warn!("保存配置失败: {e:#}");
                    }
                }
                self.sync_trusted_to_ui();
                if let Some(c) = self.conns.lock().unwrap().get(&peer_id) {
                    c.cancel.cancel();
                }
                self.log("已取消配对");
            }
            Command::PullToFolder { peer_id, id, dest } => {
                let core = self.clone();
                tokio::spawn(async move { core.pull_to_folder(&peer_id, id, dest).await });
            }
            Command::Cancel { peer_id, id, dir } => {
                if let Some((_, t)) = self.active.lock().unwrap().get(&(peer_id.clone(), id, dir)) {
                    t.cancel();
                }
                self.mark(&peer_id, id, dir, Status::Cancelled("已取消".into()));
            }
            Command::SendClipboardNow => {
                let _ = self.clip.send(ClipCmd::ReadNow);
            }
            Command::SetAutoSync(v) => {
                self.ui(|s| s.auto_sync = v);
                self.update_settings(|st| st.auto_sync = v);
            }
            Command::ReconnectNow => {
                self.backoff.lock().unwrap().clear();
                self.auto_connect();
            }
            Command::SetMacFilePromise(v) => {
                self.ui(|s| s.mac_file_promise = v);
                self.update_settings(|st| st.mac_file_promise = v);
            }
        }
    }

    async fn pull_to_folder(self: &Arc<Self>, peer: &str, id: u64, dest: PathBuf) {
        let is_image = self
            .remote_offers
            .lock()
            .unwrap()
            .iter()
            .find(|(k, _, _)| k.0 == peer && k.1 == id)
            .map(|(_, _, o)| matches!(o, Offer::Image { .. }));
        let r: Result<String> = match is_image {
            None => Err(anyhow!("内容已过期")),
            Some(true) => async {
                let png = self.fetch_image(peer, id).await?;
                let name = format!("图片-{}.png", chrono::Local::now().format("%Y%m%d-%H%M%S"));
                let path = unique_path(&dest.join(name));
                tokio::fs::write(&path, &*png).await.with_context(|| format!("无法写入 {}", path.display()))?;
                self.set_location(peer, id, Direction::Recv, dest.clone());
                Ok(path.display().to_string())
            }
            .await,
            Some(false) => self
                .pull_files(peer, id, PullDest::IntoDir(dest.clone()))
                .await
                .map(|_| dest.display().to_string()),
        };
        match r {
            Ok(p) => self.log(format!("已粘贴到 {p}")),
            Err(e) => self.log(format!("粘贴到文件夹失败: {e:#}")),
        }
    }

    fn update_settings(&self, f: impl FnOnce(&mut crate::config::Settings)) {
        let mut cfg = self.cfg.lock().unwrap();
        f(&mut cfg.settings);
        if let Err(e) = cfg.save() {
            log::warn!("保存配置失败: {e:#}");
        }
    }
}

/// 顺序读取对方的一个文件；同时保持两个 4 MB 请求在途。
pub struct RemoteFileReader {
    core: Arc<Core>,
    peer: String,
    id: u64,
    index: u32,
    size: u64,
    pos: u64,
    next_off: u64,
    buf: Vec<u8>,
    buf_pos: usize,
    inflight: VecDeque<(u64, JoinHandle<Result<Vec<u8>>>)>,
    token: CancellationToken,
}

impl RemoteFileReader {
    pub fn new(core: Arc<Core>, peer: &str, id: u64, index: u32, size: u64, token: CancellationToken) -> Self {
        RemoteFileReader {
            core,
            peer: peer.to_string(),
            id,
            index,
            size,
            pos: 0,
            next_off: 0,
            buf: Vec::new(),
            buf_pos: 0,
            inflight: VecDeque::new(),
            token,
        }
    }

    #[cfg_attr(not(windows), allow(dead_code))]
    pub fn size(&self) -> u64 {
        self.size
    }

    #[cfg_attr(not(windows), allow(dead_code))]
    pub fn position(&self) -> u64 {
        self.pos
    }

    fn fill_pipeline(&mut self) {
        while self.inflight.len() < PIPELINE && self.next_off < self.size {
            let len = WINDOW.min(self.size - self.next_off);
            let h = self.core.rt.spawn(self.core.clone().read_range(
                self.peer.clone(),
                self.id,
                self.index,
                self.next_off,
                len as u32,
                self.token.clone(),
            ));
            self.inflight.push_back((len, h));
            self.next_off += len;
        }
    }

    pub async fn read(&mut self, out: &mut [u8]) -> Result<usize> {
        if self.buf_pos >= self.buf.len() {
            if self.pos >= self.size {
                return Ok(0);
            }
            self.fill_pipeline();
            let (len, h) = self.inflight.pop_front().expect("pipeline");
            let data = h.await.map_err(|e| anyhow!("{e}"))??;
            if data.len() as u64 != len {
                bail!("文件在对方电脑上被修改了（长度不符）");
            }
            self.buf = data;
            self.buf_pos = 0;
            self.fill_pipeline();
        }
        let n = out.len().min(self.buf.len() - self.buf_pos);
        out[..n].copy_from_slice(&self.buf[self.buf_pos..self.buf_pos + n]);
        self.buf_pos += n;
        self.pos += n as u64;
        Ok(n)
    }

    #[cfg_attr(not(windows), allow(dead_code))]
    pub fn seek(&mut self, pos: u64) {
        let pos = pos.min(self.size);
        if pos == self.pos {
            return;
        }
        for (_, h) in self.inflight.drain(..) {
            h.abort();
        }
        self.buf.clear();
        self.buf_pos = 0;
        self.pos = pos;
        self.next_off = pos;
    }
}

impl Drop for RemoteFileReader {
    fn drop(&mut self) {
        for (_, h) in self.inflight.drain(..) {
            h.abort();
        }
    }
}

async fn send_msg(tx: &mpsc::Sender<Msg>, token: &CancellationToken, msg: Msg) -> Result<()> {
    tokio::select! {
        _ = token.cancelled() => bail!("已取消"),
        r = tx.send(msg) => r.map_err(|_| anyhow!("连接已断开")),
    }
}

async fn writer_loop(mut w: SecureWriter, mut rx: mpsc::Receiver<Msg>, cancel: CancellationToken) {
    let mut tick = tokio::time::interval(HEARTBEAT);
    loop {
        let msg = tokio::select! {
            _ = cancel.cancelled() => break,
            m = rx.recv() => match m { Some(m) => m, None => break },
            _ = tick.tick() => Msg::Ping { t: now_us() },
        };
        if let Err(e) = w.send(&msg).await {
            log::debug!("发送失败: {e:#}");
            cancel.cancel();
            break;
        }
    }
}

pub async fn run(
    core: Arc<Core>,
    mut cmds: mpsc::UnboundedReceiver<Command>,
    mut clip_events: mpsc::UnboundedReceiver<ClipEvent>,
) -> Result<()> {
    let staging = crate::config::staging_dir();
    let _ = tokio::fs::remove_dir_all(&staging).await;

    let listener = match TcpListener::bind(("0.0.0.0", PORT)).await {
        Ok(l) => l,
        Err(e) => {
            core.log(format!("端口 {PORT} 被占用（{e}），改用随机端口"));
            TcpListener::bind(("0.0.0.0", 0)).await?
        }
    };
    let port = listener.local_addr()?.port();
    core.ui(|s| {
        s.port = port;
        s.my_ips = local_ipv4s();
    });
    // 网卡和 IP 可能变化（换 Wi-Fi、接网线），定期刷新界面上显示的本机地址。
    {
        let core = core.clone();
        tokio::spawn(async move {
            let mut t = tokio::time::interval(Duration::from_secs(10));
            loop {
                t.tick().await;
                let ips = tokio::task::spawn_blocking(local_ipv4s).await.unwrap_or_default();
                core.ui(|s| s.my_ips = ips);
            }
        });
    }
    core.log(format!("正在监听端口 {port}"));

    let _mdns = match crate::discovery::start(core.clone(), port) {
        Ok(d) => Some(d),
        Err(e) => {
            core.log(format!("局域网自动发现启动失败，可手动输入对方 IP 连接: {e:#}"));
            None
        }
    };

    {
        let core = core.clone();
        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, addr)) => {
                        let core2 = core.clone();
                        tokio::spawn(async move {
                            if let Err(e) = core2.clone().handle_conn(stream, addr, false, None, false).await {
                                let msg = format!("{e:#}");
                                if msg.contains("需要重新配对") || msg.contains("已存在") {
                                    log::debug!("来自 {addr} 的连接结束: {msg}");
                                } else {
                                    core2.log(format!("来自 {addr} 的连接结束: {msg}"));
                                }
                            }
                        });
                    }
                    Err(e) => {
                        log::warn!("accept 失败: {e}");
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                }
            }
        });
    }

    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            c = cmds.recv() => match c {
                Some(c) => core.on_command(c).await,
                None => break,
            },
            e = clip_events.recv() => match e {
                Some(e) => {
                    let core = core.clone();
                    tokio::spawn(async move { core.on_local_clip(e).await });
                }
                None => break,
            },
            _ = tick.tick() => {
                core.auto_connect();
                core.sweep_stale();
            }
        }
    }
    Ok(())
}

// ---------- 工具函数 ----------

fn top_of(path: &str) -> &str {
    path.split('/').next().unwrap_or("")
}

pub fn describe_offer(o: &Offer) -> String {
    match o {
        Offer::Image { width, height } => format!("图片 {width}×{height}"),
        Offer::Files { items, image } => {
            let head = &items[0].path;
            let kind = if items[0].is_dir {
                "文件夹"
            } else if *image {
                "图片文件"
            } else {
                "文件"
            };
            if items.len() == 1 {
                if items[0].is_dir { format!("{kind} {head}") } else { format!("{kind} {head}（{}）", human_bytes(items[0].size)) }
            } else {
                format!("{head} 等 {} 项", items.len())
            }
        }
    }
}

fn is_image_file(p: &Path) -> bool {
    p.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| IMAGE_EXTS.iter().any(|x| x.eq_ignore_ascii_case(e)))
}

/// 读取图片文件并转成 PNG。本身就是 PNG 的原样返回。
fn image_file_to_png(p: &Path) -> Result<Vec<u8>> {
    let meta = std::fs::metadata(p).with_context(|| format!("无法访问 {}", p.display()))?;
    if meta.len() > MAX_IMAGE_FILE {
        bail!("图片文件过大");
    }
    let bytes = std::fs::read(p).with_context(|| format!("无法读取 {}", p.display()))?;
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Ok(bytes);
    }
    let img = image::load_from_memory(&bytes).with_context(|| format!("无法解码图片 {}", p.display()))?.to_rgba8();
    encode_png(img.width() as usize, img.height() as usize, img.as_raw())
}

fn encode_png(width: usize, height: usize, rgba: &[u8]) -> Result<Vec<u8>> {
    use image::ImageEncoder;
    use image::codecs::png::{CompressionType, FilterType, PngEncoder};
    if rgba.len() != width * height * 4 {
        bail!("图片数据长度不匹配");
    }
    let mut out = Vec::new();
    PngEncoder::new_with_quality(&mut out, CompressionType::Fast, FilterType::Adaptive).write_image(
        rgba,
        width as u32,
        height as u32,
        image::ExtendedColorType::Rgba8,
    )?;
    Ok(out)
}

fn is_junk(name: &str) -> bool {
    matches!(name, ".DS_Store" | "Thumbs.db" | "desktop.ini")
}

fn build_manifest(paths: &[PathBuf]) -> Result<LocalManifest> {
    let mut entries = Vec::new();
    let mut sources = Vec::new();
    let mut total = 0u64;
    let mut skipped = 0usize;
    for root in paths {
        let top = root
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "磁盘".to_string());
        let meta = std::fs::metadata(root).with_context(|| format!("无法访问 {}", root.display()))?;
        if meta.is_file() {
            entries.push(FileEntry { path: top, is_dir: false, size: meta.len() });
            sources.push(Some(root.clone()));
            total += meta.len();
            continue;
        }
        for item in walkdir::WalkDir::new(root).follow_links(false).sort_by_file_name() {
            let item = match item {
                Ok(i) => i,
                Err(_) => {
                    skipped += 1;
                    continue;
                }
            };
            let rel = item.path().strip_prefix(root).unwrap_or(Path::new(""));
            let mut parts = vec![top.clone()];
            parts.extend(rel.components().map(|c| c.as_os_str().to_string_lossy().into_owned()));
            if parts.last().is_some_and(|n| is_junk(n)) {
                continue;
            }
            let path = parts.join("/");
            let ft = item.file_type();
            if ft.is_dir() {
                entries.push(FileEntry { path, is_dir: true, size: 0 });
                sources.push(None);
            } else if ft.is_file() {
                let size = match item.metadata() {
                    Ok(m) => m.len(),
                    Err(_) => {
                        skipped += 1;
                        continue;
                    }
                };
                entries.push(FileEntry { path, is_dir: false, size });
                sources.push(Some(item.path().to_path_buf()));
                total += size;
            } else {
                skipped += 1; // 符号链接等
            }
            if entries.len() > MAX_ENTRIES {
                bail!("文件数量超过 {MAX_ENTRIES}，请压缩后再复制");
            }
        }
    }
    if skipped > 0 {
        log::warn!("有 {skipped} 项无法读取或为符号链接，已跳过");
    }
    let title = summarize(&entries);
    Ok(LocalManifest { entries, sources, total, title })
}

fn summarize(entries: &[FileEntry]) -> String {
    let mut tops: Vec<&str> = Vec::new();
    for e in entries {
        let t = top_of(&e.path);
        if !tops.contains(&t) {
            tops.push(t);
        }
    }
    let files = entries.iter().filter(|e| !e.is_dir).count();
    let head = match tops.len() {
        0 => "空内容".to_string(),
        1 => tops[0].to_string(),
        n => format!("{} 等 {n} 项", tops[0]),
    };
    format!("{head}（{files} 个文件）")
}

/// 校验对方发来的清单，并把文件名转换成本机合法的名字。不允许绝对路径和 `..`。
fn sanitize_entries(entries: Vec<FileEntry>, total: u64) -> Result<Vec<FileEntry>> {
    if entries.len() > MAX_ENTRIES {
        bail!("文件数量过多");
    }
    let sum: u64 = entries.iter().filter(|e| !e.is_dir).map(|e| e.size).sum();
    if sum != total {
        bail!("总大小与清单不符");
    }
    let mut out = Vec::with_capacity(entries.len());
    for e in entries {
        let mut parts = Vec::new();
        for c in e.path.split('/') {
            if c.is_empty() || c == "." || c == ".." {
                bail!("非法路径: {}", e.path);
            }
            parts.push(sanitize_component(c));
        }
        out.push(FileEntry { path: parts.join("/"), ..e });
    }
    Ok(out)
}

fn sanitize_component(c: &str) -> String {
    let mut s: String =
        c.chars().map(|ch| if ch.is_control() || "\\/:*?\"<>|".contains(ch) { '_' } else { ch }).collect();
    if cfg!(windows) {
        while s.ends_with('.') || s.ends_with(' ') {
            s.pop();
        }
        let stem = s.split('.').next().unwrap_or("").to_ascii_uppercase();
        let reserved = matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
            || ((stem.starts_with("COM") || stem.starts_with("LPT"))
                && stem.len() == 4
                && stem.as_bytes()[3].is_ascii_digit());
        if reserved {
            s.insert(0, '_');
        }
    }
    if s.is_empty() || s == "." || s == ".." { "_".to_string() } else { s }
}

fn unique_dir(base: &Path) -> PathBuf {
    let stamp = chrono::Local::now().format("%Y%m%d-%H%M%S%.3f").to_string();
    unique_path(&base.join(stamp))
}

/// 目标已存在时改名为 `名字 (2).扩展名`。
fn unique_path(p: &Path) -> PathBuf {
    if !p.exists() {
        return p.to_path_buf();
    }
    let parent = p.parent().unwrap_or(Path::new(""));
    let stem = p.file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
    let ext = p.extension().map(|e| format!(".{}", e.to_string_lossy())).unwrap_or_default();
    (2..)
        .map(|i| parent.join(format!("{stem} ({i}){ext}")))
        .find(|c| !c.exists())
        .unwrap()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::state::Shared;

    #[test]
    fn rejects_traversal() {
        let bad = vec![FileEntry { path: "a/../../etc".into(), is_dir: false, size: 0 }];
        assert!(sanitize_entries(bad, 0).is_err());
        let abs = vec![FileEntry { path: "/etc/passwd".into(), is_dir: false, size: 0 }];
        assert!(sanitize_entries(abs, 0).is_err());
    }

    #[test]
    fn sanitizes_names() {
        let e = vec![FileEntry { path: "dir/a:b?.txt".into(), is_dir: false, size: 3 }];
        let out = sanitize_entries(e, 3).unwrap();
        assert_eq!(out[0].path, "dir/a_b_.txt");
    }

    fn make_cfg(name: &str, kp: &snow::Keypair, peer_pub: &[u8]) -> Config {
        Config {
            private_key: hex::encode(&kp.private),
            public_key: hex::encode(&kp.public),
            device_name: name.into(),
            trusted: vec![TrustedPeer { id: hex::encode(peer_pub), name: "peer".into(), last_addr: None }],
            settings: Default::default(),
        }
    }

    /// 两个已配对、已连接的 Core（A、B），以及 B 收到的剪贴板命令。
    pub(crate) async fn connected_pair() -> (Arc<Core>, Arc<Core>, std::sync::mpsc::Receiver<ClipCmd>) {
        let params: snow::params::NoiseParams = proto::NOISE_PARAMS.parse().unwrap();
        let ka = snow::Builder::new(params.clone()).generate_keypair().unwrap();
        let kb = snow::Builder::new(params).generate_keypair().unwrap();
        let rt = tokio::runtime::Handle::current();
        let mk = |name: &str, me: &snow::Keypair, other: &snow::Keypair| {
            let (ctx, crx) = std::sync::mpsc::channel();
            let shared = Arc::new(Mutex::new(Shared { auto_sync: true, ..Default::default() }));
            (Core::new(make_cfg(name, me, &other.public), shared, ctx, rt.clone()).unwrap(), crx)
        };
        let (a, _a_clip) = mk("A", &ka, &kb);
        let (b, b_clip) = mk("B", &kb, &ka);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let b2 = b.clone();
        tokio::spawn(async move {
            let (s, peer) = listener.accept().await.unwrap();
            let _ = b2.handle_conn(s, peer, false, None, false).await;
        });
        let a2 = a.clone();
        let b_id = b.my_id.clone();
        tokio::spawn(async move {
            let s = TcpStream::connect(addr).await.unwrap();
            let _ = a2.handle_conn(s, addr, true, Some(b_id), false).await;
        });
        for _ in 0..200 {
            if a.conn_info(&b.my_id).is_some() && b.conn_info(&a.my_id).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        (a, b, b_clip)
    }

    /// 两个已配对的 Core 通过本机 TCP 互连，验证“复制只通告、粘贴才传输”的完整流程。
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn copy_announces_and_paste_pulls() {
        let params: snow::params::NoiseParams = proto::NOISE_PARAMS.parse().unwrap();
        let ka = snow::Builder::new(params.clone()).generate_keypair().unwrap();
        let kb = snow::Builder::new(params).generate_keypair().unwrap();
        let rt = tokio::runtime::Handle::current();
        let mk = |name: &str, me: &snow::Keypair, other: &snow::Keypair| {
            let (ctx, crx) = std::sync::mpsc::channel();
            let shared = Arc::new(Mutex::new(Shared { auto_sync: true, ..Default::default() }));
            (Core::new(make_cfg(name, me, &other.public), shared, ctx, rt.clone()).unwrap(), crx)
        };
        let (a, _a_clip) = mk("A", &ka, &kb);
        let (b, b_clip) = mk("B", &kb, &ka);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let b2 = b.clone();
        tokio::spawn(async move {
            let (s, peer) = listener.accept().await.unwrap();
            let _ = b2.handle_conn(s, peer, false, None, false).await;
        });
        let a2 = a.clone();
        let b_id = b.my_id.clone();
        tokio::spawn(async move {
            let s = TcpStream::connect(addr).await.unwrap();
            let _ = a2.handle_conn(s, addr, true, Some(b_id), false).await;
        });
        for _ in 0..100 {
            if a.conn_info(&b.my_id).is_some() && b.conn_info(&a.my_id).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // A 上“复制”一个目录：B 只收到通告，A 不应该遍历目录。
        let root = std::env::temp_dir().join(format!("pcshare-it-{}", std::process::id()));
        let src = root.join("src").join("目录");
        std::fs::create_dir_all(src.join("sub/empty")).unwrap();
        let big: Vec<u8> = (0..(9 * 1024 * 1024 + 123)).map(|i| (i % 251) as u8).collect();
        std::fs::write(src.join("big.bin"), &big).unwrap();
        std::fs::write(src.join("sub/小.txt"), b"hello").unwrap();
        std::fs::write(src.join("sub/zero"), b"").unwrap();

        a.on_local_clip(ClipEvent { content: ClipContent::Files(vec![src.clone()]), forced: false }).await;
        let remote = loop {
            match b_clip.recv_timeout(Duration::from_secs(5)).unwrap() {
                ClipCmd::SetRemote(r) => break r,
                _ => continue,
            }
        };
        assert_eq!(describe_offer(&remote.offer), "文件夹 目录");
        let Some(p) = a.published(remote.id) else { panic!() };
        let Published::Files { manifest, .. } = &*p else { panic!() };
        assert!(manifest.get().is_none(), "复制时不应遍历目录");

        // B 上“粘贴”到文件夹。
        let dest = root.join("dest");
        let tops = b.pull_files(&a.my_id, remote.id, PullDest::IntoDir(dest.clone())).await.unwrap();
        assert_eq!(tops, vec![dest.join("目录")]);
        assert_eq!(std::fs::read(dest.join("目录/big.bin")).unwrap(), big);
        assert_eq!(std::fs::read(dest.join("目录/sub/小.txt")).unwrap(), b"hello");
        assert!(dest.join("目录/sub/zero").exists());
        assert!(dest.join("目录/sub/empty").is_dir());
        let t = b.shared.lock().unwrap().transfers.last().cloned().unwrap();
        assert_eq!(t.status, Status::Done);
        assert_eq!(t.done, t.total);

        // 再粘贴一次，重名自动改名。
        let tops = b.pull_files(&a.my_id, remote.id, PullDest::IntoDir(dest.clone())).await.unwrap();
        assert_eq!(tops, vec![dest.join("目录 (2)")]);

        // 随机位置读取（Windows IStream::Seek 会用到）。
        let m = b.fetch_manifest(&a.my_id, remote.id).await.unwrap();
        let idx = m.entries.iter().position(|e| e.path.ends_with("big.bin")).unwrap() as u32;
        let mut r = RemoteFileReader::new(b.clone(), &a.my_id, remote.id, idx, big.len() as u64, CancellationToken::new());
        r.seek(5 * 1024 * 1024 + 7);
        let mut buf = vec![0u8; 100];
        let n = r.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], &big[5 * 1024 * 1024 + 7..5 * 1024 * 1024 + 7 + n]);

        // 图片：复制时只通告尺寸，粘贴时拉取 PNG。
        let rgba: Vec<u8> = (0..(64 * 32 * 4)).map(|i| (i % 256) as u8).collect();
        a.on_local_clip(ClipEvent { content: ClipContent::Image { width: 64, height: 32, rgba: rgba.clone() }, forced: false })
            .await;
        let remote = loop {
            match b_clip.recv_timeout(Duration::from_secs(5)).unwrap() {
                ClipCmd::SetRemote(r) => break r,
                _ => continue,
            }
        };
        let png = b.fetch_image(&a.my_id, remote.id).await.unwrap();
        let img = image::load_from_memory(&png).unwrap().to_rgba8();
        assert_eq!((img.width(), img.height()), (64, 32));
        assert_eq!(img.into_raw(), rgba.clone());

        // 单个图片文件（截图）：通告里带 image 标记，对方既能当文件粘贴，也能当图片取。
        let shot = root.join("截图.jpg");
        image::RgbaImage::from_raw(64, 32, rgba.clone())
            .map(image::DynamicImage::ImageRgba8)
            .unwrap()
            .to_rgb8()
            .save(&shot)
            .unwrap();
        a.on_local_clip(ClipEvent { content: ClipContent::Files(vec![shot.clone()]), forced: false }).await;
        let remote = loop {
            match b_clip.recv_timeout(Duration::from_secs(5)).unwrap() {
                ClipCmd::SetRemote(r) => break r,
                _ => continue,
            }
        };
        assert!(matches!(remote.offer, Offer::Files { image: true, .. }));
        let png = b.fetch_image(&a.my_id, remote.id).await.unwrap();
        assert!(png.starts_with(b"\x89PNG"));
        let img = image::load_from_memory(&png).unwrap();
        assert_eq!((img.width(), img.height()), (64, 32));
        let tops = b.pull_files(&a.my_id, remote.id, PullDest::IntoDir(root.join("dest_img"))).await.unwrap();
        assert_eq!(std::fs::read(&tops[0]).unwrap(), std::fs::read(&shot).unwrap());

        // 普通文件不带 image 标记。
        a.on_local_clip(ClipEvent { content: ClipContent::Files(vec![src.join("big.bin")]), forced: false }).await;
        let remote2 = loop {
            match b_clip.recv_timeout(Duration::from_secs(5)).unwrap() {
                ClipCmd::SetRemote(r) => break r,
                _ => continue,
            }
        };
        assert!(matches!(remote2.offer, Offer::Files { image: false, .. }));

        // 旧内容过期后请求会得到明确的错误。
        for _ in 0..KEEP_PUBLISHED {
            a.publish(a.new_id(), Published::Files { roots: vec![], manifest: OnceCell::new(), png: OnceCell::new() });
        }
        let err = b.pull_files(&a.my_id, remote.id - 1, PullDest::IntoDir(dest.join("x"))).await;
        assert!(err.is_err());

        std::fs::remove_dir_all(&root).unwrap();
    }

    #[tokio::test]
    async fn version_exchange_detects_old_peer() {
        // 两个新版本：交换成功。
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            proto::exchange_versions(&mut s).await.map(|v| v.app)
        });
        let mut c = TcpStream::connect(addr).await.unwrap();
        assert_eq!(proto::exchange_versions(&mut c).await.unwrap().app, proto::APP_VERSION);
        assert_eq!(server.await.unwrap().unwrap(), proto::APP_VERSION);

        // 旧版本作为发起方：一上来就发 Noise 帧（2 字节长度 32 + 32 字节公钥）。
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            proto::exchange_versions(&mut s).await.err().unwrap().to_string()
        });
        let mut c = TcpStream::connect(addr).await.unwrap();
        let mut frame = vec![0u8, 32];
        frame.extend_from_slice(&[7u8; 32]);
        c.write_all(&frame).await.unwrap();
        let err = server.await.unwrap();
        assert!(err.contains("版本不兼容") && err.contains("0.0.2 或更早"), "{err}");
    }

    #[tokio::test]
    async fn noise_pairing_code_matches() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let params: snow::params::NoiseParams = proto::NOISE_PARAMS.parse().unwrap();
        let ka = snow::Builder::new(params.clone()).generate_keypair().unwrap();
        let kb = snow::Builder::new(params).generate_keypair().unwrap();
        let server = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let hs = proto::handshake(&mut s, &kb.private, false).await.unwrap();
            let code = proto::short_code(&hs.hash);
            let (mut r, mut w) = proto::split(s, hs.transport);
            let m = r.recv().await.unwrap();
            let Msg::Data { bytes, .. } = m else { panic!() };
            w.send(&Msg::DataEnd { req: bytes.len() as u64 }).await.unwrap();
            (code, hs.remote_static)
        });
        let mut c = TcpStream::connect(addr).await.unwrap();
        let hs = proto::handshake(&mut c, &ka.private, true).await.unwrap();
        let code = proto::short_code(&hs.hash);
        let (mut r, mut w) = proto::split(c, hs.transport);
        w.send(&Msg::Data { req: 1, bytes: vec![7u8; 300_000] }).await.unwrap();
        let Msg::DataEnd { req } = r.recv().await.unwrap() else { panic!() };
        assert_eq!(req, 300_000);
        let (server_code, server_saw) = server.await.unwrap();
        assert_eq!(code, server_code);
        assert_eq!(server_saw, ka.public);
        assert_eq!(hs.remote_static, kb.public);
    }
}

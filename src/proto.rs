//! 传输协议：TCP 上先做 Noise XX 握手（双向认证 + 加密），之后传输带长度前缀的 bincode 消息。
//!
//! 线路格式：每个 Noise 帧为 `[u16 长度][密文]`。明文流是若干条 `[u32 长度][bincode 消息]`，
//! 一条消息可以跨多个帧。

use anyhow::{Context, Result, anyhow, bail};
use bincode::Options;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

pub const NOISE_PARAMS: &str = "Noise_XX_25519_ChaChaPoly_BLAKE2s";
/// 程序版本号（来自 Cargo.toml）。
pub const APP_VERSION: &str = env!("CARGO_PKG_VERSION");
/// 协议版本。不兼容的修改要改这里。连接时双方先明文交换版本（见 `exchange_versions`），
/// 不一致就给出明确提示；PROLOGUE 里也带上版本，保证不同协议的两端握手一定失败。
pub const PROTO_VERSION: u8 = 5;
const PROLOGUE: &[u8] = b"pc_share/5";
const MAGIC: &[u8; 4] = b"PCSH";

/// 对方的版本信息。
pub struct PeerVersion {
    pub proto: u8,
    pub app: String,
}

/// TCP 连上后、加密握手前，双方各发一段明文：`PCSH` + 协议版本 + 程序版本号。
/// 0.0.2 及更早的版本不发这段，可以据此识别出来。
pub async fn exchange_versions(stream: &mut TcpStream) -> Result<PeerVersion> {
    let app = APP_VERSION.as_bytes();
    let mut hello = Vec::with_capacity(6 + app.len());
    hello.extend_from_slice(MAGIC);
    hello.push(PROTO_VERSION);
    hello.push(app.len() as u8);
    hello.extend_from_slice(app);
    stream.write_all(&hello).await?;
    stream.flush().await?;

    const OLD: &str = "对方是 0.0.2 或更早的版本";
    let read = async {
        let mut head = [0u8; 6];
        stream.read_exact(&mut head).await?;
        if &head[..4] != MAGIC {
            bail!("{OLD}");
        }
        let mut ver = vec![0u8; head[5] as usize];
        stream.read_exact(&mut ver).await?;
        Ok(PeerVersion { proto: head[4], app: String::from_utf8_lossy(&ver).chars().take(32).collect() })
    };
    // 旧版作为被连接方时什么都不发，只能靠超时判断。
    let peer = match tokio::time::timeout(std::time::Duration::from_secs(5), read).await {
        Ok(Ok(v)) => v,
        Ok(Err(e)) if e.to_string().contains(OLD) => bail!("版本不兼容：{OLD}，本机是 {APP_VERSION}，请两边使用相同版本"),
        Ok(Err(e)) => return Err(e),
        Err(_) => bail!("版本不兼容：对方没有回应版本信息，可能是 0.0.2 或更早的版本，本机是 {APP_VERSION}，请两边使用相同版本"),
    };
    if peer.proto != PROTO_VERSION {
        bail!("版本不兼容：对方是 {}，本机是 {APP_VERSION}，请两边使用相同版本", peer.app);
    }
    Ok(peer)
}
const MAX_NOISE_FRAME: usize = 65535;
const TAG_LEN: usize = 16;
const MAX_PLAIN_FRAME: usize = MAX_NOISE_FRAME - TAG_LEN;
/// 单条消息上限，防止对端让我们分配过多内存。
pub const MAX_MSG: usize = 64 * 1024 * 1024;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct FileEntry {
    /// 相对路径，用 `/` 分隔；第一段是被复制的顶层文件/目录名。
    pub path: String,
    pub is_dir: bool,
    pub size: u64,
}

/// 复制时发出的“通告”，只描述内容，不带数据。
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum Offer {
    Image { width: u32, height: u32 },
    /// 只有顶层条目（不遍历目录），目录的 size 为 0。
    /// `image = true`：只有一个图片文件（例如截图），接收方同时把它作为图片提供，
    /// 这样聊天窗口等只认图片的地方也能粘贴。
    Files { items: Vec<FileEntry>, image: bool },
}

/// 复制只发通告；粘贴时接收方才发 `Get*`/`ReadFile` 请求拉取数据。
/// 请求编号 `req` 由请求方分配，响应都带同一个 `req`。
#[derive(Serialize, Deserialize, Debug)]
pub enum Msg {
    /// `interactive = false` 表示这是后台自动重连，如果需要配对就直接放弃，不弹窗打扰用户。
    /// `port` 是发送方的监听端口，对方据此记住重连地址。
    Hello { name: String, os: String, arch: String, version: String, trusts_you: bool, interactive: bool, port: u16 },
    /// 数字比对的结果：true = 用户确认两边数字一致。
    PairConfirm(bool),
    /// 心跳。`t` 是发送方的本地时间戳（微秒），对方原样放进 `Pong` 返回，用来计算延迟。
    Ping { t: u64 },
    Pong { t: u64 },
    /// 文本很小，复制时直接发送。
    ClipText { text: String },
    ClipOffer { id: u64, offer: Offer },
    /// 响应：若干 `Data` + `DataEnd`（PNG），或 `ReqError`。
    GetImage { req: u64, id: u64 },
    /// 响应：`Manifest` 或 `ReqError`。
    GetManifest { req: u64, id: u64 },
    /// 读取清单中第 `index` 个文件的一段。响应：若干 `Data` + `DataEnd`，或 `ReqError`。
    ReadFile { req: u64, id: u64, index: u32, offset: u64, len: u32 },
    Manifest { req: u64, entries: Vec<FileEntry>, total: u64 },
    /// 图片响应的第一条，告知总大小以便显示进度。
    DataStart { req: u64, size: u64 },
    Data {
        req: u64,
        #[serde(with = "serde_bytes")]
        bytes: Vec<u8>,
    },
    DataEnd { req: u64 },
    ReqError { req: u64, reason: String },
    CancelReq { req: u64 },
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_limit(MAX_MSG as u64)
}

pub struct Handshake {
    pub remote_static: Vec<u8>,
    pub hash: Vec<u8>,
    pub transport: snow::TransportState,
}

async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, data: &[u8]) -> Result<()> {
    w.write_u16(data.len() as u16).await?;
    w.write_all(data).await?;
    w.flush().await?;
    Ok(())
}

async fn read_frame<R: tokio::io::AsyncRead + Unpin>(r: &mut R, buf: &mut Vec<u8>) -> Result<()> {
    let len = r.read_u16().await? as usize;
    buf.resize(len, 0);
    r.read_exact(buf).await?;
    Ok(())
}

pub async fn handshake(stream: &mut TcpStream, private_key: &[u8], initiator: bool) -> Result<Handshake> {
    let builder = snow::Builder::new(NOISE_PARAMS.parse()?)
        .local_private_key(private_key)?
        .prologue(PROLOGUE)?;
    let mut hs = if initiator { builder.build_initiator()? } else { builder.build_responder()? };
    let mut out = vec![0u8; MAX_NOISE_FRAME];
    let mut frame = Vec::new();
    let mut payload = vec![0u8; MAX_NOISE_FRAME];

    // XX: -> e ; <- e, ee, s, es ; -> s, se
    if initiator {
        let n = hs.write_message(&[], &mut out)?;
        write_frame(stream, &out[..n]).await?;
        read_frame(stream, &mut frame).await?;
        hs.read_message(&frame, &mut payload)?;
        let n = hs.write_message(&[], &mut out)?;
        write_frame(stream, &out[..n]).await?;
    } else {
        read_frame(stream, &mut frame).await?;
        hs.read_message(&frame, &mut payload)?;
        let n = hs.write_message(&[], &mut out)?;
        write_frame(stream, &out[..n]).await?;
        read_frame(stream, &mut frame).await?;
        hs.read_message(&frame, &mut payload)?;
    }
    let remote_static = hs.get_remote_static().ok_or_else(|| anyhow!("对方没有提供身份公钥"))?.to_vec();
    let hash = hs.get_handshake_hash().to_vec();
    let transport = hs.into_transport_mode()?;
    Ok(Handshake { remote_static, hash, transport })
}

/// 由握手哈希推导 6 位验证码。中间人无法让两端握手哈希相同，所以两边数字一致即说明没有被劫持。
pub fn short_code(handshake_hash: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(b"pc_share pairing code");
    h.update(handshake_hash);
    let d = h.finalize();
    let n = u32::from_be_bytes([d[0], d[1], d[2], d[3]]) % 1_000_000;
    format!("{:03} {:03}", n / 1000, n % 1000)
}

pub fn split(stream: TcpStream, transport: snow::TransportState) -> (SecureReader, SecureWriter) {
    let t = Arc::new(Mutex::new(transport));
    let (r, w) = stream.into_split();
    (
        SecureReader { r: BufReader::with_capacity(256 * 1024, r), t: t.clone(), frame: Vec::new(), dec: vec![0u8; MAX_NOISE_FRAME], plain: Vec::new() },
        SecureWriter { w: BufWriter::with_capacity(256 * 1024, w), t, buf: vec![0u8; MAX_NOISE_FRAME] },
    )
}

pub struct SecureWriter {
    w: BufWriter<OwnedWriteHalf>,
    t: Arc<Mutex<snow::TransportState>>,
    buf: Vec<u8>,
}

impl SecureWriter {
    pub async fn send(&mut self, msg: &Msg) -> Result<()> {
        let body = codec().serialize(msg)?;
        let mut plain = Vec::with_capacity(body.len() + 4);
        plain.extend_from_slice(&(body.len() as u32).to_be_bytes());
        plain.extend_from_slice(&body);
        for chunk in plain.chunks(MAX_PLAIN_FRAME) {
            let n = self.t.lock().unwrap().write_message(chunk, &mut self.buf)?;
            self.w.write_u16(n as u16).await?;
            self.w.write_all(&self.buf[..n]).await?;
        }
        self.w.flush().await?;
        Ok(())
    }
}

pub struct SecureReader {
    r: BufReader<OwnedReadHalf>,
    t: Arc<Mutex<snow::TransportState>>,
    frame: Vec<u8>,
    dec: Vec<u8>,
    plain: Vec<u8>,
}

impl SecureReader {
    async fn fill(&mut self) -> Result<()> {
        read_frame(&mut self.r, &mut self.frame).await?;
        let n = self.t.lock().unwrap().read_message(&self.frame, &mut self.dec).context("解密失败")?;
        self.plain.extend_from_slice(&self.dec[..n]);
        Ok(())
    }

    /// 不是取消安全的：只能在独立任务里循环调用。
    pub async fn recv(&mut self) -> Result<Msg> {
        while self.plain.len() < 4 {
            self.fill().await?;
        }
        let len = u32::from_be_bytes(self.plain[..4].try_into().unwrap()) as usize;
        if len > MAX_MSG {
            bail!("消息过大: {len} 字节");
        }
        while self.plain.len() < 4 + len {
            self.fill().await?;
        }
        let msg = codec().deserialize(&self.plain[4..4 + len])?;
        self.plain.drain(..4 + len);
        Ok(msg)
    }
}

//! Windows：把对方复制的内容作为 OLE“虚拟文件”放进剪贴板。
//!
//! 资源管理器粘贴时依次读取：
//! 1. `FileGroupDescriptorW`：文件/目录列表 → 此时才向对方取完整清单；
//! 2. 每个文件的 `FileContents`（IStream）→ 读多少就向对方拉多少。
//!
//! 资源管理器会显示自己的复制进度窗口，本程序界面也同步显示进度。
//! 图片则以 CF_DIB / PNG 延迟提供，目标程序读取时才拉取。

use crate::clipboard::{ClipCmd, RemoteClip};
use crate::net::{RemoteFileReader, RemoteManifest};
use crate::proto::Offer;
use std::cell::RefCell;
use std::mem::ManuallyDrop;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, TryRecvError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use windows::Win32::Foundation::*;
use windows::Win32::Storage::FileSystem::{FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL};
use windows::Win32::System::Com::*;
use windows::Win32::System::DataExchange::{GetClipboardOwner, GetClipboardSequenceNumber, RegisterClipboardFormatW};
use windows::Win32::System::Memory::{GMEM_MOVEABLE, GlobalAlloc, GlobalLock, GlobalUnlock};
use windows::Win32::System::Ole::{CF_DIB, DROPEFFECT_COPY, OleInitialize, OleSetClipboard, OleUninitialize};
use windows::Win32::UI::Shell::*;
use windows::Win32::UI::WindowsAndMessaging::*;
use windows_core::{BOOL, HRESULT, Ref, implement, w};

/// 单个文件用 HGLOBAL（而非 IStream）提供时的大小上限。
const MAX_HGLOBAL_FILE: u64 = 256 * 1024 * 1024;

pub const ASYNC_SET: bool = false;

thread_local! {
    static CURRENT: RefCell<Option<IDataObject>> = const { RefCell::new(None) };
}

pub fn init() {
    // 剪贴板线程是 STA：OLE 剪贴板要求如此，资源管理器的调用也会通过消息循环送到这里。
    unsafe {
        if let Err(e) = OleInitialize(None) {
            log::warn!("OleInitialize 失败: {e}");
        }
    }
}

pub fn uninit() {
    CURRENT.with(|c| c.borrow_mut().take());
    unsafe { OleUninitialize() };
}

pub fn change_count() -> u64 {
    unsafe { GetClipboardSequenceNumber() as u64 }
}

pub fn busy() -> bool {
    false
}

/// 占位里带的私有格式。任何 PC Share 实例看到它都不会当成本机复制再发出去。
const MARKER: windows_core::PCWSTR = w!("PCShare.RemotePlaceholder");

/// 剪贴板内容是 PC Share 放的占位（本进程或同一台电脑上的其他实例）。
pub fn is_own(_count: u64) -> bool {
    use windows::Win32::System::DataExchange::IsClipboardFormatAvailable;
    if unsafe { IsClipboardFormatAvailable(register(MARKER) as u32) }.is_ok() {
        return true;
    }
    unsafe {
        let Ok(owner) = GetClipboardOwner() else { return false };
        if owner.is_invalid() {
            return false;
        }
        let mut pid = 0u32;
        GetWindowThreadProcessId(owner, Some(&mut pid));
        pid == std::process::id()
    }
}

/// 一边等待命令，一边处理窗口消息（OLE 的跨进程调用靠消息送达）。
/// `wake_on_change`：剪贴板计数不再等于它时立即返回 Timeout，让调用方马上读取新内容。
pub fn next_cmd(rx: &Receiver<ClipCmd>, wake_on_change: Option<u64>) -> Result<ClipCmd, RecvTimeoutError> {
    let deadline = Instant::now() + Duration::from_millis(300);
    loop {
        pump();
        match rx.try_recv() {
            Ok(c) => return Ok(c),
            Err(TryRecvError::Disconnected) => return Err(RecvTimeoutError::Disconnected),
            Err(TryRecvError::Empty) => {}
        }
        if wake_on_change.is_some_and(|last| change_count() != last) {
            return Err(RecvTimeoutError::Timeout);
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(RecvTimeoutError::Timeout);
        }
        let ms = (deadline - now).min(Duration::from_millis(15)).as_millis() as u32;
        unsafe {
            MsgWaitForMultipleObjects(None, false, ms, QS_ALLINPUT);
        }
    }
}

fn pump() {
    unsafe {
        let mut msg = MSG::default();
        while PeekMessageW(&mut msg, None, 0, 0, PM_REMOVE).as_bool() {
            let _ = TranslateMessage(&msg);
            DispatchMessageW(&msg);
        }
    }
}

pub fn set_remote(r: RemoteClip, _file_promise: bool) -> anyhow::Result<()> {
    let obj: IDataObject = RemoteData::new(r).into();
    unsafe { OleSetClipboard(&obj)? };
    CURRENT.with(|c| *c.borrow_mut() = Some(obj));
    Ok(())
}

pub fn clear_remote() {
    unsafe {
        let _ = OleSetClipboard(None);
    }
    CURRENT.with(|c| c.borrow_mut().take());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clipboard::{ClipContent, ClipEvent};

    fn get(obj: &IDataObject, cf: u16, tymed: u32) -> windows_core::Result<Vec<u8>> {
        let f = fmt(cf, tymed);
        unsafe {
            let m = obj.GetData(&f)?;
            assert_eq!(m.tymed, TYMED_HGLOBAL.0 as u32);
            let h = m.u.hGlobal;
            let size = windows::Win32::System::Memory::GlobalSize(h);
            let p = GlobalLock(h) as *const u8;
            let v = std::slice::from_raw_parts(p, size).to_vec();
            let _ = GlobalUnlock(h);
            Ok(v)
        }
    }

    /// 不经过系统剪贴板，直接调用占位对象，验证聊天软件会用到的 CF_HDROP 和 CF_DIB。
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn placeholder_offers_hdrop_and_dib() {
        let staging = std::env::temp_dir().join(format!("pcshare-win-{}", std::process::id()));
        unsafe { std::env::set_var("PCSHARE_CONFIG_DIR", &staging) };
        let (a, b, b_clip) = crate::net::tests::connected_pair().await;

        let shot = staging.join("src").join("截图.png");
        std::fs::create_dir_all(shot.parent().unwrap()).unwrap();
        let rgba: Vec<u8> = (0..(40 * 20 * 4)).map(|i| (i * 7 % 256) as u8).collect();
        image::RgbaImage::from_raw(40, 20, rgba).unwrap().save(&shot).unwrap();
        a.on_local_clip(ClipEvent { content: ClipContent::Files(vec![shot.clone()]), forced: false }).await;
        let remote = loop {
            match b_clip.recv_timeout(Duration::from_secs(5)).unwrap() {
                ClipCmd::SetRemote(r) => break r,
                _ => continue,
            }
        };
        let _ = &b;

        // OLE 对象的方法会阻塞等待网络，放到普通线程里调用（不能在 tokio 工作线程里 block_on）。
        let shot2 = shot.clone();
        let res = tokio::task::spawn_blocking(move || {
            let obj: IDataObject = RemoteData::new(remote).into();
            let cf_marker = register(MARKER);
            assert_eq!(unsafe { obj.QueryGetData(&fmt(CF_HDROP, TYMED_HGLOBAL.0 as u32)) }, S_OK);
            assert_eq!(unsafe { obj.QueryGetData(&fmt(CF_DIB.0, TYMED_HGLOBAL.0 as u32)) }, S_OK);
            assert_eq!(unsafe { obj.QueryGetData(&fmt(cf_marker, TYMED_HGLOBAL.0 as u32)) }, S_OK);

            // CF_HDROP：DROPFILES 头 + UTF-16 路径，路径指向下载好的本地文件。
            let drop = get(&obj, CF_HDROP, TYMED_HGLOBAL.0 as u32).unwrap();
            assert_eq!(u32::from_le_bytes(drop[0..4].try_into().unwrap()), 20);
            assert_eq!(u32::from_le_bytes(drop[16..20].try_into().unwrap()), 1);
            let wide: Vec<u16> = drop[20..].chunks_exact(2).map(|c| u16::from_le_bytes([c[0], c[1]])).collect();
            let first: String = String::from_utf16(&wide[..wide.iter().position(|&c| c == 0).unwrap()]).unwrap();
            let local = std::path::PathBuf::from(&first);
            assert!(local.ends_with("截图.png"), "{first}");
            assert_eq!(std::fs::read(&local).unwrap(), std::fs::read(&shot2).unwrap());

            // CF_DIB：40 字节 BITMAPINFOHEADER + 40×20 的 32 位像素。
            let dib = get(&obj, CF_DIB.0, TYMED_HGLOBAL.0 as u32).unwrap();
            assert_eq!(u32::from_le_bytes(dib[0..4].try_into().unwrap()), 40);
            assert_eq!(i32::from_le_bytes(dib[4..8].try_into().unwrap()), 40);
            assert_eq!(i32::from_le_bytes(dib[8..12].try_into().unwrap()), 20);
            assert!(dib.len() >= 40 + 40 * 20 * 4);
            first
        })
        .await
        .unwrap();
        log::info!("CF_HDROP -> {res}");
        let _ = std::fs::remove_dir_all(&staging);
    }
}

fn fmt(cf: u16, tymed: u32) -> FORMATETC {
    FORMATETC { cfFormat: cf, ptd: std::ptr::null_mut(), dwAspect: DVASPECT_CONTENT.0, lindex: -1, tymed }
}

fn register(name: windows_core::PCWSTR) -> u16 {
    unsafe { RegisterClipboardFormatW(name) as u16 }
}

fn hglobal(bytes: &[u8]) -> windows_core::Result<STGMEDIUM> {
    unsafe {
        let h = GlobalAlloc(GMEM_MOVEABLE, bytes.len().max(1))?;
        let p = GlobalLock(h);
        if p.is_null() {
            return Err(E_OUTOFMEMORY.into());
        }
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), p as *mut u8, bytes.len());
        let _ = GlobalUnlock(h);
        Ok(STGMEDIUM { tymed: TYMED_HGLOBAL.0 as u32, u: STGMEDIUM_0 { hGlobal: h }, pUnkForRelease: ManuallyDrop::new(None) })
    }
}

fn fail(r: &RemoteClip, what: &str, e: impl std::fmt::Display) -> windows_core::Error {
    r.core.log(format!("粘贴失败（{what}）: {e:#}"));
    E_FAIL.into()
}

// FORMATETC 含裸指针 `ptd`；我们的 ptd 恒为空，可以安全地跨线程共享。
struct Formats(Vec<FORMATETC>);
unsafe impl Send for Formats {}
unsafe impl Sync for Formats {}

/// 用 CF_HDROP（普通文件路径）粘贴时，要先把文件完整下载到临时目录，期间粘贴的程序会卡住。
/// 超过这个大小就不提供 CF_HDROP，请用户粘贴到资源管理器（虚拟文件，边传边写，有进度）。
const MAX_HDROP_TOTAL: u64 = 300 * 1024 * 1024;
const CF_HDROP: u16 = 15;

/// 资源管理器同时看到 CF_HDROP 和虚拟文件时会优先用 CF_HDROP，那样就失去边传边写和进度窗口。
/// 所以前台是资源管理器（包括桌面）时不提供 CF_HDROP；聊天软件等其他程序只认 CF_HDROP，给它们提供。
fn caller_is_explorer() -> bool {
    use windows::Win32::System::Threading::*;
    unsafe {
        let hwnd = GetForegroundWindow();
        if hwnd.is_invalid() {
            return false;
        }
        let mut pid = 0u32;
        GetWindowThreadProcessId(hwnd, Some(&mut pid));
        let Ok(h) = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, false, pid) else { return false };
        let mut buf = [0u16; 512];
        let mut len = buf.len() as u32;
        let ok = QueryFullProcessImageNameW(h, PROCESS_NAME_WIN32, windows_core::PWSTR(buf.as_mut_ptr()), &mut len).is_ok();
        let _ = CloseHandle(h);
        if !ok {
            return false;
        }
        let path = String::from_utf16_lossy(&buf[..len as usize]);
        path.rsplit('\\').next().is_some_and(|n| n.eq_ignore_ascii_case("explorer.exe"))
    }
}

#[implement(IDataObject, IDataObjectAsyncCapability)]
struct RemoteData {
    r: RemoteClip,
    formats: Formats,
    cf_desc: u16,
    cf_contents: u16,
    cf_effect: u16,
    cf_png: u16,
    /// 让剪贴板历史（Win+V）和剪贴板管理工具忽略这个占位，否则它们一读取就会触发传输。
    cf_no_monitor: u16,
    cf_no_history: u16,
    cf_no_cloud: u16,
    /// 清单和“描述符序号 → 清单序号”的映射（路径过长的条目被跳过）。
    manifest: Mutex<Option<(Arc<RemoteManifest>, Vec<usize>)>>,
    async_mode: AtomicBool,
    in_op: AtomicBool,
}

impl RemoteData {
    fn new(r: RemoteClip) -> Self {
        let cf_desc = register(CFSTR_FILEDESCRIPTORW);
        let cf_contents = register(CFSTR_FILECONTENTS);
        let cf_effect = register(CFSTR_PREFERREDDROPEFFECT);
        let cf_png = register(w!("PNG"));
        let cf_no_monitor = register(w!("ExcludeClipboardContentFromMonitorProcessing"));
        let cf_no_history = register(w!("CanIncludeInClipboardHistory"));
        let cf_no_cloud = register(w!("CanUploadToCloudClipboard"));
        let hg = TYMED_HGLOBAL.0 as u32;
        let mut formats = match &r.offer {
            Offer::Files { image, .. } => {
                let mut f = vec![
                    fmt(cf_desc, hg),
                    fmt(cf_contents, TYMED_ISTREAM.0 as u32 | hg),
                    fmt(cf_effect, hg),
                    fmt(CF_HDROP, hg),
                ];
                // 截图之类的单个图片文件：聊天窗口、浏览器等可以直接当图片粘贴。
                if *image {
                    f.push(fmt(cf_png, hg));
                    f.push(fmt(CF_DIB.0, hg));
                }
                f
            }
            Offer::Image { .. } => vec![fmt(cf_png, hg), fmt(CF_DIB.0, hg)],
        };
        formats.extend([
            fmt(cf_no_monitor, hg),
            fmt(cf_no_history, hg),
            fmt(cf_no_cloud, hg),
            fmt(register(MARKER), hg),
        ]);
        RemoteData {
            r,
            formats: Formats(formats),
            cf_desc,
            cf_contents,
            cf_effect,
            cf_png,
            cf_no_monitor,
            cf_no_history,
            cf_no_cloud,
            manifest: Mutex::new(None),
            async_mode: AtomicBool::new(true),
            in_op: AtomicBool::new(false),
        }
    }

    fn manifest(&self) -> windows_core::Result<(Arc<RemoteManifest>, Vec<usize>)> {
        let mut g = self.manifest.lock().unwrap();
        if let Some(m) = &*g {
            return Ok(m.clone());
        }
        let core = &self.r.core;
        let m = core.rt.block_on(core.fetch_manifest(&self.r.peer, self.r.id)).map_err(|e| fail(&self.r, "获取文件列表", e))?;
        let map: Vec<usize> = (0..m.entries.len()).filter(|&i| m.entries[i].path.encode_utf16().count() < 260).collect();
        if map.len() < m.entries.len() {
            core.log(format!("有 {} 个条目路径超过 260 个字符，资源管理器无法粘贴，已跳过", m.entries.len() - map.len()));
        }
        *g = Some((m, map));
        Ok(g.clone().unwrap())
    }

    fn descriptor(&self) -> windows_core::Result<STGMEDIUM> {
        let (m, map) = self.manifest()?;
        let size = std::mem::size_of::<FILEDESCRIPTORW>();
        let mut buf = vec![0u8; 4 + map.len() * size];
        buf[..4].copy_from_slice(&(map.len() as u32).to_le_bytes());
        for (k, &i) in map.iter().enumerate() {
            let e = &m.entries[i];
            // FILEDESCRIPTORW 是 packed 结构，不能对字段取引用，先在局部数组里填好。
            let mut file_name = [0u16; 260];
            let name: Vec<u16> = e.path.replace('/', "\\").encode_utf16().collect();
            file_name[..name.len()].copy_from_slice(&name);
            let d = FILEDESCRIPTORW {
                dwFlags: (FD_ATTRIBUTES.0 | FD_FILESIZE.0 | FD_PROGRESSUI.0 | FD_UNICODE.0) as u32,
                dwFileAttributes: if e.is_dir { FILE_ATTRIBUTE_DIRECTORY.0 } else { FILE_ATTRIBUTE_NORMAL.0 },
                nFileSizeHigh: (e.size >> 32) as u32,
                nFileSizeLow: e.size as u32,
                cFileName: file_name,
                ..Default::default()
            };
            unsafe { std::ptr::write_unaligned(buf.as_mut_ptr().add(4 + k * size) as *mut FILEDESCRIPTORW, d) };
        }
        hglobal(&buf)
    }

    fn contents(&self, f: &FORMATETC) -> windows_core::Result<STGMEDIUM> {
        let (m, map) = self.manifest()?;
        let Some(&i) = usize::try_from(f.lindex).ok().and_then(|k| map.get(k)) else { return Err(DV_E_LINDEX.into()) };
        let e = &m.entries[i];
        if e.is_dir {
            return Err(DV_E_LINDEX.into());
        }
        let core = &self.r.core;
        let token = core.paste_token(&self.r.peer, self.r.id, &m).map_err(|e| fail(&self.r, "开始传输", e))?;
        let mut reader = RemoteFileReader::new(core.clone(), &self.r.peer, self.r.id, i as u32, e.size, token);
        if f.tymed & TYMED_ISTREAM.0 as u32 != 0 {
            let stream: IStream = RemoteStream {
                r: self.r.clone(),
                reader: Mutex::new(reader),
                name: e.path.rsplit('/').next().unwrap_or("").to_string(),
            }
            .into();
            return Ok(STGMEDIUM {
                tymed: TYMED_ISTREAM.0 as u32,
                u: STGMEDIUM_0 { pstm: ManuallyDrop::new(Some(stream)) },
                pUnkForRelease: ManuallyDrop::new(None),
            });
        }
        if f.tymed & TYMED_HGLOBAL.0 as u32 != 0 && e.size <= MAX_HGLOBAL_FILE {
            let mut data = vec![0u8; e.size as usize];
            read_full(core, &mut reader, &mut data).map_err(|e| fail(&self.r, "读取文件", e))?;
            return hglobal(&data);
        }
        Err(DV_E_TYMED.into())
    }

    /// CF_HDROP：先把文件下载到临时目录，再把本地路径交给粘贴的程序（聊天软件等）。
    fn hdrop(&self) -> windows_core::Result<STGMEDIUM> {
        let (m, _) = self.manifest()?;
        if m.total > MAX_HDROP_TOTAL {
            self.r.core.log(format!(
                "内容较大（{}），这个程序只能粘贴本地文件，需要先完整下载。请粘贴到资源管理器，或用“粘贴到文件夹…”",
                crate::state::human_bytes(m.total)
            ));
            return Err(DV_E_FORMATETC.into());
        }
        let core = &self.r.core;
        let paths = core
            .stage_blocking(&self.r.peer, self.r.id, Duration::from_secs(300))
            .map_err(|e| fail(&self.r, "下载文件", e))?;
        // DROPFILES 头（20 字节）后面跟以 0 结尾的 UTF-16 路径，最后再多一个 0。
        let mut buf = Vec::new();
        buf.extend_from_slice(&20u32.to_le_bytes()); // pFiles
        buf.extend_from_slice(&[0u8; 8]); // pt
        buf.extend_from_slice(&0u32.to_le_bytes()); // fNC
        buf.extend_from_slice(&1u32.to_le_bytes()); // fWide
        for p in &paths {
            for u in p.as_os_str().to_string_lossy().encode_utf16().chain(std::iter::once(0)) {
                buf.extend_from_slice(&u.to_le_bytes());
            }
        }
        buf.extend_from_slice(&[0, 0]);
        hglobal(&buf)
    }

    fn image(&self, dib: bool) -> windows_core::Result<STGMEDIUM> {
        let core = &self.r.core;
        let png = core.rt.block_on(core.fetch_image(&self.r.peer, self.r.id)).map_err(|e| fail(&self.r, "获取图片", e))?;
        if !dib {
            return hglobal(&png);
        }
        let img = image::load_from_memory(&png).map_err(|e| fail(&self.r, "解码图片", e))?.to_rgba8();
        let (w, h) = (img.width() as usize, img.height() as usize);
        let mut out = Vec::with_capacity(40 + w * h * 4);
        // BITMAPINFOHEADER：32 位、BI_RGB、自下而上。
        out.extend_from_slice(&40u32.to_le_bytes());
        out.extend_from_slice(&(w as i32).to_le_bytes());
        out.extend_from_slice(&(h as i32).to_le_bytes());
        out.extend_from_slice(&1u16.to_le_bytes());
        out.extend_from_slice(&32u16.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&((w * h * 4) as u32).to_le_bytes());
        out.extend_from_slice(&[0u8; 16]);
        let raw = img.as_raw();
        for y in (0..h).rev() {
            for px in raw[y * w * 4..(y + 1) * w * 4].chunks_exact(4) {
                out.extend_from_slice(&[px[2], px[1], px[0], px[3]]);
            }
        }
        hglobal(&out)
    }
}

fn read_full(core: &crate::net::Core, reader: &mut RemoteFileReader, out: &mut [u8]) -> anyhow::Result<usize> {
    core.rt.block_on(async {
        let mut filled = 0;
        while filled < out.len() {
            let n = reader.read(&mut out[filled..]).await?;
            if n == 0 {
                break;
            }
            filled += n;
        }
        Ok(filled)
    })
}

impl IDataObject_Impl for RemoteData_Impl {
    fn GetData(&self, pformatetcin: *const FORMATETC) -> windows_core::Result<STGMEDIUM> {
        let Some(f) = (unsafe { pformatetcin.as_ref() }) else { return Err(E_POINTER.into()) };
        log::debug!("GetData cf={} tymed={} lindex={}", f.cfFormat, f.tymed, f.lindex);
        if self.QueryGetData(pformatetcin) != S_OK {
            return Err(DV_E_FORMATETC.into());
        }
        let cf = f.cfFormat;
        if cf == self.cf_desc {
            self.descriptor()
        } else if cf == self.cf_contents {
            self.contents(f)
        } else if cf == self.cf_effect {
            hglobal(&DROPEFFECT_COPY.0.to_le_bytes())
        } else if cf == self.cf_png {
            self.image(false)
        } else if cf == CF_DIB.0 {
            self.image(true)
        } else if cf == CF_HDROP {
            self.hdrop()
        } else if cf == self.cf_no_monitor {
            hglobal(&[0])
        } else if cf == self.cf_no_history || cf == self.cf_no_cloud {
            hglobal(&0u32.to_le_bytes())
        } else if cf == register(MARKER) {
            hglobal(&[1])
        } else {
            Err(DV_E_FORMATETC.into())
        }
    }

    fn GetDataHere(&self, _: *const FORMATETC, _: *mut STGMEDIUM) -> windows_core::Result<()> {
        Err(DV_E_FORMATETC.into())
    }

    fn QueryGetData(&self, pformatetc: *const FORMATETC) -> HRESULT {
        let Some(f) = (unsafe { pformatetc.as_ref() }) else { return E_POINTER };
        if f.cfFormat == CF_HDROP && caller_is_explorer() {
            return DV_E_FORMATETC;
        }
        let r = match self.formats.0.iter().find(|x| x.cfFormat == f.cfFormat) {
            Some(x) if f.tymed & x.tymed != 0 => S_OK,
            Some(_) => DV_E_TYMED,
            None => DV_E_FORMATETC,
        };
        log::trace!("QueryGetData cf={} tymed={} -> {:?}", f.cfFormat, f.tymed, r);
        r
    }

    fn GetCanonicalFormatEtc(&self, _: *const FORMATETC, out: *mut FORMATETC) -> HRESULT {
        if let Some(o) = unsafe { out.as_mut() } {
            o.ptd = std::ptr::null_mut();
        }
        DATA_S_SAMEFORMATETC
    }

    fn SetData(&self, _: *const FORMATETC, _: *const STGMEDIUM, _: BOOL) -> windows_core::Result<()> {
        Err(E_NOTIMPL.into())
    }

    fn EnumFormatEtc(&self, dwdirection: u32) -> windows_core::Result<IEnumFORMATETC> {
        if dwdirection == DATADIR_GET.0 as u32 {
            let explorer = caller_is_explorer();
            let list: Vec<FORMATETC> =
                self.formats.0.iter().filter(|f| !(explorer && f.cfFormat == CF_HDROP)).copied().collect();
            unsafe { SHCreateStdEnumFmtEtc(&list) }
        } else {
            Err(E_NOTIMPL.into())
        }
    }

    fn DAdvise(&self, _: *const FORMATETC, _: u32, _: Ref<IAdviseSink>) -> windows_core::Result<u32> {
        Err(OLE_E_ADVISENOTSUPPORTED.into())
    }

    fn DUnadvise(&self, _: u32) -> windows_core::Result<()> {
        Err(OLE_E_ADVISENOTSUPPORTED.into())
    }

    fn EnumDAdvise(&self) -> windows_core::Result<IEnumSTATDATA> {
        Err(OLE_E_ADVISENOTSUPPORTED.into())
    }
}

/// 告诉资源管理器可以在后台线程异步读取，粘贴大文件时它的窗口不会卡住。
impl IDataObjectAsyncCapability_Impl for RemoteData_Impl {
    fn SetAsyncMode(&self, fdoopasync: BOOL) -> windows_core::Result<()> {
        self.async_mode.store(fdoopasync.as_bool(), Ordering::Relaxed);
        Ok(())
    }

    fn GetAsyncMode(&self) -> windows_core::Result<BOOL> {
        Ok(self.async_mode.load(Ordering::Relaxed).into())
    }

    fn StartOperation(&self, _: Ref<IBindCtx>) -> windows_core::Result<()> {
        self.in_op.store(true, Ordering::Relaxed);
        Ok(())
    }

    fn InOperation(&self) -> windows_core::Result<BOOL> {
        Ok(self.in_op.load(Ordering::Relaxed).into())
    }

    fn EndOperation(&self, _: HRESULT, _: Ref<IBindCtx>, _: u32) -> windows_core::Result<()> {
        self.in_op.store(false, Ordering::Relaxed);
        Ok(())
    }
}

/// 一个远程文件的只读流。每次 Read 按需向对方拉取（带 2×4 MB 预取）。
#[implement(IStream)]
struct RemoteStream {
    r: RemoteClip,
    reader: Mutex<RemoteFileReader>,
    name: String,
}

impl ISequentialStream_Impl for RemoteStream_Impl {
    fn Read(&self, pv: *mut core::ffi::c_void, cb: u32, pcbread: *mut u32) -> HRESULT {
        if pv.is_null() {
            return E_POINTER;
        }
        let out = unsafe { std::slice::from_raw_parts_mut(pv as *mut u8, cb as usize) };
        let mut reader = self.reader.lock().unwrap();
        let res = read_full(&self.r.core, &mut reader, out);
        let n = *res.as_ref().unwrap_or(&0);
        if let Some(p) = unsafe { pcbread.as_mut() } {
            *p = n as u32;
        }
        match res {
            Ok(n) if n == cb as usize => S_OK,
            Ok(_) => S_FALSE,
            Err(e) => {
                self.r.core.log(format!("粘贴 {} 失败: {e:#}", self.name));
                E_FAIL
            }
        }
    }

    fn Write(&self, _: *const core::ffi::c_void, _: u32, _: *mut u32) -> HRESULT {
        E_NOTIMPL
    }
}

impl IStream_Impl for RemoteStream_Impl {
    fn Seek(&self, dlibmove: i64, dworigin: STREAM_SEEK, plibnewposition: *mut u64) -> windows_core::Result<()> {
        let mut r = self.reader.lock().unwrap();
        let base = match dworigin {
            STREAM_SEEK_SET => 0i64,
            STREAM_SEEK_CUR => r.position() as i64,
            STREAM_SEEK_END => r.size() as i64,
            _ => return Err(STG_E_INVALIDFUNCTION.into()),
        };
        let target = base.checked_add(dlibmove).filter(|p| *p >= 0).ok_or(windows_core::Error::from(STG_E_INVALIDFUNCTION))?;
        r.seek(target as u64);
        if let Some(p) = unsafe { plibnewposition.as_mut() } {
            *p = r.position();
        }
        Ok(())
    }

    fn SetSize(&self, _: u64) -> windows_core::Result<()> {
        Err(E_NOTIMPL.into())
    }

    fn CopyTo(&self, pstm: Ref<IStream>, cb: u64, pcbread: *mut u64, pcbwritten: *mut u64) -> windows_core::Result<()> {
        let dst = pstm.ok()?;
        let mut reader = self.reader.lock().unwrap();
        let mut buf = vec![0u8; 1024 * 1024];
        let (mut read, mut written) = (0u64, 0u64);
        while read < cb {
            let want = ((cb - read) as usize).min(buf.len());
            let n = read_full(&self.r.core, &mut reader, &mut buf[..want]).map_err(|e| fail(&self.r, "读取文件", e))?;
            if n == 0 {
                break;
            }
            read += n as u64;
            let mut w = 0u32;
            unsafe { dst.Write(buf.as_ptr() as *const _, n as u32, Some(&mut w)).ok()? };
            written += w as u64;
        }
        unsafe {
            if let Some(p) = pcbread.as_mut() {
                *p = read;
            }
            if let Some(p) = pcbwritten.as_mut() {
                *p = written;
            }
        }
        Ok(())
    }

    fn Commit(&self, _: &STGC) -> windows_core::Result<()> {
        Ok(())
    }

    fn Revert(&self) -> windows_core::Result<()> {
        Ok(())
    }

    fn LockRegion(&self, _: u64, _: u64, _: &LOCKTYPE) -> windows_core::Result<()> {
        Err(STG_E_INVALIDFUNCTION.into())
    }

    fn UnlockRegion(&self, _: u64, _: u64, _: u32) -> windows_core::Result<()> {
        Err(STG_E_INVALIDFUNCTION.into())
    }

    fn Stat(&self, pstatstg: *mut STATSTG, grfstatflag: &STATFLAG) -> windows_core::Result<()> {
        let Some(out) = (unsafe { pstatstg.as_mut() }) else { return Err(E_POINTER.into()) };
        let size = self.reader.lock().unwrap().size();
        let mut s = STATSTG { r#type: STGTY_STREAM.0 as u32, cbSize: size, grfMode: STGM_READ, ..Default::default() };
        if grfstatflag.0 & STATFLAG_NONAME.0 == 0 {
            let wide: Vec<u16> = self.name.encode_utf16().chain(std::iter::once(0)).collect();
            unsafe {
                let p = CoTaskMemAlloc(wide.len() * 2) as *mut u16;
                if !p.is_null() {
                    std::ptr::copy_nonoverlapping(wide.as_ptr(), p, wide.len());
                    s.pwcsName = windows_core::PWSTR(p);
                }
            }
        }
        *out = s;
        Ok(())
    }

    fn Clone(&self) -> windows_core::Result<IStream> {
        Err(E_NOTIMPL.into())
    }
}

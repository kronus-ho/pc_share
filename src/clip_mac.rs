//! macOS：把对方复制的内容作为“延迟数据”放进 NSPasteboard。
//!
//! - 图片：`NSPasteboardItemDataProvider` 延迟提供 PNG/TIFF，粘贴时才拉取。
//! - 文件（默认）：延迟提供 `public.file-url`。Finder 粘贴时请求 URL，我们才把文件下载到
//!   临时目录再交给 Finder 复制。最多等 25 秒；更大的内容在后台继续下载，完成后再粘贴一次即可。
//! - 文件（实验，设置里开启）：`NSFilePromiseProvider` 文件承诺，Finder 告诉我们目标位置，
//!   直接写过去，不必等待。是否被 Finder 的“粘贴”支持需要实测。
//!
//! 写剪贴板必须在主线程做（延迟数据的回调由主线程的 run loop 派发）。

use crate::clipboard::{ClipCmd, RemoteClip};
use crate::net::PullDest;
use crate::proto::Offer;
use block2::DynBlock;
use dispatch2::DispatchQueue;
use objc2::rc::Retained;
use objc2::runtime::{NSObject, NSObjectProtocol, ProtocolObject};
use objc2::{AllocAnyThread, DefinedClass, MainThreadMarker, MainThreadOnly, define_class, msg_send};
use objc2_app_kit::{
    NSFilePromiseProvider, NSFilePromiseProviderDelegate, NSPasteboard, NSPasteboardItem,
    NSPasteboardItemDataProvider, NSPasteboardType, NSPasteboardTypeFileURL, NSPasteboardTypePNG,
    NSPasteboardTypeTIFF, NSPasteboardWriting,
};
use objc2_foundation::{NSArray, NSData, NSError, NSOperationQueue, NSString, NSURL};
use std::cell::RefCell;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::Duration;

/// 占位在主线程异步写入，写完前剪贴板线程不要读取。
pub const ASYNC_SET: bool = true;
static PENDING: AtomicUsize = AtomicUsize::new(0);
static OWN_COUNT: AtomicI64 = AtomicI64::new(-1);

/// Finder 等待延迟数据的时间有限，超过后放弃本次粘贴，下载在后台继续。
const STAGE_WAIT: Duration = Duration::from_secs(25);

thread_local! {
    /// 剪贴板不持有数据提供者，必须自己保留到内容被替换。只在主线程访问。
    static KEEP: RefCell<Vec<Retained<NSObject>>> = const { RefCell::new(Vec::new()) };
}

/// 关闭 App Nap。窗口隐藏或在后台时，macOS 会把程序的定时器推迟好几秒，
/// 剪贴板变化就要过很久才被发现、对方复制的内容也要过很久才写进剪贴板。
pub fn init() {
    use objc2_foundation::{NSActivityOptions, NSProcessInfo};
    let token = NSProcessInfo::processInfo().beginActivityWithOptions_reason(
        NSActivityOptions::UserInitiatedAllowingIdleSystemSleep,
        &NSString::from_str("PC Share 需要实时同步剪贴板"),
    );
    // 活动持续到进程结束。
    std::mem::forget(token);
}

pub fn uninit() {}

pub fn change_count() -> u64 {
    NSPasteboard::generalPasteboard().changeCount() as u64
}

pub fn busy() -> bool {
    PENDING.load(Ordering::SeqCst) > 0
}

pub fn is_own(count: u64) -> bool {
    OWN_COUNT.load(Ordering::SeqCst) == count as i64
}

/// `wake_on_change`：剪贴板计数变化时立即返回 Timeout。changeCount 很便宜，每 50 ms 查一次。
pub fn next_cmd(rx: &Receiver<ClipCmd>, wake_on_change: Option<u64>) -> Result<ClipCmd, RecvTimeoutError> {
    for _ in 0..6 {
        match rx.recv_timeout(Duration::from_millis(50)) {
            Err(RecvTimeoutError::Timeout) => {}
            other => return other,
        }
        if wake_on_change.is_some_and(|last| change_count() != last) {
            return Err(RecvTimeoutError::Timeout);
        }
    }
    Err(RecvTimeoutError::Timeout)
}

pub fn clear_remote() {
    NSPasteboard::generalPasteboard().clearContents();
}

pub fn set_remote(r: RemoteClip, file_promise: bool) -> anyhow::Result<()> {
    PENDING.fetch_add(1, Ordering::SeqCst);
    DispatchQueue::main().exec_async(move || {
        let mtm = MainThreadMarker::new().expect("main queue");
        if let Err(e) = write_remote(mtm, &r, file_promise) {
            r.core.log(format!("写入剪贴板失败: {e:#}"));
        }
        OWN_COUNT.store(change_count() as i64, Ordering::SeqCst);
        PENDING.fetch_sub(1, Ordering::SeqCst);
    });
    Ok(())
}

fn write_remote(mtm: MainThreadMarker, r: &RemoteClip, file_promise: bool) -> anyhow::Result<()> {
    let pb = NSPasteboard::generalPasteboard();
    let mut keep: Vec<Retained<NSObject>> = Vec::new();
    let mut objects: Vec<Retained<ProtocolObject<dyn NSPasteboardWriting>>> = Vec::new();
    match &r.offer {
        Offer::Image { .. } => {
            let provider = DataProvider::new(r.clone(), Kind::Image);
            let item = NSPasteboardItem::new();
            let types = unsafe { NSArray::from_slice(&[NSPasteboardTypePNG, NSPasteboardTypeTIFF]) };
            item.setDataProvider_forTypes(ProtocolObject::from_ref(&*provider), &types);
            objects.push(ProtocolObject::from_retained(item));
            keep.push(provider.into_super());
        }
        Offer::Files { items, .. } if file_promise => {
            for (index, it) in items.iter().enumerate() {
                let delegate = PromiseDelegate::new(mtm, r.clone(), index);
                let uti = NSString::from_str(if it.is_dir { "public.folder" } else { "public.data" });
                let provider = NSFilePromiseProvider::initWithFileType_delegate(
                    NSFilePromiseProvider::alloc(),
                    &uti,
                    ProtocolObject::from_ref(&*delegate),
                );
                objects.push(ProtocolObject::from_retained(provider));
                keep.push(delegate.into_super());
            }
        }
        Offer::Files { items, image } => {
            for index in 0..items.len() {
                let provider = DataProvider::new(r.clone(), Kind::File(index));
                let item = NSPasteboardItem::new();
                // 单个图片文件：Finder 取文件，聊天软件等取图片。
                let types = if *image {
                    unsafe { NSArray::from_slice(&[NSPasteboardTypeFileURL, NSPasteboardTypePNG, NSPasteboardTypeTIFF]) }
                } else {
                    unsafe { NSArray::from_slice(&[NSPasteboardTypeFileURL]) }
                };
                item.setDataProvider_forTypes(ProtocolObject::from_ref(&*provider), &types);
                objects.push(ProtocolObject::from_retained(item));
                keep.push(provider.into_super());
            }
        }
    }
    pb.clearContents();
    let array = NSArray::from_retained_slice(&objects);
    if !pb.writeObjects(&array) {
        anyhow::bail!("NSPasteboard writeObjects 失败");
    }
    KEEP.with(|k| *k.borrow_mut() = keep);
    Ok(())
}

#[derive(Clone, Copy)]
enum Kind {
    Image,
    /// 顶层条目序号。
    File(usize),
}

struct ProviderIvars {
    r: RemoteClip,
    kind: Kind,
}

define_class!(
    // SAFETY: NSObject 没有子类化要求；我们不实现 Drop。
    #[unsafe(super(NSObject))]
    #[name = "PCShareDataProvider"]
    #[ivars = ProviderIvars]
    struct DataProvider;

    unsafe impl NSObjectProtocol for DataProvider {}

    unsafe impl NSPasteboardItemDataProvider for DataProvider {
        #[unsafe(method(pasteboard:item:provideDataForType:))]
        fn provide_data(&self, _pasteboard: Option<&NSPasteboard>, item: &NSPasteboardItem, ty: &NSPasteboardType) {
            let iv = self.ivars();
            if let Err(e) = provide(iv, item, ty) {
                iv.r.core.log(format!("粘贴失败: {e:#}"));
            }
        }
    }
);

impl DataProvider {
    fn new(r: RemoteClip, kind: Kind) -> Retained<Self> {
        let this = Self::alloc().set_ivars(ProviderIvars { r, kind });
        unsafe { msg_send![super(this), init] }
    }
}

/// 在主线程上被调用；这里阻塞等待数据（图片通常很快，文件最多等 STAGE_WAIT）。
fn provide(iv: &ProviderIvars, item: &NSPasteboardItem, ty: &NSPasteboardType) -> anyhow::Result<()> {
    let core = &iv.r.core;
    let wants_image = ty.isEqualToString(unsafe { NSPasteboardTypePNG }) || ty.isEqualToString(unsafe { NSPasteboardTypeTIFF });
    let kind = if wants_image { Kind::Image } else { iv.kind };
    match kind {
        Kind::Image => {
            let png = core.rt.block_on(core.fetch_image(&iv.r.peer, iv.r.id))?;
            let bytes: Vec<u8> = if ty.isEqualToString(unsafe { NSPasteboardTypeTIFF }) {
                let img = image::load_from_memory(&png)?;
                let mut out = std::io::Cursor::new(Vec::new());
                img.write_to(&mut out, image::ImageFormat::Tiff)?;
                out.into_inner()
            } else {
                png.to_vec()
            };
            item.setData_forType(&NSData::with_bytes(&bytes), ty);
        }
        Kind::File(index) => {
            let Offer::Files { items, .. } = &iv.r.offer else { return Ok(()) };
            let paths = core.stage_blocking(&iv.r.peer, iv.r.id, STAGE_WAIT)?;
            let want = &items[index].path;
            let path: PathBuf = paths
                .iter()
                .find(|p| p.file_name().is_some_and(|n| n.to_string_lossy() == *want))
                .or_else(|| paths.get(index))
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("找不到 {want}"))?;
            let url = NSURL::fileURLWithPath(&NSString::from_str(&path.to_string_lossy()));
            let s = url.absoluteString().ok_or_else(|| anyhow::anyhow!("无效路径"))?;
            item.setString_forType(&s, ty);
        }
    }
    Ok(())
}

struct PromiseIvars {
    r: RemoteClip,
    index: usize,
    queue: Retained<NSOperationQueue>,
}

define_class!(
    // SAFETY: NSObject 没有子类化要求；我们不实现 Drop。
    #[unsafe(super(NSObject))]
    #[thread_kind = MainThreadOnly]
    #[name = "PCSharePromiseDelegate"]
    #[ivars = PromiseIvars]
    struct PromiseDelegate;

    unsafe impl NSObjectProtocol for PromiseDelegate {}

    unsafe impl NSFilePromiseProviderDelegate for PromiseDelegate {
        #[unsafe(method_id(filePromiseProvider:fileNameForType:))]
        fn file_name(&self, _provider: &NSFilePromiseProvider, _file_type: &NSString) -> Retained<NSString> {
            NSString::from_str(&self.top_name())
        }

        #[unsafe(method(filePromiseProvider:writePromiseToURL:completionHandler:))]
        fn write_promise(&self, _provider: &NSFilePromiseProvider, url: &NSURL, completion_handler: &DynBlock<dyn Fn(*mut NSError)>) {
            let iv = self.ivars();
            let result = match url.path() {
                Some(p) => {
                    let path = PathBuf::from(p.to_string());
                    let dest = PullDest::Item { top: self.top_name(), path };
                    iv.r.core.rt.block_on(iv.r.core.pull_files(&iv.r.peer, iv.r.id, dest)).map(|_| ())
                }
                None => Err(anyhow::anyhow!("无效的目标位置")),
            };
            match result {
                Ok(()) => completion_handler.call((std::ptr::null_mut(),)),
                Err(e) => {
                    iv.r.core.log(format!("粘贴失败: {e:#}"));
                    // SAFETY: userInfo 为空，域名和错误码都是普通值。
                    let err = unsafe { NSError::errorWithDomain_code_userInfo(&NSString::from_str("PCShare"), 1, None) };
                    completion_handler.call((Retained::as_ptr(&err) as *mut NSError,));
                }
            }
        }

        /// 默认在主线程写入；换成后台队列，下载时界面不会卡住。
        #[unsafe(method_id(operationQueueForFilePromiseProvider:))]
        fn operation_queue(&self, _provider: &NSFilePromiseProvider) -> Retained<NSOperationQueue> {
            self.ivars().queue.clone()
        }
    }
);

impl PromiseDelegate {
    fn new(mtm: MainThreadMarker, r: RemoteClip, index: usize) -> Retained<Self> {
        let queue = NSOperationQueue::new();
        let this = Self::alloc(mtm).set_ivars(PromiseIvars { r, index, queue });
        unsafe { msg_send![super(this), init] }
    }

    fn top_name(&self) -> String {
        let iv = self.ivars();
        match &iv.r.offer {
            Offer::Files { items, .. } => items.get(iv.index).map(|e| e.path.clone()).unwrap_or_default(),
            _ => String::new(),
        }
    }
}

//! 本机身份（Noise 静态密钥）、已配对设备和设置的持久化。

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TrustedPeer {
    /// 对方 Noise 静态公钥的十六进制，作为设备 ID。
    pub id: String,
    pub name: String,
    /// 最后一次连上时对方的监听地址。mDNS 发现不了对方时用它重连。
    #[serde(default)]
    pub last_addr: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    /// 本机复制后是否自动通告给已连接设备。
    pub auto_sync: bool,
    /// “粘贴到文件夹”对话框的默认位置。
    pub recv_dir: PathBuf,
    /// macOS：用文件承诺（NSFilePromiseProvider）代替“先下载再粘贴”。实验功能。
    pub mac_file_promise: bool,
}

impl Default for Settings {
    fn default() -> Self {
        let recv_dir = directories::UserDirs::new()
            .and_then(|u| u.download_dir().map(|d| d.to_path_buf()))
            .unwrap_or_else(|| config_dir().join("received"));
        Settings { auto_sync: true, recv_dir, mac_file_promise: false }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub private_key: String,
    pub public_key: String,
    pub device_name: String,
    pub trusted: Vec<TrustedPeer>,
    pub settings: Settings,
}

/// 可用环境变量 `PCSHARE_CONFIG_DIR` 指定，便于在一台电脑上同时运行两个实例做测试。
pub fn config_dir() -> PathBuf {
    if let Some(d) = std::env::var_os("PCSHARE_CONFIG_DIR") {
        return PathBuf::from(d);
    }
    directories::ProjectDirs::from("com", "pcshare", "PCShare")
        .map(|p| p.config_dir().to_path_buf())
        .unwrap_or_else(|| PathBuf::from(".pcshare"))
}

/// macOS“先下载再粘贴”模式的临时目录，每次启动清空。
pub fn staging_dir() -> PathBuf {
    config_dir().join("staging")
}

fn config_path() -> PathBuf {
    config_dir().join("config.json")
}

impl Config {
    pub fn load_or_create() -> Result<Config> {
        let path = config_path();
        let mut cfg: Config = match std::fs::read_to_string(&path) {
            Ok(s) => serde_json::from_str(&s).with_context(|| format!("解析配置失败: {}", path.display()))?,
            Err(_) => Config::default(),
        };
        let mut dirty = false;
        if cfg.private_key.is_empty() || cfg.public_key.is_empty() {
            let kp = snow::Builder::new(crate::proto::NOISE_PARAMS.parse()?).generate_keypair()?;
            cfg.private_key = hex::encode(kp.private);
            cfg.public_key = hex::encode(kp.public);
            dirty = true;
        }
        if cfg.device_name.trim().is_empty() {
            cfg.device_name = gethostname::gethostname().to_string_lossy().trim_end_matches(".local").to_string();
            dirty = true;
        }
        if dirty {
            cfg.save()?;
        }
        Ok(cfg)
    }

    pub fn save(&self) -> Result<()> {
        let path = config_path();
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(self)?)?;
        restrict_permissions(&tmp);
        std::fs::rename(&tmp, &path)?;
        Ok(())
    }

    pub fn is_trusted(&self, id: &str) -> bool {
        self.trusted.iter().any(|t| t.id == id)
    }
}

/// 配置文件包含私钥，仅允许当前用户读写。Windows 下用户配置目录默认只有本用户可访问。
fn restrict_permissions(_path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(_path, std::fs::Permissions::from_mode(0o600));
    }
}

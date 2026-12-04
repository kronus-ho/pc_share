//! 用 mDNS（Bonjour）在局域网内广播本机并发现其他设备。

use crate::net::Core;
use anyhow::Result;
use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

const SERVICE: &str = "_pcshare._tcp.local.";

pub fn start(core: Arc<Core>, port: u16) -> Result<ServiceDaemon> {
    let mdns = ServiceDaemon::new()?;
    let host: String = gethostname::gethostname()
        .to_string_lossy()
        .trim_end_matches(".local")
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' { c } else { '-' })
        .collect();
    let host = format!("{}.local.", if host.is_empty() { "pcshare" } else { &host });
    let instance = format!("pcshare-{}", &core.my_id[..12]);
    let mut props = HashMap::new();
    props.insert("id".to_string(), core.my_id.clone());
    props.insert("name".to_string(), core.my_name.chars().take(60).collect::<String>());
    props.insert("os".to_string(), std::env::consts::OS.to_string());
    props.insert("ver".to_string(), crate::proto::APP_VERSION.to_string());
    let info = ServiceInfo::new(SERVICE, &instance, &host, "", port, props)?.enable_addr_auto();
    mdns.register(info)?;

    let rx = mdns.browse(SERVICE)?;
    tokio::spawn(async move {
        // fullname -> 设备 id，用于处理下线事件。
        let mut names: HashMap<String, String> = HashMap::new();
        while let Ok(ev) = rx.recv_async().await {
            match ev {
                ServiceEvent::ServiceResolved(s) => {
                    let props = &s.txt_properties;
                    let Some(id) = props.get_property_val_str("id").map(str::to_string) else { continue };
                    if id == core.my_id || id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
                        continue;
                    }
                    let name = props.get_property_val_str("name").unwrap_or("未知设备").to_string();
                    let os = props.get_property_val_str("os").unwrap_or("").to_string();
                    let version: String = props.get_property_val_str("ver").unwrap_or("").chars().take(32).collect();
                    let mut addrs: Vec<SocketAddr> = s
                        .addresses
                        .iter()
                        .map(|a| a.to_ip_addr())
                        .filter(usable)
                        .map(|ip| SocketAddr::new(ip, s.port))
                        .collect();
                    addrs.sort_by_key(|a| !a.is_ipv4());
                    if addrs.is_empty() {
                        continue;
                    }
                    names.insert(s.fullname.clone(), id.clone());
                    core.on_discovered(id, name, os, version, addrs);
                }
                ServiceEvent::ServiceRemoved(_, fullname) => {
                    if let Some(id) = names.remove(&fullname) {
                        core.on_lost(&id);
                    }
                }
                _ => {}
            }
        }
    });
    Ok(mdns)
}

fn usable(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => !v4.is_loopback() && !v4.is_unspecified() && !v4.is_link_local(),
        // 链路本地 IPv6 需要 scope id 才能连，直接跳过。
        IpAddr::V6(v6) => !v6.is_loopback() && !v6.is_unspecified() && (v6.segments()[0] & 0xffc0) != 0xfe80,
    }
}

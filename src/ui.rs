//! egui 界面：设备列表、配对弹窗、待接收内容、传输进度、日志。

use crate::state::*;
use eframe::egui::{self, Color32, RichText};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc::UnboundedSender;

const GREEN: Color32 = Color32::from_rgb(60, 170, 90);
const RED: Color32 = Color32::from_rgb(210, 70, 70);

pub struct App {
    shared: Arc<Mutex<Shared>>,
    cmd: UnboundedSender<Command>,
    manual_addr: String,
}

impl App {
    pub fn new(cc: &eframe::CreationContext<'_>, shared: Arc<Mutex<Shared>>, cmd: UnboundedSender<Command>) -> Self {
        install_cjk_font(&cc.egui_ctx);
        App { shared, cmd, manual_addr: String::new() }
    }

    fn send(&self, c: Command) {
        let _ = self.cmd.send(c);
    }
}

/// 加载系统中文字体作为后备字体，避免中文显示成方块。
fn install_cjk_font(ctx: &egui::Context) {
    let candidates: &[&str] = if cfg!(windows) {
        &[r"C:\Windows\Fonts\msyh.ttc", r"C:\Windows\Fonts\msyh.ttf", r"C:\Windows\Fonts\simhei.ttf", r"C:\Windows\Fonts\simsun.ttc"]
    } else {
        &[
            "/System/Library/Fonts/PingFang.ttc",
            "/System/Library/Fonts/Hiragino Sans GB.ttc",
            "/System/Library/Fonts/STHeiti Medium.ttc",
            "/System/Library/Fonts/STHeiti Light.ttc",
            "/Library/Fonts/Arial Unicode.ttf",
            "/System/Library/Fonts/Supplemental/Arial Unicode.ttf",
        ]
    };
    let Some(bytes) = candidates.iter().find_map(|p| std::fs::read(p).ok()) else { return };
    let mut fonts = egui::FontDefinitions::default();
    fonts.font_data.insert("cjk".to_owned(), Arc::new(egui::FontData::from_owned(bytes)));
    for family in [egui::FontFamily::Proportional, egui::FontFamily::Monospace] {
        fonts.families.entry(family).or_default().push("cjk".to_owned());
    }
    ctx.set_fonts(fonts);
}

fn open_path(p: &Path) {
    let program = if cfg!(windows) { "explorer" } else { "open" };
    let _ = std::process::Command::new(program).arg(p).spawn();
}

fn os_label(os: &str) -> &str {
    match os {
        "windows" => "Windows",
        "macos" => "macOS",
        "linux" => "Linux",
        other => other,
    }
}

impl eframe::App for App {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        ui.ctx().request_repaint_after(Duration::from_millis(200));
        let shared = self.shared.clone();
        let mut s = shared.lock().unwrap();

        egui::Panel::top("top").show(ui, |ui| {
            ui.add_space(4.0);
            ui.horizontal(|ui| {
                ui.heading("PC Share");
                ui.label(format!("本机：{}", s.my_name));
                ui.label(RichText::new(format!("端口 {}", s.port)).weak());
                ui.label(RichText::new(format!("身份 {}", &s.my_id[..s.my_id.len().min(8)])).weak())
                    .on_hover_text("本机身份公钥的前 8 位");
            });
            ui.horizontal_wrapped(|ui| {
                let mut auto = s.auto_sync;
                if ui.checkbox(&mut auto, "复制后自动同步").changed() {
                    s.auto_sync = auto;
                    self.send(Command::SetAutoSync(auto));
                }
                if ui.button("发送当前剪贴板").clicked() {
                    self.send(Command::SendClipboardNow);
                }
                if cfg!(target_os = "macos") {
                    ui.separator();
                    let mut promise = s.mac_file_promise;
                    if ui
                        .checkbox(&mut promise, "实验：用文件承诺粘贴")
                        .on_hover_text("开启：Finder 粘贴时直接写入目标位置，不必等待。\n关闭：粘贴时先下载到临时目录再交给 Finder（大文件可能要粘贴两次）。\n修改后对下一次复制生效。")
                        .changed()
                    {
                        s.mac_file_promise = promise;
                        self.send(Command::SetMacFilePromise(promise));
                    }
                }
            });
            ui.add_space(4.0);
        });

        egui::Panel::bottom("logs").resizable(true).default_size(110.0).show(ui, |ui| {
            ui.label(RichText::new("日志").strong());
            egui::ScrollArea::vertical().auto_shrink([false, false]).show(ui, |ui| {
                for l in &s.logs {
                    ui.label(RichText::new(l).small());
                }
            });
        });

        egui::Panel::left("devices").resizable(true).default_size(270.0).show(ui, |ui| {
            egui::ScrollArea::vertical().show(ui, |ui| {
                ui.add_space(4.0);
                ui.label(RichText::new("局域网设备").strong());
                if s.peers.is_empty() {
                    ui.label(RichText::new("正在搜索…\n请确认两台电脑在同一局域网，并在防火墙提示时允许访问。").weak());
                }
                for (id, p) in &s.peers {
                    let trusted = s.trusted.iter().any(|(t, _)| t == id);
                    ui.horizontal(|ui| {
                        ui.label(format!("{}  ({})", p.name, os_label(&p.os)));
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            if let Some(c) = s.connected.get(id) {
                                ui.label(RichText::new("● 已连接").color(GREEN))
                                    .on_hover_text(format!("{} · {} · {}", c.name, os_label(&c.os), c.addr));
                            } else if trusted {
                                if ui.button("连接").clicked() {
                                    self.send(Command::Connect { peer_id: id.clone() });
                                }
                            } else if ui.button("配对").clicked() {
                                self.send(Command::Connect { peer_id: id.clone() });
                            }
                        });
                    });
                }

                ui.add_space(8.0);
                ui.label(RichText::new("按 IP 连接").strong());
                ui.horizontal(|ui| {
                    ui.add(egui::TextEdit::singleline(&mut self.manual_addr).hint_text("192.168.1.20").desired_width(150.0));
                    if ui.button("连接").clicked() && !self.manual_addr.trim().is_empty() {
                        self.send(Command::ConnectAddr { addr: self.manual_addr.clone() });
                    }
                });

                ui.add_space(8.0);
                ui.label(RichText::new("已配对设备").strong());
                if s.trusted.is_empty() {
                    ui.label(RichText::new("暂无").weak());
                }
                for (id, name) in &s.trusted {
                    ui.horizontal(|ui| {
                        let dot = if s.connected.contains_key(id) {
                            RichText::new("●").color(GREEN)
                        } else {
                            RichText::new("○").weak()
                        };
                        ui.label(dot);
                        ui.label(name);
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            if ui.small_button("取消配对").clicked() {
                                self.send(Command::Unpair { peer_id: id.clone() });
                            }
                        });
                    });
                }
            });
        });

        egui::CentralPanel::default().show(ui, |ui| {
            if let Some(r) = s.remote.clone() {
                ui.group(|ui| {
                    ui.set_width(ui.available_width());
                    ui.horizontal_wrapped(|ui| {
                        ui.label(RichText::new(format!("{} 最近复制了", r.peer_name)).strong());
                        ui.label(&r.desc);
                    });
                    ui.horizontal_wrapped(|ui| {
                        ui.label(RichText::new("在资源管理器 / Finder 里直接粘贴，或者：").weak());
                        let label = if r.is_image { "保存到文件夹…" } else { "粘贴到文件夹…" };
                        if ui.button(label).clicked() {
                            let picked = rfd::FileDialog::new().set_directory(&s.recv_dir).pick_folder();
                            if let Some(dest) = picked {
                                self.send(Command::PullToFolder { peer_id: r.peer_id.clone(), id: r.id, dest });
                            }
                        }
                    });
                });
                ui.add_space(8.0);
            }

            ui.horizontal(|ui| {
                ui.label(RichText::new("传输").strong());
                if s.transfers.iter().any(|t| t.status != Status::Running) && ui.small_button("清除已结束").clicked() {
                    s.transfers.retain(|t| t.status == Status::Running);
                }
            });
            if s.transfers.is_empty() {
                ui.label(
                    RichText::new(
                        "在一台电脑上复制（Ctrl+C / ⌘C）文本、图片、文件或文件夹，在另一台电脑上粘贴（Ctrl+V / ⌘V）。\n\
                         复制时只通知对方，粘贴时才开始传输，进度显示在这里。",
                    )
                    .weak(),
                );
            }
            egui::ScrollArea::vertical().auto_shrink([false, false]).show(ui, |ui| {
                for t in s.transfers.iter().rev() {
                    ui.group(|ui| {
                        ui.set_width(ui.available_width());
                        let arrow = match t.dir {
                            Direction::Send => format!("↑ 发送到 {}", t.peer_name),
                            Direction::Recv => format!("↓ 来自 {}", t.peer_name),
                        };
                        ui.horizontal(|ui| {
                            ui.label(RichText::new(arrow).strong());
                            ui.label(&t.title);
                        });
                        let frac = if t.total == 0 { 1.0 } else { t.done as f32 / t.total as f32 };
                        let text = format!(
                            "{} / {}    {}/s",
                            human_bytes(t.done),
                            human_bytes(t.total),
                            human_bytes(t.speed() as u64)
                        );
                        ui.add(egui::ProgressBar::new(frac.clamp(0.0, 1.0)).text(text));
                        ui.horizontal(|ui| match &t.status {
                            Status::Running => {
                                ui.label("传输中");
                                if ui.small_button("取消").clicked() {
                                    self.send(Command::Cancel { peer_id: t.peer_id.clone(), id: t.id, dir: t.dir });
                                }
                            }
                            Status::Done => {
                                ui.label(RichText::new("完成").color(GREEN));
                                if let Some(loc) = &t.location {
                                    if ui.small_button("打开所在文件夹").clicked() {
                                        open_path(loc);
                                    }
                                }
                            }
                            Status::Failed(e) => {
                                ui.label(RichText::new(format!("失败：{e}")).color(RED));
                            }
                            Status::Cancelled(r) => {
                                ui.label(RichText::new(format!("已取消：{r}")).weak());
                            }
                        });
                    });
                }
            });
        });

        // 配对弹窗：两边显示相同的 6 位数字，用户确认一致后才建立信任。
        for p in &s.prompts {
            egui::Window::new("设备配对")
                .id(egui::Id::unique(("pair", p.conn_id)))
                .collapsible(false)
                .resizable(false)
                .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
                .show(ui.ctx(), |ui| {
                    ui.vertical_centered(|ui| {
                        ui.label(format!("与 “{}”（{}）配对", p.peer_name, p.addr.ip()));
                        ui.add_space(6.0);
                        ui.label("请确认对方屏幕上显示的数字与下面一致：");
                        ui.add_space(6.0);
                        ui.label(RichText::new(&p.code).size(40.0).strong().monospace());
                        ui.add_space(10.0);
                        if p.waiting {
                            ui.spinner();
                            ui.label("已确认，等待对方确认…");
                        } else {
                            ui.horizontal(|ui| {
                                if ui.button(RichText::new("数字一致，配对").color(GREEN)).clicked() {
                                    self.send(Command::PairReply { conn_id: p.conn_id, accept: true });
                                }
                                if ui.button("不一致，拒绝").clicked() {
                                    self.send(Command::PairReply { conn_id: p.conn_id, accept: false });
                                }
                            });
                        }
                    });
                });
        }
    }
}

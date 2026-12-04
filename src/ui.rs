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
    shown_health: Option<Health>,
    shown_title: String,
    told_hidden: bool,
}

impl App {
    pub fn new(
        cc: &eframe::CreationContext<'_>,
        shared: Arc<Mutex<Shared>>,
        cmd: UnboundedSender<Command>,
        quit: crate::tray::QuitFn,
    ) -> Self {
        install_cjk_font(&cc.egui_ctx);
        crate::tray::start(&cc.egui_ctx, shared.clone(), quit);
        App { shared, cmd, manual_addr: String::new(), shown_health: None, shown_title: String::new(), told_hidden: false }
    }

    fn send(&self, c: Command) {
        let _ = self.cmd.send(c);
    }
}

pub fn window_icon(h: Health) -> egui::IconData {
    const SIZE: u32 = 64;
    egui::IconData { rgba: crate::tray::icon_rgba(h, SIZE), width: SIZE, height: SIZE }
}

fn health_color(h: Health) -> Color32 {
    let [r, g, b] = crate::tray::color(h);
    Color32::from_rgb(r, g, b)
}

/// 页面最上方：程序名 + 醒目的版本号徽标，下面是本机信息（名称、系统、IP、端口、身份）。
fn local_info_card(ui: &mut egui::Ui, s: &Shared) {
    let accent = Color32::from_rgb(52, 120, 220);
    ui.horizontal(|ui| {
        ui.label(RichText::new("PC Share").size(24.0).strong());
        egui::Frame::new()
            .fill(accent)
            .corner_radius(10.0)
            .inner_margin(egui::Margin::symmetric(10, 3))
            .show(ui, |ui| {
                ui.label(RichText::new(format!("v{}", crate::proto::APP_VERSION)).size(17.0).strong().color(Color32::WHITE));
            })
            .response
            .on_hover_text("两台电脑必须使用相同版本才能连接");
    });
    ui.add_space(2.0);
    egui::Frame::new()
        .fill(ui.visuals().faint_bg_color)
        .stroke(egui::Stroke::new(1.0, ui.visuals().widgets.noninteractive.bg_stroke.color))
        .corner_radius(6.0)
        .inner_margin(egui::Margin::symmetric(10, 6))
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            egui::Grid::new("local_info").num_columns(4).spacing([8.0, 4.0]).show(ui, |ui| {
                let key = |ui: &mut egui::Ui, k: &str| {
                    ui.label(RichText::new(k).weak());
                };
                key(ui, "本机");
                ui.label(RichText::new(&s.my_name).strong());
                key(ui, "系统");
                ui.label(RichText::new(format!("{} {}", os_label(std::env::consts::OS), std::env::consts::ARCH)).strong());
                ui.end_row();

                key(ui, "端口");
                ui.label(RichText::new(s.port.to_string()).strong());
                key(ui, "身份");
                ui.label(RichText::new(&s.my_id[..s.my_id.len().min(8)]).strong().monospace())
                    .on_hover_text(format!("本机身份公钥：{}", s.my_id));
                ui.end_row();
            });
            ui.horizontal_wrapped(|ui| {
                ui.label(RichText::new("IP").weak());
                if s.my_ips.is_empty() {
                    ui.label(RichText::new("未检测到局域网地址").color(RED));
                }
                for ip in &s.my_ips {
                    ui.label(RichText::new(ip).strong().monospace());
                }
            });
        });
}

/// 页面顶部的连接状态条：大圆点 + 状态文字，每台已配对设备一行。
fn status_banner(ui: &mut egui::Ui, sum: &LinkSummary, cmd: &UnboundedSender<Command>) {
    let col = health_color(sum.health);
    let bg = Color32::from_rgba_unmultiplied(col.r(), col.g(), col.b(), 28);
    egui::Frame::new()
        .fill(bg)
        .stroke(egui::Stroke::new(1.5, col))
        .corner_radius(8.0)
        .inner_margin(egui::Margin::symmetric(12, 8))
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal(|ui| {
                let (rect, _) = ui.allocate_exact_size(egui::vec2(22.0, 22.0), egui::Sense::hover());
                ui.painter().circle_filled(rect.center(), 10.0, col);
                if sum.health == Health::Good {
                    // 正常时圆点外加一圈“呼吸”光环，一眼能看出连接是活的。
                    let t = ui.input(|i| i.time) as f32;
                    let a = ((t * 2.0).sin() * 0.5 + 0.5) * 120.0;
                    ui.painter().circle_stroke(
                        rect.center(),
                        10.5 + (t * 2.0).sin().abs() * 1.5,
                        egui::Stroke::new(2.0, Color32::from_rgba_unmultiplied(col.r(), col.g(), col.b(), a as u8)),
                    );
                }
                ui.label(RichText::new(&sum.text).size(18.0).strong().color(col));
                if sum.links.iter().any(|l| l.health == Health::Down) {
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("立即重连").clicked() {
                            let _ = cmd.send(Command::ReconnectNow);
                        }
                    });
                }
            });
            if sum.health == Health::NoPeers {
                ui.label(RichText::new("在左侧“局域网设备”里点对方的“配对”，配对后会一直保持连接。").weak());
            }
            for l in &sum.links {
                ui.horizontal_wrapped(|ui| {
                    ui.add_space(30.0);
                    ui.label(RichText::new("●").color(health_color(l.health)));
                    ui.label(RichText::new(&l.name).strong());
                    ui.label(RichText::new(&l.detail).weak());
                });
            }
        });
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

impl eframe::App for App {
    fn ui(&mut self, ui: &mut egui::Ui, frame: &mut eframe::Frame) {
        ui.ctx().request_repaint_after(Duration::from_millis(200));
        crate::tray::set_main_window(frame);
        let shared = self.shared.clone();
        let mut s = shared.lock().unwrap();
        let summary = s.link_summary();

        // 关闭窗口时缩到托盘，继续保持连接；从托盘菜单退出。
        if ui.ctx().input(|i| i.viewport().close_requested()) && crate::tray::available() {
            ui.ctx().send_viewport_cmd(egui::ViewportCommand::CancelClose);
            crate::tray::hide_window();
            if !self.told_hidden {
                self.told_hidden = true;
                let place = if cfg!(target_os = "macos") { "菜单栏" } else { "任务栏右下角" };
                s.log(format!("窗口已隐藏，程序仍在后台保持连接。点{place}的 PC Share 图标可以重新打开或退出"));
            }
        }

        // 窗口标题和任务栏图标也跟着连接状态变。
        let title = format!("PC Share v{} — {}", crate::proto::APP_VERSION, summary.text);
        if title != self.shown_title {
            ui.ctx().send_viewport_cmd(egui::ViewportCommand::Title(title.clone()));
            self.shown_title = title;
        }
        if self.shown_health != Some(summary.health) {
            ui.ctx().send_viewport_cmd(egui::ViewportCommand::Icon(Some(Arc::new(window_icon(summary.health)))));
            self.shown_health = Some(summary.health);
        }

        egui::Panel::top("top").show(ui, |ui| {
            ui.add_space(6.0);
            local_info_card(ui, &s);
            ui.add_space(4.0);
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
            status_banner(ui, &summary, &self.cmd);
            ui.add_space(6.0);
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
                        ui.vertical(|ui| {
                            ui.label(format!("{}  ({})", p.name, os_label(&p.os)));
                            // 0.0.2 及更早的版本不广播版本号。
                            let (ver, same) = if p.version.is_empty() {
                                ("0.0.2 或更早的版本，需要更新".to_string(), false)
                            } else if p.version == crate::proto::APP_VERSION {
                                (format!("v{}", p.version), true)
                            } else {
                                (format!("v{}，与本机 v{} 不同，需要更新", p.version, crate::proto::APP_VERSION), false)
                            };
                            let ver_text = RichText::new(ver).small();
                            ui.label(if same { ver_text.weak() } else { ver_text.color(RED) });
                        });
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
                        let h = summary.links.iter().find(|l| &l.id == id).map_or(Health::Down, |l| l.health);
                        ui.label(RichText::new("●").color(health_color(h)));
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

use crate::{SyncOptions, background};
use anyhow::{Context, Result};
use eframe::egui::{self, RichText};
use nice_sync::mesh::{self, MeshStatus};
use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::mpsc::{self, Receiver, TryRecvError},
    time::{Duration, Instant},
};

pub fn run(state: PathBuf) -> Result<()> {
    let state = std::path::absolute(state)?;
    let runtime = tokio::runtime::Handle::current();
    eframe::run_native(
        "Nice Sync",
        eframe::NativeOptions {
            viewport: egui::ViewportBuilder::default()
                .with_inner_size([960.0, 680.0])
                .with_min_inner_size([530.0, 420.0]),
            ..Default::default()
        },
        Box::new(move |creation| {
            let mut style = (*creation.egui_ctx.style()).clone();
            style.visuals = egui::Visuals::dark();
            style.spacing.item_spacing = egui::vec2(12.0, 10.0);
            creation.egui_ctx.set_style(style);
            Ok(Box::new(Desktop::new(state, runtime)))
        }),
    )
    .map_err(|error| anyhow::anyhow!("could not open Nice Sync: {error}"))
}

#[derive(Clone, Copy, PartialEq)]
enum Tab {
    Network,
    Policy,
    Messages,
}

enum Action {
    Init(String, String, String),
    Join(String, String),
    Start,
    Stop,
    Invite(String),
    Save(String, String),
    Pause(String, String),
    Message(String),
    Mount(String, String),
}

enum Outcome {
    Notice(&'static str),
    Invitation(String, Option<qrcode::QrCode>),
    Saved,
}

async fn execute(state: &Path, action: Action) -> Result<Outcome> {
    let address = |text: String| -> Result<Option<SocketAddr>> {
        let text = text.trim();
        if text.is_empty() {
            Ok(None)
        } else {
            Ok(Some(
                text.parse().context("Адрес должен иметь вид IP:порт")?,
            ))
        }
    };
    Ok(match action {
        Action::Init(network, device, direct) => {
            mesh::init(state, network, device, address(direct)?)?;
            Outcome::Notice("Сеть создана. Запустите обмен, чтобы приглашать устройства.")
        }
        Action::Join(code, direct) => {
            mesh::join(state, &code, address(direct)?).await?;
            Outcome::Notice("Устройство подключено. Запустите обмен.")
        }
        Action::Start => {
            let options = SyncOptions {
                every: Some(2),
                ..SyncOptions::default()
            };
            background::start(state, &options)?;
            Outcome::Notice("Фоновый обмен запущен.")
        }
        Action::Stop => {
            background::stop(state)?;
            Outcome::Notice("Фоновый обмен остановлен.")
        }
        Action::Invite(name) => {
            let code = mesh::invite(state, name)?;
            let qr = qrcode::QrCode::new(code.as_bytes()).ok();
            Outcome::Invitation(code, qr)
        }
        Action::Save(original, source) => {
            mesh::save_draft(state, &original, &source)?;
            Outcome::Saved
        }
        Action::Pause(first, second) => {
            mesh::pause_pair(state, &first, &second)?;
            Outcome::Notice("Новая политика убирает передачу файлов между выбранными устройствами.")
        }
        Action::Message(text) => {
            mesh::message(state, text)?;
            Outcome::Notice("Сообщение добавлено к ближайшему обмену.")
        }
        Action::Mount(folder, path) => {
            mesh::mount(state, folder, Path::new(&path))?;
            Outcome::Notice("Локальная папка подтверждена.")
        }
    })
}

struct Desktop {
    state: PathBuf,
    runtime: tokio::runtime::Handle,
    pending: Option<Receiver<Result<Outcome>>>,
    last_poll: Instant,
    status: Option<MeshStatus>,
    running: bool,
    notice: String,
    status_error: String,
    tab: Tab,
    network: String,
    device: String,
    direct: String,
    join_code: String,
    invite_name: String,
    invitation: Option<(String, Option<qrcode::QrCode>, Instant)>,
    first: String,
    second: String,
    folder: String,
    folder_path: String,
    original: String,
    policy: String,
    policy_loaded: bool,
    message: String,
}

impl Desktop {
    fn new(state: PathBuf, runtime: tokio::runtime::Handle) -> Self {
        Self {
            state,
            runtime,
            pending: None,
            last_poll: Instant::now(),
            status: None,
            running: false,
            notice: String::new(),
            status_error: String::new(),
            tab: Tab::Network,
            network: String::new(),
            device: String::new(),
            direct: String::new(),
            join_code: String::new(),
            invite_name: String::new(),
            invitation: None,
            first: String::new(),
            second: String::new(),
            folder: String::new(),
            folder_path: String::new(),
            original: String::new(),
            policy: String::new(),
            policy_loaded: false,
            message: String::new(),
        }
        .initial_snapshot()
    }

    fn initial_snapshot(mut self) -> Self {
        self.refresh();
        self
    }

    fn refresh(&mut self) {
        self.last_poll = Instant::now();
        let result = (|| -> Result<()> {
            if mesh::configured(&self.state) {
                self.status = Some(mesh::snapshot(&self.state)?);
                self.running = background::snapshot(&self.state)?.phase == "mesh";
                if self.tab == Tab::Policy && self.policy == self.original {
                    self.reload_policy()?;
                }
            }
            Ok(())
        })();
        self.status_error = result
            .err()
            .map(|error| format!("{error:#}"))
            .unwrap_or_default();
    }

    fn reload_policy(&mut self) -> Result<()> {
        let path = mesh::draft(&self.state)?;
        self.original = fs::read_to_string(path)?;
        self.policy.clone_from(&self.original);
        self.policy_loaded = true;
        Ok(())
    }

    fn request(&mut self, ctx: &egui::Context, action: Action) {
        let (sender, receiver) = mpsc::channel();
        let state = self.state.clone();
        let ctx = ctx.clone();
        self.pending = Some(receiver);
        self.notice.clear();
        self.runtime.spawn(async move {
            let _ = sender.send(execute(&state, action).await);
            ctx.request_repaint();
        });
    }

    fn poll(&mut self) {
        if let Some(receiver) = &self.pending {
            let result = match receiver.try_recv() {
                Ok(result) => Some(result),
                Err(TryRecvError::Disconnected) => Some(Err(anyhow::anyhow!("Операция прервана"))),
                Err(TryRecvError::Empty) => None,
            };
            if let Some(result) = result {
                self.pending = None;
                match result {
                    Ok(Outcome::Notice(notice)) => self.notice = notice.into(),
                    Ok(Outcome::Invitation(code, qr)) => {
                        self.invitation = Some((code, qr, Instant::now()));
                    }
                    Ok(Outcome::Saved) => {
                        self.original.clone_from(&self.policy);
                        self.notice = "Конфиг сохранён и готов к обмену.".into();
                    }
                    Err(error) => self.notice = format!("{error:#}"),
                }
                self.refresh();
            }
        }
        if self.last_poll.elapsed() >= Duration::from_secs(1) {
            self.refresh();
        }
        if self
            .invitation
            .as_ref()
            .is_some_and(|(_, _, time)| time.elapsed() >= Duration::from_secs(900))
        {
            self.invitation = None;
        }
    }

    fn onboarding(&mut self, ui: &mut egui::Ui) -> Option<Action> {
        ui.heading("Подключение");
        ui.label("Локальный адрес этого устройства (необязательно)");
        ui.add(egui::TextEdit::singleline(&mut self.direct).hint_text("IP:порт"));
        ui.add_space(16.0);
        ui.heading("Создать сеть");
        ui.add(egui::TextEdit::singleline(&mut self.network).hint_text("Имя сети"));
        ui.add(egui::TextEdit::singleline(&mut self.device).hint_text("Имя устройства"));
        if ui
            .add_enabled(
                !self.network.trim().is_empty() && !self.device.trim().is_empty(),
                egui::Button::new("Создать"),
            )
            .clicked()
        {
            return Some(Action::Init(
                self.network.trim().into(),
                self.device.trim().into(),
                self.direct.clone(),
            ));
        }
        ui.separator();
        ui.heading("Войти в сеть");
        ui.add(
            egui::TextEdit::singleline(&mut self.join_code)
                .password(true)
                .hint_text("Код NSM1"),
        );
        if ui
            .add_enabled(
                !self.join_code.trim().is_empty(),
                egui::Button::new("Подключиться"),
            )
            .clicked()
        {
            return Some(Action::Join(self.join_code.clone(), self.direct.clone()));
        }
        None
    }

    fn network(&mut self, ui: &mut egui::Ui) -> Option<Action> {
        let status = self.status.as_ref()?;
        ui.heading("Устройства");
        for (name, member) in &status.members {
            if member.key == status.device {
                ui.label(format!("{name} · это устройство"));
            } else {
                ui.label(name);
            }
        }
        ui.separator();
        ui.heading("Приглашение");
        let invite = ui
            .horizontal(|ui| {
                ui.add(
                    egui::TextEdit::singleline(&mut self.invite_name)
                        .hint_text("Имя нового устройства"),
                );
                ui.add_enabled(
                    self.running && !self.invite_name.trim().is_empty(),
                    egui::Button::new("Выдать приглашение"),
                )
                .clicked()
            })
            .inner;
        if invite {
            return Some(Action::Invite(self.invite_name.trim().into()));
        }
        if let Some((code, qr, issued)) = &self.invitation {
            self.running.then(|| {
                ui.label(format!(
                    "Действует ещё {} мин.",
                    (900u64.saturating_sub(issued.elapsed().as_secs())).div_ceil(60)
                ));
            });
            if ui.button("Скопировать код").clicked() {
                ui.ctx().copy_text(code.clone());
            }
            if let Some(qr) = qr {
                draw_qr(ui, qr);
            }
        }
        ui.separator();
        ui.heading("Остановить обмен файлами между устройствами");
        ui.horizontal_wrapped(|ui| {
            select_peer(ui, "first", &mut self.first, status);
            select_peer(ui, "second", &mut self.second, status);
            ui.add_enabled(
                self.first != self.second
                    && status.members.contains_key(&self.first)
                    && status.members.contains_key(&self.second)
                    && !status.conflict,
                egui::Button::new("Убрать направления"),
            )
            .clicked()
            .then(|| Action::Pause(self.first.clone(), self.second.clone()))
        })
        .inner
        .or_else(|| {
            if !status.folders.is_empty() {
                ui.separator();
                ui.heading("Файлы");
                for (folder, progress) in &status.folders {
                    ui.label(format!(
                        "{folder} · {} / {}",
                        progress.completed_files, progress.total_files
                    ));
                    if let Some(error) = &progress.error {
                        ui.small(error);
                    }
                }
            }
            None
        })
    }

    fn policy(&mut self, ui: &mut egui::Ui) -> Option<Action> {
        ui.heading("Общий конфиг");
        if self.status.as_ref().is_some_and(|status| status.conflict) {
            ui.colored_label(
                egui::Color32::LIGHT_RED,
                "Есть независимые редакции. Объедините их через mesh publish --base.",
            );
        }
        if self.policy_loaded {
            ui.add(
                egui::TextEdit::multiline(&mut self.policy)
                    .code_editor()
                    .desired_rows(14)
                    .desired_width(f32::INFINITY),
            );
            let buttons = ui
                .horizontal(|ui| {
                    let changed = self.policy != self.original;
                    let save = ui
                        .add_enabled(changed, egui::Button::new("Сохранить и отправить"))
                        .clicked();
                    let load = ui
                        .add_enabled(changed, egui::Button::new("Загрузить с диска"))
                        .clicked();
                    (save, load)
                })
                .inner;
            if buttons.0 {
                return Some(Action::Save(self.original.clone(), self.policy.clone()));
            }
            if buttons.1
                && let Err(error) = self.reload_policy()
            {
                self.notice = format!("{error:#}");
            }
        }
        ui.separator();
        ui.heading("Подтверждённая папка");
        ui.add(egui::TextEdit::singleline(&mut self.folder).hint_text("Имя папки в конфиге"));
        ui.add(
            egui::TextEdit::singleline(&mut self.folder_path)
                .hint_text("Абсолютный путь на этом устройстве")
                .desired_width(400.0),
        );
        ui.add_enabled(
            !self.folder.trim().is_empty() && !self.folder_path.trim().is_empty(),
            egui::Button::new("Подтвердить путь"),
        )
        .clicked()
        .then(|| Action::Mount(self.folder.trim().into(), self.folder_path.trim().into()))
    }

    fn messages(&mut self, ui: &mut egui::Ui) -> Option<Action> {
        ui.heading("Сообщения сети");
        ui.add(
            egui::TextEdit::multiline(&mut self.message)
                .hint_text("Сообщение всем участникам")
                .desired_width(f32::INFINITY),
        );
        if ui
            .add_enabled(
                !self.message.trim().is_empty(),
                egui::Button::new("Отправить"),
            )
            .clicked()
        {
            return Some(Action::Message(std::mem::take(&mut self.message)));
        }
        if let Some(status) = &self.status {
            for message in &status.messages {
                let author = status
                    .members
                    .iter()
                    .find(|(_, member)| member.key == message.author)
                    .map(|(name, _)| name.as_str())
                    .unwrap_or("Бывший участник");
                ui.separator();
                ui.strong(author);
                ui.label(&message.text);
            }
        }
        None
    }
}

impl eframe::App for Desktop {
    fn update(&mut self, ctx: &egui::Context, _: &mut eframe::Frame) {
        self.poll();
        ctx.request_repaint_after(Duration::from_secs(1));
        egui::TopBottomPanel::top("navigation").show(ctx, |ui| {
            ui.horizontal_wrapped(|ui| {
                ui.label(RichText::new("Nice Sync").size(23.0).strong());
                if let Some(status) = &self.status {
                    ui.label(&status.network);
                    ui.separator();
                    let label = if self.running {
                        "Остановить обмен"
                    } else {
                        "Запустить обмен"
                    };
                    if ui
                        .add_enabled(self.pending.is_none(), egui::Button::new(label))
                        .clicked()
                    {
                        self.request(
                            ctx,
                            if self.running {
                                Action::Stop
                            } else {
                                Action::Start
                            },
                        );
                    }
                }
            });
            if self.status.is_some() {
                let previous = self.tab;
                ui.horizontal(|ui| {
                    ui.selectable_value(&mut self.tab, Tab::Network, "Сеть");
                    ui.selectable_value(&mut self.tab, Tab::Policy, "Конфиг");
                    ui.selectable_value(&mut self.tab, Tab::Messages, "Сообщения");
                });
                if self.tab != previous {
                    self.refresh();
                }
            }
        });
        egui::TopBottomPanel::bottom("status").show(ctx, |ui| {
            if !self.status_error.is_empty() {
                ui.colored_label(egui::Color32::LIGHT_RED, &self.status_error);
            }
            if self.pending.is_some() {
                ui.spinner();
            } else if !self.notice.is_empty() {
                ui.label(&self.notice);
            }
        });
        egui::CentralPanel::default().show(ctx, |ui| {
            egui::ScrollArea::vertical().show(ui, |ui| {
                ui.add_enabled_ui(self.pending.is_none(), |ui| {
                    let action = if self.status.is_none() {
                        self.onboarding(ui)
                    } else {
                        match self.tab {
                            Tab::Network => self.network(ui),
                            Tab::Policy => self.policy(ui),
                            Tab::Messages => self.messages(ui),
                        }
                    };
                    if let Some(action) = action {
                        self.request(ctx, action);
                    }
                });
            });
        });
    }
}

fn select_peer(ui: &mut egui::Ui, id: &str, choice: &mut String, status: &MeshStatus) {
    let label = if choice.is_empty() {
        "Устройство"
    } else {
        choice.as_str()
    };
    egui::ComboBox::from_id_salt(id)
        .selected_text(label)
        .show_ui(ui, |ui| {
            for name in status.members.keys() {
                ui.selectable_value(choice, name.clone(), name);
            }
        });
}

fn draw_qr(ui: &mut egui::Ui, code: &qrcode::QrCode) {
    let total = (code.width() + 8) as f32;
    let scale = (ui.available_width().min(360.0) / total).floor().max(1.0);
    let (area, _) = ui.allocate_exact_size(egui::Vec2::splat(total * scale), egui::Sense::hover());
    ui.painter().rect_filled(area, 0.0, egui::Color32::WHITE);
    for y in 0..code.width() {
        for x in 0..code.width() {
            if code[(x, y)] == qrcode::Color::Dark {
                let min = area.min + egui::vec2((x + 4) as f32 * scale, (y + 4) as f32 * scale);
                let pixel = egui::Rect::from_min_size(min, egui::Vec2::splat(scale));
                ui.painter().rect_filled(pixel, 0.0, egui::Color32::BLACK);
            }
        }
    }
}

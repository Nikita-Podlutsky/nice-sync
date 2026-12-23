use super::super::{Settings, wrap_text};
use super::*;
use nice_sync::mesh::{self, MeshStatus};
use std::time::Instant;

pub(in crate::terminal) enum Action {
    Start,
    Stop,
    Invite,
    Pair,
    Edit(Option<String>),
    Update,
    Pause,
    Revoke,
    Settings(usize),
    Quit,
}

#[derive(Default)]
pub(in crate::terminal) struct Page {
    tab: usize,
    focus: usize,
    resume: Option<Browser>,
}
const TABS: [&str; 8] = [
    "Обзор",
    "Устройства",
    "Файлы",
    "Конфиг",
    "Настройки",
    "Чаты",
    "Обновить",
    "Выход",
];
const DIM: Color = rgb(120, 119, 115);

pub(in crate::terminal) fn pair_receive(state: &Path) -> Result<()> {
    let suggested = std::net::UdpSocket::bind("0.0.0.0:0")
        .and_then(|s| {
            s.connect("192.0.2.1:9")?;
            s.local_addr()
        })
        .map(|a| a.ip().to_string())
        .unwrap_or_default();
    let ip = super::super::prompt(&format!(
        "IPv4 этого устройства в LAN или VPN [{suggested}]"
    ))?;
    let ip = if ip.is_empty() { suggested } else { ip }.parse()?;
    tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(async {
        let receiver=mesh::Receiver::open(ip).await?;
        println!("На другом устройстве откройте «Устройства» → «По коду».\nКод действует 5 минут. Esc — отменить.");
        crate::show_invitation(&receiver.code(),true)?;
        struct Restore;
        impl Drop for Restore{fn drop(&mut self){let _=terminal::disable_raw_mode();}}
        terminal::enable_raw_mode()?;
        let _restore=Restore;
        let wait=tokio::time::timeout(Duration::from_secs(300),receiver.receive(state));
        tokio::pin!(wait);
        loop {
            tokio::select!{
                result=&mut wait=>{result.map_err(|_|anyhow::anyhow!("Срок кода истёк"))??;return Ok(());}
                _=tokio::time::sleep(Duration::from_millis(100))=>{
                    if event::poll(Duration::ZERO)? && let Event::Key(k)=event::read()? && k.code==KeyCode::Esc{return Ok(())}
                }
            }
        }
    })
    })
}

impl Frame {
    fn button(&mut self, x: u16, y: u16, width: u16, text: &str, on: bool) -> Result<()> {
        self.background = if on { ACCENT } else { rgb(32, 31, 30) };
        self.line(x, y, width, TEXT, &" ".repeat(width as usize))?;
        self.line(
            x,
            y,
            width,
            if on { DARK } else { TEXT },
            &format!(" {text}"),
        )?;
        self.background = DARK;
        Ok(())
    }
    fn rule(&mut self, y: u16) -> Result<()> {
        self.line(
            2,
            y,
            self.width,
            FOCUS,
            &"─".repeat(self.width.saturating_sub(4) as usize),
        )
    }
    fn shell(
        &mut self,
        status: &MeshStatus,
        page: &Page,
        run: bool,
    ) -> Result<Vec<(u16, u16, usize)>> {
        let w = self.width;
        self.line(2, 0, 14, ACCENT, "▞▞ NICE SYNC")?;
        self.line(17, 0, w.saturating_sub(35), TEXT, &status.network)?;
        self.line(
            w.saturating_sub(17),
            0,
            16,
            if run { GREEN } else { MUTED },
            if run {
                "● Обмен включён"
            } else {
                "○ Обмен на паузе"
            },
        )?;
        let mut tabs = Vec::new();
        let mut x = 1;
        for (i, title) in TABS.iter().enumerate() {
            let label = if w >= 75 || page.tab == i {
                format!(" {title} ")
            } else {
                format!(" {} ", i + 1)
            };
            let width = label.chars().count() as u16;
            self.background = if i == page.tab { ACCENT } else { DARK };
            self.line(
                x,
                2,
                width,
                if i == page.tab { DARK } else { MUTED },
                &label,
            )?;
            self.background = DARK;
            tabs.push((x, x + width, i));
            x += width + u16::from(w >= 85);
        }
        self.rule(3)?;
        Ok(tabs)
    }
}

#[derive(Default)]
struct Browser {
    host: String,
    parts: Vec<String>,
    previous: Vec<usize>,
    view: Option<mesh::Listing>,
    error: String,
    loading: Option<std::sync::mpsc::Receiver<Result<mesh::Listing>>>,
    details: bool,
}
impl Browser {
    fn path(&self, focus: usize, key: char) -> Result<String> {
        let list = self
            .view
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Сначала откройте каталог"))?;
        let mut path = list.path.clone();
        let drives = path == "Диски";
        if key != 'p'
            && let Some(row) = list.children.get(focus)
            && (key != 'e' || row.directory)
        {
            if drives {
                path = row.name.clone();
            } else {
                // Use the remote OS convention even when browsing from another OS.
                let separator = if path.starts_with('/') { '/' } else { '\\' };
                if !path.ends_with(separator) {
                    path.push(separator);
                }
                path.push_str(&row.name);
            }
        }
        ensure!(path != "Диски", "Выберите диск");
        if key == 'e' {
            return Ok(format!(
                "{}: {}",
                serde_json::to_string(&self.host)?,
                serde_json::to_string(&path)?
            ));
        }
        Ok(path)
    }
    fn load(&mut self, state: &Path) {
        let (send, recv) = std::sync::mpsc::channel();
        let (root, host, parts) = (state.to_owned(), self.host.clone(), self.parts.clone());
        self.view = None;
        self.error.clear();
        self.details = false;
        self.loading = Some(recv);
        std::thread::spawn(move || {
            let _ = send.send(mesh::remote_list(&root, &host, parts));
        });
    }
    fn poll(&mut self) {
        if let Some(rx) = &self.loading
            && let Ok(result) = rx.try_recv()
        {
            match result {
                Ok(list) => self.view = Some(list),
                Err(e) => self.error = format!("{e:#}"),
            }
            self.loading = None;
        }
    }
    fn back(&mut self, state: &Path, focus: &mut usize) {
        if self.details {
            self.details = false;
            return;
        }
        *focus = self.previous.pop().unwrap_or(0);
        if self.parts.pop().is_none() {
            *self = Self::default()
        } else {
            self.load(state)
        }
    }
    fn enter(&mut self, state: &Path, focus: &mut usize) {
        if self.details || !self.error.is_empty() {
            self.back(state, focus);
            return;
        }
        if let Some(list) = &self.view {
            if let Some(row) = list.children.get(*focus) {
                if row.directory {
                    self.previous.push(*focus);
                    self.parts.push(row.name.clone());
                    *focus = 0;
                    self.load(state);
                } else {
                    self.details = true
                }
            } else {
                self.back(state, focus)
            }
        }
    }
    fn paint(&self, f: &mut Frame, focus: usize) -> Result<usize> {
        let w = f.width.saturating_sub(5);
        f.line(
            2,
            5,
            w,
            ACCENT,
            &format!(
                "{}   /   {}",
                self.host,
                self.view
                    .as_ref()
                    .map_or_else(|| self.parts.join(" / "), |l| l.path.clone())
            ),
        )?;
        let Some(list) = &self.view else {
            f.line(
                2,
                8,
                w,
                if self.error.is_empty() { MUTED } else { CORAL },
                if self.error.is_empty() {
                    "Запрашиваю каталог…"
                } else {
                    &self.error
                },
            )?;
            return Ok(0);
        };
        if self.details
            && let Some(item) = list.children.get(focus)
        {
            f.line(2, 8, w, TEXT, &item.name)?;
            f.line(2, 10, w, MUTED, &format!("{} байт", item.size))?;
            return Ok(list.children.len());
        }
        if list.children.is_empty() {
            f.line(2, 8, w, MUTED, "Пустая папка")?
        }
        let visible = f.height.saturating_sub(10) as usize;
        let start = focus.saturating_sub(visible.saturating_sub(1));
        for (i, row) in list.children.iter().enumerate().skip(start).take(visible) {
            let y = 8 + (i - start) as u16;
            let on = i == focus;
            f.background = if on { FOCUS } else { DARK };
            f.line(2, y, w, TEXT, &" ".repeat(w as usize))?;
            f.line(
                2,
                y,
                3,
                if on { ACCENT } else { MUTED },
                if row.directory { " ▸" } else { " ·" },
            )?;
            f.line(
                6,
                y,
                w.saturating_sub(20),
                if on { AMBER } else { TEXT },
                &row.name,
            )?;
            f.line(
                w.saturating_sub(13),
                y,
                15,
                MUTED,
                &if row.directory {
                    "папка".to_owned()
                } else {
                    format!("{} Б", row.size)
                },
            )?;
            f.background = DARK;
        }
        Ok(list.children.len())
    }
}

fn render_chat(
    f: &mut Frame,
    lines: &[(String, String, bool)],
    draft: &str,
    scroll: usize,
) -> Result<()> {
    let w = f.width.saturating_sub(6) as usize;
    let mut buffer = vec![];
    for (name, text, mine) in lines {
        let chunks = wrap_text(&format!("{name}  ·  {text}"), w.saturating_sub(4));
        for line in chunks {
            buffer.push((line, *mine));
        }
    }
    let bottom = f.height.saturating_sub(5);
    let offset = scroll.min(
        buffer
            .len()
            .saturating_sub(bottom.saturating_sub(6) as usize),
    );
    for (y, (line, mine)) in (7..=bottom).rev().zip(buffer.iter().rev().skip(offset)) {
        let x = if *mine {
            3 + w.saturating_sub(unicode_width::UnicodeWidthStr::width(line.as_str())) as u16
        } else {
            3
        };
        f.line(x, y, w as u16, if *mine { AMBER } else { TEXT }, line)?;
    }
    if buffer.is_empty() {
        f.line(3, 8, w as u16, MUTED, "Здесь пока нет сообщений")?;
    }
    f.rule(bottom + 1)?;
    let mut remaining = w.saturating_sub(3);
    let tail = draft
        .chars()
        .rev()
        .take_while(|c| {
            let n = c.width().unwrap_or(0);
            if n > remaining {
                return false;
            }
            remaining -= n;
            true
        })
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<String>();
    f.line(2, bottom + 2, w as u16, ACCENT, &format!("› {tail}▏"))?;
    Ok(())
}

fn metric(f: &mut Frame, x: u16, width: u16, value: &str) -> Result<()> {
    const DIGITS: [[u8; 5]; 10] = [
        [7, 5, 5, 5, 7],
        [2, 6, 2, 2, 7],
        [7, 1, 7, 4, 7],
        [7, 1, 7, 1, 7],
        [5, 5, 7, 1, 1],
        [7, 4, 7, 1, 7],
        [7, 4, 7, 5, 7],
        [7, 1, 2, 2, 2],
        [7, 5, 7, 5, 7],
        [7, 5, 7, 1, 7],
    ];
    if f.height < 23 || value.len() * 5 > width as usize {
        return f.line(x, 6, width, TEXT, value);
    }
    for (row, _) in DIGITS[0].iter().enumerate() {
        let mut line = String::new();
        for digit in value.bytes() {
            if digit == b'.' {
                line.push_str(if row == 4 { "• " } else { "  " });
                continue;
            }
            let mask = DIGITS[(digit - b'0') as usize][row];
            for bit in [4, 2, 1] {
                line.push(if mask & bit == 0 { ' ' } else { '●' })
            }
            line.push_str("  ");
        }
        f.line(x, row as u16 + 7, width, TEXT, &line)?;
    }
    Ok(())
}

fn dashboard(
    f: &mut Frame,
    status: &MeshStatus,
    p: &background::Progress,
    focus: usize,
    run: bool,
    history: &std::collections::VecDeque<u64>,
) -> Result<()> {
    let w = f.width.saturating_sub(4);
    let col = w / 3;
    let rate = history.back().copied().unwrap_or(0);
    for (i, (caption, value)) in [
        ("УСТРОЙСТВА", format!("{:02}", status.members.len())),
        (
            "ПАПКИ",
            format!("{:02}", status.configured_folders().count()),
        ),
        ("СКОРОСТЬ · МиБ/с", format!("{:.2}", mib(rate))),
    ]
    .into_iter()
    .enumerate()
    {
        let x = 2 + i as u16 * col;
        f.line(x, 5, col, MUTED, caption)?;
        metric(f, x, col, &value)?;
    }
    let dy = if f.height >= 23 { 5 } else { 0 };
    let peak = history.iter().copied().max().unwrap_or(0).max(1);
    let graph = history
        .iter()
        .rev()
        .take(w as usize)
        .rev()
        .map(|n| {
            ['·', '▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'][if *n == 0 {
                0
            } else {
                1 + (*n as u128 * 7 / peak as u128) as usize
            }]
        })
        .collect::<String>();
    f.line(2, 8 + dy, w, DIM, &"·".repeat(w as usize))?;
    f.line(
        2 + w - graph.chars().count() as u16,
        8 + dy,
        w,
        ACCENT,
        &graph,
    )?;
    f.button(
        2,
        10 + dy,
        col,
        if run {
            "Остановить"
        } else {
            "Запустить"
        },
        focus == 0,
    )?;
    f.button(3 + col, 10 + dy, col, "Пауза пары", focus == 1)?;
    f.rule(12 + dy)?;
    if status.conflict {
        f.line(
            2,
            13 + dy,
            w,
            CORAL,
            "Конфликт редакций • обмен файлами приостановлен",
        )?;
    } else if let Some(error) = &p.last_error {
        f.line(2, 13 + dy, w, CORAL, error)?;
    } else {
        f.line(
            2,
            13 + dy,
            w,
            MUTED,
            if p.folders.is_empty() {
                "Нет активных передач"
            } else {
                "СОСТОЯНИЕ ПАПОК"
            },
        )?;
    }
    for ((name, item), y) in p.folders.iter().zip(14 + dy..f.height.saturating_sub(2)) {
        let filled = item.total_bytes.map_or(0, |t| {
            ((item.completed_bytes as u128 * 10) / u128::from(t.max(1))).min(10) as usize
        });
        f.line(2, y, col, TEXT, name)?;
        f.line(
            2 + col,
            y,
            10,
            ACCENT,
            &format!("{}{}", "━".repeat(filled), "─".repeat(10 - filled)),
        )?;
        f.line(
            14 + col,
            y,
            w,
            if item.error.is_some() { CORAL } else { MUTED },
            item.error.as_deref().unwrap_or(&item.phase),
        )?;
    }
    Ok(())
}

pub(in crate::terminal) fn desk(
    state: &Path,
    settings: &Settings,
    page: &mut Page,
) -> Result<Action> {
    let _screen = Screen::enter()?;
    let _mouse = MenuMouse;
    execute!(io::stdout(), event::EnableMouseCapture)?;
    let mut canvas = Canvas::default();
    let mut browser = page.resume.take().unwrap_or_default();
    let mut chat: Option<(String, Option<iroh::EndpointId>)> = None;
    let mut draft = String::new();
    let mut scroll = 0usize;
    let mut error = String::new();
    let mut status = mesh::snapshot(state)?;
    let mut p = background::snapshot(state)?;
    let mut refresh = Instant::now() - Duration::from_secs(2);
    let mut history = std::collections::VecDeque::new();
    let mut lines = Vec::new();

    let mut pulse = 0;
    loop {
        let mut f = Frame::new()?;
        let (w, h) = (f.width, f.height);
        if w < 42 || h < 16 {
            f.line(0, 0, w, AMBER, "Увеличьте окно до 42 × 16")?;
            f.render(&mut canvas)?;
            if let Some(Event::Key(key)) = tick()?
                && key.code == KeyCode::Esc
            {
                return Ok(Action::Quit);
            }
            continue;
        }
        if refresh.elapsed() >= Duration::from_secs(1) {
            status = mesh::snapshot(state)?;
            p = background::snapshot(state)?;
            let speed = if p.phase == "stopped" {
                0
            } else {
                p.folders.values().map(|s| s.bytes_per_second).sum()
            };
            history.push_back(speed);
            if history.len() > 240 {
                history.pop_front();
            }
            if let Some((contact, target)) = &chat {
                lines.clear();
                if let Some(peer) = target {
                    match mesh::conversation(state, *peer) {
                        Ok(letters) => {
                            for letter in letters {
                                lines.push((
                                    if letter.mine {
                                        if letter.pending { "Вы ◷" } else { "Вы" }
                                    } else {
                                        contact.as_str()
                                    }
                                    .into(),
                                    letter.text,
                                    letter.mine,
                                ));
                            }
                        }
                        Err(e) => error = e.to_string(),
                    }
                } else {
                    for m in &status.messages {
                        let mine = m.author == status.device;
                        let name = if mine {
                            "Вы"
                        } else {
                            status
                                .members
                                .iter()
                                .find(|(_, d)| d.key == m.author)
                                .map_or("Участник", |(n, _)| n)
                        };
                        lines.push((name.to_owned(), m.text.clone(), mine));
                    }
                }
            }
            refresh = Instant::now();
        }
        pulse = (pulse + 1) % 6;
        let running = !matches!(p.phase.as_str(), "stopped" | "stopping" | "");
        let tabs = f.shell(&status, page, running)?;
        let peers = status
            .members
            .iter()
            .filter(|(_, device)| device.key != status.device)
            .collect::<Vec<_>>();
        let mut count = 1;
        let mut hits = vec![];
        let mut hint = "↑↓ Выбор   Enter Открыть   Tab Раздел   Esc Назад";
        let focus = page.focus;
        browser.poll();
        match page.tab {
            0 => {
                dashboard(&mut f, &status, &p, focus, running, &history)?;
                count = 2;
                let col = (w - 4) / 3;
                let y = if h >= 23 { 15 } else { 10 };
                hits.extend([(2, y, col, 0), (3 + col, y, col, 1)]);
                hint = "←→ Действие   Enter Выполнить   Tab Раздел   1–8   Esc Выход";
            }
            2 if !browser.host.is_empty() => {
                count = browser.paint(&mut f, focus)?;
                let n = h.saturating_sub(10) as usize;
                let start = focus.saturating_sub(n.saturating_sub(1));
                for j in 0..n.min(count.saturating_sub(start)) {
                    hits.push((2, 8 + j as u16, w - 4, start + j));
                }
                hint = "←→ Переход  C Путь  P Каталог  E В конфиг  F5 Обновить  Esc Устройства";
            }
            5 if chat.is_some() => {
                let (name, _) = chat.as_ref().unwrap();
                f.line(2, 5, w - 4, ACCENT, &format!("ЧАТ   /   {name}"))?;
                render_chat(&mut f, &lines, &draft, scroll)?;
                hint = "Enter Отправить   ↑↓ История   Esc Диалоги";
            }
            1 | 2 | 5 => {
                let devices = page.tab == 1;
                let group = page.tab == 5;
                let offset = if devices { 3 } else { usize::from(group) };
                count = offset + peers.len();
                if devices {
                    let col = (w - 6) / 3;
                    for (i, label) in ["+ Пригласить", "По коду", "Отозвать"].iter().enumerate()
                    {
                        let x = 2 + i as u16 * (col + 1);
                        f.button(x, 5, col, label, focus == i)?;
                        hits.push((x, 5, col, i));
                    }
                    let local = status
                        .members
                        .iter()
                        .find(|(_, m)| m.key == status.device)
                        .map_or("—", |(n, _)| n);
                    f.line(
                        2,
                        7,
                        w - 4,
                        MUTED,
                        &format!("Здесь   {local}   /   {}", status.network),
                    )?;
                } else if group {
                    f.button(2, 5, w - 4, "#  Общий чат", focus == 0)?;
                    hits.push((2, 5, w - 4, 0));
                } else {
                    f.line(
                        2,
                        5,
                        w - 4,
                        TEXT,
                        "Удалённый доступ   /   Выберите устройство",
                    )?;
                }
                let y = if devices { 9 } else { 7 };
                let col = (w - 4) / 2;
                f.line(
                    2,
                    y,
                    col,
                    DIM,
                    if group {
                        "ЛИЧНЫЕ ЧАТЫ"
                    } else {
                        "УСТРОЙСТВО"
                    },
                )?;
                f.line(2 + col, y, col, DIM, "СВЯЗЬ")?;
                f.rule(y + 1)?;
                let visible = usize::from(h.saturating_sub(y + 4));
                let start = focus.saturating_sub(offset + visible.saturating_sub(1));
                if peers.is_empty() {
                    f.line(2, y + 2, w - 4, MUTED, "Других устройств пока нет")?;
                }
                for (i, (name, member)) in peers.iter().enumerate().skip(start).take(visible) {
                    let row = y + 2 + (i - start) as u16;
                    let active = focus == offset + i;
                    f.background = if active { FOCUS } else { DARK };
                    f.line(2, row, w - 4, TEXT, &" ".repeat((w - 4) as usize))?;
                    f.line(
                        2,
                        row,
                        col,
                        if active { AMBER } else { TEXT },
                        &format!(" {}  {name}", if active { "›" } else { " " }),
                    )?;
                    let seen = mesh::last_seen(state, member.key);
                    let online = running
                        && seen.is_some_and(|s| s <= settings.interval.saturating_mul(3).max(12));
                    let color = if !online {
                        DIM
                    } else if settings.reduce_motion || pulse < 4 {
                        GREEN
                    } else {
                        rgb(65, 164, 103)
                    };
                    f.line(2 + col, row, 2, color, "●")?;
                    let label = if !running {
                        "Нет данных".into()
                    } else if online {
                        "В сети".into()
                    } else if let Some(s) = seen {
                        format!("Нет связи · {s} с")
                    } else {
                        "Нет связи".into()
                    };
                    f.line(
                        4 + col,
                        row,
                        col - 2,
                        if online { GREEN } else { MUTED },
                        &label,
                    )?;
                    f.background = DARK;
                    hits.push((2, row, w - 4, i + offset));
                }
                if devices {
                    hint = "↑↓ Выбор   Enter Действие / чат   Tab Раздел   Esc Назад";
                }
            }
            3 => {
                let routes = status.routes();
                f.button(2, 5, 25, "Редактировать конфиг", true)?;
                hits.push((2, 5, 25, 0));
                f.line(2, 8, w - 4, MUTED, "НАПРАВЛЕНИЯ ОБМЕНА")?;
                f.rule(9)?;
                if status.conflict {
                    f.line(2, 10, w - 4, CORAL, "Конфликт редакций")?;
                } else if routes.is_empty() {
                    f.line(2, 10, w - 4, DIM, "Пока нет правил обмена")?;
                }
                count = routes.len().max(1);
                for (line, y) in routes.iter().skip(focus).zip(10..h - 2) {
                    f.line(2, y, w - 4, TEXT, line)?;
                }
                hint = "Enter Редактировать   ↑↓ Прокрутка   Esc Назад";
            }
            4 => {
                count = 3;
                f.line(2, 5, w - 4, ACCENT, "СЕТЬ И ИНТЕРФЕЙС")?;
                let values = [
                    format!("{} с", settings.interval),
                    settings.listen.map_or("Авто".into(), |a| a.to_string()),
                    if settings.reduce_motion {
                        "●  Включено".into()
                    } else {
                        "○  Выключено".into()
                    },
                ];
                for (i, title) in ["Интервал обмена", "Адрес", "Меньше анимации"]
                    .iter()
                    .enumerate()
                {
                    let y = 7 + 2 * i as u16;
                    f.background = if focus == i { FOCUS } else { DARK };
                    f.line(2, y, w - 4, TEXT, &" ".repeat((w - 4) as usize))?;
                    f.line(3, y, w / 2, TEXT, title)?;
                    f.line(
                        w / 2,
                        y,
                        w / 2 - 2,
                        if i == 2 && settings.reduce_motion {
                            GREEN
                        } else {
                            AMBER
                        },
                        &values[i],
                    )?;
                    f.background = DARK;
                    hits.push((2, y, w - 4, i));
                }
                f.line(
                    2,
                    13,
                    w - 4,
                    MUTED,
                    "Сеть изменится после перезапуска обмена",
                )?;
                hint = "↑↓ Выбор   Enter Изменить   Пробел Переключить";
            }
            _ => {
                f.button(
                    2,
                    6,
                    32,
                    if page.tab == 6 {
                        "Установить обновление"
                    } else {
                        "Закрыть Nice Sync"
                    },
                    true,
                )?;
                hits.push((2, 6, 32, 0));
            }
        }

        if browser.loading.is_none() {
            page.focus = page.focus.min(count.saturating_sub(1));
        }
        if !error.is_empty() {
            f.line(2, h - 2, w - 4, CORAL, &error)?;
        }
        f.footer(hint)?;
        f.render(&mut canvas)?;
        let Some(input) = tick()? else { continue };
        let code = match input {
            Event::Key(k) if k.kind != KeyEventKind::Release => {
                if k.modifiers.contains(KeyModifiers::CONTROL) && k.code == KeyCode::Char('c') {
                    return Ok(Action::Quit);
                }
                k.code
            }
            Event::Paste(s) if chat.is_some() => {
                draft.extend(s.chars().filter(|c| !c.is_control()).take(16384));
                continue;
            }
            Event::Mouse(mouse) => match mouse.kind {
                event::MouseEventKind::ScrollUp => KeyCode::Up,
                event::MouseEventKind::ScrollDown => KeyCode::Down,
                event::MouseEventKind::Down(event::MouseButton::Left) => {
                    if mouse.row == 2 {
                        if let Some((_, _, i)) = tabs
                            .iter()
                            .find(|(a, b, _)| (*a..*b).contains(&mouse.column))
                        {
                            page.tab = *i;
                            page.focus = 0;
                            chat = None;
                            draft.clear();
                            browser = Browser::default();
                            error.clear();
                        }
                        continue;
                    }
                    if let Some((_, _, _, i)) = hits.iter().find(|(x, y, width, _)| {
                        mouse.row == *y && (*x..*x + *width).contains(&mouse.column)
                    }) {
                        page.focus = *i;
                        KeyCode::Enter
                    } else {
                        continue;
                    }
                }
                _ => continue,
            },
            _ => continue,
        };
        error.clear();
        if let Some((_, peer)) = &chat {
            match code {
                KeyCode::Esc => {
                    chat = None;
                    draft.clear();
                    scroll = 0;
                }
                KeyCode::Up => scroll = (scroll + 1).min(lines.len()),
                KeyCode::Down => scroll = scroll.saturating_sub(1),
                KeyCode::Backspace => {
                    draft.pop();
                }
                KeyCode::Char(c) if !c.is_control() && draft.len() < 16384 => draft.push(c),
                KeyCode::Enter if !draft.trim().is_empty() => {
                    match mesh::send_message(state, *peer, draft.clone()) {
                        Ok(()) => {
                            draft.clear();
                            scroll = 0;
                            refresh = Instant::now() - Duration::from_secs(2);
                        }
                        Err(e) => error = e.to_string(),
                    }
                }
                _ => {}
            }
            continue;
        }
        let change = match code {
            KeyCode::Tab => Some((page.tab + 1) % 8),
            KeyCode::BackTab => Some((page.tab + 7) % 8),
            KeyCode::Char(n @ '1'..='8') => Some((n as u8 - b'1') as usize),
            KeyCode::Esc if !browser.host.is_empty() => Some(2),
            KeyCode::Esc | KeyCode::Left | KeyCode::Backspace
                if browser.host.is_empty() && page.tab != 0 =>
            {
                Some(0)
            }
            KeyCode::Esc => return Ok(Action::Quit),
            _ => None,
        };
        if let Some(tab) = change {
            page.tab = tab;
            page.focus = 0;
            browser = Browser::default();
            continue;
        }
        match code {
            KeyCode::Char(key) if !browser.host.is_empty() && "cCpPeEсСзЗуУ".contains(key) => {
                let key = match key {
                    'c' | 'C' | 'с' | 'С' => 'c',
                    'p' | 'P' | 'з' | 'З' => 'p',
                    _ => 'e',
                };
                match browser.path(page.focus, key) {
                    Ok(text) => {
                        let copied = super::super::editor::copy(&text);
                        if key == 'e' {
                            page.resume = Some(browser);
                            return Ok(Action::Edit(Some(text)));
                        }
                        error = match copied {
                            Ok(result) => format!("{result}  ·  {text}"),
                            Err(e) => format!("{e}: {text}"),
                        };
                    }
                    Err(e) => error = e.to_string(),
                }
            }
            KeyCode::Left | KeyCode::Backspace if !browser.host.is_empty() => {
                browser.back(state, &mut page.focus)
            }
            KeyCode::F(5) if !browser.host.is_empty() && browser.loading.is_none() => {
                browser.load(state)
            }
            KeyCode::Char(' ') if page.tab == 4 && page.focus == 2 => {
                return Ok(Action::Settings(2));
            }
            KeyCode::Right if page.tab == 0 => page.focus = 1,
            KeyCode::Left if page.tab == 0 => page.focus = 0,
            KeyCode::Up if count > 0 => page.focus = page.focus.checked_sub(1).unwrap_or(count - 1),
            KeyCode::Down if count > 0 => page.focus = (page.focus + 1) % count,
            KeyCode::Home => page.focus = 0,
            KeyCode::End => page.focus = count.saturating_sub(1),
            KeyCode::Right | KeyCode::Enter => {
                let i = page.focus;
                match page.tab {
                    0 => {
                        return Ok(if i == 1 {
                            Action::Pause
                        } else if running {
                            Action::Stop
                        } else {
                            Action::Start
                        });
                    }
                    1 if i < 3 => {
                        return Ok(match i {
                            0 => Action::Invite,
                            1 => Action::Pair,
                            _ => Action::Revoke,
                        });
                    }
                    2 => {
                        if !browser.host.is_empty() {
                            browser.enter(state, &mut page.focus);
                        } else if let Some((name, _)) = peers.get(i) {
                            browser.host = (*name).clone();
                            browser.previous.push(i);
                            page.focus = 0;
                            browser.load(state)
                        } else {
                            page.tab = 0
                        }
                    }
                    1 | 5 => {
                        if page.tab == 5 && i == 0 {
                            chat = Some(("Общий чат".into(), None));
                        } else if let Some((name, m)) =
                            peers.get(i - if page.tab == 1 { 3 } else { 1 })
                        {
                            chat = Some(((*name).clone(), Some(m.key)));
                            if page.tab == 1 {
                                page.focus -= 2;
                                page.tab = 5;
                            }
                        }
                        refresh = Instant::now() - Duration::from_secs(2);
                    }
                    3 => return Ok(Action::Edit(None)),
                    4 => return Ok(Action::Settings(i)),
                    6 => return Ok(Action::Update),
                    _ => return Ok(Action::Quit),
                }
            }
            _ => {}
        }
    }
}

#[test]
fn remote_paths_use_source_os_and_escape_json() -> Result<()> {
    for (base, child, expected) in [
        ("Диски", "C:\\", "C:\\"),
        ("C:\\", "Учёба", "C:\\Учёба"),
        ("C:\\Projects", "Rust", "C:\\Projects\\Rust"),
        ("/", "home", "/home"),
        ("/tmp", "a\"b", "/tmp/a\"b"),
    ] {
        let browser = Browser {
            host: "pc".into(),
            view: Some(serde_json::from_value(
                serde_json::json!({"path":base,"children":[{"name":child,"directory":true,"size":0},{"name":"test.txt","directory":false,"size":1}]}),
            )?),
            ..Default::default()
        };
        assert_eq!(browser.path(0, 'c')?, expected);
        let fragment = browser.path(0, 'e')?;
        let decoded: serde_json::Value = serde_json::from_str(&format!("{{{fragment}}}"))?;
        assert_eq!(decoded["pc"], expected);
        if base == "Диски" {
            assert!(browser.path(0, 'p').is_err());
        } else {
            assert_eq!(browser.path(0, 'p')?, base);
            assert_eq!(
                browser.path(1, 'e')?,
                format!("\"pc\": {}", serde_json::to_string(base)?)
            );
        }
    }
    Ok(())
}

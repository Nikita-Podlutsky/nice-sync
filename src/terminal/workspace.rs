use crate::{background, read_optional_text};
use anyhow::{Result, ensure};
use crossterm::{
    cursor::{Hide, MoveTo, Show},
    event::{
        self, DisableBracketedPaste, EnableBracketedPaste, Event, KeyCode, KeyEventKind,
        KeyModifiers,
    },
    execute, queue,
    style::{Color, Print, ResetColor, SetBackgroundColor, SetForegroundColor},
    terminal::{self, Clear, ClearType, EnterAlternateScreen, LeaveAlternateScreen},
};
use nice_sync::{language, store::write_text, sync::FolderProgress};
use std::{
    io::{self, Write},
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use unicode_width::UnicodeWidthChar;

const fn rgb(r: u8, g: u8, b: u8) -> Color {
    Color::Rgb { r, g, b }
}
pub(super) const TEXT: Color = rgb(242, 236, 227);
const MUTED: Color = rgb(163, 156, 147);
pub(super) const DARK: Color = rgb(8, 8, 8);
const FOCUS: Color = rgb(57, 42, 33);
pub(super) const ACCENT: Color = rgb(255, 111, 35);
const COPPER: Color = rgb(220, 109, 53);
const AMBER: Color = rgb(255, 177, 106);
const CORAL: Color = rgb(255, 129, 94);
mod desk;
pub(super) use desk::{Action, Page, desk, pair_receive};
pub(super) const GREEN: Color = rgb(105, 220, 145);
struct Screen;

impl Screen {
    fn enter() -> Result<Self> {
        terminal::enable_raw_mode()?;
        let screen = Self;
        execute!(
            io::stdout(),
            EnterAlternateScreen,
            EnableBracketedPaste,
            Hide
        )?;
        Ok(screen)
    }
}

impl Drop for Screen {
    fn drop(&mut self) {
        let _ = execute!(
            io::stdout(),
            ResetColor,
            DisableBracketedPaste,
            Show,
            LeaveAlternateScreen
        );
        let _ = terminal::disable_raw_mode();
    }
}

#[derive(PartialEq)]
struct Span {
    x: u16,
    foreground: Color,
    background: Color,
    text: String,
}

#[derive(Default)]
struct Canvas {
    width: u16,
    rows: Vec<Vec<Span>>,
    cursor: Option<(u16, u16)>,
}

struct Frame {
    canvas: Canvas,
    background: Color,
    width: u16,
    height: u16,
}

impl Frame {
    fn new() -> Result<Self> {
        let (width, height) = terminal::size()?;
        Ok(Self {
            canvas: Canvas {
                width,
                rows: (0..height).map(|_| Vec::new()).collect(),
                cursor: None,
            },
            background: DARK,
            width,
            height,
        })
    }

    fn line(&mut self, x: u16, y: u16, width: u16, color: Color, text: &str) -> Result<()> {
        if x >= self.width || y >= self.height {
            return Ok(());
        }
        let mut cells = usize::from(width.min(self.width.saturating_sub(x + 1)));
        let text: String = text
            .chars()
            .filter(|ch| !ch.is_control())
            .take_while(|ch| {
                let size = ch.width().unwrap_or_default();
                if size > cells {
                    return false;
                }
                cells -= size;
                true
            })
            .collect();
        self.canvas.rows[y as usize].push(Span {
            x,
            foreground: color,
            background: self.background,
            text,
        });
        Ok(())
    }

    fn render(self, shown: &mut Canvas) -> Result<()> {
        let resized = shown.width != self.width || shown.rows.len() != self.height as usize;
        if !resized && shown.rows == self.canvas.rows && shown.cursor == self.canvas.cursor {
            return Ok(());
        }
        let mut out = io::stdout().lock();
        if resized {
            queue!(out, SetBackgroundColor(DARK), Clear(ClearType::All))?;
        }
        for (y, spans) in self.canvas.rows.iter().enumerate() {
            if !resized && shown.rows[y] == *spans {
                continue;
            }
            queue!(
                out,
                MoveTo(0, y as u16),
                SetBackgroundColor(DARK),
                Clear(ClearType::CurrentLine)
            )?;
            for span in spans {
                queue!(
                    out,
                    MoveTo(span.x, y as u16),
                    SetBackgroundColor(span.background),
                    SetForegroundColor(span.foreground),
                    Print(&span.text)
                )?;
            }
        }
        if let Some((x, y)) = self.canvas.cursor {
            queue!(out, MoveTo(x, y), Show)?;
        } else if shown.cursor.is_some() {
            queue!(out, Hide)?;
        }
        out.flush()?;
        *shown = self.canvas;
        Ok(())
    }

    fn footer(&mut self, text: &str) -> Result<()> {
        self.line(2, self.height.saturating_sub(1), self.width, MUTED, text)
    }
}

fn tick() -> Result<Option<Event>> {
    if event::poll(Duration::from_millis(300))? {
        return Ok(Some(event::read()?));
    }
    Ok(None)
}

struct MenuMouse;

impl Drop for MenuMouse {
    fn drop(&mut self) {
        let _ = execute!(io::stdout(), event::DisableMouseCapture);
    }
}

pub(super) fn menu(
    header: &str,
    actions: &[&str],
    cursor: &mut usize,
    state: &Path,
    reduced: bool,
) -> Result<Option<usize>> {
    let _screen = Screen::enter()?;
    let _mouse = MenuMouse;
    execute!(io::stdout(), event::EnableMouseCapture)?;
    let context = header.lines().nth(1).unwrap_or_default();
    let welcome = context == "Подключение";
    let mut shown = Canvas::default();
    let mut pulse = 0;

    let mut folder = String::new();
    let mut search: Option<String> = None;
    loop {
        let mut frame = Frame::new()?;
        let wide = !welcome && frame.width >= 76;

        let compact = frame.height < 12;
        let left = if welcome {
            frame.width.saturating_sub(46) / 2
        } else {
            2
        };
        let top = if welcome {
            frame.height.saturating_sub(20) / 2
        } else {
            1
        };
        let width = if wide {
            29
        } else {
            frame
                .width
                .saturating_sub(left + 2)
                .min(if welcome { 46 } else { u16::MAX })
        };
        let start = if compact {
            1
        } else if welcome {
            top + 5
        } else if wide {
            5
        } else {
            7
        };
        if !compact {
            frame.line(left, top, width, ACCENT, "▞▞  N I C E   S Y N C")?;
            if welcome {
                frame.line(
                    left,
                    top + 2,
                    width,
                    TEXT,
                    "Объедините свои устройства в одну сеть",
                )?;
                frame.line(
                    left,
                    top + 3,
                    width,
                    MUTED,
                    "Начните здесь или введите код приглашения.",
                )?;
            } else {
                frame.line(
                    left,
                    top + 1,
                    width,
                    MUTED,
                    context.split("  ·  ").next().unwrap_or(context),
                )?;
                if wide {
                    frame.line(left, 4, width, COPPER, "ДЕЙСТВИЯ")?;
                }
            }
        }
        let status = if welcome {
            background::Progress::default()
        } else {
            background::snapshot(state)?
        };
        if !status.folders.contains_key(&folder)
            && let Some(first) = status.folders.keys().next()
        {
            folder.clone_from(first);
        }
        if !welcome && !compact {
            let panel = if wide { 36 } else { left };
            let y = if wide { 5 } else { 3 };
            frame.transfer(panel, y, &status, &folder, pulse, reduced, wide)?;
            if wide {
                for row in 1..frame.height.saturating_sub(2) {
                    frame.line(32, row, 1, FOCUS, "│")?;
                }
            }
        }
        let filtered: Vec<usize> = actions
            .iter()
            .enumerate()
            .filter_map(|(index, action)| {
                search
                    .as_ref()
                    .is_none_or(|query| action.to_lowercase().contains(&query.to_lowercase()))
                    .then_some(index)
            })
            .collect();
        let available = frame.height.saturating_sub(start + 2);
        let stride = if !compact && usize::from(available) >= actions.len() * 2 {
            2
        } else {
            1
        };
        let visible = (available / stride).max(1) as usize;
        let active = filtered
            .iter()
            .position(|index| index == cursor)
            .unwrap_or_default();
        let first = active.saturating_sub(visible - 1);
        if filtered.is_empty() {
            frame.line(left, start, width, MUTED, "Нет совпадений")?;
        }
        for (row, &index) in filtered.iter().skip(first).take(visible).enumerate() {
            let chosen = filtered.get(active) == Some(&index);
            frame.background = if chosen { ACCENT } else { DARK };
            let marker = if chosen { "›" } else { " " };
            let y = start + row as u16 * stride;
            if chosen {
                frame.line(left, y, width, DARK, &" ".repeat(width as usize))?;
            }
            frame.line(
                left,
                y,
                width,
                if chosen { DARK } else { TEXT },
                &format!("{marker} {}", actions[index]),
            )?;
        }
        frame.background = DARK;
        if let Some(query) = &search {
            frame.footer(&format!("/ {query}   Esc очистить"))?;
        } else {
            frame.footer(if welcome || status.folders.is_empty() {
                "↑↓ Выбор   → Открыть   / Поиск   Esc Выход"
            } else {
                "↑↓ Выбор   → Открыть   Tab Папка   / Поиск   Esc Выход"
            })?;
        }
        frame.render(&mut shown)?;
        pulse = (pulse + 1) % 4;
        // Mouse tracking may generate hundreds of motion events per second.
        // Do not reload the on-disk transfer snapshot for each of them.
        let input = loop {
            let input = tick()?;
            if !matches!(&input, Some(Event::Mouse(mouse)) if mouse.kind == event::MouseEventKind::Moved)
            {
                break input;
            }
        };
        if let Some(Event::Mouse(mouse)) = input {
            use event::{MouseButton, MouseEventKind};
            match mouse.kind {
                MouseEventKind::Down(MouseButton::Left)
                    if (left..left + width).contains(&mouse.column)
                        && mouse.row >= start
                        && (mouse.row - start).is_multiple_of(stride) =>
                {
                    let row = usize::from((mouse.row - start) / stride);
                    if row < visible
                        && let Some(&index) = filtered.get(first + row)
                    {
                        *cursor = index;
                        return Ok(Some(index));
                    }
                }
                MouseEventKind::ScrollDown if !filtered.is_empty() => {
                    *cursor = filtered[(active + 1).min(filtered.len() - 1)]
                }
                MouseEventKind::ScrollUp if !filtered.is_empty() => {
                    *cursor = filtered[active.saturating_sub(1)]
                }
                _ => {}
            }
        }
        if let Some(Event::Key(key)) = input
            && key.kind != KeyEventKind::Release
        {
            match key.code {
                KeyCode::Up if !filtered.is_empty() => {
                    *cursor = filtered[(active + filtered.len() - 1) % filtered.len()]
                }
                KeyCode::Down if !filtered.is_empty() => {
                    *cursor = filtered[(active + 1) % filtered.len()]
                }
                KeyCode::Enter | KeyCode::Right => {
                    if let Some(&action) = filtered.get(active) {
                        *cursor = action;
                        return Ok(Some(action));
                    }
                }
                KeyCode::Tab if !status.folders.is_empty() => {
                    let mut names = status.folders.keys();
                    if let Some(next) = names
                        .find(|name| *name > &folder)
                        .or_else(|| status.folders.keys().next())
                    {
                        folder.clone_from(next);
                    }
                }
                KeyCode::Esc if search.is_some() => search = None,
                KeyCode::Esc => return Ok(None),
                KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                    return Ok(None);
                }
                KeyCode::Char('/') if search.is_none() => search = Some(String::new()),
                KeyCode::Char(ch) => {
                    if let Some(query) = &mut search {
                        query.push(ch);
                    }
                }
                KeyCode::Backspace => {
                    if let Some(query) = &mut search {
                        query.pop();
                    }
                }
                _ => {}
            }
        }
    }
}

impl Frame {
    #[allow(clippy::too_many_arguments)]
    fn transfer(
        &mut self,
        x: u16,
        y: u16,
        status: &background::Progress,
        selected: &str,
        pulse: usize,
        reduced: bool,
        details: bool,
    ) -> Result<()> {
        let (phase, color) = match status.phase.as_str() {
            "mesh" => ("Равноправный обмен", ACCENT),
            "syncing" => ("Обмен", ACCENT),
            "stopping" => ("Завершается проход", AMBER),
            "waiting" if status.last_error.is_some() => ("Ожидание повтора", CORAL),
            "waiting" => ("Ожидание прохода", MUTED),
            "ready" | "starting" => ("Запуск", AMBER),
            _ => ("Фоновый обмен остановлен", MUTED),
        };
        let spinner = if matches!(status.phase.as_str(), "mesh" | "syncing") && !reduced {
            ["·", "∙", "●", "∙"][pulse]
        } else {
            "○"
        };
        let peer = if status.peer.is_empty() {
            String::new()
        } else {
            format!("  ·  {} ↔ {}", status.device, status.peer)
        };
        self.line(x, y, self.width, color, &format!("{spinner} {phase}{peer}"))?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let last = status
            .last_success_unix
            .map(|time| format!("Успешный обмен {} с назад", now.saturating_sub(time)))
            .unwrap_or_else(|| {
                if status.phase == "mesh" {
                    "Фоновый процесс запущен".into()
                } else {
                    "Нет данных о последнем обмене".into()
                }
            });
        let retry = status
            .retry_unix
            .filter(|_| status.phase == "waiting")
            .map(|time| format!("  ·  далее через {} с", time.saturating_sub(now)))
            .unwrap_or_default();
        self.line(x, y + 1, self.width, MUTED, &format!("{last}{retry}"))?;
        if let Some(progress) = status.folders.get(selected) {
            self.folder(x, y + 2, selected, progress, details)?;
        }
        if details && let Some(error) = &status.last_error {
            self.line(
                x,
                y + 9,
                self.width,
                CORAL,
                error.lines().next().unwrap_or(error),
            )?;
        }
        if details {
            for (row, (name, folder)) in
                (y + 14..self.height.saturating_sub(1)).zip(&status.folders)
            {
                let (marker, color) = if folder.error.is_some() || folder.conflicts > 0 {
                    ("!", CORAL)
                } else if folder.phase == "complete" {
                    ("✓", MUTED)
                } else {
                    ("·", ACCENT)
                };
                let focus = if name == selected { "›" } else { " " };
                self.line(
                    x,
                    row,
                    self.width,
                    color,
                    &format!("{focus} {marker} {name}"),
                )?;
            }
        }
        Ok(())
    }

    fn folder(
        &mut self,
        x: u16,
        y: u16,
        name: &str,
        folder: &FolderProgress,
        details: bool,
    ) -> Result<()> {
        let (label, color) = match (folder.phase.as_str(), folder.direction.as_deref()) {
            ("error", _) => ("Ошибка", CORAL),
            ("complete", _) if folder.conflicts > 0 => ("Есть конфликты", AMBER),
            ("complete", _) => ("Готово", MUTED),
            ("indexing", _) => ("Индексация", AMBER),
            ("comparing", _) => ("Сравнение", AMBER),
            (_, Some("upload")) => ("Отправка", COPPER),
            (_, Some("download")) => ("Получение", ACCENT),
            _ => ("Передача", MUTED),
        };
        self.line(x, y, self.width, color, &format!("{name}  ·  {label}"))?;
        if details {
            if let Some(total) = folder.total_bytes {
                let left = total.saturating_sub(folder.completed_bytes);
                let fill = if total == 0 {
                    0
                } else {
                    (folder.completed_bytes.min(total) as u128 * 18 / total as u128) as usize
                };
                self.line(
                    x,
                    y + 2,
                    self.width,
                    color,
                    &format!("{}{}", "━".repeat(fill), "─".repeat(18 - fill)),
                )?;
                self.line(
                    x,
                    y + 3,
                    self.width,
                    TEXT,
                    &format!(
                        "{:.2} / {:.2} МиБ  ·  осталось {:.2}",
                        mib(folder.completed_bytes),
                        mib(total),
                        mib(left)
                    ),
                )?;
                let eta = folder
                    .eta_seconds
                    .map(|eta| format!("  ·  ≈ {eta} с"))
                    .unwrap_or_default();
                self.line(
                    x,
                    y + 4,
                    self.width,
                    MUTED,
                    &format!(
                        "{}/{} файлов  ·  {:.2} МиБ/с{eta}",
                        folder.completed_files,
                        folder.total_files,
                        mib(folder.bytes_per_second)
                    ),
                )?;
            } else {
                self.line(
                    x,
                    y + 3,
                    self.width,
                    MUTED,
                    &format!("В индексе {} файлов", folder.indexed_files),
                )?;
            }
            for (index, path) in folder.upcoming.iter().take(3).enumerate() {
                self.line(
                    x,
                    y + 8 + index as u16,
                    self.width,
                    MUTED,
                    &format!("  {path}"),
                )?;
            }
            if let Some(path) = folder.error.as_ref().or(folder.path.as_ref()) {
                self.line(
                    x,
                    y + 5,
                    self.width,
                    if folder.error.is_some() { CORAL } else { TEXT },
                    path.lines().next().unwrap_or(path),
                )?;
            }
        }
        Ok(())
    }
}

fn mib(bytes: u64) -> f64 {
    bytes as f64 / 1_048_576.0
}

pub(super) fn edit(file: &Path, state: &Path, reduced: bool) -> Result<()> {
    edit_with(
        file,
        state,
        reduced,
        super::editor::LEGACY,
        None,
        |source| language::parse(source).map(drop),
    )
}

pub(super) fn edit_with(
    file: &Path,
    state: &Path,
    reduced: bool,
    guide: &str,
    fragment: Option<&str>,
    validate: impl Fn(&str) -> Result<()>,
) -> Result<()> {
    let _screen = Screen::enter()?;
    let mut shown = Canvas::default();
    let mut original = read_optional_text(file)?;
    let mut chars: Vec<char> = original
        .as_deref()
        .unwrap_or_default()
        .replace("\r\n", "\n")
        .chars()
        .collect();
    let mut cursor = 0;
    let mut pulse = 0;
    let mut dirty = false;
    let mut dismiss = false;
    let mut message = String::new();
    let mut saved = false;
    let mut undo = Vec::new();
    let mut full_help = false;
    let mut offset = 0usize;
    loop {
        let mut frame = Frame::new()?;
        if full_help {
            let width = frame.width.saturating_sub(5).max(1);
            let lines = super::wrap_text(guide, width as usize);
            let visible = frame.height.saturating_sub(4).max(1) as usize;
            offset = offset.min(lines.len().saturating_sub(visible));
            frame.line(2, 0, width, ACCENT, "NICE SYNC   /   Справка")?;
            for (i, line) in lines.iter().skip(offset).take(visible).enumerate() {
                frame.line(2, 2 + i as u16, width, TEXT, line)?;
            }
            frame.footer("↑↓ PgUp PgDn Прокрутка   Esc Вернуться к конфигу")?;
            frame.render(&mut shown)?;
            if let Some(Event::Key(key)) = tick()?
                && key.kind != KeyEventKind::Release
            {
                match key.code {
                    KeyCode::Esc | KeyCode::F(1) => full_help = false,
                    KeyCode::Up => offset = offset.saturating_sub(1),
                    KeyCode::Down => offset += 1,
                    KeyCode::PageUp => offset = offset.saturating_sub(visible),
                    KeyCode::PageDown => offset += visible,
                    KeyCode::Home => offset = 0,
                    KeyCode::End => offset = lines.len(),
                    _ => {}
                }
            }
            continue;
        }
        let wide = frame.width >= 100;
        let side = if wide {
            frame.width * 3 / 5
        } else {
            frame.width
        };
        frame.line(
            2,
            0,
            frame.width,
            ACCENT,
            &format!("Конфиг  /  {}", file.display()),
        )?;
        let status = background::snapshot(state)?;
        let selected = status.folders.keys().next().map_or("", String::as_str);
        if wide {
            let width = frame.width - side - 3;
            frame.line(side + 1, 1, width, ACCENT, "СПРАВКА   /   F1 Развернуть")?;
            for (row, line) in
                (3..frame.height.saturating_sub(2)).zip(super::wrap_text(guide, width as usize))
            {
                frame.line(side + 1, row, width, TEXT, &line)?;
            }
        } else {
            frame.transfer(2, 1, &status, selected, pulse, reduced, false)?;
        }
        let footer = if dismiss {
            "Esc отбросить изменения   Любая клавиша — продолжить"
        } else {
            if fragment.is_some() {
                "F1 Справка  F2 Вставить путь  Ctrl+S Сохранить  Ctrl+Z Отмена  Esc Выход"
            } else {
                "F1 Справка   Ctrl+S Сохранить   Ctrl+Z Отмена   Esc Выход"
            }
        };
        frame.footer(footer)?;
        let top = 4;
        let body = usize::from(frame.height.saturating_sub(top + 2)).max(1);
        let row = chars[..cursor].iter().filter(|&&ch| ch == '\n').count();
        let head = chars[..cursor]
            .iter()
            .rposition(|&ch| ch == '\n')
            .map_or(0, |pos| pos + 1);
        let column: usize = chars[head..cursor].iter().map(|ch| cell_width(*ch)).sum();
        let horizontal = column.saturating_sub(usize::from(side.saturating_sub(9)));
        let first = row.saturating_sub(body - 1);
        for (index, text) in chars
            .split(|&ch| ch == '\n')
            .enumerate()
            .skip(first)
            .take(body)
        {
            let y = top + (index - first) as u16;
            frame.line(1, y, 5, MUTED, &format!("{:>4}", index + 1))?;
            let mut cells = 0;
            let text: String = text
                .iter()
                .copied()
                .skip_while(|ch| {
                    let skip = cells < horizontal;
                    cells += cell_width(*ch);
                    skip
                })
                .collect();
            let color = if text.trim_start().starts_with('#') {
                MUTED
            } else if text.contains('{') || text.contains('}') {
                COPPER
            } else {
                TEXT
            };
            frame.line(6, y, side.saturating_sub(7), color, &text)?;
        }
        if frame.height > 2 {
            frame.line(
                2,
                frame.height - 2,
                frame.width,
                if message.is_empty() { MUTED } else { AMBER },
                if !message.is_empty() {
                    &message
                } else if dirty {
                    "Черновик"
                } else {
                    if original.as_deref().map(crate::config_digest).as_ref()
                        == status.config_hash.as_ref()
                        && status.config_hash.is_some()
                    {
                        "Конфиг используется в обмене"
                    } else {
                        if saved {
                            "Проверен и сохранён локально"
                        } else {
                            "Файл на диске"
                        }
                    }
                },
            )?;
        }
        if side > 9 && top + ((row - first) as u16) < frame.height.saturating_sub(2) {
            frame.canvas.cursor =
                Some((6 + (column - horizontal) as u16, top + (row - first) as u16));
        }
        frame.render(&mut shown)?;
        pulse = (pulse + 1) % 4;
        let Some(event) = tick()? else { continue };
        if let Event::Paste(text) = event {
            remember(&mut undo, &chars, cursor);
            let inserted: Vec<char> = text
                .replace("\r\n", "\n")
                .chars()
                .filter(|&ch| !ch.is_control() || ch == '\n' || ch == '\t')
                .collect();
            let count = inserted.len();
            chars.splice(cursor..cursor, inserted);
            cursor += count;
            dirty = true;
            dismiss = false;
            message.clear();
            continue;
        }
        let Event::Key(key) = event else { continue };
        if key.kind == KeyEventKind::Release {
            continue;
        }
        if key.code == KeyCode::Esc {
            if !dirty || dismiss {
                return Ok(());
            }
            dismiss = true;
            continue;
        }
        dismiss = false;
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let end = chars[cursor..]
            .iter()
            .position(|&ch| ch == '\n')
            .map_or(chars.len(), |pos| cursor + pos);
        match key.code {
            KeyCode::F(1) => full_help = true,
            KeyCode::F(2) if fragment.is_some() => {
                let text = fragment.unwrap_or_default();
                remember(&mut undo, &chars, cursor);
                chars.splice(cursor..cursor, text.chars());
                cursor += text.chars().count();
                dirty = true;
                message.clear();
            }
            KeyCode::Char('s') if ctrl => {
                let mut text: String = chars.iter().collect();
                if original
                    .as_ref()
                    .is_some_and(|value| value.contains("\r\n"))
                {
                    text = text.replace('\n', "\r\n");
                }
                if let Err(error) = validate(&text) {
                    message = format!("{error:#}");
                } else if read_optional_text(file)? != original {
                    let (mut draft, path) = tempfile::Builder::new()
                        .prefix("config-draft-")
                        .suffix(".sync")
                        .tempfile_in(state)?
                        .keep()?;
                    draft.write_all(text.as_bytes())?;
                    draft.sync_all()?;
                    message = format!("Файл обновился. Черновик: {}", path.display());
                } else {
                    if let Some(parent) = file.parent() {
                        std::fs::create_dir_all(parent)?;
                    }
                    ensure!(
                        read_optional_text(file)? == original,
                        "configuration changed during save"
                    );
                    write_text(file, &text)?;
                    original = Some(text);
                    dirty = false;
                    saved = true;
                    message.clear();
                }
            }
            KeyCode::Char('z') if ctrl => {
                if let Some((old, position)) = undo.pop() {
                    chars = old;
                    cursor = position;
                    dirty = true;
                }
            }
            KeyCode::Home => cursor = head,
            KeyCode::End => cursor = end,
            KeyCode::Left => cursor = cursor.saturating_sub(1),
            KeyCode::Right => cursor = (cursor + 1).min(chars.len()),
            KeyCode::Up if head > 0 => {
                let previous = chars[..head - 1]
                    .iter()
                    .rposition(|&ch| ch == '\n')
                    .map_or(0, |pos| pos + 1);
                cursor = (previous + cursor - head).min(head - 1);
            }
            KeyCode::Down if end < chars.len() => {
                let next = chars[end + 1..]
                    .iter()
                    .position(|&ch| ch == '\n')
                    .map_or(chars.len(), |pos| end + 1 + pos);
                cursor = (end + 1 + cursor - head).min(next);
            }
            KeyCode::Backspace if cursor > 0 => {
                remember(&mut undo, &chars, cursor);
                cursor -= 1;
                chars.remove(cursor);
                dirty = true;
                message.clear();
            }
            KeyCode::Delete if cursor < chars.len() => {
                remember(&mut undo, &chars, cursor);
                chars.remove(cursor);
                dirty = true;
                message.clear();
            }
            KeyCode::Char(_) | KeyCode::Enter | KeyCode::Tab
                if !ctrl && !key.modifiers.contains(KeyModifiers::ALT) =>
            {
                let input = match key.code {
                    KeyCode::Char(ch) => ch,
                    KeyCode::Tab => '\t',
                    _ => '\n',
                };
                remember(&mut undo, &chars, cursor);
                chars.insert(cursor, input);
                cursor += 1;
                dirty = true;
                message.clear();
            }
            _ => {}
        }
    }
}

fn remember(undo: &mut Vec<(Vec<char>, usize)>, chars: &[char], cursor: usize) {
    if undo.len() == 20 {
        undo.remove(0);
    }
    undo.push((chars.to_vec(), cursor));
}

fn cell_width(ch: char) -> usize {
    if ch == '\t' {
        4
    } else {
        ch.width().unwrap_or_default()
    }
}

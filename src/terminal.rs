mod editor;
mod explorer;
mod workspace;

use anyhow::{Context, Result, bail, ensure};
use crossterm::{
    cursor::{Hide, MoveTo, Show},
    event::{self, Event, KeyCode, KeyEventKind, KeyModifiers},
    execute, queue,
    style::{Print, ResetColor, SetBackgroundColor, SetForegroundColor},
    terminal::{self, Clear, ClearType, EnterAlternateScreen, LeaveAlternateScreen},
};
use nice_sync::{
    access::Membership,
    language::Applied,
    mesh,
    store::{read_json, write_json},
};
use serde::{Deserialize, Serialize};
use std::{
    env,
    fs::{self, File},
    io::{self, IsTerminal, Read, Seek, SeekFrom, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
};

#[derive(Clone, Default, Deserialize, Serialize)]
enum Config {
    #[default]
    Shared,
    Local(PathBuf),
    Publish(PathBuf),
    Applied,
}

impl Config {
    fn label(&self) -> String {
        match self {
            Self::Shared => "общий shared.sync".into(),
            Self::Local(path) => format!("локальный {}", path.display()),
            Self::Publish(path) => format!("общий {}", path.display()),
            Self::Applied => "применённый".into(),
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(default)]
struct Settings {
    config: Config,
    interval: u64,
    direct: Option<SocketAddr>,
    p2p_only: bool,
    show_route: bool,
    share: Option<String>,
    listen: Option<SocketAddr>,
    share_config: bool,
    editor: Option<String>,
    reduce_motion: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            config: Config::Shared,
            interval: 10,
            direct: None,
            p2p_only: false,
            show_route: false,
            share: None,
            listen: None,
            share_config: true,
            editor: None,
            reduce_motion: false,
        }
    }
}

impl Settings {
    fn sync(&self, command: &mut Command, repeat: bool) {
        command.arg(if repeat { "start" } else { "sync" });
        match &self.config {
            Config::Shared => {
                command.arg("--follow-config");
            }
            Config::Local(path) => {
                command.arg("--config").arg(path);
            }
            Config::Publish(path) => {
                command.arg("--publish-config").arg(path);
            }
            Config::Applied if repeat => {
                command.arg("--applied");
            }
            Config::Applied => {}
        }
        if repeat {
            command.arg("--every").arg(self.interval.to_string());
        }
        if let Some(address) = self.direct {
            command.arg("--direct").arg(address.to_string());
        }
        if self.p2p_only {
            command.arg("--p2p-only");
        }
        if self.show_route {
            command.arg("--show-route");
        }
        if let Some(share) = &self.share {
            command.arg("--share").arg(share);
        }
    }

    fn serve(&self, command: &mut Command) {
        command.arg("serve");
        if self.share_config {
            command.arg("--share-config");
            if let Some(editor) = &self.editor {
                command.arg("--config-editor").arg(editor);
            }
        }
        if let Some(address) = self.listen {
            command.arg("--direct").arg(address.to_string());
        }
    }
}

#[derive(Default)]
struct Session(Option<Child>);

impl Session {
    fn status(&mut self) -> Result<String> {
        match &mut self.0 {
            Some(child) => match child.try_wait()? {
                Some(status) => {
                    self.0 = None;
                    Ok(format!(
                        "Процесс завершён ({status}). Подробности в журнале."
                    ))
                }
                None => Ok(format!("Процесс запущен (PID {})", child.id())),
            },
            None => Ok("Обмен остановлен".into()),
        }
    }

    fn start(&mut self, command: &mut Command, log: &Path) -> Result<()> {
        ensure!(self.0.is_none(), "сначала остановите запущенный процесс");
        let output = File::create(log)?;
        self.0 = Some(
            command
                .stdin(Stdio::null())
                .stderr(output.try_clone()?)
                .stdout(output)
                .spawn()?,
        );
        Ok(())
    }

    fn stop(&mut self) -> Result<()> {
        if let Some(child) = &mut self.0 {
            if child.try_wait()?.is_none() && child.kill().is_err() && child.try_wait()?.is_none() {
                bail!("не удалось остановить процесс {}", child.id());
            }
            child.wait()?;
            self.0 = None;
        }
        Ok(())
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

pub fn run(state: Option<PathBuf>, home: Option<PathBuf>, legacy: bool) -> Result<()> {
    ensure!(
        io::stdin().is_terminal() && io::stdout().is_terminal(),
        "the menu requires an interactive terminal; run nice-sync --help for commands"
    );
    let work = home.unwrap_or(env::current_dir()?);
    let state = std::path::absolute(state.unwrap_or_else(|| work.join(".nice-sync")))?;
    fs::create_dir_all(&state)?;
    let settings_file = state.join("terminal.json");
    let log = state.join("terminal.log");
    let mut settings = read_json::<Option<Settings>>(&settings_file)?.unwrap_or_else(|| Settings {
        interval: if legacy { 10 } else { 2 },
        ..Settings::default()
    });
    let executable = env::current_exe()?;
    let command = || {
        let mut command = Command::new(&executable);
        command.current_dir(&work).arg("--state").arg(&state);
        command
    };
    if mesh::configured(&state) {
        return mesh_menu(&state, command, &settings_file, &mut settings);
    }
    if !legacy {
        let actions = ["Создать сеть", "Войти по приглашению", "Выход"];
        let mut cursor = 0;
        loop {
            let Some(action) = workspace::menu(
                "Nice Sync\nПодключение",
                &actions,
                &mut cursor,
                &state,
                settings.reduce_motion,
            )?
            else {
                return Ok(());
            };
            let result = match action {
                0 => (|| {
                    let network = prompt("Название сети")?;
                    let device = prompt("Имя этого устройства")?;
                    mesh::init(&state, network, device, enrollment_address()?)
                })(),
                1 => (|| {
                    let mut process = command();
                    process.args(["mesh", "join"]);
                    if let Some(address) = enrollment_address()? {
                        process.arg("--direct").arg(address.to_string());
                    }
                    run_child(&mut process, "подключение")
                })(),
                _ => return Ok(()),
            };
            if let Err(error) = result {
                eprintln!("{error:#}");
                pause()?;
            }
            if mesh::configured(&state) {
                return mesh_menu(&state, command, &settings_file, &mut settings);
            }
        }
    }
    let mut session = Session::default();
    let mut cursor = 0;
    loop {
        let header = format!(
            "Nice Sync  |  {}\n{}  |  {}",
            state.display(),
            session.status()?,
            settings.config.label()
        );
        let choices = [
            "Запустить фоновый обмен",
            "Синхронизировать один раз",
            "Запустить публикацию папок",
            "Остановить процесс",
            "Настройки",
            "Редактировать конфиг",
            "Проверить и применить конфиг",
            "Подключиться по коду",
            "Журнал",
            "Обновить из GitHub",
            "Выход",
            "Создать равноправную сеть",
        ];
        let Some(action) = workspace::menu(
            &header,
            &choices,
            &mut cursor,
            &state,
            settings.reduce_motion,
        )?
        else {
            return session.stop();
        };
        if action == 10 {
            return session.stop();
        }
        let result = (|| -> Result<()> {
            let mut process = command();
            match action {
                0 => {
                    settings.sync(&mut process, true);
                    run_child(&mut process, "запуск фонового обмена")?;
                }
                1 => {
                    settings.sync(&mut process, false);
                    session.start(&mut process, &log)?;
                }
                2 => {
                    settings.serve(&mut process);
                    session.start(&mut process, &log)?;
                }
                3 => {
                    if session.0.is_some() {
                        session.stop()?;
                    } else {
                        crate::background::stop(&state)?;
                    }
                }
                4 => edit_settings(&mut settings, &settings_file, &work)?,
                5 => {
                    let file = config_file(&settings.config, &state, &work)?;
                    if !editor::open(&file)? {
                        workspace::edit(&file, &state, settings.reduce_motion)?;
                    }
                }
                6 => {
                    let file = config_file(&settings.config, &state, &work)?;
                    if matches!(settings.config, Config::Shared | Config::Publish(_)) {
                        run_child(process.arg("check").arg(&file), "проверка")?;
                        println!("Общий конфиг применяется во время синхронизации.");
                    } else {
                        let device = Membership::load(&state)
                            .map(|member| member.device)
                            .or_else(|_| Applied::load(&state).map(|applied| applied.device))
                            .or_else(|_| prompt("Имя устройства"))?;
                        ensure!(!device.is_empty(), "укажите имя устройства");
                        run_child(
                            process.arg("apply").arg(&file).arg("--device").arg(device),
                            "применение",
                        )?;
                    }
                    pause()?;
                }
                7 => {
                    run_child(process.arg("join"), "подключение")?;
                    if mesh::configured(&state) {
                        return Ok(());
                    }
                    pause()?;
                }
                8 => {
                    let background_log = state.join("background/sync.log");
                    let selected = if session.0.is_some() || !background_log.is_file() {
                        &log
                    } else {
                        &background_log
                    };
                    let mut file =
                        File::open(selected).context("журнал появится после запуска обмена")?;
                    file.seek(SeekFrom::Start(file.metadata()?.len().saturating_sub(8192)))?;
                    let mut bytes = Vec::new();
                    file.take(8192).read_to_end(&mut bytes)?;
                    for character in String::from_utf8_lossy(&bytes).chars() {
                        if !character.is_control() || matches!(character, '\n' | '\r' | '\t') {
                            print!("{character}");
                        }
                    }
                    pause()?;
                }
                9 => {
                    run_child(process.arg("update"), "обновление")?;
                    println!("Следующий запуск использует новую сборку.");
                    pause()?;
                }
                11 => {
                    let network = prompt("Название новой сети")?;
                    let device = prompt("Имя этого устройства")?;
                    mesh::init(&state, network, device, settings.listen)?;
                }
                _ => unreachable!(),
            }
            Ok(())
        })();
        if let Err(error) = result {
            eprintln!("{error:#}");
            pause()?;
        }
        if mesh::configured(&state) {
            session.stop()?;
            return mesh_menu(&state, command, &settings_file, &mut settings);
        }
    }
}

fn enrollment_address() -> Result<Option<SocketAddr>> {
    let address = prompt("Локальный IP:порт этого устройства (Enter — автоматически)")?;
    if address.is_empty() {
        Ok(None)
    } else {
        Ok(Some(
            address.parse().context("Укажите собственный IP:порт")?,
        ))
    }
}

fn mesh_menu(
    state: &Path,
    command: impl Fn() -> Command,
    settings_file: &Path,
    settings: &mut Settings,
) -> Result<()> {
    let mut cursor = 0;
    let actions = [
        "Обзор",
        "Устройства",
        "Файлы",
        "Конфигурация",
        "Настройки",
        "Сообщения",
        "Обновление",
        "Выход",
    ];
    loop {
        let header = format!("Nice Sync\nРавноправная сеть  ·  {}", state.display());
        let Some(action) = workspace::menu(
            &header,
            &actions,
            &mut cursor,
            state,
            settings.reduce_motion,
        )?
        else {
            return Ok(());
        };
        let result = (|| -> Result<()> {
            let mut process = command();
            let (title, items): (&str, &[(&str, usize)]) = match action {
                0 => (
                    "Обзор",
                    &[
                        ("Запустить фоновый обмен", 0),
                        ("Остановить фоновый обмен", 1),
                        ("Состояние сети", 3),
                        ("Остановить обмен файлами пары", 9),
                    ],
                ),
                1 => (
                    "Устройства",
                    &[
                        ("Участники сети", 3),
                        ("Пригласить устройство (QR)", 2),
                        ("Отозвать доступ", 8),
                    ],
                ),
                2 => return explorer::browse(state),
                3 => (
                    "Конфигурация",
                    &[("Редактировать общий конфиг", 5), ("Входящие связи", 11)],
                ),
                4 => return edit_mesh_settings(state, settings, settings_file),
                5 => ("Сообщения", &[("Читать сообщения", 12), ("Написать", 4)]),
                6 => (
                    "Обновление из GitHub",
                    &[("Установить последнюю версию", 7)],
                ),
                _ => return Ok(()),
            };
            let labels = items.iter().map(|item| item.0).collect::<Vec<_>>();
            let Some(i) = choose(title, &labels, &mut 0)? else {
                return Ok(());
            };
            let action = items[i].1;
            match action {
                0 => {
                    process
                        .arg("start")
                        .arg("--every")
                        .arg(settings.interval.to_string());
                    if let Some(address) = settings.listen {
                        process.arg("--direct").arg(address.to_string());
                    }
                    run_child(&mut process, "запуск")?;
                }
                1 => crate::background::stop(state)?,
                2 => {
                    let code = mesh::invite(state, prompt("Имя нового устройства")?)?;
                    crate::show_invitation(&code, true)?;
                    pause()?;
                }
                3 | 12 => show_mesh_status(state, action == 12)?,
                11 => explorer::browse(state)?,
                4 => {
                    mesh::message(state, prompt("Сообщение для участников")?)?;
                }
                5 => {
                    edit_mesh_policy(state, settings.reduce_motion)?;
                }

                7 => {
                    run_child(process.arg("update"), "обновление")?;
                    pause()?;
                }
                8 | 9 => manage_members(state, action == 9)?,
                _ => {}
            }
            Ok(())
        })();
        if action == 7 {
            return Ok(());
        }
        if let Err(error) = result {
            eprintln!("{error:#}");
            pause()?;
        }
    }
}

pub fn edit_mesh_policy(state: &Path, reduced: bool) -> Result<()> {
    mesh::edit_draft(state, |file| {
        if !editor::open(file)? {
            workspace::edit_with(file, state, reduced, |source| {
                mesh::validate_draft(state, source)
            })?;
        }
        Ok(())
    })
}

#[derive(Default)]
struct Summary {
    lines: Vec<String>,
    counts: Option<(usize, usize)>,
}
fn mesh_summary(state: &Path) -> Summary {
    let Ok(status) = mesh::snapshot(state) else {
        return Summary {
            lines: vec!["Нет данных сети".into()],
            counts: None,
        };
    };
    let local = status
        .members
        .iter()
        .find(|(_, member)| member.key == status.device)
        .map_or("—", |(name, _)| name.as_str());
    Summary {
        counts: (!status.conflict)
            .then(|| (status.members.len(), status.configured_folders().count())),
        lines: vec![
            format!("Сеть   {}", status.network),
            format!("Здесь  {local}"),
            if status.conflict {
                "Конфликт конфигурации".into()
            } else {
                format!(
                    "Устройств {} · Папок {}",
                    status.members.len(),
                    status.configured_folders().count()
                )
            },
        ],
    }
}

fn show_mesh_status(state: &Path, chat: bool) -> Result<()> {
    let status = mesh::snapshot(state)?;
    let mut rows = vec![];
    if status.conflict {
        rows.push("Конфликт конфига · объедините редакции из mesh status".into());
    }
    for (name, member) in &status.members {
        let local = if member.key == status.device {
            " · это устройство"
        } else {
            ""
        };
        rows.push(format!("Устройство   {name}{local}"));
    }
    for name in status.configured_folders() {
        rows.push(format!("Папка        {name}"));
    }
    if chat {
        rows.clear();
        if status.messages.is_empty() {
            rows.push("Сообщений пока нет".into());
        }
        for message in &status.messages {
            let author = status
                .members
                .iter()
                .find(|(_, member)| member.key == message.author)
                .map_or("Бывший участник", |(name, _)| name);
            rows.push(format!("{author}   ·   {}", message.text));
        }
    }
    rows.push("Назад".into());
    let mut cursor = 0;
    let labels: Vec<_> = rows.iter().map(String::as_str).collect();
    while let Some(i) = choose(
        &format!(
            "{}  /  {}",
            status.network,
            if chat {
                "Сообщения"
            } else {
                "Обзор сети"
            }
        ),
        &labels,
        &mut cursor,
    )? {
        if i + 1 == rows.len() {
            break;
        }
        let lines = wrap_text(&rows[i], dialog_width()?);
        choose(
            "Подробнее",
            &lines.iter().map(String::as_str).collect::<Vec<_>>(),
            &mut 0,
        )?;
    }
    Ok(())
}

fn manage_members(state: &Path, pair: bool) -> Result<()> {
    let status = mesh::snapshot(state)?;
    let mut names: Vec<_> = status
        .members
        .iter()
        .filter(|(_, m)| pair || m.key != status.device)
        .map(|(name, _)| name.as_str())
        .collect();
    ensure!(
        names.len() > usize::from(pair),
        "Недостаточно других устройств в сети"
    );
    let title = if pair {
        "Первое устройство"
    } else {
        "Отозвать доступ"
    };
    let Some(i) = choose(title, &names, &mut 0)? else {
        return Ok(());
    };
    let first = names.remove(i);
    if pair {
        let Some(j) = choose(&format!("{first}  /  Второе устройство"), &names, &mut 0)?
        else {
            return Ok(());
        };
        let second = names[j];
        if choose(
            &format!("{first} ↔ {second}\nОстановить обмен во всех папках?"),
            &["Отмена", "Остановить обмен"],
            &mut 0,
        )? == Some(1)
        {
            mesh::pause_pair(state, first, second)?;
        }
    } else if choose(
        &format!("Отозвать доступ у {first}?"),
        &["Отмена", "Отозвать доступ"],
        &mut 0,
    )? == Some(1)
    {
        mesh::revoke(state, first)?;
    }
    Ok(())
}

fn edit_mesh_settings(state: &Path, settings: &mut Settings, file: &Path) -> Result<()> {
    let mut cursor = 0;
    loop {
        let address = settings
            .listen
            .map(|address| address.to_string())
            .unwrap_or_else(|| "авто".into());
        let listen = format!("Локальный адрес  {address}");
        let seconds = format!("Интервал  {} с", settings.interval);
        let animation = format!(
            "{}  Меньше анимации",
            if settings.reduce_motion { "[x]" } else { "[ ]" }
        );
        match choose(
            &format!("Сетевые настройки  ·  {}", state.display()),
            &[&listen, &seconds, &animation, "Назад"],
            &mut cursor,
        )? {
            Some(0) => {
                settings.listen = optional(prompt("IP:порт этого устройства, пусто для авто")?)
                    .map(|text| text.parse())
                    .transpose()?
            }
            Some(1) => {
                let seconds = prompt("Интервал в секундах")?.parse()?;
                ensure!(seconds > 0, "интервал должен быть положительным");
                settings.interval = seconds;
            }
            Some(2) => settings.reduce_motion = !settings.reduce_motion,
            _ => return Ok(()),
        }
        write_json(file, settings)?;
    }
}

fn config_file(config: &Config, state: &Path, work: &Path) -> Result<PathBuf> {
    match config {
        Config::Local(path) | Config::Publish(path) => Ok(path.clone()),
        Config::Applied => Ok(Applied::load(state)
            .ok()
            .and_then(|applied| applied.file)
            .unwrap_or_else(|| work.join("network.sync"))),
        Config::Shared => {
            let path = state.join("shared.sync");
            ensure!(
                path.is_file(),
                "сначала получите shared.sync при синхронизации"
            );
            Ok(path)
        }
    }
}

fn run_child(command: &mut Command, operation: &str) -> Result<()> {
    let status = command.status().with_context(|| operation.to_owned())?;
    ensure!(
        status.success(),
        "{operation} завершено с ошибкой ({status})"
    );
    Ok(())
}

fn edit_settings(saved: &mut Settings, file: &Path, work: &Path) -> Result<()> {
    let mut cursor = 0;
    loop {
        let mut settings = saved.clone();
        let value = |value: Option<String>| value.unwrap_or_else(|| "авто".into());
        let toggle = |value| if value { "да" } else { "нет" };
        let rows = [
            format!("Источник конфига  {}", settings.config.label()),
            format!("Интервал  {} с", settings.interval),
            format!(
                "Адрес подключения  {}",
                value(settings.direct.map(|a| a.to_string()))
            ),
            format!("Только P2P  {}", toggle(settings.p2p_only)),
            format!("Показывать маршрут  {}", toggle(settings.show_route)),
            format!(
                "Публикация для обмена  {}",
                settings.share.as_deref().unwrap_or("все")
            ),
            format!(
                "Адрес прослушивания  {}",
                value(settings.listen.map(|a| a.to_string()))
            ),
            format!("Раздавать конфиг  {}", toggle(settings.share_config)),
            format!(
                "Редактор общего конфига  {}",
                settings.editor.as_deref().unwrap_or("—")
            ),
            format!("Меньше анимации  {}", toggle(settings.reduce_motion)),
            "Назад".into(),
        ];
        let items = rows.each_ref().map(String::as_str);
        let result = (|| -> Result<bool> {
            match choose(
                "Настройки  |  изменения действуют при следующем запуске обмена",
                &items,
                &mut cursor,
            )? {
                Some(0) => {
                    let mut selected = 0;
                    let mode = choose(
                        "Источник конфига",
                        &[
                            "Общий shared.sync",
                            "Локальный файл",
                            "Общий файл редактора",
                            "Применённый",
                        ],
                        &mut selected,
                    )?;
                    settings.config = match mode {
                        Some(0) => Config::Shared,
                        Some(1 | 2) => {
                            let input = prompt("Путь к файлу")?;
                            ensure!(!input.is_empty(), "укажите путь к файлу");
                            let path = work.join(input);
                            if mode == Some(1) {
                                Config::Local(path)
                            } else {
                                Config::Publish(path)
                            }
                        }
                        Some(3) => Config::Applied,
                        _ => return Ok(true),
                    };
                }
                Some(1) => {
                    let interval = prompt("Интервал в секундах")?.parse()?;
                    ensure!(interval > 0, "интервал должен быть положительным");
                    settings.interval = interval;
                }
                Some(2) => {
                    settings.direct = optional(prompt("IP:порт, пусто для авто")?)
                        .map(|text| {
                            let address: SocketAddr = text.parse()?;
                            ensure!(
                                !address.ip().is_unspecified() && address.port() != 0,
                                "укажите адрес узла и ненулевой порт"
                            );
                            Ok(address)
                        })
                        .transpose()?
                }
                Some(3) => settings.p2p_only = !settings.p2p_only,
                Some(4) => settings.show_route = !settings.show_route,
                Some(5) => settings.share = optional(prompt("Имя публикации, пусто для всех")?),
                Some(6) => {
                    settings.listen = optional(prompt("IP:порт, пусто для авто")?)
                        .map(|text| text.parse())
                        .transpose()?
                }
                Some(7) => settings.share_config = !settings.share_config,
                Some(8) => {
                    settings.editor = optional(prompt("Имя устройства, пусто для отключения")?)
                }
                Some(9) => settings.reduce_motion = !settings.reduce_motion,
                _ => return Ok(false),
            }
            write_json(file, &settings)?;
            Ok(true)
        })();
        match result {
            Ok(false) => return Ok(()),
            Ok(true) => *saved = settings,
            Err(error) => {
                eprintln!("{error:#}");
                pause()?;
            }
        }
    }
}

fn optional(text: String) -> Option<String> {
    (!text.is_empty()).then_some(text)
}

fn prompt(label: &str) -> Result<String> {
    print!("{label}: ");
    io::stdout().flush()?;
    let mut value = String::new();
    ensure!(io::stdin().read_line(&mut value)? != 0, "ввод завершён");
    Ok(value.trim().to_owned())
}

fn pause() -> Result<()> {
    prompt("Enter — вернуться в меню")?;
    Ok(())
}

struct Screen;

impl Drop for Screen {
    fn drop(&mut self) {
        let _ = terminal::disable_raw_mode();
        let _ = execute!(
            io::stdout(),
            ResetColor,
            Show,
            event::DisableMouseCapture,
            LeaveAlternateScreen
        );
    }
}

fn dialog_width() -> Result<usize> {
    Ok(usize::from(
        terminal::size()?.0.saturating_sub(10).clamp(1, 68),
    ))
}

fn wrap_text(text: &str, limit: usize) -> Vec<String> {
    use unicode_width::UnicodeWidthChar;
    let mut lines = vec![];
    let mut line = String::new();
    let mut width = 0;
    for ch in text.chars() {
        let n = ch.width().unwrap_or(0);
        if ch == '\n' || width + n > limit {
            lines.push(std::mem::take(&mut line));
            width = 0;
        }
        if !ch.is_control() && n <= limit {
            line.push(ch);
            width += n;
        }
    }
    lines.push(line);
    lines
}

fn choose(header: &str, rows: &[&str], selected: &mut usize) -> Result<Option<usize>> {
    use event::{MouseButton, MouseEventKind};
    use workspace::{ACCENT, DARK, TEXT};
    terminal::enable_raw_mode()?;
    let _screen = Screen;
    let mut out = io::stdout();
    execute!(out, EnterAlternateScreen, Hide, event::EnableMouseCapture)?;
    loop {
        let (w, h) = terminal::size()?;
        let width = w.saturating_sub(2).clamp(1, 72);
        let x = w.saturating_sub(width) / 2;
        let heading = wrap_text(header, width.into());
        let shown = heading.len().min(h.saturating_sub(3) as usize);
        let visible = rows
            .len()
            .min((h as usize).saturating_sub(shown + 4).max(1));
        let top = (h as usize).saturating_sub(shown + visible + 3) / 2;
        let start = (top + shown + 1).min(h.saturating_sub(1) as usize);
        let first = selected
            .saturating_sub(visible / 2)
            .min(rows.len() - visible);
        let paint = |out: &mut io::Stdout, y: usize, label: &str, fg, bg| -> Result<()> {
            let line = &wrap_text(label, width.into())[0];
            let padding = usize::from(width)
                .saturating_sub(unicode_width::UnicodeWidthStr::width(line.as_str()));
            queue!(
                out,
                MoveTo(x, y as u16),
                SetBackgroundColor(bg),
                SetForegroundColor(fg),
                Print(line),
                Print(" ".repeat(padding))
            )?;
            Ok(())
        };
        queue!(out, SetBackgroundColor(DARK), Clear(ClearType::All))?;
        for (i, line) in heading.iter().take(shown).enumerate() {
            paint(&mut out, top + i, line, ACCENT, DARK)?;
        }
        for (i, label) in rows.iter().skip(first).take(visible).enumerate() {
            if i + first == *selected {
                paint(&mut out, start + i, &format!(" › {label}"), DARK, ACCENT)?;
            } else {
                paint(&mut out, start + i, &format!("   {label}"), TEXT, DARK)?;
            }
        }
        if start + visible + 1 < h as usize {
            let hint = if rows[*selected].starts_with('[') {
                "Пробел  Переключить"
            } else {
                "→ Enter  Открыть"
            };
            paint(
                &mut out,
                start + visible + 1,
                &format!(
                    "↑↓  {hint}    ← Esc  Назад    {}/{}",
                    *selected + 1,
                    rows.len()
                ),
                ACCENT,
                DARK,
            )?;
        }
        out.flush()?;
        let code = loop {
            match event::read()? {
                Event::Resize(..) => break KeyCode::Null,
                Event::Key(key) if key.kind != KeyEventKind::Release => {
                    if key.code == KeyCode::Char('c')
                        && key.modifiers.contains(KeyModifiers::CONTROL)
                    {
                        return Ok(None);
                    }
                    break key.code;
                }
                Event::Mouse(mouse) => match mouse.kind {
                    MouseEventKind::ScrollUp => break KeyCode::Up,
                    MouseEventKind::ScrollDown => break KeyCode::Down,
                    MouseEventKind::Down(MouseButton::Left)
                        if (x..x + width).contains(&mouse.column)
                            && (start..start + visible).contains(&(mouse.row as usize)) =>
                    {
                        *selected = first + mouse.row as usize - start;
                        break KeyCode::Enter;
                    }
                    _ => {}
                },
                _ => {}
            }
        };
        match code {
            KeyCode::Up => *selected = selected.checked_sub(1).unwrap_or(rows.len() - 1),
            KeyCode::Down => *selected = (*selected + 1) % rows.len(),
            KeyCode::PageUp => *selected = selected.saturating_sub(visible),
            KeyCode::PageDown => *selected = (*selected + visible).min(rows.len() - 1),
            KeyCode::Home => *selected = 0,
            KeyCode::End => *selected = rows.len() - 1,
            KeyCode::Right | KeyCode::Enter => return Ok(Some(*selected)),
            KeyCode::Char(' ') if rows[*selected].starts_with('[') => return Ok(Some(*selected)),
            KeyCode::Esc | KeyCode::Left | KeyCode::Backspace => return Ok(None),
            _ => {}
        }
    }
}

#[cfg(test)]
mod dialog_tests {
    use super::*;
    #[test]
    fn wraps_by_display_cells_and_removes_terminal_controls() {
        assert_eq!(wrap_text("АБ界\x1b!\nя", 4), ["АБ界", "!", "я"]);
    }
    #[test]
    fn menu_reads_real_profile() {
        let dir = tempfile::tempdir().unwrap();
        mesh::init(dir.path(), "home".into(), "office".into(), None).unwrap();
        let summary = mesh_summary(dir.path());
        assert!(summary.lines[0].contains("home"));
        assert!(summary.lines[1].contains("office"));
        assert_eq!(summary.lines[2], "Устройств 1 · Папок 0");
    }
}

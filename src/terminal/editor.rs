use anyhow::{Context, Result, ensure};
use nice_sync::{mesh, store::write_text};
use std::{
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

pub(super) const GUIDE: &str = include_str!("../../docs/mesh-reference.md");
pub(super) const LEGACY: &str = include_str!("../../docs/language.md");

pub(super) fn guide(state: &Path, fragment: Option<&str>) -> Result<String> {
    let status = mesh::snapshot(state)?;
    let names = status
        .members
        .keys()
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    let mut help = format!("Устройства сети: {names}\n\n");
    if let Some(fragment) = fragment {
        help.push_str(&format!(
            "Строка для paths (вставь между фигурными скобками):\n\n    {fragment}\n\n"
        ));
    }
    help.push_str(GUIDE);
    Ok(help)
}

#[cfg(windows)]
fn programs() -> Vec<PathBuf> {
    let mut list = vec![PathBuf::from("code.cmd")];
    for directory in ["LOCALAPPDATA", "ProgramFiles", "ProgramFiles(x86)"] {
        if let Some(base) = std::env::var_os(directory) {
            let mut base = PathBuf::from(base);
            if directory == "LOCALAPPDATA" {
                base.push("Programs");
            }
            list.push(base.join("Microsoft VS Code/bin/code.cmd"));
        }
    }
    list
}

#[cfg(not(windows))]
fn programs() -> Vec<PathBuf> {
    if ["DISPLAY", "WAYLAND_DISPLAY", "VSCODE_IPC_HOOK_CLI"]
        .iter()
        .any(|k| std::env::var_os(k).is_some_and(|v| !v.is_empty()))
    {
        ["code", "code-oss", "codium"]
            .into_iter()
            .map(PathBuf::from)
            .collect()
    } else {
        Vec::new()
    }
}

pub(super) fn open(file: &Path, state: &Path, guide: &str) -> Result<bool> {
    let folder = state.join("help");
    std::fs::create_dir_all(&folder)?;
    let help = folder.join(if guide == LEGACY {
        "network-sync.md"
    } else {
        "mesh.md"
    });
    write_text(&help, guide)?;
    for program in programs() {
        if open_windows(&program, file, &help)? {
            return Ok(true);
        }
    }
    #[cfg(windows)]
    {
        if let Ok(mut child) = Command::new("notepad.exe").arg(&help).spawn() {
            std::thread::spawn(move || {
                let _ = child.wait();
            });
        }
        let status = Command::new("notepad.exe").arg(file).status()?;
        ensure!(status.success(), "Блокнот завершился с ошибкой");
        Ok(true)
    }
    #[cfg(not(windows))]
    Ok(false)
}

fn open_windows(program: &Path, file: &Path, help: &Path) -> Result<bool> {
    // Only the config holds the editor lock. Leaving the guide open is fine.
    let mut command = Command::new(program);
    let status = command.arg("--new-window").arg(help).status();
    match status {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e).context("Не удалось открыть справку"),
        Ok(s) if !s.success() => return Ok(false),
        _ => {}
    }
    let status = Command::new(program)
        .args(["--new-window", "--wait"])
        .arg(file)
        .status()?;
    ensure!(status.success(), "Редактор завершился с ошибкой ({status})");
    Ok(true)
}

pub(super) fn copy(value: &str) -> Result<&'static str> {
    #[cfg(windows)]
    let programs: &[(&str, &[&str])] = &[(
        "powershell.exe",
        &[
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            "[Console]::InputEncoding = [Text.Encoding]::UTF8; Set-Clipboard -Value ([Console]::In.ReadToEnd()) -ErrorAction Stop",
        ],
    )];
    #[cfg(not(windows))]
    let programs: &[(&str, &[&str])] = &[
        ("wl-copy", &[]),
        ("xclip", &["-selection", "clipboard"]),
        ("xsel", &["--clipboard", "--input"]),
    ];
    for (name, args) in programs {
        let Ok(mut child) = Command::new(name)
            .args(*args)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        else {
            continue;
        };
        let sent = child.stdin.take().unwrap().write_all(value.as_bytes());
        if child.wait()?.success() && sent.is_ok() {
            return Ok("Скопировано");
        }
    }
    #[cfg(not(windows))]
    {
        use base64::{Engine, engine::general_purpose::STANDARD};
        let mut out = std::io::stdout().lock();
        write!(out, "\x1b]52;c;{}\x07", STANDARD.encode(value))?;
        out.flush()?;
        Ok("Отправлено терминалу (нужна поддержка OSC 52)")
    }
    #[cfg(windows)]
    anyhow::bail!("Буфер обмена недоступен")
}

#[test]
fn example_is_json() {
    let source = GUIDE
        .split("~~~json")
        .nth(1)
        .unwrap()
        .split("~~~")
        .next()
        .unwrap();
    let value: serde_json::Value = serde_json::from_str(source).unwrap();
    assert_eq!(value["study"]["exchange"].as_array().unwrap().len(), 2);
}

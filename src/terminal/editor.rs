use anyhow::{Context, Result, ensure};
use std::{io::ErrorKind, path::Path, process::Command};

#[cfg(windows)]
pub(super) fn open(file: &Path) -> Result<bool> {
    if launch(Command::new("code.cmd").arg("--wait").arg(file))? {
        return Ok(true);
    }
    for directory in ["LOCALAPPDATA", "ProgramFiles", "ProgramFiles(x86)"] {
        if let Some(base) = std::env::var_os(directory) {
            let base = std::path::PathBuf::from(base);
            let base = if directory == "LOCALAPPDATA" {
                base.join("Programs")
            } else {
                base
            };
            let code = base.join("Microsoft VS Code/bin/code.cmd");
            if code.is_file() && launch(Command::new(code).arg("--wait").arg(file))? {
                return Ok(true);
            }
        }
    }
    launch(Command::new("notepad.exe").arg(file))
}

#[cfg(not(windows))]
pub(super) fn open(file: &Path) -> Result<bool> {
    for variable in ["VISUAL", "EDITOR"] {
        if let Ok(editor) = std::env::var(variable)
            && !editor.trim().is_empty()
        {
            // The editor setting may contain arguments. The path is a separate shell argument.
            if Path::new(&editor).is_file() {
                return launch(Command::new(editor).arg(file));
            }
            return launch(
                Command::new("sh")
                    .arg("-c")
                    .arg(format!(r#"exec {editor} "$1""#))
                    .arg("nice-sync-editor")
                    .arg(file),
            );
        }
    }
    Ok(launch(Command::new("nano").arg(file))? || launch(Command::new("vi").arg(file))?)
}

fn launch(command: &mut Command) -> Result<bool> {
    match command.status() {
        Ok(status) => {
            ensure!(status.success(), "редактор завершился с ошибкой ({status})");
            Ok(true)
        }
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error).context("не удалось открыть редактор"),
    }
}

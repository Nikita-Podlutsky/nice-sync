use anyhow::Result;

#[cfg(any(target_os = "linux", windows))]
pub fn run() -> Result<()> {
    use anyhow::{Context, ensure};
    use nice_sync::store::lock_directory;
    use std::{env, fs, path::PathBuf, process::Command};

    const REPOSITORY: &str = "https://github.com/Nikita-Podlutsky/nice-sync.git";
    let executable = env::current_exe()?;
    let bin = executable.parent().context("executable has no directory")?;
    let executable_name = format!("nice-sync{}", env::consts::EXE_SUFFIX);
    ensure!(
        executable
            .file_name()
            .is_some_and(|name| name == executable_name.as_str())
            && bin.file_name().is_some_and(|name| name == "bin"),
        "install Nice Sync in a bin directory before running update"
    );

    let cache = bin.join(".nice-sync-update");
    let _lock = lock_directory(&cache)?;
    let staging = tempfile::tempdir_in(bin).context("creating update staging directory")?;
    let cargo_name = format!("cargo{}", env::consts::EXE_SUFFIX);
    let cargo = env::home_dir()
        .map(|home| home.join(".cargo/bin").join(&cargo_name))
        .filter(|path| path.is_file())
        .unwrap_or_else(|| PathBuf::from(cargo_name));
    println!("Building Nice Sync from GitHub (main)…");
    let mut command = Command::new(cargo);
    command
        .args([
            "install", "--git", REPOSITORY, "--branch", "main", "--locked", "--root",
        ])
        .arg(staging.path())
        .arg("nice-sync")
        .env("CARGO_TARGET_DIR", cache.join("target"));
    if cfg!(feature = "gui") {
        command.args(["--features", "gui"]);
    }
    let status = command.status().context("starting Cargo")?;
    ensure!(status.success(), "Cargo update failed ({status})");
    let built = staging.path().join("bin").join(executable_name);
    fs::OpenOptions::new()
        .write(true)
        .open(&built)?
        .sync_all()
        .context("flushing the staged executable")?;
    replace(&built, &executable, &cache)
        .with_context(|| format!("installing {}", executable.display()))?;
    #[cfg(windows)]
    println!("Restart running Nice Sync processes when ready to use the new build.");
    println!("Updated {}", executable.display());
    Ok(())
}

#[cfg(target_os = "linux")]
fn replace(
    built: &std::path::Path,
    executable: &std::path::Path,
    _: &std::path::Path,
) -> Result<()> {
    std::fs::rename(built, executable)?;
    Ok(())
}

#[cfg(windows)]
fn replace(
    built: &std::path::Path,
    executable: &std::path::Path,
    cache: &std::path::Path,
) -> Result<()> {
    use anyhow::{Context, bail};
    use std::fs;

    // Reclaim old images after their last process exits, keeping backups that are still in use.
    for entry in fs::read_dir(cache)?.flatten() {
        if entry.file_name().to_string_lossy().starts_with("previous-")
            && entry.file_type()?.is_dir()
        {
            let _ = fs::remove_file(entry.path().join("nice-sync.exe"));
            let _ = fs::remove_dir(entry.path());
        }
    }
    let backup = tempfile::Builder::new()
        .prefix("previous-")
        .tempdir_in(cache)?;
    let previous = backup.path().join("nice-sync.exe");
    fs::rename(executable, &previous).context("moving the running image aside")?;
    if let Err(error) = fs::rename(built, executable) {
        if let Err(rollback) = fs::rename(&previous, executable) {
            let backup = backup.keep();
            bail!(
                "update failed ({error}) and restoration failed ({rollback}); previous executable: {}",
                backup.join("nice-sync.exe").display()
            );
        }
        return Err(error).context("putting the new image in place; previous build restored");
    }
    // Windows keeps the old image mapped while this command or an earlier host uses it.
    let _ = backup.keep();
    Ok(())
}

#[cfg(not(any(target_os = "linux", windows)))]
pub fn run() -> Result<()> {
    anyhow::bail!("automatic updates are available on Windows and Linux");
}

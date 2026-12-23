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
    refresh_package(&cache, staging.path()).context("refreshing the Nice Sync build cache")?;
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
    let built = detached_image(&built, staging.path())?;
    fs::OpenOptions::new()
        .write(true)
        .open(&built)
        .with_context(|| format!("opening {} for flushing", built.display()))?
        .sync_all()
        .context("flushing the staged executable")?;
    replace(&built, &executable, &cache)
        .with_context(|| format!("installing {}", executable.display()))?;
    println!("Restart running Nice Sync processes when ready to use the new build.");
    println!("Updated {}", executable.display());
    Ok(())
}

#[cfg(any(target_os = "linux", windows))]
fn detached_image(
    built: &std::path::Path,
    staging: &std::path::Path,
) -> Result<std::path::PathBuf> {
    use anyhow::Context;
    // Cargo may hard-link a cached build to the currently running image.
    // Only open our private copy for writing, even when reinstalling the same build.
    let image = staging.join(format!("install{}", std::env::consts::EXE_SUFFIX));
    std::fs::copy(built, &image).context("copying the Cargo build out of the cache")?;
    Ok(image)
}

#[cfg(all(test, any(target_os = "linux", windows)))]
#[test]
fn reinstall_running_cached_build() -> Result<()> {
    use std::{env, fs};
    let running = env::current_exe()?;
    let root = tempfile::tempdir_in(running.parent().unwrap())?;
    let installed = root
        .path()
        .join(format!("nice-sync{}", env::consts::EXE_SUFFIX));
    let built = root.path().join("cached");
    fs::hard_link(&running, &installed)?;
    fs::hard_link(&installed, &built)?;
    let open = |path: &std::path::Path| fs::OpenOptions::new().write(true).open(path);
    #[cfg(windows)]
    let busy = 32;
    #[cfg(target_os = "linux")]
    let busy = libc::ETXTBSY;
    assert_eq!(open(&built).unwrap_err().raw_os_error(), Some(busy));
    let image = detached_image(&built, root.path())?;
    open(&image)?.sync_all()?;
    let cache = tempfile::tempdir_in(root.path())?;
    replace(&image, &installed, cache.path())?;
    open(&installed)?.sync_all()?;
    assert_eq!(open(&built).unwrap_err().raw_os_error(), Some(busy));
    assert_eq!(fs::metadata(installed)?.len(), fs::metadata(running)?.len());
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

#[cfg(any(target_os = "linux", windows))]
fn refresh_package(cache: &std::path::Path, staging: &std::path::Path) -> Result<()> {
    use std::{fs, io::ErrorKind};
    // Different Git checkouts with the same package version can share stale
    // fingerprints. Invalidate only our package, keeping compiled dependencies.
    let entries = match fs::read_dir(cache.join("target/release/.fingerprint")) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        other => other?,
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        if name
            .to_string_lossy()
            .strip_prefix("nice-sync-")
            .is_some_and(|hash| !hash.is_empty() && hash.bytes().all(|b| b.is_ascii_hexdigit()))
            && entry.file_type()?.is_dir()
        {
            fs::rename(entry.path(), staging.join(name))?;
        }
    }
    Ok(())
}

#[cfg(all(test, any(target_os = "linux", windows)))]
#[test]
fn refresh_only_the_application() -> Result<()> {
    let cache = tempfile::tempdir()?;
    let stage = tempfile::tempdir_in(cache.path())?;
    refresh_package(cache.path(), stage.path())?;
    let dir = cache.path().join("target/release/.fingerprint");
    std::fs::create_dir_all(dir.join("nice-sync-12ab"))?;
    std::fs::create_dir_all(dir.join("nice-sync-other-12ab"))?;
    refresh_package(cache.path(), stage.path())?;
    assert!(stage.path().join("nice-sync-12ab").is_dir());
    assert!(dir.join("nice-sync-other-12ab").is_dir());
    Ok(())
}

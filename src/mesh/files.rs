use super::{Event, History, Link, Mesh, Policy, enrollment, heads};
use crate::{
    language::Filter,
    published::{install, local_blob, remove},
    store::{
        Blob, Store, ensure_portable_catalog, fingerprint, is_link, local_path, lock_directory,
        push_version, read_json, scan, validate_path, write_json,
    },
    sync::FolderProgress,
    transfer::{PACK_BYTES, PartialFile, read_range},
    wire,
};
use anyhow::{Context, Result, bail, ensure};
use iroh::{EndpointId, endpoint::Connection};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::{Path, PathBuf},
    time::Instant,
};

const CONFLICT: &str = ".nice-conflict-";

#[derive(Deserialize, Serialize)]
pub(super) enum Request {
    Exchange(History),
    Enroll(enrollment::Enrollment),
    Manifest {
        revision: String,
        folder: String,
    },
    Read {
        revision: String,
        folder: String,
        path: String,
        blob: Blob,
        offset: u64,
    },
}

#[derive(Deserialize, Serialize)]
pub(super) enum Answer {
    Exchange(History),
    Enrolled(enrollment::Welcome),
    Manifest(BTreeMap<String, Blob>),
    Data,
}

fn active(mesh: &Mesh) -> Result<Option<(String, Policy)>> {
    let mut history = mesh.load()?;
    let tips = heads(&mesh.setup, &history);
    if tips.len() != 1 {
        return Ok(None);
    }
    let id = tips.into_iter().next().unwrap();
    let Event::Config { folders, .. } = history.remove(&id).unwrap().content.event else {
        unreachable!()
    };
    Ok(Some((id, folders)))
}

fn require_revision(mesh: &Mesh, revision: &str) -> Result<()> {
    let history = mesh.load()?;
    let tips = heads(&mesh.setup, &history);
    ensure!(
        tips.len() == 1 && tips.contains(revision),
        "configuration changed; retry the next exchange"
    );
    Ok(())
}

fn name(mesh: &Mesh, key: EndpointId) -> Result<String> {
    mesh.members()?
        .into_iter()
        .find(|(_, member)| member.key == key)
        .map(|(name, _)| name)
        .context("unknown participant")
}

fn permitted<'a>(
    mesh: &Mesh,
    policy: &'a Policy,
    folder: &str,
    source: EndpointId,
    target: EndpointId,
) -> Result<&'a Link> {
    let from = name(mesh, source)?;
    let to = name(mesh, target)?;
    policy
        .get(folder)
        .and_then(|folder| {
            folder
                .exchange
                .iter()
                .find(|link| link.from == from && link.to == to)
        })
        .context("no exchange rule for this folder and direction")
}

fn mount(mesh: &Mesh, policy: &Policy, folder: &str) -> Result<PathBuf> {
    let mounts: BTreeMap<String, PathBuf> = read_json(&mesh.directory.join("mounts.json"))?;
    let path = mounts
        .get(folder)
        .context("folder has no approved local mount")?;
    ensure!(
        path.is_absolute(),
        "approved local path must be absolute on this device"
    );
    let local = name(mesh, mesh.key.public())?;
    ensure!(
        policy
            .get(folder)
            .and_then(|folder| folder.paths.get(&local))
            == Some(path),
        "folder policy differs from the approved local path"
    );
    let metadata = fs::symlink_metadata(path)?;
    ensure!(
        metadata.is_dir() && !is_link(&metadata),
        "unsafe local mount"
    );
    let root = path.canonicalize()?;
    let state = mesh
        .directory
        .parent()
        .context("missing state root")?
        .canonicalize()?;
    ensure!(
        !root.starts_with(&state) && !state.starts_with(&root),
        "folder overlaps Nice Sync state"
    );
    for (other, path) in &mounts {
        if other != folder
            && let Ok(path) = path.canonicalize()
        {
            ensure!(
                !root.starts_with(&path) && !path.starts_with(&root),
                "approved folders overlap"
            );
        }
    }
    Ok(root)
}

fn ignored(filters: &[Filter], path: &str, directory: bool) -> bool {
    path.split('/')
        .any(|component| component.contains(CONFLICT))
        || filters.iter().any(|filter| filter.matches(path, directory))
}

pub(super) fn serve(mesh: &Mesh, peer: EndpointId, request: Request) -> Result<(Answer, Vec<u8>)> {
    ensure!(
        mesh.knows(mesh.key.public())?,
        "local participant has been revoked"
    );
    if let Request::Enroll(enrollment) = request {
        return Ok((
            Answer::Enrolled(enrollment::enroll(mesh, peer, enrollment)?),
            Vec::new(),
        ));
    }
    ensure!(mesh.knows(peer)?, "participant is not registered");
    let (revision, folder) = match &request {
        Request::Exchange(_) => {
            let Request::Exchange(history) = request else {
                unreachable!()
            };
            return Ok((Answer::Exchange(mesh.exchange(history)?), Vec::new()));
        }
        Request::Manifest { revision, folder }
        | Request::Read {
            revision, folder, ..
        } => (revision, folder),
        Request::Enroll(_) => unreachable!(),
    };
    let (id, policy) =
        active(mesh)?.context("folder exchange requires one active configuration")?;
    ensure!(
        &id == revision,
        "configuration changed; retry the next exchange"
    );
    let link = permitted(mesh, &policy, folder, mesh.key.public(), peer)?;
    let root = mount(mesh, &policy, folder)?;
    let filters = policy[folder].filters(link)?;
    match request {
        Request::Manifest { .. } => {
            let files = scan(&root, |path, directory| ignored(&filters, path, directory))?
                .into_iter()
                .map(|(path, file)| Ok((path, fingerprint(&mut File::open(file)?)?)))
                .collect::<Result<_>>()?;
            Ok((Answer::Manifest(files), Vec::new()))
        }
        Request::Read {
            path, blob, offset, ..
        } => {
            validate_path(&path)?;
            ensure!(!ignored(&filters, &path, false), "file is excluded");
            ensure!(offset < blob.size, "invalid file offset");
            let source = local_path(&root, &path)?;
            ensure!(
                fs::metadata(&source)?.len() == blob.size,
                "file changed since the manifest"
            );
            let bytes = read_range(
                &source,
                offset,
                (blob.size - offset).min(PACK_BYTES as u64) as usize,
            )?;
            Ok((Answer::Data, bytes))
        }
        Request::Exchange(_) | Request::Enroll(_) => unreachable!(),
    }
}

pub(super) async fn pull(mesh: &Mesh, connection: &Connection) -> Result<()> {
    let Some((revision, policy)) = active(mesh)? else {
        return Ok(());
    };
    let source = connection.remote_id();
    let mut errors = Vec::new();
    for folder in policy.keys() {
        if let Ok(link) = permitted(mesh, &policy, folder, source, mesh.key.public()) {
            let label = format!("{folder} ← {}", name(mesh, source)?);
            let mut progress = FolderProgress {
                phase: "comparing".into(),
                ..FolderProgress::default()
            };
            mesh.report(&label, &progress);
            let result = pull_folder(
                mesh,
                connection,
                &revision,
                &policy,
                folder,
                link,
                &label,
                &mut progress,
            )
            .await;
            if let Err(error) = result {
                progress.phase = "error".into();
                progress.error = Some(format!("{error:#}"));
                errors.push(format!("{folder}: {error:#}"));
            } else {
                progress.phase = "complete".into();
            }
            progress.eta_seconds = None;
            mesh.report(&label, &progress);
        }
    }
    ensure!(errors.is_empty(), "{}", errors.join("; "));
    Ok(())
}

#[derive(Deserialize, Serialize)]
struct Receipt {
    author: EndpointId,
    blob: Blob,
    #[serde(default)]
    origin: Option<PathBuf>,
}

#[allow(clippy::too_many_arguments)]
async fn pull_folder(
    mesh: &Mesh,
    connection: &Connection,
    revision: &str,
    policy: &Policy,
    folder: &str,
    link: &Link,
    label: &str,
    progress: &mut FolderProgress,
) -> Result<()> {
    let root = mount(mesh, policy, folder)?;
    let (answer, data) = wire::call(
        connection,
        &Request::Manifest {
            revision: revision.into(),
            folder: folder.into(),
        },
        &[],
    )
    .await?;
    let Answer::Manifest(files) = answer else {
        bail!("expected file manifest");
    };
    ensure!(data.is_empty(), "unexpected file manifest body");
    let directory = folder_state(mesh, folder, &root);
    let peer = connection.remote_id();
    let origin = &policy[folder].paths[&link.from];
    let filters = policy[folder].filters(link)?;
    let receipt_file = directory.join("receipts.json");
    let receipts: BTreeMap<String, Receipt> = read_json(&receipt_file)?;
    let mut pending = Vec::new();
    for (path, blob) in &files {
        validate_path(path)?;
        blob.validate()?;
        ensure!(!ignored(&filters, path, false), "file is excluded");
        let current = local_blob(&root, path)?;
        if current.as_ref() == Some(blob) {
            continue;
        }
        if current.is_some() && !can_replace(link, &receipts, path, origin, peer, current.as_ref())
        {
            let target = conflict(&root, path, blob)?;
            if local_blob(&root, &target)?.as_ref() == Some(blob) {
                continue;
            }
        }
        pending.push((path, blob));
    }
    progress.phase = "transferring".into();
    progress.direction = Some("download".into());
    progress.total_bytes = Some(pending.iter().map(|(_, blob)| blob.size).sum());
    progress.total_files = pending.len();
    progress.indexed_files = files.len();
    progress.upcoming = pending
        .iter()
        .take(5)
        .map(|(path, _)| (*path).clone())
        .collect();
    mesh.report(label, progress);
    let started = Instant::now();
    let mut transferred = 0;
    for (index, (path, blob)) in pending.iter().copied().enumerate() {
        let partial = PartialFile::new(&directory.join("partial").join(peer.to_string()), blob)?;
        let mut offset = partial.offset()?;
        progress.path = Some(path.clone());
        progress.completed_bytes += offset;
        while offset < blob.size {
            require_revision(mesh, revision)?;
            let (answer, data) = wire::call(
                connection,
                &Request::Read {
                    revision: revision.into(),
                    folder: folder.into(),
                    path: path.clone(),
                    blob: blob.clone(),
                    offset,
                },
                &[],
            )
            .await?;
            ensure!(matches!(answer, Answer::Data), "expected file data");
            offset = partial.append(offset, &data)?;
            transferred += data.len() as u64;
            progress.completed_bytes += data.len() as u64;
            progress.bytes_per_second =
                (transferred as f64 / started.elapsed().as_secs_f64().max(0.001)) as u64;
            progress.eta_seconds = (progress.bytes_per_second > 0).then(|| {
                progress
                    .total_bytes
                    .unwrap_or(0)
                    .saturating_sub(progress.completed_bytes)
                    .div_ceil(progress.bytes_per_second)
            });
            mesh.report(label, progress);
        }
        let source = partial.verified()?;
        {
            let _lock = lock_directory(&directory.join("write"))?;
            let _ledger = mesh.ledger_lock()?;
            require_revision(mesh, revision)?;
            let mut receipts: BTreeMap<String, Receipt> = read_json(&receipt_file)?;
            let current = local_blob(&root, path)?;
            if current.as_ref() != Some(blob) {
                let original = current.is_none()
                    || can_replace(link, &receipts, path, origin, peer, current.as_ref());
                let destination = if original {
                    path.clone()
                } else {
                    conflict(&root, path, blob)?
                };
                let destination_path = local_path(&root, &destination)?;
                ensure!(!destination_path.is_dir(), "destination is a directory");
                let expected = if original { current.as_ref() } else { None };
                let observed = local_blob(&root, &destination)?;
                if observed.as_ref() != Some(blob) {
                    ensure!(
                        observed.as_ref() == expected,
                        "destination changed during transfer"
                    );
                    if expected.is_some() {
                        archive(&directory, &destination, "local", Some(&destination_path))?;
                    }
                    archive(&directory, &destination, &link.from, Some(source))?;
                    install(&root, &destination, source, blob)?;
                    if !original {
                        progress.conflicts += 1;
                    }
                }
                if original {
                    receipts.insert(
                        path.clone(),
                        Receipt {
                            author: peer,
                            blob: blob.clone(),
                            origin: Some(origin.clone()),
                        },
                    );
                    write_json(&receipt_file, &receipts)?;
                }
            }
        }
        partial.remove()?;
        progress.completed_files += 1;
        progress.upcoming = pending
            .iter()
            .skip(index + 1)
            .take(5)
            .map(|(path, _)| (*path).clone())
            .collect();
        mesh.report(label, progress);
    }
    if link.propagate_delete {
        let _lock = lock_directory(&directory.join("write"))?;
        let _ledger = mesh.ledger_lock()?;
        require_revision(mesh, revision)?;
        let mut receipts: BTreeMap<String, Receipt> = read_json(&receipt_file)?;
        let mut confirmed = Vec::new();
        for (path, receipt) in &receipts {
            if !files.contains_key(path)
                && !ignored(&filters, path, false)
                && receipt.author == peer
                && receipt.origin.as_ref() == Some(origin)
                && local_blob(&root, path)?.as_ref() == Some(&receipt.blob)
            {
                let source = local_path(&root, path)?;
                archive(&directory, path, "local", Some(&source))?;
                ensure!(
                    local_blob(&root, path)?.as_ref() == Some(&receipt.blob),
                    "file changed before deletion"
                );
                remove(&root, path)?;
                archive(&directory, path, &link.from, None)?;
                confirmed.push(path.clone());
            }
        }
        if !confirmed.is_empty() {
            for path in confirmed {
                receipts.remove(&path);
            }
            write_json(&receipt_file, &receipts)?;
        }
    }
    Ok(())
}

fn can_replace(
    link: &Link,
    receipts: &BTreeMap<String, Receipt>,
    path: &str,
    origin: &Path,
    peer: EndpointId,
    current: Option<&Blob>,
) -> bool {
    link.replace
        && receipts.get(path).is_some_and(|receipt| {
            receipt.author == peer
                && receipt.origin.as_deref() == Some(origin)
                && current == Some(&receipt.blob)
        })
}

fn folder_state(mesh: &Mesh, folder: &str, root: &Path) -> PathBuf {
    let root_id = blake3::hash(root.as_os_str().as_encoded_bytes()).to_hex();
    mesh.directory
        .join("folders")
        .join(folder)
        .join(root_id.as_str())
}

pub(super) fn archive_store(mesh: &Mesh, folder: &str) -> Result<Store> {
    validate_path(folder)?;
    ensure!(
        !folder.contains('/'),
        "folder name must be a single component"
    );
    let mounts: BTreeMap<String, PathBuf> = read_json(&mesh.directory.join("mounts.json"))?;
    let root = mounts
        .get(folder)
        .context("folder has no approved local mount")?
        .canonicalize()?;
    Store::open_wait(&folder_state(mesh, folder, &root).join("archive"))
}

fn archive(directory: &Path, path: &str, author: &str, source: Option<&Path>) -> Result<()> {
    let mut store = Store::open_wait(&directory.join("archive"))?;
    let blob = source.map(|source| store.ingest(source)).transpose()?;
    let mut catalog = store.catalog().clone();
    ensure_portable_catalog(&catalog, path)?;
    let versions = catalog.entry(path.to_owned()).or_default();
    if let Some(last) = versions.last()
        && last.blob == blob
    {
        return Ok(());
    }
    let parent = versions.last().map(|version| version.id);
    push_version(versions, parent, author, blob);
    store.save(catalog)
}

fn conflict(root: &Path, path: &str, blob: &Blob) -> Result<String> {
    let (directory, name) = path
        .rsplit_once('/')
        .map_or(("", path), |(dir, name)| (dir, name));
    let stem = &name[..name.floor_char_boundary(name.len().min(120))];
    for index in 0..100 {
        let sibling = format!("{stem}{CONFLICT}{}-{index}", &blob.hash[..12]);
        let target = if directory.is_empty() {
            sibling
        } else {
            format!("{directory}/{sibling}")
        };
        let current = local_blob(root, &target)?;
        if current.is_none() || current.as_ref() == Some(blob) {
            return Ok(target);
        }
    }
    bail!("could not find an unused conflict path for '{path}'")
}

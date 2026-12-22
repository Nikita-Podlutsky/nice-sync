use super::{Event, History, Link, Mesh, Policy, enrollment, heads};
use crate::{
    language::Filter,
    published::{install, local_blob, remove},
    store::{
        Blob, Store, ensure_portable_catalog, fingerprint, is_link, local_path, lock_directory,
        push_version, read_json, scan, validate_path, wait_for_directory, write_json,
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
        #[serde(default)]
        mirror: bool,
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
    Mirror {
        files: BTreeMap<String, Blob>,
        deleted: BTreeMap<String, Blob>,
        acknowledged: BTreeMap<String, Blob>,
    },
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

fn configured_root(mesh: &Mesh, policy: &Policy, folder: &str) -> Result<PathBuf> {
    let local = name(mesh, mesh.key.public())?;
    let path = policy
        .get(folder)
        .and_then(|folder| folder.paths.get(&local))
        .context("folder has no local path in the shared configuration")?;
    ensure!(
        path.is_absolute(),
        "configured folder path must be absolute on this device"
    );
    let metadata =
        fs::symlink_metadata(path).with_context(|| format!("opening {}", path.display()))?;
    ensure!(
        metadata.is_dir() && !is_link(&metadata),
        "unsafe local folder"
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
    for (other, settings) in policy {
        if other != folder
            && let Some(path) = settings.paths.get(&local)
            && path.is_absolute()
            && let Ok(path) = path.canonicalize()
        {
            ensure!(
                !root.starts_with(&path) && !path.starts_with(&root),
                "configured folders overlap"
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
        Request::Manifest {
            revision, folder, ..
        }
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
    let root = configured_root(mesh, &policy, folder)?;
    let filters = policy[folder].filters(link)?;
    match request {
        Request::Manifest { mirror, .. } => {
            let mirrored = policy[folder].mirror_deletes(link);
            ensure!(
                !mirrored || mirror,
                "update both devices to synchronize deletions"
            );
            let directory = folder_state(mesh, folder, &root);
            let _lock = mirrored
                .then(|| wait_for_directory(&directory.join("write")))
                .transpose()?;
            let files = scan(&root, |path, directory| ignored(&filters, path, directory))?
                .into_iter()
                .map(|(path, file)| Ok((path, fingerprint(&mut File::open(file)?)?)))
                .collect::<Result<_>>()?;
            let answer = if mirrored {
                let origin = &policy[folder].paths[&link.to];
                let mut mirror = MirrorState::open(&directory, origin, peer)?;
                let deleted = mirror.missing(&root, &filters, &files);
                mirror.observe(&files)?;
                Answer::Mirror {
                    files,
                    deleted,
                    acknowledged: mirror.index.acknowledged,
                }
            } else {
                Answer::Manifest(files)
            };
            Ok((answer, Vec::new()))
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

#[derive(Default, Deserialize, PartialEq, Serialize)]
struct MirrorIndex {
    // Keep the last local version until the peer has acknowledged its disappearance.
    observed: BTreeMap<String, Blob>,
    // A repeated remote deletion must not remove a file recreated locally.
    acknowledged: BTreeMap<String, Blob>,
}

struct MirrorState {
    file: PathBuf,
    index: MirrorIndex,
}

impl MirrorState {
    fn open(directory: &Path, origin: &Path, peer: EndpointId) -> Result<Self> {
        let pair_id = blake3::hash(&serde_json::to_vec(&(peer, origin))?).to_hex();
        let file = directory
            .canonicalize()?
            .join(format!("mirror-{pair_id}.json"));
        let index = match read_json::<Option<MirrorIndex>>(&file)? {
            Some(index) => index,
            None => {
                let receipts: BTreeMap<String, Receipt> =
                    read_json(&directory.join("receipts.json"))?;
                let observed = receipts
                    .into_iter()
                    .filter(|(_, receipt)| {
                        receipt.author == peer && receipt.origin.as_deref() == Some(origin)
                    })
                    .map(|(path, receipt)| (path, receipt.blob))
                    .collect();
                MirrorIndex {
                    observed,
                    ..MirrorIndex::default()
                }
            }
        };
        Ok(Self { file, index })
    }

    fn missing(
        &self,
        root: &Path,
        filters: &[Filter],
        files: &BTreeMap<String, Blob>,
    ) -> BTreeMap<String, Blob> {
        self.index
            .observed
            .iter()
            .filter(|(path, _)| {
                !files.contains_key(*path)
                    && !ignored(filters, path, false)
                    && missing_file(root, path)
            })
            .map(|(path, blob)| (path.clone(), blob.clone()))
            .collect()
    }

    fn observe(&mut self, files: &BTreeMap<String, Blob>) -> Result<()> {
        if files
            .iter()
            .any(|(path, blob)| self.index.observed.get(path) != Some(blob))
        {
            self.index.observed.extend(files.clone());
            write_json(&self.file, &self.index)?;
        }
        Ok(())
    }

    fn suppresses(&self, path: &str, blob: &Blob, current: Option<&Blob>) -> bool {
        current.is_none() && self.index.observed.get(path) == Some(blob)
    }

    #[allow(clippy::too_many_arguments)]
    fn reconcile(
        &mut self,
        directory: &Path,
        root: &Path,
        link: &Link,
        filters: &[Filter],
        files: &BTreeMap<String, Blob>,
        deleted: &BTreeMap<String, Blob>,
        acknowledged: &BTreeMap<String, Blob>,
    ) -> Result<()> {
        for (path, blob) in deleted {
            validate_path(path)?;
            blob.validate()?;
            ensure!(
                !files.contains_key(path) && !ignored(filters, path, false),
                "invalid deletion in mirror manifest"
            );
        }
        let previous = read_json::<Option<MirrorIndex>>(&self.file)?;
        self.index
            .acknowledged
            .retain(|path, blob| deleted.get(path) == Some(blob));
        self.index.observed.retain(|path, blob| {
            acknowledged.get(path) != Some(blob)
                || ignored(filters, path, false)
                || !missing_file(root, path)
        });
        for (path, blob) in deleted {
            if self.index.acknowledged.get(path) != Some(blob) {
                if self.index.observed.get(path) == Some(blob)
                    && remove_unchanged(directory, root, &link.from, path, blob)?
                {
                    self.index.observed.remove(path);
                }
                self.index.acknowledged.insert(path.clone(), blob.clone());
            }
        }
        if previous.as_ref() != Some(&self.index) {
            write_json(&self.file, &self.index)?;
        }
        Ok(())
    }
}

fn missing_file(root: &Path, path: &str) -> bool {
    local_path(root, path).is_ok_and(|candidate| {
        fs::symlink_metadata(candidate)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
    })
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
    let root = configured_root(mesh, policy, folder)?;
    let mirrored = policy[folder].mirror_deletes(link);
    let (answer, data) = wire::call(
        connection,
        &Request::Manifest {
            revision: revision.into(),
            folder: folder.into(),
            mirror: mirrored,
        },
        &[],
    )
    .await?;
    let (files, deletions) = match answer {
        Answer::Mirror {
            files,
            deleted,
            acknowledged,
        } if mirrored => (files, Some((deleted, acknowledged))),
        Answer::Manifest(files) if !mirrored => (files, None),
        Answer::Manifest(_) => bail!("update both devices to synchronize deletions"),
        _ => bail!("expected file manifest"),
    };
    ensure!(data.is_empty(), "unexpected file manifest body");
    let directory = folder_state(mesh, folder, &root);
    let peer = connection.remote_id();
    let origin = &policy[folder].paths[&link.from];
    let filters = policy[folder].filters(link)?;
    let receipt_file = directory.join("receipts.json");
    for (path, blob) in &files {
        validate_path(path)?;
        blob.validate()?;
        ensure!(!ignored(&filters, path, false), "file is excluded");
    }
    // Keep browsing independent of file installation, including interrupted transfers.
    let catalog = Catalog {
        revision: revision.to_owned(),
        entries: files
            .iter()
            .map(|(path, blob)| (path.clone(), blob.size))
            .collect(),
    };
    let index = directory.join(format!("catalog-{peer}.json"));
    if read_json::<Option<Catalog>>(&index).ok().flatten().as_ref() != Some(&catalog)
        && let Err(error) = fs::create_dir_all(&directory)
            .map_err(anyhow::Error::from)
            .and_then(|_| write_json(&index, &catalog))
    {
        eprintln!("Не удалось сохранить список файлов {folder}: {error}");
    }
    let mut mirror = if let Some((deleted, acknowledged)) = &deletions {
        let _lock = wait_for_directory(&directory.join("write"))?;
        let _ledger = mesh.ledger_lock()?;
        require_revision(mesh, revision)?;
        let mut mirror = MirrorState::open(&directory, origin, peer)?;
        mirror.reconcile(
            &directory,
            &root,
            link,
            &filters,
            &files,
            deleted,
            acknowledged,
        )?;
        Some(mirror)
    } else {
        None
    };
    let receipts: BTreeMap<String, Receipt> = read_json(&receipt_file)?;
    let mut pending = Vec::new();
    let mut matching = BTreeMap::new();
    for (path, blob) in &files {
        let current = local_blob(&root, path)?;
        if current.as_ref() == Some(blob) {
            if mirrored {
                matching.insert(path.clone(), blob.clone());
            }
            continue;
        }
        if mirror
            .as_ref()
            .is_some_and(|mirror| mirror.suppresses(path, blob, current.as_ref()))
        {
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
    if mirrored && !matching.is_empty() {
        let _lock = wait_for_directory(&directory.join("write"))?;
        let mut state = MirrorState::open(&directory, origin, peer)?;
        state.observe(&matching)?;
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
            if mirrored {
                mirror = Some(MirrorState::open(&directory, origin, peer)?);
            }
            if mirror
                .as_ref()
                .is_some_and(|mirror| mirror.suppresses(path, blob, current.as_ref()))
            {
                partial.remove()?;
                continue;
            }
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
                    if let Some(mirror) = &mut mirror {
                        mirror.observe(&BTreeMap::from([(path.clone(), blob.clone())]))?;
                    }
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
    if !mirrored && link.propagate_delete == Some(true) {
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
                && remove_unchanged(&directory, &root, &link.from, path, &receipt.blob)?
            {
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

fn remove_unchanged(
    directory: &Path,
    root: &Path,
    author: &str,
    path: &str,
    blob: &Blob,
) -> Result<bool> {
    if local_blob(root, path)?.as_ref() != Some(blob) {
        return Ok(false);
    }
    let source = local_path(root, path)?;
    archive(directory, path, "local", Some(&source))?;
    ensure!(
        local_blob(root, path)?.as_ref() == Some(blob),
        "file changed before deletion"
    );
    remove(root, path)?;
    archive(directory, path, author, None)?;
    Ok(true)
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

#[derive(Deserialize, Serialize, PartialEq)]
struct Catalog {
    revision: String,
    entries: BTreeMap<String, u64>,
}

pub fn browse_catalog(
    state: &Path,
    source: &str,
    folder: &str,
) -> Result<(std::time::SystemTime, BTreeMap<String, u64>)> {
    let mesh = Mesh::open(state)?;
    let (revision, policy) = active(&mesh)?.context("Нет единой редакции конфигурации")?;
    let peer = mesh
        .members()?
        .get(source)
        .context("Устройство отсутствует")?
        .key;
    permitted(&mesh, &policy, folder, peer, mesh.key.public())?;
    let root = configured_root(&mesh, &policy, folder)?;
    let index = folder_state(&mesh, folder, &root).join(format!("catalog-{peer}.json"));
    let catalog = read_json::<Option<Catalog>>(&index)?
        .filter(|c| c.revision == revision)
        .context("Ожидается первый обмен по текущим правилам")?;
    Ok((fs::metadata(index)?.modified()?, catalog.entries))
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
    if let Some((_, policy)) = active(mesh)?
        && let Ok(root) = configured_root(mesh, &policy, folder)
    {
        return Store::open_wait(&folder_state(mesh, folder, &root).join("archive"));
    }
    let mut archives = fs::read_dir(mesh.directory.join("folders").join(folder))?
        .map(|entry| Ok(entry?.path().join("archive")))
        .collect::<Result<Vec<_>>>()?;
    archives.retain(|path| path.is_dir());
    ensure!(
        archives.len() == 1,
        "configure the original folder path to select its archive"
    );
    Store::open_wait(&archives[0])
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

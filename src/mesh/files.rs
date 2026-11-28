use super::{Event, History, Link, Mesh, Policy, heads};
use crate::{
    published::{install, local_blob},
    store::{
        Blob, fingerprint, is_link, local_path, lock_directory, read_json, scan, validate_path,
        write_json,
    },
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
};

const CONFLICT: &str = ".nice-conflict-";

#[derive(Deserialize, Serialize)]
pub(super) enum Request {
    Exchange(History),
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
    Manifest(BTreeMap<String, Blob>),
    Data,
}

fn active(mesh: &Mesh) -> Result<Option<(String, Policy)>> {
    let mut history = mesh.load()?;
    let tips = heads(&history);
    if tips.len() != 1 {
        return Ok(None);
    }
    let id = tips.into_iter().next().unwrap();
    let Event::Config { folders, .. } = history.remove(&id).unwrap().content.event else {
        unreachable!()
    };
    Ok(Some((id, folders)))
}

fn name(mesh: &Mesh, key: EndpointId) -> Result<&str> {
    mesh.setup
        .members
        .iter()
        .find(|(_, member)| member.key == key)
        .map(|(name, _)| name.as_str())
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
            .and_then(|folder| folder.paths.get(local))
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

fn ignored(path: &str, _: bool) -> bool {
    path.split('/')
        .any(|component| component.contains(CONFLICT))
}

pub(super) fn serve(mesh: &Mesh, peer: EndpointId, request: Request) -> Result<(Answer, Vec<u8>)> {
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
    };
    let (id, policy) =
        active(mesh)?.context("folder exchange requires one active configuration")?;
    ensure!(
        &id == revision,
        "configuration changed; retry the next exchange"
    );
    permitted(mesh, &policy, folder, mesh.key.public(), peer)?;
    let root = mount(mesh, &policy, folder)?;
    match request {
        Request::Manifest { .. } => {
            let files = scan(&root, ignored)?
                .into_iter()
                .map(|(path, file)| Ok((path, fingerprint(&mut File::open(file)?)?)))
                .collect::<Result<_>>()?;
            Ok((Answer::Manifest(files), Vec::new()))
        }
        Request::Read {
            path, blob, offset, ..
        } => {
            validate_path(&path)?;
            ensure!(!ignored(&path, false), "file is excluded");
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
        Request::Exchange(_) => unreachable!(),
    }
}

pub(super) async fn pull(mesh: &Mesh, connection: &Connection) -> Result<()> {
    let Some((revision, policy)) = active(mesh)? else {
        return Ok(());
    };
    let source = connection.remote_id();
    let mut errors = Vec::new();
    for folder in policy.keys() {
        if let Ok(link) = permitted(mesh, &policy, folder, source, mesh.key.public())
            && let Err(error) =
                pull_folder(mesh, connection, &revision, &policy, folder, link.replace).await
        {
            errors.push(format!("{folder}: {error:#}"));
        }
    }
    ensure!(errors.is_empty(), "{}", errors.join("; "));
    Ok(())
}

#[derive(Deserialize, Serialize)]
struct Receipt {
    author: EndpointId,
    blob: Blob,
}

async fn pull_folder(
    mesh: &Mesh,
    connection: &Connection,
    revision: &str,
    policy: &Policy,
    folder: &str,
    replace: bool,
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
    let root_id = blake3::hash(root.as_os_str().as_encoded_bytes()).to_hex();
    let directory = mesh
        .directory
        .join("folders")
        .join(folder)
        .join(root_id.as_str());
    let peer = connection.remote_id();
    for (path, blob) in files {
        validate_path(&path)?;
        blob.validate()?;
        ensure!(!ignored(&path, false), "file is excluded");
        if local_blob(&root, &path)?.as_ref() == Some(&blob) {
            continue;
        }
        let partial = PartialFile::new(&directory.join("partial").join(peer.to_string()), &blob)?;
        let mut offset = partial.offset()?;
        while offset < blob.size {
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
        }
        {
            let _lock = lock_directory(&directory.join("write"))?;
            let current_policy = active(mesh)?.context("configuration no longer active")?;
            ensure!(
                current_policy.0 == revision,
                "configuration changed; retry the next exchange"
            );
            let receipt_file = directory.join("receipts.json");
            let mut receipts: BTreeMap<String, Receipt> = read_json(&receipt_file)?;
            let current = local_blob(&root, &path)?;
            if current.as_ref() != Some(&blob) {
                let original = current.is_none()
                    || replace
                        && receipts.get(&path).is_some_and(|receipt| {
                            receipt.author == peer && current.as_ref() == Some(&receipt.blob)
                        });
                let destination = if original {
                    path.clone()
                } else {
                    conflict(&root, &path, &blob)?
                };
                let source = partial.verified()?;
                let destination_path = local_path(&root, &destination)?;
                ensure!(!destination_path.is_dir(), "destination is a directory");
                let expected = if original { current } else { None };
                let observed = local_blob(&root, &destination)?;
                if observed.as_ref() != Some(&blob) {
                    ensure!(observed == expected, "destination changed during transfer");
                    install(&root, &destination, source, &blob)?;
                }
                if original {
                    receipts.insert(
                        path.clone(),
                        Receipt {
                            author: peer,
                            blob: blob.clone(),
                        },
                    );
                    write_json(&receipt_file, &receipts)?;
                }
            }
        }
        partial.remove()?;
    }
    Ok(())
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

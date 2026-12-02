use super::{Event, History, Mesh, Policy, heads};
use crate::store::{lock_directory, read_json, try_lock_directory, write_json, write_text};
use anyhow::{Context, Result, ensure};
use iroh::SecretKey;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
};

#[derive(Default, Deserialize, Serialize)]
struct Checkpoint {
    heads: BTreeSet<String>,
    pending: Option<BTreeSet<String>>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum SavedCheckpoint {
    Current(Checkpoint),
    Previous(BTreeSet<String>),
}

pub(super) fn policy_at<'a>(history: &'a History, id: &str) -> Result<&'a Policy> {
    match history.get(id).map(|revision| &revision.content.event) {
        Some(Event::Config { folders, .. }) => Ok(folders),
        _ => anyhow::bail!("missing configuration revision {id}"),
    }
}

fn validate(mesh: &Mesh, history: &History, source: &str) -> Result<Policy> {
    let policy = serde_json::from_str(source).context("invalid policy JSON")?;
    // Historical participants may still have paths in a valid shared policy.
    mesh.validate_policy(&policy, &mesh.policy_names(history))?;
    Ok(policy)
}

pub fn validate_draft(state: &Path, source: &str) -> Result<()> {
    let mesh = Mesh::open(state)?;
    validate(&mesh, &mesh.load()?, source).map(drop)
}

/// Return the editable file even when its current contents need correction.
pub fn draft(state: &Path) -> Result<PathBuf> {
    let mesh = Mesh::open(state)?;
    existing_draft(&mesh, refresh(&mesh))
}

pub fn edit_draft(state: &Path, edit: impl FnOnce(&Path) -> Result<()>) -> Result<()> {
    let mesh = Mesh::open(state)?;
    let _editor = lock_directory(&mesh.directory.join("editor"))?;
    let path = existing_draft(&mesh, reconcile_locked(&mesh, true))?;
    edit(&path)?;
    reconcile_locked(&mesh, true)?;
    Ok(())
}

fn existing_draft(mesh: &Mesh, result: Result<Option<String>>) -> Result<PathBuf> {
    let path = mesh.directory.join("draft.json");
    if !path.try_exists()? {
        result?;
        ensure!(
            path.is_file(),
            "the configuration is currently open in another editor"
        );
    }
    Ok(path)
}

pub fn save_draft(state: &Path, original: &str, source: &str) -> Result<Option<String>> {
    let mesh = Mesh::open(state)?;
    let _editor = lock_directory(&mesh.directory.join("editor"))?;
    let _lock = mesh.ledger_lock()?;
    let mut history = mesh.load()?;
    validate(&mesh, &history, source)?;
    let path = mesh.directory.join("draft.json");
    ensure!(
        fs::read_to_string(&path)? == original,
        "the shared file changed on disk; reopen it and integrate your edits"
    );
    write_text(&path, source)?;
    reconcile(&mesh, &mut history, true)
}

pub fn publish_draft(state: &Path) -> Result<String> {
    let mesh = Mesh::open(state)?;
    let _editor = lock_directory(&mesh.directory.join("editor"))?;
    reconcile_locked(&mesh, true)?.context("no configuration changes to publish")
}

pub(super) fn refresh(mesh: &Mesh) -> Result<Option<String>> {
    let editor = try_lock_directory(&mesh.directory.join("editor"))?;
    reconcile_locked(mesh, editor.is_some())
}

fn reconcile_locked(mesh: &Mesh, update_working_copy: bool) -> Result<Option<String>> {
    let _lock = mesh.ledger_lock()?;
    reconcile(mesh, &mut mesh.load()?, update_working_copy)
}

fn reconcile(
    mesh: &Mesh,
    history: &mut History,
    update_working_copy: bool,
) -> Result<Option<String>> {
    let file = mesh.directory.join("draft.json");
    let metadata = mesh.directory.join("draft-base.json");
    let tips = heads(&mesh.setup, history);
    let empty = Policy::new();
    let source = match fs::read_to_string(&file) {
        Ok(source) => source,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            if !update_working_copy {
                return Ok(None);
            }
            ensure!(
                tips.len() <= 1,
                "merge the configuration heads before opening a draft"
            );
            let id = tips.first();
            let policy = id
                .map(|id| policy_at(history, id))
                .transpose()?
                .unwrap_or(&empty);
            write_json(
                &metadata,
                &Checkpoint {
                    heads: tips.clone(),
                    pending: None,
                },
            )?;
            write_text(
                &file,
                &format!("{}\n", serde_json::to_string_pretty(policy)?),
            )?;
            return Ok(id.cloned());
        }
        Err(error) => return Err(error.into()),
    };
    let mut checkpoint = match read_json::<Option<SavedCheckpoint>>(&metadata)? {
        Some(SavedCheckpoint::Current(checkpoint)) => checkpoint,
        Some(SavedCheckpoint::Previous(heads)) => Checkpoint {
            heads,
            pending: None,
        },
        None => anyhow::bail!(
            "missing base for {}. Publish it explicitly with mesh publish --base",
            file.display()
        ),
    };
    let policy = validate(mesh, history, &source)?;
    // Recover a refresh interrupted between replacing the file and updating its base.
    if let Some(pending) = checkpoint.pending.take() {
        let target = pending
            .first()
            .map(|id| policy_at(history, id))
            .transpose()?
            .unwrap_or(&empty);
        if &policy == target {
            checkpoint.heads = pending;
        }
        write_json(&metadata, &checkpoint)?;
    }
    ensure!(
        checkpoint.heads.len() <= 1,
        "editable file requires one base revision"
    );
    let base = checkpoint
        .heads
        .first()
        .map(|id| policy_at(history, id))
        .transpose()?
        .unwrap_or(&empty);
    if &policy != base {
        // A retry after writing the signed event reuses it if the checkpoint was not saved.
        let already_published =
            history
                .iter()
                .find_map(|(id, revision)| match &revision.content.event {
                    Event::Config { parents, folders }
                        if revision.author == mesh.key.public()
                            && parents == &checkpoint.heads
                            && folders == &policy =>
                    {
                        Some(id.clone())
                    }
                    _ => None,
                });
        let id = match already_published {
            Some(id) => id,
            None => mesh.append(
                history,
                Event::Config {
                    parents: checkpoint.heads,
                    folders: policy,
                },
                SecretKey::generate().to_bytes(),
            )?,
        };
        write_json(
            &metadata,
            &Checkpoint {
                heads: BTreeSet::from([id.clone()]),
                pending: None,
            },
        )?;
        return Ok(Some(id));
    }
    if update_working_copy && tips.len() <= 1 && tips != checkpoint.heads {
        let shared = tips
            .first()
            .map(|id| policy_at(history, id))
            .transpose()?
            .unwrap_or(&empty);
        checkpoint.pending = Some(tips.clone());
        write_json(&metadata, &checkpoint)?;
        ensure!(
            fs::read_to_string(&file)? == source,
            "the policy was edited during refresh"
        );
        write_text(
            &file,
            &format!("{}\n", serde_json::to_string_pretty(shared)?),
        )?;
        write_json(
            &metadata,
            &Checkpoint {
                heads: tips.clone(),
                pending: None,
            },
        )?;
        return Ok(tips.into_iter().next());
    }
    Ok(checkpoint.heads.into_iter().next())
}

mod discovery;
mod enrollment;
mod files;
mod live;
mod pair;
pub use live::{Listing, conversation, last_seen, remote_list, send_message};
pub use pair::{Receiver, pair_send};
mod policy_file;

pub use enrollment::{init, invite, join};
pub use policy_file::{draft, edit_draft, publish_draft, save_draft, validate_draft};

use crate::{
    access,
    language::{self, Filter, Mode},
    store::{lock_directory, read_json, validate_path, wait_for_directory, write_json},
    sync::FolderProgress,
    wire,
};
use anyhow::{Context, Result, ensure};
use futures_util::StreamExt;
use iroh::{EndpointAddr, EndpointId, SecretKey, Signature, Watcher, endpoint::Connection};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

const PROTOCOL: &[u8] = b"nice-sync/mesh/1";
const MAX_HISTORY: usize = 3 * 1024 * 1024;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Setup {
    network: String,
    members: BTreeMap<String, Member>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub key: EndpointId,
    address: Option<SocketAddr>,
}

type History = BTreeMap<String, Revision>;

#[derive(Clone, Deserialize, Serialize)]
struct Revision {
    author: EndpointId,
    content: Content,
    signature: Signature,
}

#[derive(Clone, Deserialize, Serialize)]
struct Content {
    network: String,
    event: Event,
    nonce: [u8; 32],
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Event {
    Config {
        parents: BTreeSet<String>,
        folders: Policy,
    },
    Message(String),
    Revoke {
        member: EndpointId,
        seen: BTreeSet<String>,
    },
    Member {
        name: String,
        member: Member,
    },
}

type Policy = BTreeMap<String, Folder>;

#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Folder {
    paths: BTreeMap<String, PathBuf>,
    exchange: Vec<Link>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    ignore_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    ignore_directories: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    device_filters: BTreeMap<String, Masks>,
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Link {
    from: String,
    to: String,
    #[serde(default)]
    replace: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    propagate_delete: Option<bool>,
}

#[derive(Clone, Deserialize, PartialEq, Serialize, Default)]
#[serde(default, deny_unknown_fields)]
struct Masks {
    files: Vec<String>,
    directories: Vec<String>,
}

impl Folder {
    fn mirror_deletes(&self, link: &Link) -> bool {
        link.propagate_delete != Some(false)
            && self.exchange.iter().any(|reverse| {
                reverse.from == link.to
                    && reverse.to == link.from
                    && reverse.propagate_delete != Some(false)
            })
    }

    fn filters(&self, link: &Link) -> Result<Vec<Filter>> {
        let local = [
            self.device_filters.get(&link.from),
            self.device_filters.get(&link.to),
        ];
        compile_filters(
            self.ignore_files
                .iter()
                .chain(local.iter().flatten().flat_map(|masks| &masks.files)),
            self.ignore_directories
                .iter()
                .chain(local.iter().flatten().flat_map(|masks| &masks.directories)),
        )
    }

    fn validate_filters(&self) -> Result<()> {
        compile_filters(&self.ignore_files, &self.ignore_directories)?;
        for (name, masks) in &self.device_filters {
            ensure!(
                self.paths.contains_key(name),
                "filter refers to an unknown folder participant"
            );
            compile_filters(&masks.files, &masks.directories)?;
        }
        Ok(())
    }
}

fn compile_filters<'a>(
    files: impl IntoIterator<Item = &'a String>,
    dirs: impl IntoIterator<Item = &'a String>,
) -> Result<Vec<Filter>> {
    files
        .into_iter()
        .map(|glob| Filter::compile(glob.clone(), false))
        .chain(
            dirs.into_iter()
                .map(|glob| Filter::compile(glob.clone(), true)),
        )
        .collect()
}

struct Mesh {
    directory: PathBuf,
    setup: Setup,
    domain: String,
    key: SecretKey,
    progress: Mutex<BTreeMap<String, FolderProgress>>,
}

impl Mesh {
    fn open(state: &Path) -> Result<Self> {
        let directory = state.join("mesh");
        let setup: Setup = read_json::<Option<_>>(&directory.join("members.json"))?
            .context("create mesh/members.json first")?;
        let mesh = Self::new(directory, setup, access::key(state)?)?;
        ensure!(
            mesh.knows(mesh.key.public())?,
            "this device is missing from the participant directory"
        );
        Ok(mesh)
    }

    fn new(directory: PathBuf, setup: Setup, key: SecretKey) -> Result<Self> {
        ensure!(!setup.network.trim().is_empty(), "network name is empty");
        let keys: BTreeSet<_> = setup.members.values().map(|member| member.key).collect();
        ensure!(
            !keys.is_empty() && keys.len() == setup.members.len(),
            "invalid or duplicate initial participant key"
        );
        for name in setup.members.keys() {
            enrollment::validate_name(name)?;
        }
        let pins: BTreeMap<_, _> = setup
            .members
            .iter()
            .map(|(name, member)| (name, member.key))
            .collect();
        let domain = blake3::hash(&serde_json::to_vec(&(&setup.network, pins))?)
            .to_hex()
            .to_string();
        Ok(Self {
            directory,
            setup,
            domain,
            key,
            progress: Mutex::default(),
        })
    }

    fn knows(&self, key: EndpointId) -> Result<bool> {
        Ok(self.members()?.values().any(|member| member.key == key))
    }

    fn members(&self) -> Result<BTreeMap<String, Member>> {
        Ok(self.directory_from(&self.load()?))
    }

    fn directory_from(&self, history: &History) -> BTreeMap<String, Member> {
        let mut members = self.setup.members.clone();
        let mut contested = BTreeSet::new();
        let retired = revocations(&self.setup, history);
        let authors = reachable_keys(&self.setup, history, |id, revision| {
            permitted_revision(&retired, id, revision.author)
        });
        for (id, revision) in history {
            if !authors.contains(&revision.author)
                || !permitted_revision(&retired, id, revision.author)
            {
                continue;
            }
            if let Event::Member { name, member } = &revision.content.event {
                if let Some(previous) = members.get(name) {
                    if previous.key != member.key {
                        contested.insert(name.clone());
                    }
                } else {
                    members.insert(name.clone(), member.clone());
                }
            }
        }
        let mut keys = BTreeSet::new();
        let mut aliases = BTreeSet::new();
        for member in members.values() {
            if !keys.insert(member.key) {
                aliases.insert(member.key);
            }
        }
        members.retain(|name, member| {
            !contested.contains(name)
                && !aliases.contains(&member.key)
                && !retired.contains_key(&member.key)
        });
        members
    }

    fn validate_policy(&self, folders: &Policy, known_names: &BTreeSet<&str>) -> Result<()> {
        for (name, folder) in folders {
            validate_path(name)?;
            ensure!(
                !name.contains('/'),
                "folder name must be a single component"
            );
            for (device, path) in &folder.paths {
                ensure!(
                    known_names.contains(device.as_str()),
                    "unknown participant '{device}'"
                );
                ensure!(
                    absolute_policy_path(path),
                    "folder path for '{device}' must be absolute"
                );
            }
            folder.validate_filters()?;
            let mut links = BTreeSet::new();
            for link in &folder.exchange {
                ensure!(
                    link.from != link.to
                        && folder.paths.contains_key(&link.from)
                        && folder.paths.contains_key(&link.to),
                    "invalid exchange for '{name}'"
                );
                ensure!(
                    links.insert((&link.from, &link.to)),
                    "duplicate exchange for '{name}'"
                );
            }
        }
        Ok(())
    }

    fn report(&self, folder: &str, progress: &FolderProgress) {
        let result = (|| -> Result<()> {
            let mut entries = self
                .progress
                .lock()
                .map_err(|_| anyhow::anyhow!("progress lock unavailable"))?;
            entries.insert(folder.to_owned(), progress.clone());
            write_json(&self.directory.join("progress.json"), &*entries)
        })();
        if let Err(error) = result {
            eprintln!("Mesh progress: {error:#}");
        }
    }

    fn load(&self) -> Result<History> {
        read_json(&self.directory.join("history.json"))
    }

    fn ledger_lock(&self) -> Result<File> {
        wait_for_directory(&self.directory.join("ledger"))
    }

    fn add(&self, event: impl FnOnce(&History) -> Result<Event>) -> Result<String> {
        let _lock = self.ledger_lock()?;
        let mut history = self.load()?;
        let event = event(&history)?;
        let mut nonce = SecretKey::generate().to_bytes();
        if matches!(event, Event::Message(_)) {
            // Preserve the signed event format understood by older peers.
            // A tagged timestamp orders the chat only, never policy revisions.
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
            nonce[..4].copy_from_slice(b"MSG1");
            nonce[4..12].copy_from_slice(&(now.as_nanos() as u64).to_be_bytes());
        }
        self.append(&mut history, event, nonce)
    }

    fn append(&self, history: &mut History, event: Event, nonce: [u8; 32]) -> Result<String> {
        ensure!(
            self.directory_from(history)
                .values()
                .any(|member| member.key == self.key.public()),
            "local participant has been revoked"
        );
        let content = Content {
            network: self.domain.clone(),
            event,
            nonce,
        };
        let bytes = serde_json::to_vec(&content)?;
        let revision = Revision {
            author: self.key.public(),
            signature: self.key.sign(&bytes),
            content,
        };
        let id = revision_id(&revision)?;
        self.merge(history, BTreeMap::from([(id.clone(), revision)]))?;
        Ok(id)
    }

    fn exchange(&self, incoming: History) -> Result<History> {
        let _lock = self.ledger_lock()?;
        let mut history = self.load()?;
        self.merge(&mut history, incoming)?;
        Ok(history)
    }

    fn merge(&self, history: &mut History, incoming: History) -> Result<()> {
        if self.verify_and_union(history, incoming)? {
            write_json(&self.directory.join("history.json"), history)?;
        }
        Ok(())
    }

    fn verify_and_union(&self, history: &mut History, incoming: History) -> Result<bool> {
        let mut additions = false;
        for (id, revision) in incoming {
            if history.contains_key(&id) {
                continue;
            }
            ensure!(revision.content.network == self.domain, "wrong network");
            ensure!(revision_id(&revision)? == id, "invalid revision ID");
            revision
                .author
                .verify(&serde_json::to_vec(&revision.content)?, &revision.signature)?;
            match &revision.content.event {
                Event::Config { .. } => {}
                Event::Member { name, .. } => enrollment::validate_name(name)?,
                Event::Revoke { member, .. } => {
                    ensure!(*member != revision.author, "cannot revoke your own key")
                }
                Event::Message(text) => ensure!(
                    !text.trim().is_empty() && text.len() <= 16384,
                    "message must contain up to 16384 UTF-8 bytes"
                ),
            }
            history.insert(id, revision);
            additions = true;
        }
        if !additions {
            return Ok(false);
        }
        let authorized = reachable_keys(&self.setup, history, |_, _| true);
        let known_names = self.policy_names(history);
        for revision in history.values() {
            ensure!(authorized.contains(&revision.author), "unknown author");
            if let Event::Revoke { member, seen } = &revision.content.event {
                ensure!(
                    authorized.contains(member),
                    "revocation targets an unknown key"
                );
                ensure!(
                    seen.iter().all(|id| history.contains_key(id)),
                    "revocation is missing its observed revisions"
                );
            }
            if let Event::Config { parents, folders } = &revision.content.event {
                self.validate_policy(folders, &known_names)?;
                ensure!(
                    parents
                        .iter()
                        .all(|id| history.get(id).is_some_and(|parent| matches!(
                            parent.content.event,
                            Event::Config { .. }
                        ))),
                    "missing configuration ancestor"
                );
            }
        }
        ensure!(
            serde_json::to_vec(history)?.len() <= MAX_HISTORY,
            "mesh history exceeds the exchange limit"
        );
        Ok(true)
    }

    fn policy_names<'a>(&'a self, history: &'a History) -> BTreeSet<&'a str> {
        self.setup
            .members
            .keys()
            .map(String::as_str)
            .chain(
                history
                    .values()
                    .filter_map(|revision| match &revision.content.event {
                        Event::Member { name, .. } => Some(name.as_str()),
                        _ => None,
                    }),
            )
            .collect()
    }
}

fn revision_id(revision: &Revision) -> Result<String> {
    Ok(blake3::hash(&serde_json::to_vec(revision)?)
        .to_hex()
        .to_string())
}

fn absolute_policy_path(path: &Path) -> bool {
    // Every participant validates the same policy, including paths on other OSes.
    let Some(text) = path.to_str() else {
        return false;
    };
    let bytes = text.as_bytes();
    text.starts_with('/')
        || text.starts_with("\\\\")
        || matches!(bytes, [drive, b':', b'/' | b'\\', ..] if drive.is_ascii_alphabetic())
}

fn reachable_keys(
    setup: &Setup,
    history: &History,
    permitted: impl Fn(&str, &Revision) -> bool,
) -> BTreeSet<EndpointId> {
    let mut keys: BTreeSet<_> = setup.members.values().map(|member| member.key).collect();
    let mut pending: Vec<_> = history
        .iter()
        .filter_map(|(id, revision)| match &revision.content.event {
            Event::Member { member, .. } if permitted(id, revision) => {
                Some((revision.author, member.key))
            }
            _ => None,
        })
        .collect();
    loop {
        let previous = pending.len();
        pending.retain(|(author, member)| {
            if keys.contains(author) {
                keys.insert(*member);
                false
            } else {
                true
            }
        });
        if pending.len() == previous {
            return keys;
        }
    }
}

type Revocations<'a> = BTreeMap<EndpointId, Vec<&'a BTreeSet<String>>>;

fn permitted_revision(retired: &Revocations<'_>, id: &str, author: EndpointId) -> bool {
    retired
        .get(&author)
        .is_none_or(|cuts| cuts.iter().all(|seen| seen.contains(id)))
}

fn revocations<'a>(setup: &Setup, history: &'a History) -> Revocations<'a> {
    let cuts: Vec<_> = history
        .iter()
        .filter_map(|(id, revision)| match &revision.content.event {
            Event::Revoke { member, seen } => Some((id, revision.author, *member, seen)),
            _ => None,
        })
        .collect();
    // A cut disqualifies later or unseen cuts by its target. Preserve cuts
    // that the revoker had already seen. Cycles fail closed for their targets.
    let accessible: Vec<_> = cuts
        .iter()
        .map(|(_, _, target, seen)| {
            reachable_keys(setup, history, |id, revision| {
                revision.author != *target || seen.contains(id)
            })
        })
        .collect();
    let attackers: Vec<Vec<usize>> = cuts
        .iter()
        .map(|(id, author, _, _)| {
            cuts.iter()
                .zip(&accessible)
                .enumerate()
                .filter_map(|(index, ((_, _, target, seen), keys))| {
                    (!keys.contains(author) || target == author && !seen.contains(*id))
                        .then_some(index)
                })
                .collect()
        })
        .collect();
    let mut labels = vec![None; cuts.len()];
    loop {
        let mut changed = false;
        for (index, predecessors) in attackers.iter().enumerate() {
            if labels[index].is_some() {
                continue;
            }
            if predecessors
                .iter()
                .any(|&other| labels[other] == Some(true))
            {
                labels[index] = Some(false);
                changed = true;
            } else if predecessors
                .iter()
                .all(|&other| labels[other] == Some(false))
            {
                labels[index] = Some(true);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    let mut revoked = BTreeMap::<_, Vec<_>>::new();
    for ((_, _, target, seen), label) in cuts.into_iter().zip(labels) {
        if label != Some(false) {
            revoked.entry(target).or_default().push(seen);
        }
    }
    revoked
}

fn heads(setup: &Setup, history: &History) -> BTreeSet<String> {
    let retired = revocations(setup, history);
    let authors = reachable_keys(setup, history, |id, revision| {
        permitted_revision(&retired, id, revision.author)
    });
    let mut tips = BTreeSet::new();
    let mut parents = Vec::new();
    for (id, revision) in history {
        if let Event::Config { parents: base, .. } = &revision.content.event
            && authors.contains(&revision.author)
            && permitted_revision(&retired, id, revision.author)
        {
            tips.insert(id.clone());
            parents.extend(base.iter());
        }
    }
    let mut visited = BTreeSet::new();
    while let Some(id) = parents.pop() {
        if !visited.insert(id) {
            continue;
        }
        tips.remove(id);
        if let Some(revision) = history.get(id)
            && let Event::Config { parents: base, .. } = &revision.content.event
        {
            parents.extend(base);
        }
    }
    tips
}

pub fn revoke(state: &Path, name: &str) -> Result<()> {
    let mesh = Mesh::open(state)?;
    let id = mesh.add(|history| {
        let member = mesh
            .directory_from(history)
            .remove(name)
            .context("unknown participant")?;
        Ok(Event::Revoke {
            member: member.key,
            seen: history.keys().cloned().collect(),
        })
    })?;
    println!("{id}");
    Ok(())
}

pub fn key(state: &Path) -> Result<()> {
    println!("{}", access::key(state)?.public());
    Ok(())
}

pub fn publish(state: &Path, file: &Path, parents: Vec<String>) -> Result<()> {
    println!("{}", publish_revision(state, file, parents)?);
    Ok(())
}

fn publish_revision(state: &Path, file: &Path, parents: Vec<String>) -> Result<String> {
    let mesh = Mesh::open(state)?;
    let folders = serde_json::from_slice(&std::fs::read(file)?)?;

    let parents = parents.into_iter().collect::<BTreeSet<_>>();
    mesh.add(|history| {
        ensure!(
            parents == heads(&mesh.setup, history),
            "configuration heads changed; see mesh status and pass every current head as --base"
        );
        Ok(Event::Config { parents, folders })
    })
}

/// Stop file exchange in both directions for the named pair, preserving mounts.
pub fn pause_pair(state: &Path, first: &str, second: &str) -> Result<()> {
    let mesh = Mesh::open(state)?;
    let _lock = mesh.ledger_lock()?;
    let mut history = mesh.load()?;
    let members = mesh.directory_from(&history);
    ensure!(
        first != second && members.contains_key(first) && members.contains_key(second),
        "choose two different participants in this network"
    );
    let parents = heads(&mesh.setup, &history);
    let id = parents
        .iter()
        .next()
        .context("no configuration published")?;
    ensure!(
        parents.len() == 1,
        "resolve the configuration conflict first"
    );
    let mut folders = policy_file::policy_at(&history, id)?.clone();
    let mut removed = false;
    for folder in folders.values_mut() {
        let before = folder.exchange.len();
        folder.exchange.retain(|link| {
            !((link.from == first && link.to == second)
                || (link.from == second && link.to == first))
        });
        removed |= folder.exchange.len() != before;
    }
    if removed {
        mesh.append(
            &mut history,
            Event::Config { parents, folders },
            SecretKey::generate().to_bytes(),
        )?;
    }
    Ok(())
}

/// Translate the old rules into explicit per-folder directions without changing live state.
pub fn migrate_policy(file: &Path) -> Result<()> {
    let network = language::parse(&std::fs::read_to_string(file)?)?;
    let mut folders = Policy::new();
    for (name, share) in network.shares {
        let mut paths = BTreeMap::from([(share.host.clone(), share.path)]);
        let mut exchange = Vec::new();
        let shared = masks(network.filters.iter().chain(&share.filters));
        let mut device_filters = BTreeMap::new();
        for (device, rule) in share.rules {
            if rule.mode.uploads() {
                exchange.push(Link {
                    from: device.clone(),
                    to: share.host.clone(),
                    replace: true,
                    propagate_delete: (rule.mode == Mode::Mirror || rule.propagate_delete)
                        .then_some(rule.propagate_delete),
                });
            }
            if rule.mode.downloads() {
                exchange.push(Link {
                    from: share.host.clone(),
                    to: device.clone(),
                    replace: true,
                    propagate_delete: (rule.mode == Mode::Mirror
                        || rule.mode == Mode::Checkout
                        || rule.propagate_delete)
                        .then_some(rule.mode == Mode::Checkout || rule.propagate_delete),
                });
            }
            if !rule.filters.is_empty() {
                device_filters.insert(device.clone(), masks(&rule.filters));
            }
            paths.insert(device, rule.path);
        }
        for (device, path) in &paths {
            ensure!(
                absolute_policy_path(path),
                "use an absolute path for '{device}' in '{name}' before migration"
            );
        }
        folders.insert(
            name,
            Folder {
                paths,
                exchange,
                ignore_files: shared.files,
                ignore_directories: shared.directories,
                device_filters,
            },
        );
    }
    println!("{}", serde_json::to_string_pretty(&folders)?);
    Ok(())
}

fn masks<'a>(filters: impl IntoIterator<Item = &'a Filter>) -> Masks {
    let mut masks = Masks::default();
    for filter in filters {
        let (glob, directory) = filter.definition();
        if directory {
            masks.directories.push(glob.to_owned());
        } else {
            masks.files.push(glob.to_owned());
        }
    }
    masks
}

pub fn history(state: &Path, folder: &str, path: &str) -> Result<()> {
    validate_path(path)?;
    let store = files::archive_store(&Mesh::open(state)?, folder)?;
    println!(
        "{}",
        serde_json::to_string_pretty(
            store
                .catalog()
                .get(path)
                .context("file history not found")?
        )?
    );
    Ok(())
}

pub fn restore(
    state: &Path,
    folder: &str,
    path: &str,
    version: u64,
    destination: &Path,
) -> Result<()> {
    files::archive_store(&Mesh::open(state)?, folder)?.restore(path, Some(version), destination)
}

pub fn message(state: &Path, text: String) -> Result<()> {
    let mesh = Mesh::open(state)?;
    println!("{}", mesh.add(|_| Ok(Event::Message(text)))?);
    Ok(())
}

#[derive(Serialize)]
pub struct MeshStatus {
    pub network: String,
    pub device: EndpointId,
    pub conflict: bool,
    configs: BTreeMap<String, Policy>,
    pub members: BTreeMap<String, Member>,
    pub folders: BTreeMap<String, FolderProgress>,
    pub messages: Vec<MeshMessage>,
}

#[derive(Serialize)]
pub struct MeshMessage {
    pub id: String,
    pub author: EndpointId,
    pub text: String,
}

impl MeshStatus {
    pub fn routes(&self) -> Vec<String> {
        self.configs
            .values()
            .filter(|_| !self.conflict)
            .flat_map(|policy| {
                policy.iter().flat_map(|(name, folder)| {
                    folder
                        .exchange
                        .iter()
                        .map(move |link| format!("{name}    {}  →  {}", link.from, link.to))
                })
            })
            .collect()
    }
    /// Only a single policy head can describe the active set of shares.
    pub fn configured_folders(&self) -> impl Iterator<Item = &str> {
        self.configs
            .values()
            .filter(|_| !self.conflict)
            .flat_map(|policy| policy.keys().map(String::as_str))
    }
}

pub fn snapshot(state: &Path) -> Result<MeshStatus> {
    let mesh = Mesh::open(state)?;
    let history = mesh.load()?;
    let tips = heads(&mesh.setup, &history);
    let mut configs = BTreeMap::new();
    let mut messages = Vec::new();
    let retired = revocations(&mesh.setup, &history);
    let authors = reachable_keys(&mesh.setup, &history, |id, revision| {
        permitted_revision(&retired, id, revision.author)
    });
    for (id, revision) in &history {
        match &revision.content.event {
            Event::Config { folders, .. } if tips.contains(id) => {
                configs.insert(id.clone(), folders.clone());
            }
            Event::Message(text)
                if authors.contains(&revision.author)
                    && permitted_revision(&retired, id, revision.author) =>
            {
                messages.push(MeshMessage {
                    id: id.clone(),
                    author: revision.author,
                    text: text.clone(),
                });
            }
            _ => {}
        }
    }
    messages.sort_by_key(|message| {
        let nonce = history[&message.id].content.nonce;
        if nonce.starts_with(b"MSG1") {
            nonce
        } else {
            [0; 32]
        }
    });
    Ok(MeshStatus {
        network: mesh.setup.network.clone(),
        device: mesh.key.public(),
        conflict: tips.len() > 1,
        configs,
        members: mesh.directory_from(&history),
        folders: progress(state)?,
        messages,
    })
}

pub fn status(state: &Path) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(&snapshot(state)?)?);
    Ok(())
}

pub fn progress(state: &Path) -> Result<BTreeMap<String, FolderProgress>> {
    read_json(&state.join("mesh/progress.json"))
}

pub fn configured(state: &Path) -> bool {
    state.join("mesh/members.json").is_file()
}

pub async fn run(state: &Path, direct: Option<SocketAddr>, interval: Duration) -> Result<()> {
    run_until(
        state,
        direct,
        interval,
        |_, _| Ok(()),
        std::future::pending(),
    )
    .await
}

pub async fn run_until(
    state: &Path,
    direct: Option<SocketAddr>,
    interval: Duration,
    ready: impl FnOnce(&str, &str) -> Result<()>,
    stop: impl Future<Output = ()>,
) -> Result<()> {
    let mesh = Arc::new(Mesh::open(state)?);
    let _runtime = lock_directory(&state.join("runtime"))?;
    let listener = mesh.directory.join("listener.json");
    match std::fs::remove_file(&listener) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let members = mesh.members()?;
    let (name, local) = members
        .iter()
        .find(|(_, member)| member.key == mesh.key.public())
        .context("local participant is missing")?;
    let direct = direct.or(local.address);
    let endpoint = wire::bind_protocol(mesh.key.clone(), direct, PROTOCOL).await?;
    println!("Mesh listening as {}", mesh.key.public());
    write_json(
        &mesh.directory.join("progress.json"),
        &BTreeMap::<String, FolderProgress>::new(),
    )?;
    let mut watcher = endpoint.watch_addr();
    let mut advertised = watcher.get();
    write_json(&listener, &advertised)?;
    ready(name, &mesh.setup.network)?;
    let addresses = watcher.stream();
    tokio::pin!(stop, addresses);
    let mut outgoing = tokio::task::JoinSet::new();
    let mut active = BTreeSet::new();
    // Keep history and presence checks running while a manifest or file is in flight.
    let mut transfers = tokio::task::JoinSet::new();
    let mut pulling = BTreeSet::new();
    let mut retry = BTreeSet::new();
    let mut refresh = tokio::time::interval(interval);
    let mut requests = tokio::time::interval(Duration::from_millis(150));
    let mut policy_error = None;
    loop {
        tokio::select! {
            _ = requests.tick() => {
                if let Err(e)=live::dispatch(&mesh,&endpoint){eprintln!("Просмотр: {e:#}");}
            }
            _ = &mut stop => break,
            Some(address) = addresses.next() => {
                if address != advertised {
                    if let Err(error) = write_json(&listener, &address) {
                        eprintln!("Mesh listener: {error:#}");
                    } else {
                        advertised = address;
                    }
                }
            }
            _ = refresh.tick() => {
                let current = mesh.members()?;
                ensure!(current.values().any(|member| member.key == mesh.key.public()), "local participant has been revoked");
                let error = policy_file::refresh(&mesh).err().map(|error| format!("{error:#}"));
                if error != policy_error {
                    if let Some(error) = &error {
                        eprintln!("Mesh policy: {error}");
                    }
                    policy_error = error;
                }
                for member in current.into_values() {
                    if member.key == mesh.key.public() || !active.insert(member.key) {
                        continue;
                    }
                    let mut address = EndpointAddr::new(member.key);
                    if let Some(socket) = member.address {
                        address = address.with_ip_addr(socket);
                    }
                    let refresh_route = direct.is_none() && retry.remove(&member.key);
                    let endpoint = endpoint.clone();
                    let mesh = mesh.clone();
                    outgoing.spawn(async move {
                        let peer = member.key;
                        let result = exchange_peer(&mesh, &endpoint, address, refresh_route).await;
                        (peer, result)
                    });
                }
            }
            Some(result) = outgoing.join_next(), if !outgoing.is_empty() => {
                let (peer, result) = result?;
                active.remove(&peer);
                match result {
                    Err(error) => {
                        eprintln!("Mesh {peer}: {error:#}");
                        if direct.is_none() {
                            retry.insert(peer);
                        }
                    }
                    Ok(connection) if pulling.insert(peer) => {
                        let mesh = mesh.clone();
                        transfers.spawn(async move {
                            if let Err(error) = files::pull(&mesh, &connection).await {
                                eprintln!("Mesh {peer}: {error:#}");
                            }
                            connection.close(0u32.into(), b"exchange complete");
                            peer
                        });
                    }
                    Ok(connection) => connection.close(0u32.into(), b"history complete"),
                }
            }
            Some(result) = transfers.join_next(), if !transfers.is_empty() => {
                pulling.remove(&result?);
            }
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else { break; };
                let mesh = mesh.clone();
                tokio::spawn(async move {
                    if let Ok(connection) = incoming.await
                        && let Err(error) = handle(connection, &mesh).await
                    {
                        eprintln!("Mesh request: {error:#}");
                    }
                });
            }
        }
    }
    outgoing.shutdown().await;
    transfers.shutdown().await;
    endpoint.close().await;
    std::fs::remove_file(listener)?;
    Ok(())
}

async fn exchange_peer(
    mesh: &Mesh,
    endpoint: &iroh::Endpoint,
    mut address: EndpointAddr,
    refresh_route: bool,
) -> Result<Connection> {
    if refresh_route {
        discovery::refresh(endpoint, &mut address).await;
    }
    let connection =
        tokio::time::timeout(Duration::from_secs(25), endpoint.connect(address, PROTOCOL))
            .await
            .context("mesh connect timed out (25s)")?
            .context("mesh connect")?;
    let history = mesh.load()?;
    tokio::time::timeout(Duration::from_secs(10), async {
        let (answer, data): (files::Answer, _) =
            wire::call(&connection, &files::Request::Exchange(history), &[]).await?;
        ensure!(data.is_empty(), "unexpected mesh payload");
        let files::Answer::Exchange(other) = answer else {
            anyhow::bail!("expected mesh exchange");
        };
        mesh.exchange(other)?;
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("mesh history exchange timed out (10s)")??;
    live::seen(mesh, connection.remote_id());
    if let Err(e) = live::deliver(mesh, &connection).await {
        eprintln!("Личный чат: {e:#}");
    }
    Ok(connection)
}

async fn handle(connection: Connection, mesh: &Arc<Mesh>) -> Result<()> {
    let peer = connection.remote_id();
    while let Ok(Ok((mut send, mut receive))) =
        tokio::time::timeout(wire::TIMEOUT, connection.accept_bi()).await
    {
        let invocation = wire::read_request(&mut receive).await;
        let result = match invocation {
            Ok((request, data)) if data.is_empty() => {
                // Manifest generation can hash large folders. Keep the network runtime responsive.
                let mesh = mesh.clone();
                tokio::task::spawn_blocking(move || files::serve(&mesh, peer, request)).await?
            }
            Ok(_) => Err(anyhow::anyhow!("unexpected mesh payload")),
            Err(error) => Err(error),
        };
        wire::reply(&mut send, result).await?;
    }
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn history_continues_while_manifest_is_pending() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let state = temp.path().join("state");
    std::fs::create_dir(&state)?;
    let root = temp.path().join("incoming");
    std::fs::create_dir(&root)?;
    let bind = Some("127.0.0.1:0".parse()?);
    let remote = wire::bind_protocol(SecretKey::generate(), bind, PROTOCOL).await?;
    init(&state, "test".into(), "local".into(), bind)?;
    let mut setup = Mesh::open(&state)?.setup;
    setup.members.insert(
        "remote".into(),
        Member {
            key: remote.id(),
            address: Some(*remote.addr().ip_addrs().next().context("missing address")?),
        },
    );
    write_json(&state.join("mesh/members.json"), &setup)?;
    let config = temp.path().join("policy.json");
    write_json(
        &config,
        &serde_json::json!({"docs": {
            "paths": {"local": root, "remote": temp.path().join("source")},
            "exchange": [{"from":"remote","to":"local"}]
        }}),
    )?;
    publish(&state, &config, vec![])?;
    let exchange = async || -> Result<Connection> {
        let conn = remote.accept().await.context("closed")?.await?;
        let (mut tx, mut rx) = conn.accept_bi().await?;
        let (files::Request::Exchange(history), _) = wire::read_request(&mut rx).await? else {
            anyhow::bail!("expected history");
        };
        wire::reply(&mut tx, Ok((files::Answer::Exchange(history), vec![]))).await?;
        Ok(conn)
    };
    let scenario = async {
        let first = exchange().await?;
        let (_pending, mut rx) = first.accept_bi().await?;
        let (request, _) = wire::read_request(&mut rx).await?;
        assert!(matches!(request, files::Request::Manifest { .. }));
        let second = exchange().await?;
        second.closed().await;
        assert!(first.close_reason().is_none());
        Ok::<_, anyhow::Error>(())
    };
    tokio::select! {
        result = run_until(&state, bind, Duration::from_millis(250), |_,_| Ok(()), std::future::pending()) => result?,
        result = tokio::time::timeout(Duration::from_secs(6), scenario) => result??,
    }
    remote.close().await;
    Ok(())
}

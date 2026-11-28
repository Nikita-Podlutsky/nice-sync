mod files;

use crate::{
    access,
    store::{lock_directory, read_json, validate_path, write_json},
    wire,
};
use anyhow::{Context, Result, ensure};
use iroh::{EndpointAddr, EndpointId, SecretKey, Signature, endpoint::Connection};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, OpenOptions},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

const PROTOCOL: &[u8] = b"nice-sync/mesh/1";
const MAX_HISTORY: usize = 3 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Setup {
    network: String,
    members: BTreeMap<String, Member>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Member {
    key: EndpointId,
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
}

type Policy = BTreeMap<String, Folder>;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Folder {
    paths: BTreeMap<String, PathBuf>,
    exchange: Vec<Link>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Link {
    from: String,
    to: String,
    #[serde(default)]
    replace: bool,
}

struct Mesh {
    directory: PathBuf,
    setup: Setup,
    domain: String,
    key: SecretKey,
}

impl Mesh {
    fn open(state: &Path) -> Result<Self> {
        let directory = state.join("mesh");
        let setup: Setup = read_json::<Option<_>>(&directory.join("members.json"))?
            .context("create mesh/members.json first")?;
        ensure!(!setup.network.trim().is_empty(), "network name is empty");
        let keys: BTreeSet<_> = setup.members.values().map(|member| member.key).collect();
        ensure!(
            keys.len() == setup.members.len(),
            "duplicate participant key"
        );
        let key = access::key(state)?;
        ensure!(
            keys.contains(&key.public()),
            "this device's key is missing from members.json"
        );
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
        })
    }

    fn knows(&self, key: EndpointId) -> bool {
        self.setup.members.values().any(|member| member.key == key)
    }

    fn validate_policy(&self, folders: &Policy) -> Result<()> {
        for (name, folder) in folders {
            validate_path(name)?;
            ensure!(
                !name.contains('/'),
                "folder name must be a single component"
            );
            for (device, path) in &folder.paths {
                ensure!(
                    self.setup.members.contains_key(device),
                    "unknown participant '{device}'"
                );
                ensure!(
                    absolute_policy_path(path),
                    "folder path for '{device}' must be absolute"
                );
            }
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

    fn load(&self) -> Result<History> {
        read_json(&self.directory.join("history.json"))
    }

    fn ledger_lock(&self) -> Result<File> {
        let directory = self.directory.join("ledger");
        std::fs::create_dir_all(&directory)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join("lock"))?;
        lock.lock()?;
        Ok(lock)
    }

    fn add(&self, event: impl FnOnce(&History) -> Result<Event>) -> Result<String> {
        let _lock = self.ledger_lock()?;
        let mut history = self.load()?;
        let content = Content {
            network: self.domain.clone(),
            event: event(&history)?,
            nonce: SecretKey::generate().to_bytes(),
        };
        let bytes = serde_json::to_vec(&content)?;
        let revision = Revision {
            author: self.key.public(),
            signature: self.key.sign(&bytes),
            content,
        };
        let id = revision_id(&revision)?;
        self.merge(&mut history, BTreeMap::from([(id.clone(), revision)]))?;
        Ok(id)
    }

    fn exchange(&self, incoming: History) -> Result<History> {
        let _lock = self.ledger_lock()?;
        let mut history = self.load()?;
        self.merge(&mut history, incoming)?;
        Ok(history)
    }

    fn merge(&self, history: &mut History, incoming: History) -> Result<()> {
        let mut additions = false;
        for (id, revision) in incoming {
            if history.contains_key(&id) {
                continue;
            }
            ensure!(revision.content.network == self.domain, "wrong network");
            ensure!(self.knows(revision.author), "unknown author");
            ensure!(revision_id(&revision)? == id, "invalid revision ID");
            revision
                .author
                .verify(&serde_json::to_vec(&revision.content)?, &revision.signature)?;
            match &revision.content.event {
                Event::Config { folders, .. } => self.validate_policy(folders)?,
                Event::Message(text) => ensure!(
                    !text.trim().is_empty() && text.len() <= 16384,
                    "message must contain up to 16384 UTF-8 bytes"
                ),
            }
            history.insert(id, revision);
            additions = true;
        }
        if !additions {
            return Ok(());
        }
        for revision in history.values() {
            if let Event::Config { parents, .. } = &revision.content.event {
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
        write_json(&self.directory.join("history.json"), history)?;
        Ok(())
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

fn heads(history: &History) -> BTreeSet<String> {
    let mut tips = BTreeSet::new();
    let mut ancestors = BTreeSet::new();
    for (id, revision) in history {
        if let Event::Config { parents, .. } = &revision.content.event {
            tips.insert(id.clone());
            ancestors.extend(parents.iter());
        }
    }
    tips.retain(|id| !ancestors.contains(id));
    tips
}

pub fn key(state: &Path) -> Result<()> {
    println!("{}", access::key(state)?.public());
    Ok(())
}

pub fn publish(state: &Path, file: &Path, parents: Vec<String>) -> Result<()> {
    let mesh = Mesh::open(state)?;
    let folders = serde_json::from_slice(&std::fs::read(file)?)?;
    mesh.validate_policy(&folders)?;
    let parents = parents.into_iter().collect::<BTreeSet<_>>();
    println!(
        "{}",
        mesh.add(|history| {
            ensure!(
                parents == heads(history),
                "configuration heads changed; see mesh status and pass every current head as --base"
            );
            Ok(Event::Config { parents, folders })
        })?
    );
    Ok(())
}

pub fn message(state: &Path, text: String) -> Result<()> {
    let mesh = Mesh::open(state)?;
    println!("{}", mesh.add(|_| Ok(Event::Message(text)))?);
    Ok(())
}

pub fn status(state: &Path) -> Result<()> {
    let mesh = Mesh::open(state)?;
    let history = mesh.load()?;
    let tips = heads(&history);
    let mut configs = BTreeMap::new();
    let mut messages = Vec::new();
    for (id, revision) in &history {
        match &revision.content.event {
            Event::Config { folders, .. } if tips.contains(id) => {
                configs.insert(id, folders);
            }
            Event::Message(text) => messages
                .push(serde_json::json!({"id": id, "author": revision.author, "text": text})),
            _ => {}
        }
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "network": mesh.setup.network,
            "device": mesh.key.public(),
            "conflict": tips.len() > 1,
            "configs": configs,
            "messages": messages,
        }))?
    );
    Ok(())
}

pub async fn run(state: &Path, direct: Option<SocketAddr>, interval: Duration) -> Result<()> {
    let mesh = Arc::new(Mesh::open(state)?);
    let _runtime = lock_directory(&state.join("runtime"))?;
    let endpoint = wire::bind_protocol(mesh.key.clone(), direct, PROTOCOL).await?;
    println!("Mesh listening as {}", mesh.key.public());
    let mut outgoing = tokio::task::JoinSet::new();
    for member in mesh.setup.members.values() {
        if member.key == mesh.key.public() {
            continue;
        }
        let peer = member.key;
        let mut address = EndpointAddr::new(peer);
        if let Some(socket) = member.address {
            address = address.with_ip_addr(socket);
        }
        let endpoint = endpoint.clone();
        let mesh = mesh.clone();
        outgoing.spawn(async move {
            loop {
                if let Err(error) = exchange_peer(&mesh, &endpoint, address.clone()).await {
                    eprintln!("Mesh {peer}: {error:#}");
                }
                tokio::time::sleep(interval).await;
            }
        });
    }
    while let Some(incoming) = endpoint.accept().await {
        let mesh = mesh.clone();
        tokio::spawn(async move {
            if let Ok(connection) = incoming.await
                && let Err(error) = handle(connection, &mesh).await
            {
                eprintln!("Mesh request: {error:#}");
            }
        });
    }
    outgoing.shutdown().await;
    Ok(())
}

async fn exchange_peer(
    mesh: &Mesh,
    endpoint: &iroh::Endpoint,
    address: EndpointAddr,
) -> Result<()> {
    let connection = tokio::time::timeout(Duration::from_secs(10), async {
        let connection = endpoint.connect(address, PROTOCOL).await?;
        let history = mesh.load()?;
        let (answer, data): (files::Answer, _) =
            wire::call(&connection, &files::Request::Exchange(history), &[]).await?;
        ensure!(data.is_empty(), "unexpected mesh payload");
        let files::Answer::Exchange(other) = answer else {
            anyhow::bail!("expected mesh exchange");
        };
        mesh.exchange(other)?;
        Ok::<_, anyhow::Error>(connection)
    })
    .await
    .context("peer exchange timed out")??;
    let result = files::pull(mesh, &connection).await;
    connection.close(0u32.into(), b"exchange complete");
    result
}

async fn handle(connection: Connection, mesh: &Mesh) -> Result<()> {
    ensure!(
        mesh.knows(connection.remote_id()),
        "participant is not registered"
    );
    let peer = connection.remote_id();
    while let Ok(Ok((mut send, mut receive))) =
        tokio::time::timeout(wire::TIMEOUT, connection.accept_bi()).await
    {
        let invocation = wire::read_request(&mut receive).await;
        let result = match invocation {
            Ok((request, data)) if data.is_empty() => files::serve(mesh, peer, request),
            Ok(_) => Err(anyhow::anyhow!("unexpected mesh payload")),
            Err(error) => Err(error),
        };
        wire::reply(&mut send, result).await?;
    }
    Ok(())
}

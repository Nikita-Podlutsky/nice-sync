use crate::{
    access::{self, Destination, Device},
    language::{Applied, Mode, Network, Right, Rule, Share},
    published::{Change, Edit, Heads, Location, Publication},
    store::{Blob, Version, lock_directory, validate_path, write_json, write_text, write_verified},
    transfer::{
        PACK_BYTES, PACK_ENTRIES, PartialFile, SMALL_BATCH, SMALL_FILE, read_chunk, read_range,
    },
    wire,
};
use anyhow::{Context, Result, ensure};
use futures_util::StreamExt;
use iroh::{Endpoint, EndpointAddr, EndpointId, TransportAddr, endpoint::Connection};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Deserialize, Serialize)]
pub enum Request {
    SharedConfig,
    ConfigWritable,
    PublishConfig {
        expected: String,
        source: String,
    },
    BulkIndex {
        share: String,
    },
    BulkHeads {
        share: String,
    },
    BulkRead {
        share: String,
        parts: Vec<ReadPart>,
    },
    BulkPrepare {
        share: String,
        changes: Vec<Change>,
    },
    BulkWrite {
        share: String,
        parts: Vec<WritePart>,
    },
    BulkCommit {
        share: String,
        changes: Vec<Change>,
    },
    Enroll {
        token: [u8; 32],
        device: String,
    },
    Issue {
        template: String,
        device: String,
    },
    Roots,
    List {
        share: String,
        directory: String,
    },
    History {
        share: String,
        path: String,
    },
    Read {
        share: String,
        path: String,
        version: Option<u64>,
        offset: u64,
        sync: bool,
    },
    Manifest {
        share: String,
    },
    ReadSmall {
        share: String,
        files: Vec<(String, u64)>,
    },
    Prepare {
        share: String,
        path: String,
        blob: Blob,
    },
    Chunk {
        share: String,
        path: String,
        blob: Blob,
        offset: u64,
    },
    Commit {
        share: String,
        path: String,
        blob: Option<Blob>,
        base: Option<u64>,
    },
}

#[derive(Deserialize, Serialize)]
pub struct ReadPart {
    pub path: String,
    pub version: u64,
    pub offset: u64,
    pub length: usize,
}

#[derive(Deserialize, Serialize)]
pub struct WritePart {
    pub path: String,
    pub blob: Blob,
    pub offset: u64,
    pub length: usize,
}

#[derive(Deserialize, Serialize)]
pub enum Answer {
    SharedConfig(String),
    ConfigWritable(bool),
    Enrolled(String),
    Code(String),
    Names(Vec<String>),
    History(Vec<Version>),
    File(Version),
    SmallFiles(Vec<usize>),
    Manifest(Heads),
    Offset(u64),
    Committed(String),
    BulkOffsets(Vec<u64>),
    BulkData,
    BulkCommitted(Vec<String>),
}

pub struct Client {
    endpoint: Endpoint,
    connection: Connection,
}

impl Client {
    pub async fn connect(state: &Path, destination: &Destination) -> Result<Self> {
        let direct = if destination.direct {
            let target = destination
                .endpoint
                .ip_addrs()
                .next()
                .context("direct connection has no address")?;
            let ip = if target.is_ipv4() {
                IpAddr::V4(Ipv4Addr::UNSPECIFIED)
            } else {
                IpAddr::V6(Ipv6Addr::UNSPECIFIED)
            };
            Some(SocketAddr::new(ip, 0))
        } else {
            None
        };
        let endpoint = wire::bind(access::key(state)?, direct).await?;
        let connection = wire::connect(&endpoint, destination.endpoint.clone()).await?;
        Ok(Self {
            endpoint,
            connection,
        })
    }

    pub async fn connect_p2p(state: &Path, destination: &Destination) -> Result<Self> {
        if destination.direct {
            return Self::connect(state, destination).await;
        }
        let discovery = Self::connect(state, destination).await?;
        let mut paths = discovery.connection.paths_stream();
        let next_direct = async {
            let mut waiting = false;
            while let Some(snapshot) = paths.next().await {
                for path in snapshot.iter().filter(|path| path.is_selected()) {
                    if let TransportAddr::Ip(address) = path.remote_addr() {
                        return Some(*address);
                    }
                }
                if !waiting {
                    eprintln!("Waiting for a direct P2P path");
                    waiting = true;
                }
            }
            None
        };
        let address = tokio::time::timeout(Duration::from_secs(20), next_direct).await;
        drop(paths);
        let local_sockets = discovery.endpoint.bound_sockets();
        discovery.close().await;
        let address = address
            .context("no direct P2P path after 20 seconds")?
            .context("connection closed before a direct P2P path was established")?;
        let local = local_sockets
            .into_iter()
            .find(|socket| socket.is_ipv4() == address.is_ipv4())
            .context("no local UDP socket for the direct P2P path")?;
        let key = access::key(state)?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        let endpoint = loop {
            match wire::bind(key.clone(), Some(local)).await {
                Ok(endpoint) => break endpoint,
                Err(error)
                    if tokio::time::Instant::now() < deadline
                        && error.chain().any(|cause| {
                            cause
                                .downcast_ref::<std::io::Error>()
                                .is_some_and(|error| error.kind() == std::io::ErrorKind::AddrInUse)
                        }) =>
                {
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
                Err(error) => {
                    return Err(error).context("reopening the local UDP socket for P2P transfer");
                }
            }
        };
        let direct = EndpointAddr::new(destination.endpoint.id).with_ip_addr(address);
        let connection = wire::connect(&endpoint, direct)
            .await
            .context("the discovered P2P path did not survive direct reconnect")?;
        eprintln!("P2P-only transfer via {address}");
        Ok(Self {
            endpoint,
            connection,
        })
    }

    pub async fn call(&self, request: Request, data: &[u8]) -> Result<(Answer, Vec<u8>)> {
        wire::call(&self.connection, &request, data).await
    }

    pub fn is_closed(&self) -> bool {
        self.connection.close_reason().is_some()
    }

    pub fn trace_route(&self) -> tokio::task::JoinHandle<()> {
        let connection = self.connection.clone();
        let mut last = None;
        let mut report = move |paths: iroh::endpoint::PathList<'_>| {
            let selected = paths.iter().find(|path| path.is_selected());
            let address = selected.as_ref().map(|path| path.remote_addr().to_string());
            if address != last {
                if let Some(path) = selected {
                    eprintln!(
                        "Nice Sync route: {} (RTT {} ms)",
                        path.remote_addr(),
                        path.rtt().as_millis()
                    );
                }
                last = address;
            }
        };
        report(connection.paths());
        tokio::spawn(async move {
            let paths = connection.paths_stream();
            tokio::pin!(paths);
            while let Some(snapshot) = paths.next().await {
                report(snapshot);
            }
        })
    }

    pub async fn close(self) {
        self.endpoint.close().await;
    }
}

pub struct Server {
    share_config: bool,
    config_editor: Option<EndpointId>,
    state: PathBuf,
    applied: Applied,
    config_hash: blake3::Hash,
    network: Network,
    destination: Destination,
    publications: BTreeMap<String, Publication>,
}

impl Server {
    async fn listen(
        state: &Path,
        direct: Option<SocketAddr>,
        share_config: bool,
        config_editor: Option<&str>,
    ) -> Result<(Self, Endpoint)> {
        let applied = Applied::load(state)?;
        let network = applied.network()?;
        ensure!(
            network.host == applied.device,
            "serve must run on '{}'",
            network.host
        );
        let config_editor = config_editor
            .map(|name| {
                ensure!(
                    share_config && applied.file.is_some(),
                    "apply a source file and enable --share-config before granting edit access"
                );
                ensure!(
                    network.devices.contains(name),
                    "unknown configuration editor '{name}'"
                );
                access::registered_id(state, name)
            })
            .transpose()?;
        println!("Opening publications for '{}'", network.name);
        let publications = publication_locations(state, &applied, &network)?
            .into_iter()
            .map(|(name, location)| Ok((name, Publication::open(location)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        if let Some(address) = direct {
            ensure!(
                !address.ip().is_unspecified(),
                "provide a concrete IP address for --direct"
            );
        }
        let endpoint = wire::bind(access::key(state)?, direct).await?;
        if direct.is_none() {
            // A reachable direct address can be used while the relay is still connecting.
            let _ = tokio::time::timeout(Duration::from_secs(4), endpoint.online()).await;
        }
        let address = if let Some(address) = direct {
            let port = endpoint
                .bound_sockets()
                .first()
                .context("direct socket is unavailable")?
                .port();
            iroh::EndpointAddr::new(endpoint.id()).with_ip_addr(SocketAddr::new(address.ip(), port))
        } else {
            endpoint.addr()
        };
        let destination = Destination {
            endpoint: address,
            direct: direct.is_some(),
            network: network.name.clone(),
            host: network.host.clone(),
        };
        write_json(&state.join("listener.json"), &destination)?;
        Ok((
            Self {
                share_config,
                config_editor,
                state: state.to_owned(),
                config_hash: blake3::hash(applied.source.as_bytes()),
                applied,
                network,
                destination,
                publications,
            },
            endpoint,
        ))
    }

    fn reload(&mut self, path: &Path) -> Result<bool> {
        let source = fs::read_to_string(path)?;
        self.apply_source(path, source, None)
    }

    fn apply_source(&mut self, path: &Path, source: String, editor: Option<&str>) -> Result<bool> {
        if source == self.applied.source {
            return Ok(false);
        }
        let candidate = Applied {
            source,
            base: self.applied.base.clone(),
            device: self.applied.device.clone(),
            file: Some(path.to_owned()),
        };
        let network = candidate.network()?;
        ensure!(
            network.host == self.network.host && network.name == self.network.name,
            "a live update must use the same network and host"
        );
        if let Some(editor) = editor {
            ensure!(
                network.devices.contains(editor),
                "the update removes the configuration editor"
            );
        }

        let mut added = BTreeMap::new();
        let mut unchanged_roots = Vec::new();
        for (name, location) in publication_locations(&self.state, &candidate, &network)? {
            if self
                .publications
                .get(&name)
                .is_none_or(|existing| existing.location.root != location.root)
            {
                added.insert(name, Publication::open(location)?);
            } else {
                unchanged_roots.push((name, location));
            }
        }
        if editor.is_some() {
            ensure!(
                fs::read_to_string(path)? == self.applied.source,
                "host configuration changed; wait for reload and retry"
            );
            write_text(path, &candidate.source)?;
        }
        candidate.save(&self.state)?;
        self.publications
            .retain(|name, _| network.shares.contains_key(name));
        for (name, location) in unchanged_roots {
            self.publications.get_mut(&name).unwrap().location = location;
        }
        self.publications.extend(added);
        self.config_hash = blake3::hash(candidate.source.as_bytes());
        self.applied = candidate;
        self.network = network;
        Ok(true)
    }

    fn handle(
        &mut self,
        peer: EndpointId,
        request: Request,
        data: Vec<u8>,
        sync_config: &mut Option<blake3::Hash>,
    ) -> Result<(Answer, Vec<u8>)> {
        if !matches!(request, Request::Chunk { .. } | Request::BulkWrite { .. }) {
            ensure!(data.is_empty(), "unexpected request body");
        }
        if let Some(hash) = sync_config
            && matches!(
                request,
                Request::Manifest { .. }
                    | Request::BulkIndex { .. }
                    | Request::BulkHeads { .. }
                    | Request::BulkRead { .. }
                    | Request::BulkPrepare { .. }
                    | Request::BulkWrite { .. }
                    | Request::BulkCommit { .. }
                    | Request::Prepare { .. }
                    | Request::Chunk { .. }
                    | Request::Commit { .. }
                    | Request::Read { sync: true, .. }
                    | Request::ReadSmall { .. }
            )
        {
            ensure!(
                *hash == self.config_hash,
                "configuration changed during synchronization; retry sync"
            );
        }
        if let Request::Enroll { token, device } = request {
            ensure!(
                self.network.devices.contains(&device) && device != self.network.host,
                "unknown device"
            );
            let registered =
                access::enroll(&self.state, peer, &token, &device, access::epoch_seconds()?)?;
            return Ok((Answer::Enrolled(registered.name), Vec::new()));
        }
        let mut device = access::registered(&self.state, peer)?;
        ensure!(
            self.network.devices.contains(&device.name),
            "device has been removed from the network"
        );
        let can_edit = self.config_editor == Some(peer);
        if device.live_permissions {
            device.grants = self
                .network
                .permits
                .get(&device.name)
                .cloned()
                .unwrap_or_default();
        }
        if can_edit {
            for (name, share) in &self.network.shares {
                let rights = device.grants.entry(name.clone()).or_default();
                rights.extend([Right::Browse, Right::Download]);
                if let Some(rule) = share.rules.get(&device.name) {
                    rights.insert(rule.mode.right());
                }
            }
        }
        let empty = Vec::new();
        Ok(match request {
            Request::BulkIndex { share } => {
                let (_, rule) = self.rule(&device, &share)?;
                let downloads = rule.mode.downloads();
                let heads = self.index(&share, downloads, &device)?;
                (Answer::Manifest(heads), empty)
            }
            Request::BulkHeads { share } => {
                let (definition, rule) = self.rule(&device, &share)?;
                ensure!(
                    rule.mode.downloads(),
                    "share is upload-only for this device"
                );
                let mut heads = self
                    .publications
                    .get(&share)
                    .context("unknown publication")?
                    .heads();
                heads.retain(|path, _| !self.network.ignored(definition, Some(rule), path, false));
                (Answer::Manifest(heads), empty)
            }
            Request::BulkRead { share, parts } => {
                ensure!(
                    !parts.is_empty() && parts.len() <= PACK_ENTRIES,
                    "invalid download packet"
                );
                let (definition, rule) = self.rule(&device, &share)?;
                ensure!(
                    rule.mode.downloads(),
                    "share is upload-only for this device"
                );
                let store = &self
                    .publications
                    .get(&share)
                    .context("unknown publication")?
                    .store;
                let mut bytes = Vec::new();
                for part in parts {
                    ensure!(
                        !self
                            .network
                            .ignored(definition, Some(rule), &part.path, false),
                        "file is excluded from synchronization"
                    );
                    let blob = store
                        .version(&part.path, Some(part.version))?
                        .blob
                        .as_ref()
                        .context("revision is a deletion")?;
                    ensure!(
                        part.length <= PACK_BYTES - bytes.len()
                            && part.offset <= blob.size
                            && part.length as u64 <= blob.size - part.offset,
                        "invalid download range"
                    );
                    bytes.extend(read_range(&store.object(blob)?, part.offset, part.length)?);
                }
                (Answer::BulkData, bytes)
            }
            Request::BulkPrepare { share, changes } => {
                self.validate_bulk_changes(&device, &share, &changes)?;
                let store = &self.publications[&share].store;
                let offsets = changes
                    .iter()
                    .map(|change| {
                        let Some(blob) = &change.blob else {
                            return Ok(0);
                        };
                        if store.object(blob)?.is_file() {
                            Ok(blob.size)
                        } else {
                            self.partial(peer, &share, blob)?.offset()
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;
                (Answer::BulkOffsets(offsets), empty)
            }
            Request::BulkWrite { share, parts } => {
                ensure!(
                    !parts.is_empty() && parts.len() <= PACK_ENTRIES,
                    "invalid upload packet"
                );
                let mut rest = data.as_slice();
                for part in parts {
                    self.upload_rule(&device, &share, &part.path)?;
                    let (bytes, tail) = rest
                        .split_at_checked(part.length)
                        .context("truncated upload packet")?;
                    rest = tail;
                    ensure!(
                        part.offset <= part.blob.size
                            && part.length as u64 <= part.blob.size - part.offset,
                        "invalid upload range"
                    );
                    let object = self.publications[&share].store.object(&part.blob)?;
                    if !object.is_file() && part.offset == 0 && part.length as u64 == part.blob.size
                    {
                        write_verified(bytes, &object, &part.blob)?;
                    } else if !object.is_file() {
                        let partial = self.partial(peer, &share, &part.blob)?;
                        let offset = partial.offset()?;
                        if offset < part.offset + part.length as u64 {
                            let remaining = offset
                                .checked_sub(part.offset)
                                .context("upload range starts after the saved offset")?;
                            partial.append(offset, &bytes[remaining as usize..])?;
                        }
                    }
                }
                ensure!(rest.is_empty(), "unexpected upload bytes");
                (Answer::BulkData, empty)
            }
            Request::BulkCommit { share, changes } => {
                let mirror = self.validate_bulk_changes(&device, &share, &changes)?;
                for change in &changes {
                    if let Some(blob) = &change.blob {
                        let partial = self.partial(peer, &share, blob)?;
                        let store = &self.publications[&share].store;
                        let object = store.object(blob)?;
                        if !object.is_file() {
                            ensure!(
                                store.ingest(partial.verified()?)? == *blob,
                                "uploaded file changed before commit"
                            );
                        }
                        ensure!(
                            object.metadata()?.len() == blob.size,
                            "object size mismatch"
                        );
                        partial.remove()?;
                    }
                }
                let host = self.applied.device.clone();
                let paths =
                    self.publication(&share)?
                        .commit_many(&changes, &device.name, &host, mirror)?;
                (Answer::BulkCommitted(paths), empty)
            }
            Request::SharedConfig => {
                ensure!(
                    self.share_config,
                    "host has not enabled shared configuration"
                );
                *sync_config = Some(self.config_hash);
                (Answer::SharedConfig(self.applied.source.clone()), empty)
            }
            Request::ConfigWritable => (Answer::ConfigWritable(can_edit), empty),
            Request::PublishConfig { expected, source } => {
                ensure!(
                    can_edit,
                    "device has no permission to publish configuration"
                );
                ensure!(
                    self.config_hash.to_hex().as_str() == expected,
                    "shared configuration changed; retry with the latest version"
                );
                let path = self
                    .applied
                    .file
                    .clone()
                    .context("no configuration source file")?;
                if self.apply_source(&path, source, Some(&device.name))? {
                    println!("Reloaded {} from '{}'", path.display(), device.name);
                }
                *sync_config = Some(self.config_hash);
                (Answer::SharedConfig(self.applied.source.clone()), empty)
            }
            Request::Enroll { .. } => unreachable!(),
            Request::Issue { template, device } => (
                Answer::Code(
                    access::issue(
                        &self.state,
                        &self.network,
                        self.destination.clone(),
                        Some(peer),
                        access::InvitationPolicy::Template(&template),
                        &device,
                    )?
                    .encode()?,
                ),
                empty,
            ),
            Request::Roots => {
                let names = self
                    .publications
                    .keys()
                    .filter(|share| permitted(&device, share, Right::Browse))
                    .cloned()
                    .collect();
                (Answer::Names(names), empty)
            }
            Request::List { share, directory } => {
                require(&device, &share, Right::Browse)?;
                let definition = self
                    .network
                    .shares
                    .get(&share)
                    .context("unknown publication")?;
                let publication = self
                    .publications
                    .get(&share)
                    .context("unknown publication")?;
                let names = publication.list_directory(&directory, |path, is_directory| {
                    self.network.ignored(definition, None, path, is_directory)
                })?;
                (Answer::Names(names), empty)
            }
            Request::History { share, path } => {
                require(&device, &share, Right::Browse)?;
                validate_path(&path)?;
                let host = self.applied.device.clone();
                let publication = self.publication(&share)?;
                publication.refresh_one(&path, &host)?;
                let versions = publication
                    .store
                    .catalog()
                    .get(&path)
                    .context("file not found")?;
                (Answer::History(versions.clone()), empty)
            }
            Request::Read {
                share,
                path,
                version,
                offset,
                sync,
            } => {
                if sync {
                    let (definition, rule) = self.rule(&device, &share)?;
                    ensure!(
                        rule.mode.downloads()
                            && !self.network.ignored(definition, Some(rule), &path, false),
                        "file is excluded from synchronization"
                    );
                } else {
                    require(&device, &share, Right::Download)?;
                }
                let host = self.applied.device.clone();
                let publication = self.publication(&share)?;
                if version.is_none() {
                    publication.refresh_one(&path, &host)?;
                }
                let version = publication.store.version(&path, version)?;
                let blob = version.blob.as_ref().context("revision is a deletion")?;
                (
                    Answer::File(version.clone()),
                    read_chunk(&publication.store.object(blob)?, offset, blob.size)?,
                )
            }
            Request::ReadSmall { share, files } => {
                ensure!(
                    !files.is_empty() && files.len() <= SMALL_BATCH,
                    "invalid small-file batch size"
                );
                let (definition, rule) = self.rule(&device, &share)?;
                ensure!(
                    rule.mode.downloads(),
                    "share is upload-only for this device"
                );
                let publication = self
                    .publications
                    .get(&share)
                    .context("unknown publication")?;
                let mut lengths = Vec::with_capacity(files.len());
                let mut bytes = Vec::new();
                for (path, revision) in files {
                    ensure!(
                        !self.network.ignored(definition, Some(rule), &path, false),
                        "file is excluded from synchronization"
                    );
                    let version = publication.store.version(&path, Some(revision))?;
                    let blob = version.blob.as_ref().context("revision is a deletion")?;
                    ensure!(blob.size <= SMALL_FILE, "file exceeds the small-file limit");
                    lengths.push(blob.size as usize);
                    bytes.extend(read_chunk(&publication.store.object(blob)?, 0, blob.size)?);
                }
                (Answer::SmallFiles(lengths), bytes)
            }
            Request::Manifest { share } => {
                let (_, rule) = self.rule(&device, &share)?;
                ensure!(
                    rule.mode.downloads(),
                    "share is upload-only for this device"
                );
                let host = self.applied.device.clone();
                let publication = self
                    .publications
                    .get_mut(&share)
                    .context("unknown publication")?;
                publication.refresh(&host, |path, directory| {
                    self.network
                        .ignored(&self.network.shares[&share], None, path, directory)
                })?;
                let mut heads = publication.heads();
                let (definition, rule) = self.rule(&device, &share)?;
                heads.retain(|path, _| !self.network.ignored(definition, Some(rule), path, false));
                (Answer::Manifest(heads), empty)
            }
            Request::Prepare { share, path, blob } => {
                self.upload_rule(&device, &share, &path)?;
                let object = self.publication(&share)?.store.object(&blob)?;
                let offset = if object.is_file() {
                    ensure!(
                        object.metadata()?.len() == blob.size,
                        "object size mismatch"
                    );
                    blob.size
                } else {
                    self.partial(peer, &share, &blob)?.offset()?
                };
                (Answer::Offset(offset), empty)
            }
            Request::Chunk {
                share,
                path,
                blob,
                offset,
            } => {
                self.upload_rule(&device, &share, &path)?;
                (
                    Answer::Offset(self.partial(peer, &share, &blob)?.append(offset, &data)?),
                    empty,
                )
            }
            Request::Commit {
                share,
                path,
                blob,
                base,
            } => {
                let rule = self.upload_rule(&device, &share, &path)?;
                ensure!(
                    blob.is_some() || rule.propagate_delete,
                    "delete is disabled for this device"
                );
                let mirror = rule.mode == Mode::Mirror;
                let partial = blob
                    .as_ref()
                    .map(|blob| self.partial(peer, &share, blob))
                    .transpose()?;
                let host = self.applied.device.clone();
                let publication = self.publication(&share)?;
                if let Some((blob, partial)) = blob.as_ref().zip(partial.as_ref()) {
                    let object = publication.store.object(blob)?;
                    if !object.is_file() {
                        let verified = publication.store.ingest(partial.verified()?)?;
                        ensure!(&verified == blob, "uploaded file changed before commit");
                    }
                    ensure!(
                        object.metadata()?.len() == blob.size,
                        "object size mismatch"
                    );
                    partial.remove()?;
                }
                let path = publication.commit(Edit {
                    name: &path,
                    base,
                    author: &device.name,
                    host: &host,
                    blob,
                    mirror,
                })?;
                (Answer::Committed(path), empty)
            }
        })
    }

    fn publication(&mut self, name: &str) -> Result<&mut Publication> {
        self.publications
            .get_mut(name)
            .context("unknown publication")
    }

    fn index(&mut self, share: &str, expose: bool, device: &Device) -> Result<Heads> {
        let definition = self
            .network
            .shares
            .get(share)
            .context("unknown publication")?;
        let publication = self
            .publications
            .get_mut(share)
            .context("unknown publication")?;
        publication.refresh(&self.applied.device, |path, directory| {
            self.network.ignored(definition, None, path, directory)
        })?;
        if !expose {
            return Ok(Heads::new());
        }
        let mut heads = publication.heads();
        let (definition, rule) = self.rule(device, share)?;
        heads.retain(|path, _| !self.network.ignored(definition, Some(rule), path, false));
        Ok(heads)
    }

    fn validate_bulk_changes(
        &self,
        device: &Device,
        share: &str,
        changes: &[Change],
    ) -> Result<bool> {
        ensure!(
            !changes.is_empty() && changes.len() <= PACK_ENTRIES,
            "invalid number of upload changes"
        );
        let mut unique = std::collections::BTreeSet::new();
        let mut mirror = false;
        for change in changes {
            let rule = self.upload_rule(device, share, &change.path)?;
            ensure!(unique.insert(&change.path), "duplicate upload path");
            ensure!(
                change.blob.is_some() || rule.propagate_delete,
                "delete is disabled for this device"
            );
            mirror = rule.mode == Mode::Mirror;
        }
        Ok(mirror)
    }

    fn rule(&self, device: &Device, name: &str) -> Result<(&Share, &Rule)> {
        let share = self
            .network
            .shares
            .get(name)
            .context("unknown publication")?;
        let rule = share
            .rules
            .get(&device.name)
            .context("device has no synchronization rule")?;
        require(device, name, rule.mode.right())?;
        Ok((share, rule))
    }

    fn upload_rule(&self, device: &Device, name: &str, path: &str) -> Result<&Rule> {
        validate_path(path)?;
        let (share, rule) = self.rule(device, name)?;
        ensure!(
            rule.mode.uploads(),
            "share is download-only for this device"
        );
        ensure!(
            !self.network.ignored(share, Some(rule), path, false),
            "file is excluded from synchronization"
        );
        Ok(rule)
    }

    fn partial(&self, peer: EndpointId, share: &str, blob: &Blob) -> Result<PartialFile> {
        PartialFile::new(
            &self
                .publications
                .get(share)
                .context("unknown publication")?
                .location
                .directory
                .join("incoming")
                .join(peer.to_string()),
            blob,
        )
    }
}

fn publication_locations(
    state: &Path,
    applied: &Applied,
    network: &Network,
) -> Result<BTreeMap<String, Location>> {
    let mut locations = BTreeMap::<String, Location>::new();
    for (name, share) in &network.shares {
        let location = Location::prepare(state, name, &applied.base.join(&share.path))?;
        ensure!(
            !locations
                .values()
                .any(|other| location.root.starts_with(&other.root)
                    || other.root.starts_with(&location.root)),
            "published roots overlap"
        );
        locations.insert(name.clone(), location);
    }
    Ok(locations)
}

fn permitted(device: &Device, share: &str, right: Right) -> bool {
    device
        .grants
        .get(share)
        .is_some_and(|rights| rights.contains(&right))
}

fn require(device: &Device, share: &str, right: Right) -> Result<()> {
    ensure!(
        permitted(device, share, right),
        "permission denied for '{share}': {right:?}"
    );
    Ok(())
}

pub async fn serve(
    state: &Path,
    direct: Option<SocketAddr>,
    share_config: bool,
    config_editor: Option<&str>,
) -> Result<()> {
    let _lock = lock_directory(&state.join("runtime"))?;
    let (server, endpoint) = Server::listen(state, direct, share_config, config_editor).await?;
    println!("Serving '{}' as {}", server.network.name, endpoint.id());
    let source = server.applied.file.clone().filter(|_| share_config);
    if share_config && source.is_none() {
        eprintln!("Live configuration requires applying the source file once with this version.");
    }
    let server = Arc::new(Mutex::new(server));
    let watcher = source.map(|source| {
        println!("Watching {}", source.display());
        tokio::spawn(watch_config(Arc::clone(&server), source))
    });
    let connections = Arc::new(tokio::sync::Semaphore::new(64));
    while let Some(incoming) = endpoint.accept().await {
        let Ok(slot) = connections.clone().try_acquire_owned() else {
            incoming.refuse();
            continue;
        };
        let server = Arc::clone(&server);
        tokio::spawn(async move {
            let _slot = slot;
            if let Err(error) = handle_connection(incoming.await?, server).await {
                eprintln!("Connection: {error:#}");
            }
            Ok::<_, anyhow::Error>(())
        });
    }
    if let Some(watcher) = watcher {
        watcher.abort();
    }
    fs::remove_file(state.join("listener.json"))?;
    Ok(())
}

async fn watch_config(server: Arc<Mutex<Server>>, source: PathBuf) {
    let mut last_error = None;
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let server = Arc::clone(&server);
        let path = source.clone();
        let result = tokio::task::spawn_blocking(move || {
            server
                .lock()
                .map_err(|_| anyhow::anyhow!("server state unavailable"))?
                .reload(&path)
        })
        .await;
        match result {
            Ok(Ok(changed)) => {
                last_error = None;
                if changed {
                    println!("Reloaded {}", source.display());
                }
            }
            Ok(Err(error)) => {
                let message = format!("{error:#}");
                if last_error.as_ref() != Some(&message) {
                    eprintln!(
                        "Configuration reload failed for {} ({message})",
                        source.display()
                    );
                    last_error = Some(message);
                }
            }
            Err(_) => return,
        }
    }
}

async fn handle_connection(connection: Connection, server: Arc<Mutex<Server>>) -> Result<()> {
    let peer = connection.remote_id();
    let mut sync_config = None;
    loop {
        let Ok(Ok((mut send, mut receive))) =
            tokio::time::timeout(wire::TIMEOUT, connection.accept_bi()).await
        else {
            return Ok(());
        };
        let invocation = wire::read_request(&mut receive).await;
        let result = match invocation {
            Ok((request, data)) => {
                let server = Arc::clone(&server);
                let (result, current_config) = tokio::task::spawn_blocking(move || {
                    let result = server
                        .lock()
                        .map_err(|_| anyhow::anyhow!("server state unavailable"))
                        .and_then(|mut server| {
                            server.handle(peer, request, data, &mut sync_config)
                        });
                    (result, sync_config)
                })
                .await?;
                sync_config = current_config;
                result
            }
            Err(error) => Err(error),
        };
        wire::reply(&mut send, result).await?;
    }
}

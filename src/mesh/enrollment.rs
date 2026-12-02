use super::{Event, History, Member, Mesh, PROTOCOL, Setup, files};
use crate::{
    access,
    store::{directory_in_use, read_json, write_json},
    wire,
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use iroh::{EndpointAddr, EndpointId, SecretKey};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, net::SocketAddr, path::Path, time::Duration};

#[derive(Deserialize, Serialize)]
struct Invitation {
    issuer: EndpointAddr,
    token: [u8; 32],
}

#[derive(Deserialize, Serialize)]
struct Ticket {
    name: String,
    expires: u64,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Enrollment {
    token: [u8; 32],
    address: Option<SocketAddr>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Welcome {
    setup: Setup,
    history: History,
    name: String,
}

pub(super) fn validate_name(name: &str) -> Result<()> {
    ensure!(
        !name.is_empty()
            && name.len() <= 64
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte)),
        "participant name must have 1–64 letters, digits, underscores or hyphens"
    );
    Ok(())
}

pub fn init(
    state: &Path,
    network: String,
    name: String,
    address: Option<SocketAddr>,
) -> Result<()> {
    let key = access::key(state)?;
    let setup = Setup {
        network,
        members: BTreeMap::from([(
            name,
            Member {
                key: key.public(),
                address,
            },
        )]),
    };
    let mesh = Mesh::new(state.join("mesh"), setup, key)?;
    let _lock = mesh.ledger_lock()?;
    let path = mesh.directory.join("members.json");
    ensure!(!path.try_exists()?, "this device already belongs to a mesh");
    write_json(&path, &mesh.setup)
}

pub fn invite(state: &Path, name: String) -> Result<String> {
    validate_name(&name)?;
    let mesh = Mesh::open(state)?;
    let _lock = mesh.ledger_lock()?;
    ensure!(
        directory_in_use(&state.join("runtime"))?,
        "start the mesh before issuing an invitation"
    );
    let issuer: EndpointAddr = read_json::<Option<_>>(&mesh.directory.join("listener.json"))?
        .context("start the mesh before issuing an invitation")?;
    ensure!(
        issuer.id == mesh.key.public(),
        "listener belongs to another device"
    );
    let history = mesh.load()?;
    ensure!(
        mesh.directory_from(&history)
            .values()
            .any(|member| member.key == mesh.key.public()),
        "inviter is no longer authorized"
    );
    ensure!(
        !name_used(&mesh, &history, &name),
        "participant name is already reserved"
    );
    let token = SecretKey::generate().to_bytes();
    let now = access::epoch_seconds()?;
    let path = mesh.directory.join("invitations.json");
    let mut tickets: BTreeMap<String, Ticket> = read_json(&path)?;
    tickets.retain(|_, ticket| ticket.expires > now);
    tickets.insert(
        blake3::hash(&token).to_hex().to_string(),
        Ticket {
            name,
            expires: now + 900,
        },
    );
    write_json(&path, &tickets)?;
    Ok(format!(
        "NSM1-{}",
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&Invitation { issuer, token })?)
    ))
}

fn name_used(mesh: &Mesh, history: &History, name: &str) -> bool {
    mesh.setup.members.contains_key(name)
        || history.values().any(|revision| matches!(&revision.content.event, Event::Member { name: used, .. } if used == name))
}

pub(super) fn enroll(mesh: &Mesh, peer: EndpointId, request: Enrollment) -> Result<Welcome> {
    let _lock = mesh.ledger_lock()?;
    let tickets: BTreeMap<String, Ticket> = read_json(&mesh.directory.join("invitations.json"))?;
    let hash = blake3::hash(&request.token);
    let ticket = tickets
        .get(hash.to_hex().as_str())
        .context("invalid invitation")?;
    ensure!(
        ticket.expires > access::epoch_seconds()?,
        "invitation expired"
    );
    let mut history = mesh.load()?;
    let nonce = *hash.as_bytes();
    let previous = history
        .values()
        .find(|revision| revision.author == mesh.key.public() && revision.content.nonce == nonce);
    if let Some(revision) = previous {
        ensure!(
            matches!(&revision.content.event, Event::Member { member, .. } if member.key == peer),
            "invitation already used"
        );
    } else {
        let members = mesh.directory_from(&history);
        ensure!(
            members
                .values()
                .any(|member| member.key == mesh.key.public()),
            "inviter is no longer authorized"
        );
        ensure!(
            !mesh.setup.members.values().any(|member| member.key == peer)
                && !history.values().any(|entry| matches!(&entry.content.event, Event::Member { member, .. } if member.key == peer)),
            "participant key already registered"
        );
        ensure!(
            !name_used(mesh, &history, &ticket.name),
            "participant name is already reserved"
        );
        mesh.append(
            &mut history,
            Event::Member {
                name: ticket.name.clone(),
                member: Member {
                    key: peer,
                    address: request.address,
                },
            },
            nonce,
        )?;
    }
    Ok(Welcome {
        setup: mesh.setup.clone(),
        history,
        name: ticket.name.clone(),
    })
}

pub async fn join(state: &Path, code: &str, direct: Option<SocketAddr>) -> Result<String> {
    let encoded = code
        .trim()
        .strip_prefix("NSM1-")
        .context("expected a mesh invitation")?;
    ensure!(encoded.len() <= 16384, "invitation is too long");
    let invitation: Invitation = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(encoded)?)?;
    let directory = state.join("mesh");
    let path = directory.join("members.json");
    ensure!(!path.try_exists()?, "this device already belongs to a mesh");
    let key = access::key(state)?;
    let endpoint = wire::bind_protocol(key.clone(), direct, PROTOCOL).await?;
    let connection = tokio::time::timeout(
        Duration::from_secs(25),
        endpoint.connect(invitation.issuer.clone(), PROTOCOL),
    )
    .await
    .context("could not reach the inviting participant in 25 seconds; check that it is running and that its UDP port is reachable")??;
    let request = files::Request::Enroll(Enrollment {
        token: invitation.token,
        address: direct,
    });
    let (answer, data) = wire::call(&connection, &request, &[]).await?;
    let files::Answer::Enrolled(welcome) = answer else {
        anyhow::bail!("expected enrollment receipt");
    };
    ensure!(data.is_empty(), "unexpected enrollment data");
    let mesh = Mesh::new(directory, welcome.setup, key)?;
    let _lock = mesh.ledger_lock()?;
    ensure!(!path.try_exists()?, "this device already belongs to a mesh");
    let mut history = History::new();
    mesh.verify_and_union(&mut history, welcome.history)?;
    let directory = mesh.directory_from(&history);
    ensure!(
        directory
            .values()
            .any(|member| member.key == invitation.issuer.id),
        "unauthorized inviter"
    );
    ensure!(
        directory
            .get(&welcome.name)
            .is_some_and(|member| member.key == mesh.key.public()),
        "missing admission receipt"
    );
    write_json(&mesh.directory.join("history.json"), &history)?;
    write_json(&path, &mesh.setup)?;
    connection.close(0u32.into(), b"enrolled");
    endpoint.close().await;
    Ok(welcome.name)
}

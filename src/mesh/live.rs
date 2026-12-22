use super::*;
use crate::store::{directory_in_use, is_link};
use std::fs;

#[derive(Serialize, Deserialize, Debug)]
pub struct Entry {
    pub name: String,
    pub directory: bool,
    pub size: u64,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Listing {
    pub path: String,
    pub children: Vec<Entry>,
}

#[derive(Serialize, Deserialize)]
struct Query {
    peer: EndpointId,
    parts: Vec<String>,
}

// Only names from a directory enumeration can identify children. Do not follow
// symlinks, junctions or traverse the profile containing credentials.
fn allowed(path: &Path, state: &Path) -> bool {
    path.canonicalize().is_ok_and(|p| !p.starts_with(state))
}

pub(super) fn list(state: &Path, parts: &[String]) -> Result<Listing> {
    let state = state.canonicalize()?;
    ensure!(parts.len() <= 256, "Слишком глубокий путь");
    #[cfg(windows)]
    let mut path = {
        let drives: Vec<_> = (b'A'..=b'Z')
            .map(|b| format!("{}:\\", b as char))
            .filter(|s| Path::new(s).is_dir())
            .collect();
        let Some(first) = parts.first() else {
            return Ok(Listing {
                path: "Диски".into(),
                children: drives
                    .into_iter()
                    .map(|name| Entry {
                        name,
                        directory: true,
                        size: 0,
                    })
                    .collect(),
            });
        };
        ensure!(drives.contains(first), "Нет такого диска");
        PathBuf::from(first)
    };
    #[cfg(not(windows))]
    let mut path = PathBuf::from("/");
    for component in parts.iter().skip(usize::from(cfg!(windows))) {
        ensure!(
            !component.is_empty()
                && !matches!(component.as_str(), "." | "..")
                && !component.contains('/')
                && (!cfg!(windows) || !component.contains(['\\', ':'])),
            "Недопустимый путь"
        );
        let entry = fs::read_dir(&path)?
            .filter_map(Result::ok)
            .find(|e| e.file_name() == component.as_str())
            .context("Каталог не найден")?;
        path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        ensure!(
            meta.is_dir() && !is_link(&meta) && allowed(&path, &state),
            "Доступ закрыт"
        );
    }
    let mut children = Vec::new();
    let profile_parent = state.parent() == Some(path.canonicalize()?.as_path());
    for entry in fs::read_dir(&path)? {
        let entry = entry?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let Ok(meta) = fs::symlink_metadata(entry.path()) else {
            continue;
        };
        if name.chars().any(char::is_control)
            || is_link(&meta)
            || (!meta.is_dir() && !meta.is_file())
            || (profile_parent && entry.path().canonicalize().is_ok_and(|p| p == state))
        {
            continue;
        }
        children.push(Entry {
            name,
            directory: meta.is_dir(),
            size: meta.len(),
        });
    }
    children.sort_by_cached_key(|e| (!e.directory, e.name.to_lowercase()));
    Ok(Listing {
        path: path.display().to_string(),
        children,
    })
}

type Reply = std::result::Result<Listing, String>;

pub fn remote_list(state: &Path, name: &str, parts: Vec<String>) -> Result<Listing> {
    let mesh = Mesh::open(state)?;
    let peer = mesh
        .members()?
        .get(name)
        .context("Нет такого участника")?
        .key;
    ensure!(peer != mesh.key.public(), "Выберите другое устройство");
    ensure!(
        directory_in_use(&state.join("runtime"))?,
        "Запустите обмен в разделе «Обзор»"
    );
    let dir = tempfile::Builder::new()
        .prefix("browse-")
        .tempdir_in(&mesh.directory)?;
    write_json(&dir.path().join("request"), &Query { peer, parts })?;
    for _ in 0..250 {
        if let Some(reply) = read_json::<Option<Reply>>(&dir.path().join("reply"))? {
            return reply.map_err(anyhow::Error::msg);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    anyhow::bail!("Нет ответа. Проверьте связь и версию фонового обмена на обоих устройствах")
}

// Reuse the background endpoint instead of registering another listener with
// the same identity. The terminal owns and removes the temporary directory.
pub(super) fn dispatch(mesh: &Arc<Mesh>, endpoint: &iroh::Endpoint) -> Result<()> {
    for entry in fs::read_dir(&mesh.directory)? {
        let entry = entry?;
        if !entry.file_name().to_string_lossy().starts_with("browse-")
            || !entry.file_type()?.is_dir()
        {
            continue;
        }
        let dir = entry.path();
        if fs::rename(dir.join("request"), dir.join("pending")).is_err() {
            continue;
        }
        let mesh = mesh.clone();
        let endpoint = endpoint.clone();
        tokio::spawn(async move {
            let result = tokio::time::timeout(Duration::from_secs(10), async {
                let q = read_json::<Option<Query>>(&dir.join("pending"))?.context("Нет запроса")?;
                let member = mesh
                    .members()?
                    .into_values()
                    .find(|m| m.key == q.peer)
                    .context("Устройство отключено от сети")?;
                let mut addr = EndpointAddr::new(q.peer);
                if let Some(ip) = member.address {
                    addr = addr.with_ip_addr(ip);
                }
                let connection = endpoint.connect(addr, PROTOCOL).await?;
                let (answer, _) =
                    wire::call(&connection, &files::Request::List(q.parts), &[]).await?;
                let files::Answer::Listing(list) = answer else {
                    anyhow::bail!("Неверный ответ устройства")
                };
                ensure!(mesh.knows(q.peer)?, "Доступ отозван");
                Ok::<_, anyhow::Error>(list)
            })
            .await
            .context("Время ожидания устройства истекло")
            .and_then(|r| r)
            .map_err(|e| format!("{e:#}"));
            let _ = write_json(&dir.join("reply"), &result);
        });
    }
    Ok(())
}

pub(super) fn seen(mesh: &Mesh, peer: EndpointId) {
    let _ = write_json(
        &mesh.directory.join(format!("seen-{peer}")),
        &access::epoch_seconds().unwrap_or_default(),
    );
}

pub fn last_seen(state: &Path, peer: EndpointId) -> Option<u64> {
    let time =
        read_json::<Option<u64>>(&state.join("mesh").join(format!("seen-{peer}"))).ok()??;
    access::epoch_seconds().ok()?.checked_sub(time)
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Letter {
    id: [u8; 32],
    pub text: String,
    pub mine: bool,
    pub pending: bool,
}

fn thread(mesh: &Mesh, peer: EndpointId) -> PathBuf {
    mesh.directory.join(format!("chat-{peer}.json"))
}

pub fn conversation(state: &Path, peer: EndpointId) -> Result<Vec<Letter>> {
    let mesh = Mesh::open(state)?;
    ensure!(mesh.knows(peer)?, "Устройство больше не в сети");
    read_json(&thread(&mesh, peer))
}

pub fn send_message(state: &Path, peer: Option<EndpointId>, text: String) -> Result<()> {
    ensure!(
        !text.trim().is_empty() && text.len() <= 16384,
        "Сообщение должно содержать от 1 до 16384 байт"
    );
    let mesh = Mesh::open(state)?;
    if let Some(peer) = peer {
        ensure!(
            peer != mesh.key.public() && mesh.knows(peer)?,
            "Нет адресата"
        );
        record(&mesh, peer, SecretKey::generate().to_bytes(), text, true)
    } else {
        mesh.add(|_| Ok(Event::Message(text)))?;
        Ok(())
    }
}

pub(super) fn record(
    mesh: &Mesh,
    peer: EndpointId,
    id: [u8; 32],
    text: String,
    mine: bool,
) -> Result<()> {
    ensure!(
        !text.trim().is_empty() && text.len() <= 16384,
        "Некорректное сообщение"
    );
    let _guard = mesh.ledger_lock()?;
    let path = thread(mesh, peer);
    let mut letters: Vec<Letter> = read_json(&path)?;
    if !letters.iter().any(|m| m.id == id && m.mine == mine) {
        letters.push(Letter {
            id,
            text,
            mine,
            pending: mine,
        });
        write_json(&path, &letters)?;
    }
    Ok(())
}

pub(super) async fn deliver(mesh: &Mesh, connection: &Connection) -> Result<()> {
    let peer = connection.remote_id();
    let path = thread(mesh, peer);
    let pending: Vec<Letter> = read_json(&path)?;
    for letter in pending.into_iter().filter(|l| l.mine && l.pending).take(32) {
        ensure!(mesh.knows(peer)?, "Доступ отозван");
        let (answer, _) = wire::call(
            connection,
            &files::Request::Direct(letter.id, letter.text),
            &[],
        )
        .await?;
        ensure!(
            matches!(answer, files::Answer::Received),
            "Нет подтверждения доставки"
        );
        let _guard = mesh.ledger_lock()?;
        let mut letters: Vec<Letter> = read_json(&path)?;
        if let Some(stored) = letters.iter_mut().find(|l| l.mine && l.id == letter.id) {
            stored.pending = false;
            write_json(&path, &letters)?;
        }
    }
    Ok(())
}

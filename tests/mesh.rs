use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    fs,
    net::UdpSocket,
    path::Path,
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn cli(root: &Path, node: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_nice-sync"));
    command.arg("--state").arg(root.join(node)).arg("mesh");
    command
}

fn run(root: &Path, node: &str, args: &[&str]) -> Result<String> {
    let result = cli(root, node).args(args).output()?;
    ensure!(
        result.status.success(),
        "{node} {args:?}: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    Ok(String::from_utf8(result.stdout)?.trim().to_owned())
}

fn until(mut test: impl FnMut() -> Result<bool>) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(18);
    loop {
        if test()? {
            return Ok(());
        }
        ensure!(Instant::now() < deadline, "mesh did not converge");
        thread::sleep(Duration::from_millis(100));
    }
}

fn status(root: &Path, node: &str) -> Result<Value> {
    Ok(serde_json::from_str(&run(root, node, &["status"])?)?)
}

#[test]
fn new_device_displays_a_pairing_code() -> Result<()> {
    use nice_sync::mesh;
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let socket = UdpSocket::bind("127.0.0.1:0")?;
    let address = socket.local_addr()?.to_string();
    drop(socket);
    run(root, "one", &["init", "desk", "one", "--direct", &address])?;
    let _one = Node(
        cli(root, "one")
            .args(["run", "--every", "1"])
            .stdout(Stdio::null())
            .spawn()?,
    );
    until(|| Ok(root.join("one/mesh/listener.json").exists()))?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let receiver = mesh::Receiver::open(std::net::Ipv4Addr::LOCALHOST).await?;
        let code = receiver.code();
        let a = root.join("one");
        let b = root.join("two");
        let (name, ()) = tokio::try_join!(
            receiver.receive(&b),
            mesh::pair_send(&a, "two".into(), &code)
        )?;
        assert_eq!(name, "two");
        assert_eq!(mesh::snapshot(&b)?.members.len(), 2);
        Ok::<_, anyhow::Error>(())
    })
}

#[test]
fn an_open_editor_keeps_its_base_while_saving_to_the_shared_ledger() -> Result<()> {
    let fixture = tempfile::tempdir()?;
    let root = fixture.path();
    run(root, "alpha", &["init", "friends", "alpha"])?;
    let policy = root.join("policy.json");
    let initial = json!({"base": {"paths": {"alpha": "/base"}, "exchange": []}});
    fs::write(&policy, serde_json::to_vec(&initial)?)?;
    let path = policy.to_str().context("test path is not UTF-8")?;
    let base = run(root, "alpha", &["publish", path])?;

    thread::scope(|scope| -> Result<()> {
        let (opened, ready) = mpsc::channel();
        let (closed, done) = mpsc::channel();
        let editor = scope.spawn(|| {
            nice_sync::mesh::edit_draft(&root.join("alpha"), move |file| {
                opened.send(file.to_owned())?;
                done.recv_timeout(Duration::from_secs(15))?;
                Ok(())
            })
        });
        let draft = ready.recv_timeout(Duration::from_secs(5))?;
        let remote = json!({"remote": {"paths": {"alpha": "/remote"}, "exchange": []}});
        fs::write(&policy, serde_json::to_vec(&remote)?)?;
        let revision = run(root, "alpha", &["publish", path, "--base", &base])?;
        run(root, "alpha", &["draft"])?;
        assert_eq!(
            serde_json::from_slice::<Value>(&fs::read(&draft)?)?,
            initial
        );

        let local = json!({"local": {"paths": {"alpha": "/local"}, "exchange": []}});
        fs::write(&draft, serde_json::to_vec(&local)?)?;
        run(root, "alpha", &["draft"])?;
        let snapshot = status(root, "alpha")?;
        assert_eq!(snapshot["conflict"], true);
        assert_eq!(snapshot["configs"][revision], remote);
        assert!(
            snapshot["configs"]
                .as_object()
                .unwrap()
                .values()
                .any(|value| value == &local)
        );
        closed.send(())?;
        editor.join().unwrap()
    })
}

#[test]
fn peers_exchange_files_messages_and_config_after_first_participant_leaves() -> Result<()> {
    let fixture = tempfile::tempdir()?;
    let root = fixture.path();

    let sockets = (0..3)
        .map(|_| UdpSocket::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let addresses = sockets
        .iter()
        .map(|socket| Ok(socket.local_addr()?.to_string()))
        .collect::<std::io::Result<Vec<_>>>()?;
    run(
        root,
        "alpha",
        &["init", "friends", "alpha", "--direct", &addresses[0]],
    )?;
    for suffix in [
        "beta-out",
        "gamma-in",
        "gamma-out",
        "beta-in",
        "beta-mirror",
        "gamma-mirror",
    ] {
        fs::create_dir(root.join(suffix))?;
    }
    fs::write(root.join("beta-out/notes.txt"), "from beta")?;
    fs::write(root.join("gamma-out/reply.txt"), "from gamma")?;
    fs::write(
        root.join("gamma-in/no-return.txt"),
        "not allowed in reverse",
    )?;
    fs::write(root.join("beta-out/excluded.tmp"), "filtered")?;
    let config = root.join("policy.json");
    fs::write(&config, serde_json::to_vec(&json!({}))?)?;
    let config_path = config.to_str().unwrap();
    let first = run(root, "alpha", &["publish", config_path])?;
    drop(sockets);
    let launch = |node, index: usize| -> Result<Node> {
        Ok(Node(
            cli(root, node)
                .args(["run", "--direct", &addresses[index], "--every", "1"])
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()?,
        ))
    };
    let alpha = launch("alpha", 0)?;
    until(|| Ok(root.join("alpha/mesh/listener.json").exists()))?;
    let rendered = run(root, "alpha", &["invite", "beta", "--qr"])?;
    let (invite, qr) = rendered.split_once('\n').context("missing invitation QR")?;
    let invite = invite.trim_end();
    assert!(invite.starts_with("NSM1-") && qr.contains('█'));
    run(root, "beta", &["join", invite, "--direct", &addresses[1]])?;
    let replay = cli(root, "intruder").args(["join", invite]).output()?;
    ensure!(
        !replay.status.success()
            && String::from_utf8_lossy(&replay.stderr).contains("already used"),
        "invitation could be replayed: {}",
        String::from_utf8_lossy(&replay.stderr)
    );
    let beta = launch("beta", 1)?;
    until(|| Ok(root.join("beta/mesh/listener.json").exists()))?;
    drop(alpha);
    let invite = run(root, "beta", &["invite", "gamma"])?;
    run(root, "gamma", &["join", &invite, "--direct", &addresses[2]])?;
    let gamma = launch("gamma", 2)?;
    until(|| Ok(status(root, "gamma")?["configs"].get(&first).is_some()))?;

    fs::write(
        &config,
        serde_json::to_vec(&json!({
            "left": {"paths": {"beta": root.join("beta-out"), "gamma": root.join("gamma-in")}, "exchange": [{"from":"beta","to":"gamma","replace":true,"propagate_delete":true}], "ignore_files":["*.tmp"]},
            "right": {"paths": {"beta": root.join("beta-in"), "gamma": root.join("gamma-out")}, "exchange": [{"from":"gamma","to":"beta"}]},
            "mirror": {"paths": {"beta": root.join("beta-mirror"), "gamma": root.join("gamma-mirror")}, "exchange": [{"from":"gamma","to":"beta","replace":true},{"from":"beta","to":"gamma","replace":true}]},
        "other-platform": {"paths": {"alpha": "C:/share", "beta": "/srv/share"}, "exchange": []},
        }))?,
    )?;
    let second = run(root, "beta", &["publish", config_path, "--base", &first])?;
    run(root, "gamma", &["message", "alpha is offline"])?;
    until(|| {
        Ok(status(root, "gamma")?["configs"].get(&second).is_some()
            && status(root, "beta")?["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["text"] == "alpha is offline")
            && root.join("gamma-in/notes.txt").exists()
            && root.join("beta-in/reply.txt").exists())
    })
    .context("exchanging folders and messages with alpha offline")?;
    assert_eq!(
        fs::read_to_string(root.join("gamma-in/notes.txt"))?,
        "from beta"
    );
    assert_eq!(
        fs::read_to_string(root.join("beta-in/reply.txt"))?,
        "from gamma"
    );
    assert!(!root.join("beta-out/no-return.txt").exists());
    assert!(!root.join("gamma-in/excluded.tmp").exists());
    {
        use nice_sync::mesh;
        let a = root.join("beta");
        let b = root.join("gamma");
        let ka = mesh::snapshot(&a)?.device;
        let kb = mesh::snapshot(&b)?.device;
        assert!(mesh::last_seen(&a, kb).is_some());
        mesh::send_message(&a, Some(kb), "private test".to_string())?;
        until(|| {
            Ok(mesh::conversation(&b, ka)?.len() == 1 && !mesh::conversation(&a, kb)?[0].pending)
        })?;
        assert_eq!(mesh::conversation(&b, ka)?[0].text, "private test");
        assert!(!fs::read_to_string(b.join("mesh/history.json"))?.contains("private test"));
        let extra = root.join("not-synced");
        fs::create_dir(&extra)?;
        let parts: Vec<String> = std::path::absolute(&extra)?
            .components()
            .filter_map(|c| match c {
                std::path::Component::Prefix(p) => {
                    Some(format!("{}\\", p.as_os_str().to_string_lossy()))
                }
                std::path::Component::Normal(p) => Some(p.to_string_lossy().to_string()),
                _ => None,
            })
            .collect();
        assert!(
            mesh::remote_list(&b, "beta", parts.clone())?
                .children
                .is_empty()
        );
        fs::write(extra.join("fresh.txt"), "live")?;
        assert_eq!(
            mesh::remote_list(&b, "beta", parts.clone())?.children[0].name,
            "fresh.txt"
        );
        let mut bad = parts;
        bad.push("..".into());
        assert!(mesh::remote_list(&b, "beta", bad).is_err());
    }
    fs::write(root.join("beta-out/notes.txt"), "second version")?;
    until(|| {
        Ok(fs::read_to_string(root.join("gamma-in/notes.txt"))
            .is_ok_and(|text| text == "second version"))
    })?;
    fs::remove_file(root.join("beta-out/notes.txt"))?;
    until(|| Ok(!root.join("gamma-in/notes.txt").exists()))?;
    let archived: Value =
        serde_json::from_str(&run(root, "gamma", &["history", "left", "notes.txt"])?)?;
    assert_eq!(archived.as_array().unwrap().len(), 3);
    let restored = root.join("restored.txt");
    run(
        root,
        "gamma",
        &[
            "restore",
            "left",
            "notes.txt",
            "1",
            restored.to_str().unwrap(),
        ],
    )?;
    assert_eq!(fs::read_to_string(restored)?, "from beta");
    fs::remove_file(root.join("gamma-out/reply.txt"))?;
    for path in ["removed-at-source", "removed-at-replica", "offline-edit"] {
        fs::write(root.join("beta-mirror").join(path), path)?;
    }
    until(|| {
        Ok(["removed-at-source", "removed-at-replica", "offline-edit"]
            .iter()
            .all(|path| root.join("gamma-mirror").join(path).is_file()))
    })?;
    fs::remove_file(root.join("beta-mirror/removed-at-source"))?;
    fs::remove_file(root.join("gamma-mirror/removed-at-replica"))?;
    until(|| {
        Ok(!root.join("gamma-mirror/removed-at-source").exists()
            && !root.join("beta-mirror/removed-at-replica").exists())
    })?;
    assert!(
        root.join("beta-in/reply.txt").is_file(),
        "one-way archive keeps its copy"
    );
    drop((beta, gamma));
    fs::remove_file(root.join("beta-mirror/offline-edit"))?;
    fs::write(root.join("gamma-mirror/offline-edit"), "independent edit")?;

    let branch_a = run(root, "beta", &["publish", config_path, "--base", &second])?;
    let branch_b = run(root, "gamma", &["publish", config_path, "--base", &second])?;
    let _beta = launch("beta", 1)?;
    let _gamma = launch("gamma", 2)?;
    until(|| {
        Ok(status(root, "beta")?["conflict"] == true && status(root, "gamma")?["conflict"] == true)
    })?;
    let resolved = run(
        root,
        "gamma",
        &[
            "publish",
            config_path,
            "--base",
            &branch_a,
            "--base",
            &branch_b,
        ],
    )?;
    until(|| Ok(status(root, "beta")?["configs"].get(&resolved).is_some()))?;
    until(|| {
        Ok(fs::read_to_string(root.join("beta-mirror/offline-edit"))
            .is_ok_and(|text| text == "independent edit"))
    })?;
    for node in ["beta", "gamma"] {
        for path in ["removed-at-source", "removed-at-replica"] {
            assert!(!root.join(format!("{node}-mirror/{path}")).exists());
        }
    }
    assert_eq!(
        fs::read_to_string(root.join("gamma-mirror/offline-edit"))?,
        "independent edit"
    );
    let _alpha = launch("alpha", 0)?;
    until(|| Ok(status(root, "alpha")?["configs"].get(&resolved).is_some()))?;
    assert_eq!(status(root, "beta")?["conflict"], false);
    let draft = root.join(run(root, "alpha", &["draft"])?);
    let mut policy: Value = serde_json::from_slice(&fs::read(&draft)?)?;
    assert_eq!(policy["left"]["exchange"].as_array().unwrap().len(), 1);
    fs::write(&draft, "{ incomplete")?;
    run(root, "gamma", &["message", "invalid draft stays local"])?;
    until(|| {
        Ok(status(root, "alpha")?["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["text"] == "invalid draft stays local"))
    })?;
    assert_eq!(fs::read_to_string(&draft)?, "{ incomplete");
    assert!(status(root, "alpha")?["configs"].get(&resolved).is_some());

    policy["left"]["exchange"] = json!([]);
    fs::write(&draft, serde_json::to_vec(&policy)?)?;
    until(|| {
        for node in ["alpha", "beta", "gamma"] {
            let snapshot = status(root, node)?;
            let configs = snapshot["configs"].as_object().unwrap();
            if configs.len() != 1
                || !configs
                    .values()
                    .all(|config| config["left"]["exchange"] == json!([]))
            {
                return Ok(false);
            }
        }
        Ok(true)
    })?;
    let beta_file = run(root, "beta", &["draft"])?;
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(beta_file)?)?,
        policy
    );
    fs::write(root.join("beta-out/after-policy.txt"), "must stay on beta")?;
    fs::write(root.join("gamma-out/still-allowed.txt"), "still allowed")?;
    until(|| Ok(root.join("beta-in/still-allowed.txt").exists()))?;
    assert!(!root.join("gamma-in/after-policy.txt").exists());
    run(root, "alpha", &["pause-pair", "beta", "gamma"])?;
    until(|| {
        for node in ["beta", "gamma"] {
            let snapshot = status(root, node)?;
            let configs = snapshot["configs"].as_object().unwrap();
            if configs.len() != 1
                || !configs
                    .values()
                    .all(|config| config["right"]["exchange"] == json!([]))
            {
                return Ok(false);
            }
        }
        Ok(true)
    })?;
    fs::write(root.join("gamma-out/after-pause.txt"), "must stay on gamma")?;
    run(root, "gamma", &["message", "files paused"])?;
    until(|| {
        Ok(status(root, "beta")?["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["text"] == "files paused"))
    })?;
    assert!(!root.join("beta-in/after-pause.txt").exists());
    assert!(root.join("beta-in/still-allowed.txt").exists());
    let paused = status(root, "alpha")?["configs"]
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    drop(_alpha);
    drop(_beta);
    let _beta = Background::start(root, "beta", &addresses[1])?;
    let phase = || -> Result<Value> {
        let response = control(root, "beta", &["status"])?;
        Ok(serde_json::from_str(&response)?)
    };
    assert_eq!(phase()?["phase"], "mesh");
    // Offline alpha has not seen the revocation and can still write locally.
    let unseen = run(root, "alpha", &["publish", config_path, "--base", &paused])?;
    run(root, "beta", &["revoke", "alpha"])?;
    until(|| Ok(status(root, "gamma")?["members"].get("alpha").is_none()))?;
    // Deliver the stale signed history through a known participant that has it.
    let mut local: Value =
        serde_json::from_slice(&fs::read(root.join("gamma/mesh/history.json"))?)?;
    let alpha: Value = serde_json::from_slice(&fs::read(root.join("alpha/mesh/history.json"))?)?;
    local
        .as_object_mut()
        .unwrap()
        .insert(unseen.clone(), alpha[&unseen].clone());
    nice_sync::store::write_json(&root.join("gamma/mesh/history.json"), &local)?;
    until(|| {
        let history: Value =
            serde_json::from_slice(&fs::read(root.join("beta/mesh/history.json"))?)?;
        Ok(history.get(&unseen).is_some())
    })?;
    let view = status(root, "beta")?;
    assert!(view["members"].get("alpha").is_none());
    assert!(view["configs"].get(&paused).is_some());
    assert!(view["configs"].get(&unseen).is_none());
    Ok(())
}

fn control(root: &Path, node: &str, args: &[&str]) -> Result<String> {
    let output = Command::new(env!("CARGO_BIN_EXE_nice-sync"))
        .arg("--state")
        .arg(root.join(node))
        .args(args)
        .output()?;
    ensure!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(String::from_utf8(output.stdout)?)
}

struct Background<'a>(&'a Path, &'a str);

impl<'a> Background<'a> {
    fn start(root: &'a Path, node: &'a str, address: &str) -> Result<Self> {
        control(root, node, &["start", "--direct", address, "--every", "1"])?;
        Ok(Self(root, node))
    }
}

impl Drop for Background<'_> {
    fn drop(&mut self) {
        let _ = control(self.0, self.1, &["stop"]);
        let _ = until(|| {
            Ok(
                serde_json::from_str::<Value>(&control(self.0, self.1, &["status"])?)?["phase"]
                    == "stopped",
            )
        });
    }
}

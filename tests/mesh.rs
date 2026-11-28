use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    fs,
    net::UdpSocket,
    path::Path,
    process::{Child, Command, Stdio},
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
fn peers_exchange_files_messages_and_config_after_first_participant_leaves() -> Result<()> {
    let fixture = tempfile::tempdir()?;
    let root = fixture.path();
    let names = ["alpha", "beta", "gamma"];
    let sockets = (0..3)
        .map(|_| UdpSocket::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let addresses = sockets
        .iter()
        .map(|socket| Ok(socket.local_addr()?.to_string()))
        .collect::<std::io::Result<Vec<_>>>()?;
    let mut members = serde_json::Map::new();
    for (node, address) in names.into_iter().zip(&addresses) {
        members.insert(
            node.into(),
            json!({"key": run(root,node,&["key"])?, "address": address}),
        );
    }
    for node in names {
        let state = root.join(node).join("mesh");
        fs::create_dir_all(&state)?;
        fs::write(
            state.join("members.json"),
            serde_json::to_vec(&json!({"network": "friends", "members": members}))?,
        )?;
    }
    for suffix in ["beta-out", "gamma-in", "gamma-out", "beta-in"] {
        fs::create_dir(root.join(suffix))?;
    }
    fs::write(root.join("beta-out/notes.txt"), "from beta")?;
    fs::write(root.join("gamma-out/reply.txt"), "from gamma")?;
    fs::write(
        root.join("gamma-in/no-return.txt"),
        "not allowed in reverse",
    )?;
    fs::write(
        root.join("beta/mesh/mounts.json"),
        serde_json::to_vec(&json!({
            "left": root.join("beta-out"), "right": root.join("beta-in"),
        }))?,
    )?;
    fs::write(
        root.join("gamma/mesh/mounts.json"),
        serde_json::to_vec(&json!({
            "left": root.join("gamma-in"), "right": root.join("gamma-out"),
        }))?,
    )?;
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
    let beta = launch("beta", 1)?;
    let gamma = launch("gamma", 2)?;
    until(|| {
        Ok(status(root, "beta")?["configs"].get(&first).is_some()
            && status(root, "gamma")?["configs"].get(&first).is_some())
    })
    .context("replicating initial configuration")?;
    drop(alpha);

    fs::write(
        &config,
        serde_json::to_vec(&json!({
            "left": {"paths": {"beta": root.join("beta-out"), "gamma": root.join("gamma-in")}, "exchange": [{"from":"beta","to":"gamma"}]},
            "right": {"paths": {"beta": root.join("beta-in"), "gamma": root.join("gamma-out")}, "exchange": [{"from":"gamma","to":"beta"}]},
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
    drop((beta, gamma));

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
    let _alpha = launch("alpha", 0)?;
    until(|| Ok(status(root, "alpha")?["configs"].get(&resolved).is_some()))?;
    assert_eq!(status(root, "beta")?["conflict"], false);
    Ok(())
}

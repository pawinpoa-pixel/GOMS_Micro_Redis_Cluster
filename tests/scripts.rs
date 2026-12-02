//! End-to-end: the real binaries, started by the real scripts, as separate
//! processes. This is what a grader or mrc-check sees.
//!
//! Ports are picked free, and logs and pid files go to a fresh folder, so
//! this never touches a cluster you have running yourself.

use micro_redis_cluster::client::Client;
use micro_redis_cluster::frame::Frame;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::mpsc;
use std::time::Duration;

/// Where cargo put the binaries for this test run.
fn bin_dir() -> PathBuf {
    Path::new(env!("CARGO_BIN_EXE_storage-node"))
        .parent()
        .unwrap()
        .to_path_buf()
}

fn script(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("scripts")
        .join(name)
}

/// `count` ports that are free right now.
fn free_ports(count: usize) -> Vec<u16> {
    let listeners: Vec<_> = (0..count)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    listeners
        .iter()
        .map(|listener| listener.local_addr().unwrap().port())
        .collect()
}

/// Runs `command` to the end and fails the test unless it exits with 0.
fn run(command: &mut Command) -> Output {
    let output = finish(command);
    if !output.status.success() {
        panic!(
            "{command:?} failed:\n{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    output
}

/// Runs `command` to the end, however it exits, failing the test if that
/// takes more than 30 s. Its output is read through pipes until they close,
/// like mrc-check does: a script whose background process kept its output
/// open would never finish here.
fn finish(command: &mut Command) -> Output {
    let child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (done, finished) = mpsc::channel();
    std::thread::spawn(move || done.send(child.wait_with_output()));
    finished
        .recv_timeout(Duration::from_secs(30))
        .expect("still running after 30 s: does a background process hold its output open?")
        .unwrap()
}

/// A cluster started by `scripts/start-cluster.sh`, stopped (with
/// `scripts/stop-cluster.sh`) when dropped, even if the test fails.
struct Cluster {
    run_dir: PathBuf,
    coordinator: String,
    routers: Vec<String>,
    nodes: Vec<String>,
}

impl Cluster {
    fn start() -> Cluster {
        let run_dir = std::env::temp_dir().join(format!(
            "micro-redis-cluster-test-{}-{}",
            std::process::id(),
            free_ports(1)[0]
        ));
        let ports = free_ports(6);
        let (coordinator, nodes, routers) = (ports[0], &ports[1..4], &ports[4..6]);
        let list = |ports: &[u16]| {
            ports
                .iter()
                .map(u16::to_string)
                .collect::<Vec<_>>()
                .join(" ")
        };
        let cluster = Cluster {
            run_dir,
            coordinator: format!("127.0.0.1:{coordinator}"),
            routers: routers.iter().map(|p| format!("127.0.0.1:{p}")).collect(),
            nodes: nodes.iter().map(|p| format!("127.0.0.1:{p}")).collect(),
        };
        let output = run(cluster
            .script("start-cluster.sh")
            .env("NODE_PORTS", list(nodes))
            .env("COORDINATOR_PORT", coordinator.to_string())
            .env("ROUTER_PORTS", list(routers))
            .env("VNODES", "64"));
        assert!(String::from_utf8_lossy(&output.stdout).contains("cluster is up"));
        cluster
    }

    /// A command running one of our scripts with this cluster's folders.
    fn script(&self, name: &str) -> Command {
        let mut command = Command::new(script(name));
        command
            .env("MRC_BIN_DIR", bin_dir())
            .env("MRC_RUN_DIR", &self.run_dir);
        command
    }

    /// Runs `cluster-ctl` against this cluster, expecting it to succeed,
    /// and returns what it printed.
    fn cluster_ctl(&self, args: &[&str]) -> String {
        let output = run(&mut self.cluster_ctl_command(args));
        String::from_utf8(output.stdout).unwrap()
    }

    fn cluster_ctl_command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(bin_dir().join("cluster-ctl"));
        command
            .args(["--coordinator", &self.coordinator])
            .args(args);
        command
    }

    /// Starts a fresh node with `scripts/start-node.sh`, as mrc-check does,
    /// and returns the address it printed last.
    fn start_node(&self, seq: u32) -> String {
        let base_port = free_ports(1)[0] - seq as u16;
        let output = run(self
            .script("start-node.sh")
            .env("MRC_NODE_SEQ", seq.to_string())
            .env("MRC_NODE_BASE_PORT", base_port.to_string()));
        let stdout = String::from_utf8(output.stdout).unwrap();
        stdout.lines().last().unwrap().trim().to_string()
    }

    fn pid_files(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(&self.run_dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.ends_with(".pid"))
            .collect();
        names.sort();
        names
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let _ = self
            .script("stop-cluster.sh")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = std::fs::remove_dir_all(&self.run_dir);
    }
}

async fn call(address: &str, words: &[&str]) -> Frame {
    let mut client = Client::connect(address).await.unwrap();
    client
        .call_within(Duration::from_secs(10), words)
        .await
        .unwrap()
}

#[tokio::test]
async fn the_scripts_start_a_working_cluster() {
    let cluster = Cluster::start();
    let pid_file = |name: &str, address: &str| {
        let port = address.rsplit(':').next().unwrap();
        format!("{name}-{port}.pid")
    };
    let mut expected: Vec<String> = cluster
        .nodes
        .iter()
        .map(|node| pid_file("node", node))
        .chain(cluster.routers.iter().map(|r| pid_file("router", r)))
        .chain([pid_file("coordinator", &cluster.coordinator)])
        .collect();
    expected.sort();
    assert_eq!(cluster.pid_files(), expected);

    // Write through one router, read through the other.
    let (first, second) = (&cluster.routers[0], &cluster.routers[1]);
    let mut writer = Client::connect(first.as_str()).await.unwrap();
    for i in 0..300 {
        let key = format!("key:{i}");
        let value = format!("value {i}");
        let reply = writer.call(["SET", &key, &value]).await.unwrap();
        assert_eq!(reply, Frame::Simple("OK".into()));
    }
    for i in [0, 150, 299] {
        let key = format!("key:{i}");
        let value = format!("value {i}").into_bytes();
        assert_eq!(call(second, &["GET", &key]).await, Frame::Bulk(value));
    }

    // cluster-ctl status sees every key on exactly one node.
    let status = cluster.cluster_ctl(&["status"]);
    assert!(
        status.starts_with("epoch 1, 64 virtual nodes per storage node\n"),
        "{status}"
    );
    assert!(status.contains("3 storage nodes, 300 keys:"), "{status}");
    for node in &cluster.nodes {
        assert!(status.contains(node.as_str()), "{status}");
    }
    assert!(
        status.contains("no membership change in progress"),
        "{status}"
    );
}

#[tokio::test]
async fn start_node_prints_a_fresh_node_and_exits() {
    let cluster = Cluster::start();
    let address = cluster.start_node(1);
    assert!(address.starts_with("127.0.0.1:"), "{address}");

    // The script has exited, but the node keeps running. It's empty, and
    // owns no keys until it is added to the cluster.
    assert_eq!(
        call(&address, &["PING"]).await,
        Frame::Simple("PONG".into())
    );
    assert_eq!(
        call(&address, &["CLUSTER", "INFO"]).await,
        Frame::Array(vec![Frame::Bulk(b"keys".to_vec()), Frame::Integer(0)])
    );
    assert_eq!(
        call(&address, &["GET", "k"]).await,
        Frame::Error("MOVED 0".into())
    );
    let port = address.rsplit(':').next().unwrap();
    assert!(cluster.pid_files().contains(&format!("node-{port}.pid")));

    // The cluster itself didn't change.
    assert!(cluster.cluster_ctl(&["status"]).contains("3 storage nodes"));
}

#[tokio::test]
async fn stop_cluster_stops_everything_even_a_paused_router() {
    let cluster = Cluster::start();
    let pid_of = |file: &str| std::fs::read_to_string(cluster.run_dir.join(file)).unwrap();
    let router_port = cluster.routers[1].rsplit(':').next().unwrap();
    let paused = pid_of(&format!("router-{router_port}.pid"));
    // Pause it like mrc-check does.
    run(Command::new("kill").args(["-STOP", paused.trim()]));

    run(&mut cluster.script("stop-cluster.sh"));
    assert_eq!(cluster.pid_files(), Vec::<String>::new());
    for address in cluster.nodes.iter().chain(&cluster.routers) {
        assert!(
            std::net::TcpStream::connect(address).is_err(),
            "{address} is still listening"
        );
    }
    assert!(std::net::TcpStream::connect(&cluster.coordinator).is_err());
}

/// Reads back the 2000 keys the test below writes.
async fn check_every_key(client: &mut Client) {
    for i in 0..2000 {
        let key = format!("key:{i}");
        let reply = client.call(["GET", &key]).await.unwrap();
        assert_eq!(reply, Frame::Bulk(format!("v{i}").into_bytes()), "{key}");
    }
}

/// What mrc-check does: start a node with the script, then add it and later
/// remove a node with `cluster-ctl`, counting a change as done once the
/// command exits with 0. No key may be lost or change along the way.
#[tokio::test]
async fn cluster_ctl_adds_and_removes_nodes_like_mrc_check_does() {
    let cluster = Cluster::start();
    let router = cluster.routers[0].as_str();
    let mut client = Client::connect(router).await.unwrap();
    for i in 0..2000 {
        let key = format!("key:{i}");
        let reply = client.call(["SET", &key, &format!("v{i}")]).await.unwrap();
        assert_eq!(reply, Frame::Simple("OK".into()));
    }
    let added = cluster.start_node(1);
    let printed = cluster.cluster_ctl(&["add-node", &added]);
    assert!(
        printed.starts_with(&format!("added {added}: ")),
        "{printed}"
    );
    check_every_key(&mut client).await;
    let status = cluster.cluster_ctl(&["status"]);
    assert!(status.starts_with("epoch 2,"), "{status}");
    assert!(status.contains("4 storage nodes, 2000 keys:"), "{status}");

    let removed = cluster.nodes[0].as_str();
    let printed = cluster.cluster_ctl(&["remove-node", removed]);
    assert!(
        printed.starts_with(&format!("removed {removed}: ")),
        "{printed}"
    );
    assert!(printed.contains("it can be shut down now"), "{printed}");
    check_every_key(&mut client).await;
    let status = cluster.cluster_ctl(&["status"]);
    assert!(status.starts_with("epoch 3,"), "{status}");
    assert!(status.contains("3 storage nodes, 2000 keys:"), "{status}");
    assert!(!status.contains(removed), "{status}");

    // A change that can't be made exits with 1 and says why on stderr.
    for args in [["remove-node", removed], ["add-node", added.as_str()]] {
        let output = finish(&mut cluster.cluster_ctl_command(&args));
        assert_eq!(output.status.code(), Some(1), "{args:?}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.starts_with("cluster-ctl: "), "{stderr}");
        assert!(output.stdout.is_empty());
    }
}

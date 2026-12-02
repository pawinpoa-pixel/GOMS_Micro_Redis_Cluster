//! End-to-end tests of add-node: real storage nodes, a coordinator and
//! routers, all in this test process and talking over TCP, with clients
//! writing through the routers the whole time keys are moving.

use micro_redis_cluster::client::Client;
use micro_redis_cluster::coordinator::{self, Coordinator};
use micro_redis_cluster::db::Budget;
use micro_redis_cluster::frame::Frame;
use micro_redis_cluster::node::{Node, Refusal};
use micro_redis_cluster::ring::Ring;
use micro_redis_cluster::view::{self, View};
use micro_redis_cluster::{router, server};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const VNODES: u32 = 64;

/// Small batches, so that moving keys takes many rounds and the writers
/// below are sure to run into keys mid-move.
const SMALL_BATCH: Budget = Budget {
    keys: 5,
    bytes: usize::MAX,
};

async fn free_listener() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    (listener, address)
}

/// Starts an empty storage node; returns its address and a handle to it.
async fn start_node() -> (String, Node) {
    let (listener, address) = free_listener().await;
    let node = Node::with_batch(&address, SMALL_BATCH);
    tokio::spawn(server::run(listener, node.clone()));
    (address, node)
}

/// Starts an empty storage node that the other nodes can only send keys to
/// slowly: it is known by the address of a proxy that holds back every
/// `CLUSTER IMPORT` by `delay`, and passes everything else straight on.
///
/// On one machine, a source's `IMPORT` nearly always reaches the new node
/// before a client command that was sent there by `ASK`, so a node that
/// wrongly served a key before it arrived would rarely be caught. A slow
/// link between nodes widens that moment, as it can in a real network.
async fn start_node_behind_slow_link(delay: Duration) -> (String, Node) {
    let (listener, real) = free_listener().await;
    let (proxy, name) = free_listener().await;
    let node = Node::with_batch(&name, SMALL_BATCH);
    tokio::spawn(server::run(listener, node.clone()));
    tokio::spawn(async move {
        loop {
            let (client, _) = proxy.accept().await.unwrap();
            let real = real.clone();
            tokio::spawn(async move {
                let upstream = tokio::net::TcpStream::connect(&real).await.unwrap();
                let (mut from_client, mut to_node) = (client, upstream);
                let (mut client_read, mut client_write) = from_client.split();
                let (mut node_read, mut node_write) = to_node.split();
                let forward = async {
                    let mut buffer = vec![0u8; 64 * 1024];
                    let mut slow = None;
                    loop {
                        let n = client_read.read(&mut buffer).await?;
                        if n == 0 {
                            return node_write.shutdown().await;
                        }
                        // Our clients send words in upper case, so a
                        // connection that starts with IMPORT is a source.
                        let slow = *slow.get_or_insert_with(|| {
                            buffer[..n].windows(6).take(40).any(|w| w == b"IMPORT")
                        });
                        if slow {
                            tokio::time::sleep(delay).await;
                        }
                        node_write.write_all(&buffer[..n]).await?;
                    }
                };
                let back = tokio::io::copy(&mut node_read, &mut client_write);
                let _: (std::io::Result<()>, std::io::Result<u64>) = tokio::join!(forward, back);
            });
        }
    });
    (name, node)
}

struct Cluster {
    coordinator: String,
    routers: Vec<String>,
    nodes: Vec<(String, Node)>,
}

/// `count` storage nodes, a coordinator, and two routers, all at epoch 1.
async fn start_cluster(count: usize) -> Cluster {
    start_cluster_with(count, None).await
}

/// Like `start_cluster`, but if `slow` is given, keys can only be sent to
/// the nodes slowly (see `start_node_behind_slow_link`).
async fn start_cluster_with(count: usize, slow: Option<Duration>) -> Cluster {
    let mut nodes = Vec::new();
    for _ in 0..count {
        nodes.push(match slow {
            Some(delay) => start_node_behind_slow_link(delay).await,
            None => start_node().await,
        });
    }
    let view = View {
        epoch: 1,
        ring: Ring::new(nodes.iter().map(|(address, _)| address.as_str()), VNODES),
    };
    let (listener, coordinator) = free_listener().await;
    tokio::spawn(coordinator::run(
        listener,
        Coordinator::start(view).await.unwrap(),
    ));

    let mut routers = Vec::new();
    for _ in 0..2 {
        let view = view::fetch(&coordinator).await.unwrap();
        let (listener, address) = free_listener().await;
        tokio::spawn(router::run(
            listener,
            router::Routes::new(view, &coordinator),
        ));
        routers.push(address);
    }
    Cluster {
        coordinator,
        routers,
        nodes,
    }
}

async fn connect(address: &str) -> Client {
    Client::connect(address).await.unwrap()
}

async fn call<W: AsRef<[u8]>>(client: &mut Client, words: &[W]) -> Frame {
    let reply = tokio::time::timeout(Duration::from_secs(20), client.call(words)).await;
    reply.expect("no reply in time").unwrap()
}

/// Asks the coordinator to add `node`; returns its reply.
async fn add_node(coordinator: &str, node: &str) -> Frame {
    call(
        &mut connect(coordinator).await,
        &["CLUSTER", "ADDNODE", node],
    )
    .await
}

/// Asks the coordinator to remove `node`; returns its reply.
async fn remove_node(coordinator: &str, node: &str) -> Frame {
    call(
        &mut connect(coordinator).await,
        &["CLUSTER", "REMOVENODE", node],
    )
    .await
}

fn bulk(text: &str) -> Frame {
    Frame::Bulk(text.as_bytes().to_vec())
}

/// What one writer had acknowledged: for each of its string keys the last
/// value, and for each of its lists every item in order.
#[derive(Default)]
struct Acked {
    strings: HashMap<String, String>,
    lists: HashMap<String, Vec<String>>,
    /// Writes acknowledged while the change was running.
    during_change: usize,
}

/// The main tests. Writers keep setting strings and pushing to lists
/// through both routers while a node is added to 3, or one of 4 is removed.
/// Afterwards every acknowledged write must be there exactly once (a lost SET
/// would show an old value; a lost or doubled RPUSH would show in the list),
/// and every key must be held by exactly one node: its owner in the new ring.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn adding_a_node_under_load_loses_no_acknowledged_write() {
    change_under_load(Kind::Add).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn removing_a_node_under_load_loses_no_acknowledged_write() {
    change_under_load(Kind::Remove).await;
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Add,
    Remove,
}

/// On one machine, a source's `IMPORT` nearly always beats a command sent
/// on to the destination by `ASK`; slowing `IMPORT`s down widens the moment
/// in which a wrong node could serve a moving key (see
/// `start_node_behind_slow_link`).
const SLOW_LINK: Duration = Duration::from_millis(2);

async fn change_under_load(kind: Kind) {
    // For remove-node every node may receive keys, so all are slow to send
    // to; for add-node only the new one receives.
    let cluster = match kind {
        Kind::Add => start_cluster(3).await,
        Kind::Remove => start_cluster_with(4, Some(SLOW_LINK)).await,
    };

    // Keys that just sit there, so there is plenty to move.
    let mut loader = connect(&cluster.routers[0]).await;
    const IDLE_KEYS: usize = 20_000;
    for i in 0..IDLE_KEYS {
        let key = format!("idle:{i}");
        assert_eq!(
            call(&mut loader, &["SET", &key, &key]).await,
            Frame::Simple("OK".into())
        );
    }

    // The node to add or remove. It decides which keys will move, so the
    // writers can aim at those: a write can only go wrong on a key that is
    // moving, in the moment between its old node handing it over and its new
    // node storing it.
    let old_view = view::fetch(&cluster.coordinator).await.unwrap();
    let mut everyone = cluster.nodes.clone();
    let (node, next_ring) = match kind {
        Kind::Add => {
            let (address, node) = start_node_behind_slow_link(SLOW_LINK).await;
            everyone.push((address.clone(), node));
            let next_ring = old_view.ring.with_node(&address);
            (address, next_ring)
        }
        Kind::Remove => {
            let address = cluster.nodes[0].0.clone();
            let next_ring = old_view.ring.without_node(&address);
            (address, next_ring)
        }
    };
    let moves =
        |key: &String| old_view.ring.owner(key.as_bytes()) != next_ring.owner(key.as_bytes());
    let moving_keys = |prefix: String, count: usize| -> Vec<String> {
        let mut keys: Vec<String> = (0..)
            .map(|i| format!("{prefix}:{i}"))
            .filter(moves)
            .take(count * 3 / 4)
            .collect();
        // And a few that stay put, for comparison.
        keys.extend(
            (0..)
                .map(|i| format!("{prefix}:{i}"))
                .filter(|key| !moves(key))
                .take(count - keys.len()),
        );
        keys
    };

    let changing = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let errors = Arc::new(AtomicUsize::new(0));
    const WRITERS: usize = 8;
    const STRINGS_EACH: usize = 8;
    const LISTS_EACH: usize = 8;
    let mut writers = Vec::new();
    for w in 0..WRITERS {
        let router = cluster.routers[w % 2].clone();
        let (changing, stop, errors) = (changing.clone(), stop.clone(), errors.clone());
        let strings = moving_keys(format!("str:{w}"), STRINGS_EACH);
        let lists = moving_keys(format!("list:{w}"), LISTS_EACH);
        writers.push(tokio::spawn(async move {
            let mut client = connect(&router).await;
            let mut acked = Acked::default();
            let mut n = 0usize;
            while !stop.load(Ordering::SeqCst) {
                n += 1;
                let during = changing.load(Ordering::SeqCst);
                let value = n.to_string();
                // Mostly pushes: a lost or doubled push shows in the list for
                // good, where a lost SET is hidden by the next one.
                let (key, words) = if !n.is_multiple_of(4) {
                    let key = lists[n % LISTS_EACH].clone();
                    (key.clone(), vec!["RPUSH".to_string(), key, value.clone()])
                } else {
                    let key = strings[n % STRINGS_EACH].clone();
                    (key.clone(), vec!["SET".to_string(), key, value.clone()])
                };
                match call(&mut client, &words).await {
                    Frame::Simple(ok) if ok == "OK" => {
                        acked.strings.insert(key, value);
                    }
                    Frame::Integer(length) => {
                        let list = acked.lists.entry(key).or_default();
                        list.push(value);
                        assert_eq!(length as usize, list.len(), "the list's length");
                    }
                    other => {
                        eprintln!("{words:?} got {other:?}");
                        errors.fetch_add(1, Ordering::SeqCst);
                        continue;
                    }
                }
                if during && changing.load(Ordering::SeqCst) {
                    acked.during_change += 1;
                }
            }
            acked
        }));
    }

    // Let the writers get going, then make the change while they run.
    tokio::time::sleep(Duration::from_millis(50)).await;
    changing.store(true, Ordering::SeqCst);
    let started = Instant::now();
    let reply = match kind {
        Kind::Add => add_node(&cluster.coordinator, &node).await,
        Kind::Remove => remove_node(&cluster.coordinator, &node).await,
    };
    let took = started.elapsed();
    changing.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(50)).await;
    stop.store(true, Ordering::SeqCst);

    let mut acked = Vec::new();
    for writer in writers {
        acked.push(writer.await.unwrap());
    }
    let Frame::Integer(moved) = reply else {
        panic!("{kind:?} failed: {reply:?}");
    };
    let during: usize = acked.iter().map(|a| a.during_change).sum();
    eprintln!("{kind:?}: moved {moved} keys in {took:?}; {during} writes acknowledged meanwhile");
    assert_eq!(errors.load(Ordering::SeqCst), 0, "some commands failed");
    assert!(moved > 1000, "only {moved} keys moved");
    assert!(during > 100, "only {during} writes overlapped the change");

    // Every acknowledged write is there, read through each router.
    let mut readers = [
        connect(&cluster.routers[0]).await,
        connect(&cluster.routers[1]).await,
    ];
    for (w, acked) in acked.iter().enumerate() {
        let reader = &mut readers[w % 2];
        for (key, value) in &acked.strings {
            assert_eq!(call(reader, &["GET", key]).await, bulk(value), "{key}");
        }
        for (key, items) in &acked.lists {
            let expected = Frame::Array(items.iter().map(|item| bulk(item)).collect());
            assert_eq!(
                call(reader, &["LRANGE", key, "0", "-1"]).await,
                expected,
                "{key}"
            );
        }
    }
    for i in (0..IDLE_KEYS).step_by(97) {
        let key = format!("idle:{i}");
        assert_eq!(call(&mut readers[0], &["GET", &key]).await, bulk(&key));
    }

    // Every key is held by exactly one node: the owner in the new ring. (A
    // removed node has the new view too, so it holds and serves nothing.)
    let new_view = view::fetch(&cluster.coordinator).await.unwrap();
    assert_eq!(new_view.epoch, 2);
    assert_eq!(new_view.ring, next_ring);
    let total_keys: u64 = everyone.iter().map(|(_, node)| node.info().keys).sum();
    let written: usize = acked.iter().map(|a| a.strings.len() + a.lists.len()).sum();
    assert_eq!(
        total_keys as usize,
        IDLE_KEYS + written,
        "a key is held twice"
    );
    for (address, node) in &everyone {
        assert_eq!(node.view(), new_view, "{address} has the new view");
    }
    let sample = (0..IDLE_KEYS).step_by(13).map(|i| format!("idle:{i}"));
    for key in sample {
        let owner = new_view.ring.owner(key.as_bytes()).unwrap();
        for (address, node) in &everyone {
            let reply = node.run(micro_redis_cluster::command::Command::Get {
                key: key.clone().into_bytes(),
            });
            let serves = Refusal::from_frame(&reply).is_none();
            assert_eq!(serves, address == owner, "{key} on {address}: {reply:?}");
        }
    }
}

#[tokio::test]
async fn only_a_fresh_node_can_be_added_and_only_once() {
    let cluster = start_cluster(2).await;
    let (old, _) = &cluster.nodes[0];

    // A node already in the cluster.
    let reply = add_node(&cluster.coordinator, old).await;
    assert!(matches!(&reply, Frame::Error(e) if e.contains("already in the cluster")));

    // A node that already holds data.
    let (used, used_node) = start_node().await;
    used_node
        .set_view(View {
            epoch: 1,
            ring: Ring::new([used.as_str()], VNODES),
        })
        .unwrap();
    used_node.run(micro_redis_cluster::command::Command::Set {
        key: b"k".to_vec(),
        value: b"v".to_vec(),
    });
    let reply = add_node(&cluster.coordinator, &used).await;
    assert!(
        matches!(&reply, Frame::Error(e) if e.contains("not a fresh node")),
        "{reply:?}"
    );

    // Nothing is listening there.
    let (listener, nobody) = free_listener().await;
    drop(listener);
    let reply = add_node(&cluster.coordinator, &nobody).await;
    assert!(
        matches!(&reply, Frame::Error(e) if e.contains("cannot reach")),
        "{reply:?}"
    );

    // None of that changed anything, so a real add still works.
    assert_eq!(view::fetch(&cluster.coordinator).await.unwrap().epoch, 1);
    let (fresh, _) = start_node().await;
    assert!(matches!(
        add_node(&cluster.coordinator, &fresh).await,
        Frame::Integer(_)
    ));
    assert_eq!(view::fetch(&cluster.coordinator).await.unwrap().epoch, 2);
}

#[tokio::test]
async fn a_second_change_waits_its_turn() {
    let cluster = start_cluster(2).await;
    let mut loader = connect(&cluster.routers[0]).await;
    for i in 0..5000 {
        call(&mut loader, &["SET", &format!("k{i}"), "v"]).await;
    }
    let (first, _) = start_node().await;
    let (second, _) = start_node().await;

    let coordinator = cluster.coordinator.clone();
    let running = tokio::spawn(async move { add_node(&coordinator, &first).await });
    // Wait until the coordinator says the first change is underway...
    let mut client = connect(&cluster.coordinator).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let reply = call(&mut client, &["CLUSTER", "STATUS"]).await;
        let status = micro_redis_cluster::status::Status::from_frame(&reply).unwrap();
        if status.change.is_some() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the first change never showed up"
        );
        tokio::task::yield_now().await;
    }
    // ...then ask for a second one.
    let reply = add_node(&cluster.coordinator, &second).await;
    assert!(
        matches!(&reply, Frame::Error(e) if e.contains("busy")),
        "{reply:?}"
    );
    let first_reply = running.await.unwrap();
    assert!(matches!(first_reply, Frame::Integer(_)), "{first_reply:?}");
    // Once the first is done, the second goes ahead.
    assert!(matches!(
        add_node(&cluster.coordinator, &second).await,
        Frame::Integer(_)
    ));
    assert_eq!(view::fetch(&cluster.coordinator).await.unwrap().epoch, 3);
}

#[tokio::test]
async fn status_shows_the_new_node_and_its_keys() {
    let cluster = start_cluster(2).await;
    let mut loader = connect(&cluster.routers[0]).await;
    for i in 0..1000 {
        call(&mut loader, &["SET", &format!("k{i}"), "v"]).await;
    }
    let (fresh, _) = start_node().await;
    let Frame::Integer(moved) = add_node(&cluster.coordinator, &fresh).await else {
        panic!("add-node failed");
    };

    let mut client = connect(&cluster.coordinator).await;
    let reply = call(&mut client, &["CLUSTER", "STATUS"]).await;
    let status = micro_redis_cluster::status::Status::from_frame(&reply).unwrap();
    assert_eq!(status.epoch, 2);
    assert_eq!(status.change, None);
    let counts: HashMap<String, u64> = status
        .nodes
        .into_iter()
        .map(|(node, info)| (node, info.unwrap().keys))
        .collect();
    assert_eq!(counts.len(), 3);
    assert_eq!(counts[&fresh], moved as u64);
    assert_eq!(counts.values().sum::<u64>(), 1000);
}

/// While keys move, `CLUSTER STATUS` shows how far the leaving node has got:
/// something between nothing and everything, never going backwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_shows_a_change_part_way_through() {
    // A slow link, so that moving 2000 keys in batches of 5 takes a while.
    let cluster = start_cluster_with(3, Some(SLOW_LINK)).await;
    let mut loader = connect(&cluster.routers[0]).await;
    for i in 0..2000 {
        call(&mut loader, &["SET", &format!("k{i}"), "v"]).await;
    }
    let leaving = cluster.nodes[0].0.clone();
    let change = tokio::spawn({
        let (coordinator, leaving) = (cluster.coordinator.clone(), leaving.clone());
        async move { remove_node(&coordinator, &leaving).await }
    });

    let mut client = connect(&cluster.coordinator).await;
    let (mut seen_part_way, mut last_sent) = (0, 0);
    while !change.is_finished() {
        let reply = call(&mut client, &["CLUSTER", "STATUS"]).await;
        let status = micro_redis_cluster::status::Status::from_frame(&reply).unwrap();
        let sending: Vec<_> = status
            .nodes
            .iter()
            .filter_map(|(node, info)| Some((node, info.as_ref().ok()?.sending?)))
            .collect();
        // Only the leaving node sends anything.
        assert!(
            sending.iter().all(|(node, _)| **node == leaving),
            "{sending:?}"
        );
        if let [(_, progress)] = sending[..] {
            assert!(progress.sent >= last_sent, "went backwards: {progress:?}");
            last_sent = progress.sent;
            if progress.sent > 0 && progress.done < progress.total {
                assert!((0.0..100.0).contains(&progress.percent()));
                let text = status.change.as_deref().unwrap_or_default();
                assert!(text.contains(&format!("removing {leaving}")), "{text}");
                seen_part_way += 1;
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let Frame::Integer(moved) = change.await.unwrap() else {
        panic!("remove-node failed");
    };
    assert!(last_sent <= moved as u64);
    assert!(
        seen_part_way >= 3,
        "saw the change part way only {seen_part_way} times"
    );
}

#[tokio::test]
async fn only_a_member_can_be_removed_and_never_the_last() {
    let cluster = start_cluster(2).await;
    let mut loader = connect(&cluster.routers[0]).await;
    for i in 0..500 {
        call(&mut loader, &["SET", &format!("k{i}"), "v"]).await;
    }
    let (a, b) = (&cluster.nodes[0].0, &cluster.nodes[1].0);

    let reply = remove_node(&cluster.coordinator, "127.0.0.1:1").await;
    assert!(
        matches!(&reply, Frame::Error(e) if e.contains("not in the cluster")),
        "{reply:?}"
    );

    // Down to one node: every key ends up on it.
    let Frame::Integer(moved) = remove_node(&cluster.coordinator, a).await else {
        panic!("remove-node failed");
    };
    assert!(moved > 0);
    assert_eq!(cluster.nodes[0].1.info().keys, 0);
    assert_eq!(cluster.nodes[1].1.info().keys, 500);

    // The last one can't go: there'd be nowhere to put its keys.
    let reply = remove_node(&cluster.coordinator, b).await;
    assert!(
        matches!(&reply, Frame::Error(e) if e.contains("last storage node")),
        "{reply:?}"
    );
    // And a node that has been removed isn't fresh, so it can't simply be
    // added back (it would have to be restarted empty first).
    let reply = add_node(&cluster.coordinator, a).await;
    assert!(
        matches!(&reply, Frame::Error(e) if e.contains("not a fresh node")),
        "{reply:?}"
    );

    let view = view::fetch(&cluster.coordinator).await.unwrap();
    assert_eq!(view.epoch, 2);
    for i in (0..500).step_by(7) {
        assert_eq!(
            call(&mut loader, &["GET", &format!("k{i}")]).await,
            bulk("v")
        );
    }
}

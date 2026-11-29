//! End-to-end tests of a static cluster (3 storage nodes, a coordinator and a
//! router), all running in this test process and talking over real TCP.

use micro_redis_cluster::client::Client;
use micro_redis_cluster::coordinator::{self, Coordinator};
use micro_redis_cluster::frame::Frame;
use micro_redis_cluster::node::Node;
use micro_redis_cluster::ring::Ring;
use micro_redis_cluster::view::{self, View};
use micro_redis_cluster::{router, server};
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

async fn free_listener() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    (listener, address)
}

/// Starts 3 empty storage nodes, a coordinator for them, and a router that
/// gets its ring from the coordinator, the way the real binaries do.
/// Returns the router's address.
async fn start_cluster() -> String {
    let mut nodes = Vec::new();
    for _ in 0..3 {
        let (listener, address) = free_listener().await;
        tokio::spawn(server::run(listener, Node::new(&address)));
        nodes.push(address);
    }

    let view = View {
        epoch: 1,
        ring: Ring::new(&nodes, 100),
    };
    let (listener, coordinator_address) = free_listener().await;
    let coordinator = Coordinator::start(view).await.unwrap();
    tokio::spawn(coordinator::run(listener, coordinator));

    let view = view::fetch(&coordinator_address).await.unwrap();
    let (listener, address) = free_listener().await;
    let routes = router::Routes::new(view, coordinator_address);
    tokio::spawn(router::run(listener, routes));
    address
}

async fn connect(address: &str) -> Client {
    Client::connect(address).await.unwrap()
}

async fn call<W: AsRef<[u8]>>(client: &mut Client, words: &[W]) -> Frame {
    let reply = tokio::time::timeout(Duration::from_secs(10), client.call(words)).await;
    reply.expect("no reply in time").unwrap()
}

fn bulk(bytes: impl AsRef<[u8]>) -> Frame {
    Frame::Bulk(bytes.as_ref().to_vec())
}

#[tokio::test]
async fn keys_and_values_are_binary_safe() {
    let mut client = connect(&start_cluster().await).await;
    let awkward: [&[u8]; 4] = [
        b"",
        b"line\r\nbreak",
        b"\xff\xfe\x00bytes",
        "ключ 🔑".as_bytes(),
    ];

    for key in awkward {
        for value in awkward {
            assert_eq!(
                call(&mut client, &[b"SET", key, value]).await,
                Frame::Simple("OK".into())
            );
            assert_eq!(call(&mut client, &[b"GET", key]).await, bulk(value));
        }
    }
}

#[tokio::test]
async fn a_large_value_survives_the_round_trip() {
    let mut client = connect(&start_cluster().await).await;
    let value: Vec<u8> = (0..4 * 1024 * 1024).map(|i| (i % 251) as u8).collect();

    call(&mut client, &[&b"SET"[..], b"big", &value]).await;
    assert_eq!(call(&mut client, &["GET", "big"]).await, bulk(&value));
}

#[tokio::test]
async fn a_long_list_is_read_back_quickly() {
    let mut client = connect(&start_cluster().await).await;
    let items: Vec<String> = (0..100_000).map(|i| format!("item-{i}")).collect();
    for chunk in items.chunks(1000) {
        let mut words = vec!["RPUSH", "long"];
        words.extend(chunk.iter().map(String::as_str));
        call(&mut client, &words).await;
    }

    let started = Instant::now();
    let Frame::Array(reply) = call(&mut client, &["LRANGE", "long", "0", "-1"]).await else {
        panic!("expected an array");
    };
    let took = started.elapsed();
    assert_eq!(reply.len(), items.len());
    assert_eq!(reply[99_999], bulk("item-99999"));
    assert!(
        took < Duration::from_secs(1),
        "LRANGE of 100k items took {took:?}"
    );
}

/// Many clients at once, each through its own router connection: every
/// acknowledged write must be there afterwards, and each client's pushes
/// must appear in the order it made them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_clients_lose_nothing() {
    const CLIENTS: usize = 32;
    const ROUNDS: usize = 100;
    const LISTS: usize = 4;
    let router = start_cluster().await;

    let mut tasks = Vec::new();
    for id in 0..CLIENTS {
        let router = router.clone();
        tasks.push(tokio::spawn(async move {
            let mut client = connect(&router).await;
            for round in 0..ROUNDS {
                let key = format!("c{id}:k{round}");
                let value = format!("v{id}-{round}");
                assert_eq!(
                    call(&mut client, &["SET", &key, &value]).await,
                    Frame::Simple("OK".into())
                );
                assert_eq!(call(&mut client, &["GET", &key]).await, bulk(&value));

                let list = format!("list{}", round % LISTS);
                let reply = call(&mut client, &["RPUSH", &list, &format!("{id}:{round}")]).await;
                assert!(matches!(reply, Frame::Integer(n) if n > 0), "{reply:?}");
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    let mut client = connect(&router).await;
    let mut seen: HashMap<usize, Vec<usize>> = HashMap::new();
    for list in 0..LISTS {
        let Frame::Array(items) =
            call(&mut client, &["LRANGE", &format!("list{list}"), "0", "-1"]).await
        else {
            panic!("expected an array");
        };
        for item in items {
            let Frame::Bulk(item) = item else {
                panic!("expected bulk items")
            };
            let text = String::from_utf8(item).unwrap();
            let (id, round) = text.split_once(':').unwrap();
            seen.entry(id.parse().unwrap())
                .or_default()
                .push(round.parse().unwrap());
        }
    }
    for id in 0..CLIENTS {
        let mut rounds = seen.remove(&id).unwrap_or_default();
        // Within one list, a client's items must be in the order it pushed them.
        let mut per_list: Vec<Vec<usize>> = vec![Vec::new(); LISTS];
        for &round in &rounds {
            per_list[round % LISTS].push(round);
        }
        for list in per_list {
            assert!(
                list.windows(2).all(|w| w[0] < w[1]),
                "client {id} items out of order: {list:?}"
            );
        }
        rounds.sort();
        assert_eq!(
            rounds,
            (0..ROUNDS).collect::<Vec<_>>(),
            "client {id} lost or duplicated pushes"
        );
    }
}

/// A client that connects and resets the connection straight away must not
/// take the router down with it.
#[tokio::test]
async fn clients_that_reset_immediately_do_not_stop_the_router() {
    let router = start_cluster().await;
    for _ in 0..200 {
        let socket = TcpStream::connect(&router).await.unwrap();
        // Linger 0 makes close() send a reset (RST) instead of a normal close.
        socket.set_zero_linger().unwrap();
        drop(socket);
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut client = connect(&router).await;
    assert_eq!(
        call(&mut client, &["PING"]).await,
        Frame::Simple("PONG".into())
    );
}

/// A client that leaves halfway through a command must not disturb others.
#[tokio::test]
async fn a_client_leaving_mid_command_does_not_disturb_others() {
    let router = start_cluster().await;
    let mut other = connect(&router).await;

    let mut leaver = TcpStream::connect(&router).await.unwrap();
    leaver
        .write_all(b"*3\r\n$3\r\nSET\r\n$1\r\nk")
        .await
        .unwrap();
    drop(leaver);

    assert_eq!(
        call(&mut other, &["SET", "k", "v"]).await,
        Frame::Simple("OK".into())
    );
    assert_eq!(call(&mut other, &["GET", "k"]).await, bulk("v"));
}

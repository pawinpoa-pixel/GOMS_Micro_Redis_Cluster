//! The router: speaks RESP2 to clients and sends each command to the
//! storage node that owns its key.
//!
//! For now the router gets the ring once, from the coordinator, when it
//! starts (see `bin/router.rs`), and keeps it.

use crate::client::Client;
use crate::command::Command;
use crate::connection::Connection;
use crate::execute;
use crate::frame::Frame;
use crate::net;
use crate::ring::Ring;
use crate::server::read_command;
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};

/// Accepts clients on `listener` forever, routing their commands with `ring`.
pub async fn run(listener: TcpListener, ring: Ring) {
    let ring = Arc::new(ring);
    loop {
        let (socket, addr) = net::accept(&listener).await;

        let ring = ring.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, ring).await {
                eprintln!("client {addr} error: {e}");
            }
        });
    }
}

async fn handle_client(socket: TcpStream, ring: Arc<Ring>) -> io::Result<()> {
    let mut connection = Connection::new(socket);
    let mut session = Session {
        ring,
        nodes: HashMap::new(),
    };

    while let Some(frame) = read_command(&mut connection).await? {
        let reply = session.handle(frame).await;
        connection.write_frame(&reply).await?;
    }
    Ok(())
}

/// One client's connection to the router.
struct Session {
    ring: Arc<Ring>,
    /// This client's connections to the storage nodes, opened when first needed.
    ///
    /// Each client gets its own, so its commands reach a node in the order it
    /// sent them, and a slow command never holds up another client.
    nodes: HashMap<String, Client>,
}

impl Session {
    async fn handle(&mut self, frame: Frame) -> Frame {
        // Parse it here too, so bad commands are answered without bothering a
        // node, and so we know which key the command is about.
        let command = match Command::from_frame(frame.clone()) {
            Ok(command) => command,
            Err(e) => return e.into_frame(),
        };

        match command {
            // These don't touch any data, so the router answers them itself.
            Command::Ping(None) => Frame::Simple("PONG".into()),
            Command::Ping(Some(message)) => Frame::Bulk(message),
            Command::Select { index } => execute::select(index),
            Command::Exists { keys } => self.exists(&keys).await,
            command => {
                let key = command.key().expect("every other command has one key");
                match self.owner(key) {
                    Ok(node) => self.forward(&node, &frame).await,
                    Err(reply) => reply,
                }
            }
        }
    }

    /// EXISTS may name keys that live on different nodes. Ask each node about
    /// its own keys and add up the answers. (A key named twice is counted twice,
    /// as in Redis, because it's sent twice.)
    async fn exists(&mut self, keys: &[Vec<u8>]) -> Frame {
        let mut by_node: BTreeMap<String, Vec<&[u8]>> = BTreeMap::new();
        for key in keys {
            match self.owner(key) {
                Ok(node) => by_node.entry(node).or_default().push(key),
                Err(reply) => return reply,
            }
        }

        let mut total = 0;
        for (node, keys) in by_node {
            let words = [&b"EXISTS"[..]].into_iter().chain(keys);
            let request = Frame::Array(words.map(|w| Frame::Bulk(w.to_vec())).collect());
            match self.forward(&node, &request).await {
                Frame::Integer(count) => total += count,
                other => return other, // an error: pass it on
            }
        }
        Frame::Integer(total)
    }

    /// The node that owns `key`, or an error reply if there are no nodes.
    fn owner(&self, key: &[u8]) -> Result<String, Frame> {
        match self.ring.owner(key) {
            Some(node) => Ok(node.to_string()),
            None => Err(Frame::Error("ERR the cluster has no storage nodes".into())),
        }
    }

    /// Sends `request` to `node` and returns its reply.
    ///
    /// If the connection fails we do NOT send the command again: the node may
    /// already have run it, and running an RPUSH twice would add the item twice.
    /// The client gets an error instead, and the next command reconnects.
    async fn forward(&mut self, node: &str, request: &Frame) -> Frame {
        if !self.nodes.contains_key(node) {
            match Client::connect(node).await {
                Ok(client) => {
                    self.nodes.insert(node.to_string(), client);
                }
                Err(e) => return Frame::Error(format!("ERR cannot reach node {node}: {e}")),
            }
        }

        let client = self.nodes.get_mut(node).expect("connected just above");
        match client.send(request).await {
            Ok(reply) => reply,
            Err(e) => {
                self.nodes.remove(node);
                Frame::Error(format!("ERR lost connection to node {node}: {e}"))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::Node;
    use crate::server;
    use crate::view::View;
    use std::time::Duration;

    /// Starts `count` storage nodes on free ports, each already holding the
    /// view of all of them (as if the coordinator had sent it), and returns
    /// their addresses.
    async fn start_nodes(count: usize) -> Vec<String> {
        let mut listeners = Vec::new();
        for _ in 0..count {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            listeners.push((listener, address));
        }
        let addresses: Vec<String> = listeners.iter().map(|(_, a)| a.clone()).collect();
        let view = View {
            epoch: 1,
            ring: Ring::new(&addresses, 50),
        };
        for (listener, address) in listeners {
            let node = Node::new(address);
            node.set_view(view.clone()).unwrap();
            tokio::spawn(server::run(listener, node));
        }
        addresses
    }

    /// Starts a router over `nodes` and returns its address.
    async fn start_router(nodes: &[String]) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(run(listener, Ring::new(nodes, 50)));
        address
    }

    /// Three nodes and a router in front of them.
    async fn start_cluster() -> (Vec<String>, String) {
        let nodes = start_nodes(3).await;
        let router = start_router(&nodes).await;
        (nodes, router)
    }

    async fn call(client: &mut Client, words: &[&str]) -> Frame {
        let reply = tokio::time::timeout(Duration::from_secs(10), client.call(words)).await;
        reply.expect("no reply in time").unwrap()
    }

    async fn connect(address: &str) -> Client {
        Client::connect(address).await.unwrap()
    }

    fn bulk(text: &str) -> Frame {
        Frame::Bulk(text.as_bytes().to_vec())
    }

    #[tokio::test]
    async fn each_key_is_stored_only_on_its_owner() {
        let (nodes, router) = start_cluster().await;
        let ring = Ring::new(&nodes, 50);
        let mut client = connect(&router).await;

        let keys: Vec<String> = (0..60).map(|i| format!("key:{i}")).collect();
        for key in &keys {
            assert_eq!(
                call(&mut client, &["SET", key, "v"]).await,
                Frame::Simple("OK".into())
            );
        }

        let mut used = std::collections::HashSet::new();
        for key in &keys {
            let owner = ring.owner(key.as_bytes()).unwrap();
            used.insert(owner.to_string());
            // The other nodes don't even admit to knowing the key.
            let moved = Frame::Error(format!("MOVED 1 {owner}"));
            for node in &nodes {
                let expected = if node == owner {
                    bulk("v")
                } else {
                    moved.clone()
                };
                assert_eq!(
                    call(&mut connect(node).await, &["GET", key]).await,
                    expected
                );
            }
        }
        assert_eq!(used.len(), 3, "60 keys should land on all 3 nodes");
    }

    #[tokio::test]
    async fn reads_come_back_through_the_router() {
        let (_, router) = start_cluster().await;
        let mut client = connect(&router).await;

        call(&mut client, &["SET", "name", "Ada"]).await;
        assert_eq!(call(&mut client, &["GET", "name"]).await, bulk("Ada"));
        assert_eq!(
            call(&mut client, &["RPUSH", "q", "a", "b"]).await,
            Frame::Integer(2)
        );
        assert_eq!(
            call(&mut client, &["LPUSH", "q", "z"]).await,
            Frame::Integer(3)
        );
        assert_eq!(call(&mut client, &["LLEN", "q"]).await, Frame::Integer(3));
        assert_eq!(
            call(&mut client, &["LRANGE", "q", "0", "-1"]).await,
            Frame::Array(vec![bulk("z"), bulk("a"), bulk("b")])
        );
    }

    #[tokio::test]
    async fn exists_adds_up_answers_from_every_node() {
        let (nodes, router) = start_cluster().await;
        let ring = Ring::new(&nodes, 50);
        let mut client = connect(&router).await;

        // Find keys owned by at least two different nodes.
        let keys: Vec<String> = (0..20).map(|i| format!("k{i}")).collect();
        let owners: std::collections::HashSet<_> = keys
            .iter()
            .map(|k| ring.owner(k.as_bytes()).unwrap())
            .collect();
        assert!(owners.len() > 1);

        for key in &keys {
            call(&mut client, &["SET", key, "v"]).await;
        }
        let mut words = vec!["EXISTS"];
        words.extend(keys.iter().map(String::as_str));
        words.extend(["missing", "k0"]); // a missing key, and a key named twice
        assert_eq!(call(&mut client, &words).await, Frame::Integer(21));
    }

    #[tokio::test]
    async fn ping_and_select_are_answered_by_the_router() {
        // No nodes at all: the router must still answer these itself.
        let router = start_router(&[]).await;
        let mut client = connect(&router).await;

        assert_eq!(
            call(&mut client, &["PING"]).await,
            Frame::Simple("PONG".into())
        );
        assert_eq!(call(&mut client, &["PING", "hi"]).await, bulk("hi"));
        assert_eq!(
            call(&mut client, &["SELECT", "0"]).await,
            Frame::Simple("OK".into())
        );
        assert_eq!(
            call(&mut client, &["SELECT", "3"]).await,
            Frame::Error("ERR SELECT is not allowed in cluster mode".into())
        );
        assert_eq!(
            call(&mut client, &["GET", "k"]).await,
            Frame::Error("ERR the cluster has no storage nodes".into())
        );
    }

    #[tokio::test]
    async fn errors_are_passed_back_to_the_client() {
        let (_, router) = start_cluster().await;
        let mut client = connect(&router).await;

        // Caught by the router itself.
        assert_eq!(
            call(&mut client, &["FLY"]).await,
            Frame::Error("ERR unknown command 'FLY'".into())
        );
        // Sent back by the node.
        call(&mut client, &["SET", "name", "Ada"]).await;
        assert_eq!(
            call(&mut client, &["LLEN", "name"]).await,
            Frame::Error(
                "WRONGTYPE Operation against a key holding the wrong kind of value".into()
            )
        );
    }

    #[tokio::test]
    async fn an_unreachable_node_gives_an_error_not_a_hang() {
        // Grab a free port, then close it, so nothing is listening there.
        let dead = {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            listener.local_addr().unwrap().to_string()
        };
        let router = start_router(&[dead]).await;
        let mut client = connect(&router).await;

        let Frame::Error(message) = call(&mut client, &["GET", "k"]).await else {
            panic!("expected an error");
        };
        assert!(message.starts_with("ERR cannot reach node"), "{message}");
    }
}

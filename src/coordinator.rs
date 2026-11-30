//! The coordinator: keeps the authoritative view of the cluster.
//!
//! For now the view is fixed when the coordinator starts. Membership changes
//! (add-node, remove-node) come in later stages. It also answers cluster-ctl's
//! `CLUSTER STATUS`, by asking each storage node how many keys it holds.
//!
//! Who learns about a view, and in what order, matters: the coordinator only
//! hands a view to routers after every storage node in it has installed it.
//! So a router is never ahead of the nodes it sends commands to.

use crate::client::Client;
use crate::command::Command;
use crate::connection::Connection;
use crate::frame::Frame;
use crate::internal::{self, Internal};
use crate::net;
use crate::server::read_command;
use crate::status::{NodeInfo, Status};
use crate::view::View;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};

/// How long to keep trying to reach a node (it may still be starting up).
const PATIENCE: Duration = Duration::from_secs(10);

/// How long to wait for a node's reply to one command.
const REPLY_PATIENCE: Duration = Duration::from_secs(2);

#[derive(Clone)]
pub struct Coordinator {
    view: Arc<Mutex<View>>,
}

impl Coordinator {
    /// Installs `view` on each of its nodes, then returns a coordinator that
    /// hands it out. Fails if a node can't be reached or refuses the view.
    pub async fn start(view: View) -> io::Result<Coordinator> {
        for node in view.ring.nodes() {
            install(node, &view).await?;
        }
        Ok(Coordinator {
            view: Arc::new(Mutex::new(view)),
        })
    }

    pub fn view(&self) -> View {
        self.view.lock().unwrap().clone()
    }

    async fn answer(&self, frame: Frame) -> Frame {
        if internal::is_internal(&frame) {
            return match Internal::from_frame(frame) {
                Ok(Internal::View) => self.view().to_frame(),
                Ok(Internal::Status) => self.status().await.to_frame(),
                Ok(_) => Frame::Error("ERR the coordinator doesn't take that command".into()),
                Err(e) => e.into_frame(),
            };
        }
        match Command::from_frame(frame) {
            // Handy for checking the coordinator is up.
            Ok(Command::Ping(_)) => Frame::Simple("PONG".into()),
            Ok(_) => {
                Frame::Error("ERR this is the coordinator: send data commands to a router".into())
            }
            Err(e) => e.into_frame(),
        }
    }

    /// The epoch, and each storage node with how many keys it holds. The
    /// nodes are asked at the same time, so one slow node doesn't add up.
    pub async fn status(&self) -> Status {
        let view = self.view();
        let asks: Vec<_> = view
            .ring
            .nodes()
            .map(|node| {
                let node = node.to_string();
                tokio::spawn(async move {
                    let keys = key_count(&node).await;
                    (node, keys)
                })
            })
            .collect();
        let mut nodes = Vec::new();
        for ask in asks {
            nodes.push(ask.await.expect("key_count doesn't panic"));
        }
        Status {
            epoch: view.epoch,
            vnodes: view.ring.vnodes(),
            nodes,
            change: None,
        }
    }
}

/// How many keys `node` holds, or why we couldn't find out.
async fn key_count(node: &str) -> Result<u64, String> {
    let mut client = Client::connect(node)
        .await
        .map_err(|e| format!("cannot reach it: {e}"))?;
    let reply = client
        .call_within(REPLY_PATIENCE, Internal::Info.to_words())
        .await
        .map_err(|e| e.to_string())?;
    NodeInfo::from_frame(&reply).map(|info| info.keys)
}

/// Tells `node` about `view`.
///
/// First we ask the node its name. A node is known by the address it was
/// started with, and "localhost:7001" and "127.0.0.1:7001" are different
/// names: if they don't match, the node would think it owns nothing.
async fn install(node: &str, view: &View) -> io::Result<()> {
    let connected = net::patiently(PATIENCE, || Client::connect(node)).await;
    let mut client = connected.map_err(|e| {
        let message = format!("cannot reach storage node {node}: {e}");
        io::Error::new(e.kind(), message)
    })?;

    let not_answering = |e: io::Error| {
        let message =
            format!("storage node {node} did not answer ({e}): is something else listening there?");
        io::Error::new(e.kind(), message)
    };
    let my_id = client.call_within(REPLY_PATIENCE, Internal::MyId.to_words());
    let name = match my_id.await.map_err(not_answering)? {
        Frame::Bulk(name) => String::from_utf8_lossy(&name).into_owned(),
        other => format!("{other:?}"),
    };
    if name != node {
        return Err(io::Error::other(format!(
            "the node at {node} calls itself {name}: use the same address \
             here as in the node's --addr"
        )));
    }

    let set_view = Internal::SetView(view.clone()).to_words();
    match client
        .call_within(REPLY_PATIENCE, set_view)
        .await
        .map_err(not_answering)?
    {
        Frame::Simple(ok) if ok == "OK" => Ok(()),
        other => Err(io::Error::other(format!(
            "node {node} refused epoch {}: {other:?}",
            view.epoch
        ))),
    }
}

/// Answers routers and cluster-ctl on `listener` forever.
pub async fn run(listener: TcpListener, coordinator: Coordinator) {
    net::serve(listener, coordinator, handle_client).await
}

async fn handle_client(socket: TcpStream, coordinator: Coordinator) -> io::Result<()> {
    let mut connection = Connection::new(socket);
    while let Some(frame) = read_command(&mut connection).await? {
        let reply = coordinator.answer(frame).await;
        connection.write_frame(&reply).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::Node;
    use crate::ring::Ring;
    use crate::server;
    use crate::view;

    async fn start_node_named(name: impl Fn(&str) -> String) -> (String, Node) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let node = Node::new(name(&address));
        tokio::spawn(server::run(listener, node.clone()));
        (address, node)
    }

    async fn start_node() -> (String, Node) {
        start_node_named(|address| address.to_string()).await
    }

    fn view_of(nodes: &[&str]) -> View {
        View {
            epoch: 1,
            ring: Ring::new(nodes.iter().copied(), 30),
        }
    }

    #[tokio::test]
    async fn every_node_has_the_view_before_anyone_can_ask_for_it() {
        let (a, node_a) = start_node().await;
        let (b, node_b) = start_node().await;
        let view = view_of(&[&a, &b]);

        let coordinator = Coordinator::start(view.clone()).await.unwrap();
        assert_eq!(node_a.view(), view);
        assert_eq!(node_b.view(), view);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(run(listener, coordinator));
        assert_eq!(view::fetch(&address).await.unwrap(), view);
    }

    #[tokio::test]
    async fn a_node_with_a_different_name_is_caught() {
        let (address, _) =
            start_node_named(|address| address.replace("127.0.0.1", "localhost")).await;
        let error = Coordinator::start(view_of(&[&address]))
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("calls itself"), "{error}");
    }

    #[tokio::test]
    async fn waits_for_a_node_that_is_still_starting() {
        // Reserve a port, but only start listening on it a moment later.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        drop(listener);
        let late = address.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let listener = TcpListener::bind(&late).await.unwrap();
            server::run(listener, Node::new(late)).await;
        });

        let coordinator = Coordinator::start(view_of(&[&address])).await.unwrap();
        assert_eq!(coordinator.view().epoch, 1);
    }

    #[tokio::test]
    async fn status_counts_each_nodes_keys() {
        let (a, node_a) = start_node().await;
        let (b, _) = start_node().await;
        // A node in the ring that isn't running.
        let gone = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().to_string()
        };
        let view = view_of(&[&a, &b]);
        let coordinator = Coordinator::start(view.clone()).await.unwrap();
        // Store 3 keys on node a: they must be keys it owns.
        for key in (0..)
            .map(|i| format!("k{i}"))
            .filter(|key| view.ring.owner(key.as_bytes()) == Some(a.as_str()))
            .take(3)
        {
            node_a.run(crate::command::Command::Set {
                key: key.into_bytes(),
                value: b"v".to_vec(),
            });
        }
        *coordinator.view.lock().unwrap() = View {
            epoch: 1,
            ring: Ring::new([a.as_str(), b.as_str(), gone.as_str()], 30),
        };

        let status = coordinator.status().await;
        assert_eq!(status.epoch, 1);
        assert_eq!(status.vnodes, 30);
        assert_eq!(status.change, None);
        let counts: std::collections::HashMap<_, _> = status.nodes.into_iter().collect();
        assert_eq!(counts[&a], Ok(3));
        assert_eq!(counts[&b], Ok(0));
        assert!(counts[&gone].is_err(), "{:?}", counts[&gone]);
    }

    #[tokio::test]
    async fn data_commands_are_turned_away() {
        let coordinator = Coordinator {
            view: Arc::new(Mutex::new(View::empty())),
        };
        let command = |words: &[&str]| {
            Frame::Array(
                words
                    .iter()
                    .map(|w| Frame::Bulk(w.as_bytes().to_vec()))
                    .collect(),
            )
        };
        assert_eq!(
            coordinator.answer(command(&["PING"])).await,
            Frame::Simple("PONG".into())
        );
        assert!(matches!(
            coordinator.answer(command(&["GET", "k"])).await,
            Frame::Error(e) if e.contains("send data commands to a router")
        ));
        assert!(matches!(
            coordinator
                .answer(command(&["CLUSTER", "SETVIEW", "5", "1"]))
                .await,
            Frame::Error(_)
        ));
        assert!(matches!(
            coordinator.answer(command(&["CLUSTER", "INFO"])).await,
            Frame::Error(_)
        ));
    }
}

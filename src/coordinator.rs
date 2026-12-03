//! The coordinator: keeps the authoritative view of the cluster, and runs
//! membership changes.
//!
//! The view it starts with is installed on every node. After that it changes
//! only through `CLUSTER ADDNODE` and `CLUSTER REMOVENODE`, one change at a
//! time, following `docs/migration.md`. It also answers
//! cluster-ctl's `CLUSTER STATUS`, by asking each storage node how many keys
//! it holds.
//!
//! Who learns about a view, and in what order, matters: the coordinator only
//! hands a view to routers after every storage node in it has installed it.
//! So a router is never ahead of the nodes it sends commands to.

use crate::activity::{Activity, Kind};
use crate::client::Client;
use crate::command::Command;
use crate::connection::Connection;
use crate::frame::Frame;
use crate::internal::{self, Internal};
use crate::net;
use crate::server::read_command;
use crate::status::{NodeInfo, Status};
use crate::view::View;
use std::collections::BTreeSet;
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
    change: Arc<Mutex<Change>>,
    /// The routers that have said they exist, for `cluster-ctl watch`.
    /// (Routing doesn't need this: routers come to the coordinator.)
    routers: Arc<Mutex<BTreeSet<String>>>,
    activity: Arc<Mutex<Activity>>,
}

/// The membership change underway, if any.
#[derive(Debug, Clone, PartialEq)]
enum Change {
    Idle,
    /// Running now. `what` says what it is, e.g. "adding 127.0.0.1:7411".
    Running {
        what: String,
        next: View,
    },
    /// Started, then failed part way. Nodes may be in the middle of moving
    /// keys, so no other change may start until this one is finished, by
    /// running the same command again (every step is safe to repeat).
    Stuck {
        what: String,
        next: View,
        why: String,
    },
}

/// A membership change cluster-ctl can ask for.
#[derive(Debug, Clone, PartialEq)]
enum Membership {
    Add(String),
    Remove(String),
}

impl Membership {
    /// Fails if the change makes no sense for the cluster as it is.
    fn check(&self, view: &View) -> Result<(), String> {
        match self {
            Membership::Add(node) if view.ring.contains(node) => {
                Err(format!("ERR {node} is already in the cluster"))
            }
            Membership::Remove(node) if !view.ring.contains(node) => {
                Err(format!("ERR {node} is not in the cluster"))
            }
            Membership::Remove(_) if view.ring.nodes().count() == 1 => {
                Err("ERR that is the last storage node: there is nowhere to move its keys".into())
            }
            _ => Ok(()),
        }
    }
}

impl std::fmt::Display for Membership {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Membership::Add(node) => write!(f, "adding {node}"),
            Membership::Remove(node) => write!(f, "removing {node}"),
        }
    }
}

/// Why a change failed, and whether it had already changed anything.
struct Failed {
    why: String,
    started: bool,
}

impl Failed {
    /// A failure before anything changed: the change can simply be dropped.
    fn before_start(why: String) -> Failed {
        Failed {
            why,
            started: false,
        }
    }

    fn after_start(why: String) -> Failed {
        Failed { why, started: true }
    }
}

impl Coordinator {
    /// Installs `view` on each of its nodes, then returns a coordinator that
    /// hands it out. Fails if a node can't be reached or refuses the view.
    pub async fn start(view: View) -> io::Result<Coordinator> {
        for node in view.ring.nodes() {
            install(node, &view).await?;
        }
        Ok(Coordinator::with_view(view))
    }

    fn with_view(view: View) -> Coordinator {
        let mut activity = Activity::default();
        activity.set("epoch", view.epoch);
        activity.record(
            Kind::Change,
            format_args!(
                "started at epoch {} with {} storage nodes",
                view.epoch,
                view.ring.nodes().count()
            ),
        );
        Coordinator {
            view: Arc::new(Mutex::new(view)),
            change: Arc::new(Mutex::new(Change::Idle)),
            routers: Arc::default(),
            activity: Arc::new(Mutex::new(activity)),
        }
    }

    pub fn view(&self) -> View {
        self.view.lock().unwrap().clone()
    }

    async fn answer(&self, frame: Frame) -> Frame {
        if internal::is_internal(&frame) {
            return match Internal::from_frame(frame) {
                Ok(Internal::View) => self.view().to_frame(),
                Ok(Internal::Status) => self.status().await.to_frame(),
                Ok(Internal::AddNode(node)) => match self.add_node(&node).await {
                    Ok(moved) => Frame::Integer(moved as i64),
                    Err(why) => Frame::Error(why),
                },
                Ok(Internal::RemoveNode(node)) => match self.remove_node(&node).await {
                    Ok(moved) => Frame::Integer(moved as i64),
                    Err(why) => Frame::Error(why),
                },
                Ok(Internal::Activity(since)) => {
                    self.activity.lock().unwrap().report(since).to_frame()
                }
                Ok(Internal::Router(router)) => {
                    if self.routers.lock().unwrap().insert(router.clone()) {
                        self.activity
                            .lock()
                            .unwrap()
                            .record(Kind::Change, format_args!("router {router} is up"));
                    }
                    Frame::Simple("OK".into())
                }
                Ok(Internal::Routers) => Frame::Array(
                    self.routers
                        .lock()
                        .unwrap()
                        .iter()
                        .map(|router| Frame::Bulk(router.as_bytes().to_vec()))
                        .collect(),
                ),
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

    /// Adds the fresh storage node `node` to the cluster, moving its share
    /// of the keys onto it, and returns how many keys moved. Returns once
    /// the change has finished. See "add-node, step by step" in
    /// `docs/migration.md`; the steps are numbered as there.
    pub async fn add_node(&self, node: &str) -> Result<u64, String> {
        self.change_membership(Membership::Add(node.to_string()))
            .await
    }

    /// Takes `node` out of the cluster, moving all its keys to the nodes
    /// that take them over, and returns how many keys moved. Returns once the
    /// node serves nothing and owes no replies, so it can then be shut down.
    pub async fn remove_node(&self, node: &str) -> Result<u64, String> {
        self.change_membership(Membership::Remove(node.to_string()))
            .await
    }

    async fn change_membership(&self, membership: Membership) -> Result<u64, String> {
        let view = self.view();
        let next = View {
            epoch: view.epoch + 1,
            ring: match &membership {
                Membership::Add(node) => view.ring.with_node(node),
                Membership::Remove(node) => view.ring.without_node(node),
            },
        };
        let what = membership.to_string();

        // 1. One change at a time.
        let resuming = {
            let mut change = self.change.lock().unwrap();
            let resuming = match &*change {
                Change::Running { what, .. } => {
                    return Err(format!("ERR busy: {what} is still in progress"));
                }
                Change::Stuck { next: stuck, .. } if *stuck == next => true,
                Change::Stuck { what, .. } => {
                    return Err(format!(
                        "ERR {what} did not finish: run that again to finish it first"
                    ));
                }
                Change::Idle => {
                    membership.check(&view)?;
                    false
                }
            };
            *change = Change::Running {
                what: what.clone(),
                next: next.clone(),
            };
            resuming
        };

        let started = std::time::Instant::now();
        self.activity.lock().unwrap().record(
            Kind::Change,
            format_args!("{what}: epoch {} → {}", view.epoch, next.epoch),
        );
        let result = self.carry_out(&membership, &view, &next, resuming).await;

        let mut activity = self.activity.lock().unwrap();
        match &result {
            Ok(moved) => {
                let done = match &membership {
                    Membership::Add(node) => format!("added {node}: {moved} keys moved to it"),
                    Membership::Remove(node) => {
                        format!("removed {node}: {moved} keys moved off it")
                    }
                };
                activity.set("epoch", next.epoch);
                activity.count("changes", 1);
                activity.record(
                    Kind::Change,
                    format_args!("{done} in {:.1?}", started.elapsed()),
                );
            }
            Err(failed) => {
                activity.record(Kind::Error, format_args!("{what} failed: {}", failed.why))
            }
        }
        drop(activity);

        let mut change = self.change.lock().unwrap();
        match result {
            Ok(moved) => {
                *change = Change::Idle;
                Ok(moved)
            }
            Err(Failed {
                why,
                started: false,
            }) => {
                *change = Change::Idle;
                Err(why)
            }
            Err(Failed { why, started: true }) => {
                *change = Change::Stuck {
                    what: what.clone(),
                    next,
                    why: why.clone(),
                };
                Err(format!(
                    "{why} ({what} is unfinished: run the same command again to finish it)"
                ))
            }
        }
    }

    async fn carry_out(
        &self,
        membership: &Membership,
        view: &View,
        next: &View,
        resuming: bool,
    ) -> Result<u64, Failed> {
        // 2. (add-node) Check the new node is the node it says it is, and
        //    fresh (an empty node can't bring back old data). Then give it the
        //    current view, so that it knows the ring too; it isn't in it, so
        //    it still owns nothing. (When finishing a stuck change, it isn't
        //    fresh any more.)
        if let Membership::Add(node) = membership {
            if !resuming {
                check_fresh(node).await.map_err(Failed::before_start)?;
            }
            install(node, view)
                .await
                .map_err(|e| Failed::before_start(format!("ERR {e}")))?;
        }
        // Everyone taking part: the old nodes and the new one, or, for
        // remove-node, the old nodes (the leaving node included).
        let everyone: BTreeSet<&str> = view.ring.nodes().chain(next.ring.nodes()).collect();

        // 3. Start the transition everywhere, and wait for every node.
        let begin = Internal::Begin(next.clone()).to_words();
        tell_all(everyone.iter().copied(), &begin, Some(REPLY_PATIENCE))
            .await
            .map_err(Failed::after_start)?;

        // 4. Every old node sends its moving keys, all at once (one that loses
        //    none answers at once). This takes as long as it takes, so there
        //    is no time limit. A node that is leaving answers only once it
        //    owes no replies.
        let migrate = Internal::Migrate(next.epoch).to_words();
        let replies = tell_all(view.ring.nodes(), &migrate, None)
            .await
            .map_err(Failed::after_start)?;
        let moved = replies
            .iter()
            .map(|reply| match reply {
                Frame::Integer(sent) => *sent as u64,
                _ => 0,
            })
            .sum();

        // 5. End the transition everywhere, and only then hand out the new
        //    view, so routers are never ahead of the nodes. A node that is
        //    leaving gets the new view too: it then owns nothing, and sends a
        //    router that is behind on to the new owner with MOVED.
        let set_view = Internal::SetView(next.clone()).to_words();
        tell_all(everyone.iter().copied(), &set_view, Some(REPLY_PATIENCE))
            .await
            .map_err(Failed::after_start)?;
        *self.view.lock().unwrap() = next.clone();
        Ok(moved)
    }

    /// The epoch, and each storage node with how many keys it holds. The
    /// nodes are asked at the same time, so one slow node doesn't add up.
    /// During a change, the nodes of both views are listed, so a node being
    /// added or removed shows how many keys it has so far.
    pub async fn status(&self) -> Status {
        let view = self.view();
        let (change, next) = match &*self.change.lock().unwrap() {
            Change::Idle => (None, None),
            Change::Running { what, next } => {
                (Some(format!("{what}: moving keys")), Some(next.clone()))
            }
            Change::Stuck { what, next, why } => (
                Some(format!("{what} did not finish: {why}")),
                Some(next.clone()),
            ),
        };
        let mut nodes: BTreeSet<&str> = view.ring.nodes().collect();
        nodes.extend(next.iter().flat_map(|next| next.ring.nodes()));
        let asks: Vec<_> = nodes
            .into_iter()
            .map(|node| {
                let node = node.to_string();
                tokio::spawn(async move {
                    let keys = node_info(&node).await;
                    (node, keys)
                })
            })
            .collect();
        let mut nodes = Vec::new();
        for ask in asks {
            nodes.push(ask.await.expect("node_info doesn't panic"));
        }
        Status {
            epoch: view.epoch,
            vnodes: view.ring.vnodes(),
            nodes,
            change,
        }
    }
}

/// Fails unless `node` is a storage node with no view and no keys.
async fn check_fresh(node: &str) -> Result<(), String> {
    let mut client = Client::connect(node)
        .await
        .map_err(|e| format!("ERR cannot reach {node}: {e}"))?;
    let mut ask = async |command: Internal| {
        client
            .call_within(REPLY_PATIENCE, command.to_words())
            .await
            .map_err(|e| format!("ERR {node} did not answer: {e}"))
    };
    let view = View::from_frame(ask(Internal::View).await?)
        .map_err(|e| format!("ERR {node} is not a storage node? {e}"))?;
    let info = NodeInfo::from_frame(&ask(Internal::Info).await?)
        .map_err(|e| format!("ERR {node} is not a storage node? {e}"))?;
    if view.epoch != 0 || info.keys != 0 {
        return Err(format!(
            "ERR {node} is not a fresh node (it is at epoch {} and holds {} keys): \
             only an empty, newly started node can be added",
            view.epoch, info.keys
        ));
    }
    Ok(())
}

/// Sends `words` to every node in `nodes` at once, and waits for all the
/// replies. Fails if any node can't be reached, doesn't answer within
/// `patience` (if given), or answers with an error.
async fn tell_all<'a>(
    nodes: impl Iterator<Item = &'a str>,
    words: &[Vec<u8>],
    patience: Option<Duration>,
) -> Result<Vec<Frame>, String> {
    let tasks: Vec<_> = nodes
        .map(|node| {
            let (node, words) = (node.to_string(), words.to_vec());
            tokio::spawn(async move {
                let mut client = Client::connect(&node)
                    .await
                    .map_err(|e| format!("ERR cannot reach {node}: {e}"))?;
                let reply = match patience {
                    Some(patience) => client.call_within(patience, &words).await,
                    None => client.call(&words).await,
                };
                match reply {
                    Ok(Frame::Error(why)) => Err(format!("ERR {node} refused: {why}")),
                    Ok(reply) => Ok(reply),
                    Err(e) => Err(format!("ERR {node} did not answer: {e}")),
                }
            })
        })
        .collect();
    let mut replies = Vec::new();
    for task in tasks {
        replies.push(task.await.expect("the task doesn't panic")?);
    }
    Ok(replies)
}

/// What `node` says about itself (how many keys it holds, and how far it
/// has got in handing keys over), or why we couldn't find out.
async fn node_info(node: &str) -> Result<NodeInfo, String> {
    let mut client = Client::connect(node)
        .await
        .map_err(|e| format!("cannot reach it: {e}"))?;
    let reply = client
        .call_within(REPLY_PATIENCE, Internal::Info.to_words())
        .await
        .map_err(|e| e.to_string())?;
    NodeInfo::from_frame(&reply)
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
        let counts: std::collections::HashMap<_, _> = status
            .nodes
            .into_iter()
            .map(|(node, info)| (node, info.map(|info| info.keys)))
            .collect();
        assert_eq!(counts[&a], Ok(3));
        assert_eq!(counts[&b], Ok(0));
        assert!(counts[&gone].is_err(), "{:?}", counts[&gone]);
    }

    #[tokio::test]
    async fn remembers_the_routers_that_announce_themselves() {
        let coordinator = Coordinator::with_view(View::empty());
        let command =
            |words: Vec<Vec<u8>>| Frame::Array(words.into_iter().map(Frame::Bulk).collect());
        for router in ["r:2", "r:1", "r:2"] {
            assert_eq!(
                coordinator
                    .answer(command(Internal::Router(router.into()).to_words()))
                    .await,
                Frame::Simple("OK".into())
            );
        }
        assert_eq!(
            coordinator
                .answer(command(Internal::Routers.to_words()))
                .await,
            Frame::Array(vec![
                Frame::Bulk(b"r:1".to_vec()),
                Frame::Bulk(b"r:2".to_vec())
            ])
        );
        let reply = coordinator
            .answer(command(Internal::Activity(0).to_words()))
            .await;
        let report = crate::activity::Report::from_frame(&reply).unwrap();
        let texts: Vec<&str> = report.events.iter().map(|e| e.text.as_str()).collect();
        assert_eq!(
            texts,
            [
                "started at epoch 0 with 0 storage nodes",
                "router r:2 is up",
                "router r:1 is up"
            ]
        );
    }

    #[tokio::test]
    async fn data_commands_are_turned_away() {
        let coordinator = Coordinator::with_view(View::empty());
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

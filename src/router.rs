//! The router: speaks RESP2 to clients and sends each command to the
//! storage node that owns its key.
//!
//! The router's view of the ring can fall behind (it may have been slow to
//! hear about a change, or paused). It never needs to be told: a node that
//! doesn't own a key refuses with `MOVED <epoch> <owner>`. If that epoch is
//! newer than ours, the router asks that same node for its view, which is at
//! least that new, and tries again.
//!
//! Why ask the node and not the coordinator? Every view a node holds came
//! from the coordinator, so it's just as authoritative, and the node is never
//! behind it (the coordinator installs a view on the nodes before it hands
//! it out). Asking the node also reuses the connection we already have: a
//! first version opened a new connection to the coordinator on every refusal,
//! and under load that used up every free local port.
//!
//! While keys move between nodes (see `docs/migration.md`), a node may also
//! answer `ASK <node>` ("this key has left me for that node": we send the
//! command there, once) or `TRYAGAIN` ("this key hasn't arrived yet": we
//! pause and start again).
//!
//! Retrying after any of these refusals is always safe, because a node
//! refuses *before* it runs anything (see `node.rs`): a refused command has
//! had no effect.

use crate::activity::{Activity, Kind, Report};
use crate::client::Client;
use crate::command::Command;
use crate::connection::Connection;
use crate::execute;
use crate::frame::Frame;
use crate::internal::{self, Internal};
use crate::net;
use crate::node::Refusal;
use crate::server::read_command;
use crate::view::View;
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};

/// How long the router keeps retrying one command before giving up.
/// Commands on a key that is moving may stall, but only briefly.
const PATIENCE: Duration = Duration::from_secs(5);

/// Between retries that taught us nothing new, wait this long at first...
const FIRST_PAUSE: Duration = Duration::from_millis(1);
/// ...doubling each time, up to this.
const LONGEST_PAUSE: Duration = Duration::from_millis(50);

/// The router's view of the ring, shared by all its clients, and where to
/// get a newer one.
pub struct Routes {
    view: RwLock<Arc<View>>,
    coordinator_address: String,
    /// One connection to the coordinator, kept open and shared, opened when
    /// first needed. (The lock also means only one client asks at a time.)
    coordinator: tokio::sync::Mutex<Option<Client>>,
    patience: Duration,
    /// What the router has been doing, for `cluster-ctl watch`. Commands and
    /// clients are counted outside the lock, since every command adds one.
    activity: Mutex<Activity>,
    commands: AtomicU64,
    clients: AtomicU64,
}

impl Routes {
    pub fn new(view: View, coordinator: impl Into<String>) -> Arc<Routes> {
        Routes::with_patience(view, coordinator, PATIENCE)
    }

    /// Like `new`, but gives up on a command after `patience` (for tests).
    pub fn with_patience(
        view: View,
        coordinator: impl Into<String>,
        patience: Duration,
    ) -> Arc<Routes> {
        Arc::new(Routes {
            view: RwLock::new(Arc::new(view)),
            coordinator_address: coordinator.into(),
            coordinator: tokio::sync::Mutex::new(None),
            patience,
            activity: Mutex::default(),
            commands: AtomicU64::new(0),
            clients: AtomicU64::new(0),
        })
    }

    /// The answer to `CLUSTER ACTIVITY since`.
    pub fn report(&self, since: u64) -> Report {
        let mut activity = self.activity.lock().unwrap();
        activity.set("epoch", self.current().epoch);
        activity.set("commands", self.commands.load(Ordering::Relaxed));
        activity.set("clients", self.clients.load(Ordering::Relaxed));
        activity.report(since)
    }

    fn note(&self, counter: &'static str) {
        self.activity.lock().unwrap().count(counter, 1);
    }

    pub fn current(&self) -> Arc<View> {
        self.view.read().unwrap().clone()
    }

    /// Switches to `view` if it's newer than ours. Views only move forward,
    /// so a slow answer can never take us back to an older ring.
    fn offer(&self, view: View) {
        let mut current = self.view.write().unwrap();
        if view.epoch > current.epoch {
            let text = format!("caught up: epoch {} → {}", current.epoch, view.epoch);
            *current = Arc::new(view);
            drop(current);
            self.activity.lock().unwrap().record(Kind::Change, text);
        }
    }

    /// Asks the coordinator for its latest view. Used when a node can't be
    /// reached (it may have left the ring) or when the ring is empty, since
    /// then there's no node to ask.
    async fn refresh(&self) {
        let mut coordinator = self.coordinator.lock().await;
        let reply = match coordinator.as_mut() {
            Some(client) => client.call(Internal::View.to_words()).await,
            None => match Client::connect(&self.coordinator_address).await {
                Ok(client) => {
                    let client = coordinator.insert(client);
                    client.call(Internal::View.to_words()).await
                }
                Err(e) => Err(e),
            },
        };
        let view = reply.and_then(|frame| {
            View::from_frame(frame).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
        });
        match view {
            Ok(view) => self.offer(view),
            Err(e) => {
                // Reconnect next time. We keep our view and the command is
                // retried or answered with an error, so this isn't fatal.
                *coordinator = None;
                eprintln!(
                    "cannot get the view from the coordinator at {}: {e}",
                    self.coordinator_address
                );
            }
        }
    }
}

/// Tells the coordinator at `coordinator` that a router listens on `me`,
/// for `cluster-ctl watch`.
pub async fn announce(coordinator: &str, me: &str) -> io::Result<()> {
    let mut client = Client::connect(coordinator).await?;
    match client
        .call_within(
            Duration::from_secs(2),
            Internal::Router(me.to_string()).to_words(),
        )
        .await?
    {
        Frame::Error(why) => Err(io::Error::other(why)),
        _ => Ok(()),
    }
}

/// Accepts clients on `listener` forever, routing their commands with `routes`.
pub async fn run(listener: TcpListener, routes: Arc<Routes>) {
    net::serve(listener, routes, handle_client).await
}

async fn handle_client(socket: TcpStream, routes: Arc<Routes>) -> io::Result<()> {
    let mut connection = Connection::new(socket);
    let mut session = Session {
        routes,
        nodes: HashMap::new(),
        connected: None,
    };

    while let Some(frame) = read_command(&mut connection).await? {
        let reply = session.handle(frame).await;
        connection.write_frame(&reply).await?;
    }
    Ok(())
}

/// Counts a client as connected until it is dropped.
struct Connected(Arc<Routes>);

impl Connected {
    fn new(routes: &Arc<Routes>) -> Connected {
        routes.clients.fetch_add(1, Ordering::Relaxed);
        Connected(routes.clone())
    }
}

impl Drop for Connected {
    fn drop(&mut self) {
        self.0.clients.fetch_sub(1, Ordering::Relaxed);
    }
}

/// One client's connection to the router.
struct Session {
    routes: Arc<Routes>,
    /// This client's connections to the storage nodes, opened when first needed.
    ///
    /// Each client gets its own, so its commands reach a node in the order it
    /// sent them, and a slow command never holds up another client.
    nodes: HashMap<String, Client>,
    /// Counts this connection as a client, from its first ordinary command.
    /// (So `cluster-ctl watch`, which only asks `CLUSTER ACTIVITY`, isn't
    /// counted as one.)
    connected: Option<Connected>,
}

/// Why `forward` got no reply.
enum Failure {
    /// We couldn't connect, so nothing was sent.
    Unreachable(String),
    /// The connection broke after we sent the command, so the node may or
    /// may not have run it.
    Lost(String),
}

impl Failure {
    fn into_frame(self) -> Frame {
        match self {
            Failure::Unreachable(message) | Failure::Lost(message) => Frame::Error(message),
        }
    }
}

impl Session {
    async fn handle(&mut self, frame: Frame) -> Frame {
        // `cluster-ctl watch` asks routers what they've been doing. Nothing
        // else of ours is for routers, and they never forward it.
        if internal::is_internal(&frame) {
            return match Internal::from_frame(frame) {
                Ok(Internal::Activity(since)) => self.routes.report(since).to_frame(),
                Ok(_) => Frame::Error("ERR a router only answers CLUSTER ACTIVITY".into()),
                Err(e) => e.into_frame(),
            };
        }
        self.routes.commands.fetch_add(1, Ordering::Relaxed);
        if self.connected.is_none() {
            self.connected = Some(Connected::new(&self.routes));
        }

        // Parse it here too, so bad commands are answered without bothering a
        // node, and so we know which key the command is about.
        let command = match Command::from_frame(frame.clone()) {
            Ok(command) => command,
            Err(e) => return e.into_frame(),
        };

        match command {
            // These don't touch any data, so the router answers them itself.
            Command::Ping(None) => Frame::Simple("PONG".into()),
            Command::Ping(Some(message)) | Command::Echo(message) => Frame::Bulk(message),
            Command::Select { index } => execute::select(index),
            Command::Exists { keys } => self.exists(&keys).await,
            command => {
                let key = command.key().expect("every other command has one key");
                let reply = self.route(key, &frame).await;
                if let Frame::Error(message) = &reply {
                    self.routes.activity.lock().unwrap().record_command(
                        Kind::Error,
                        command.name(),
                        key,
                        Some(&format!("→ {message}")),
                    );
                }
                reply
            }
        }
    }

    /// Sends `request`, a command on `key`, to the key's owner, catching up
    /// and retrying for as long as nodes refuse it.
    ///
    /// Patience is counted in the time we choose to wait between refusals
    /// that taught us nothing, not by the clock: a router that was paused
    /// (SIGSTOP) while it held a command, or a slow node, uses up clock time
    /// without being refused at all. And a refusal that shows us a newer view
    /// is progress, so it starts the count again.
    async fn route(&mut self, key: &[u8], request: &Frame) -> Frame {
        let mut waited = Duration::ZERO;
        let mut pause = FIRST_PAUSE;
        let mut first_retry = true;

        loop {
            let view = self.routes.current();
            let Some(node) = self.owner(&view, key).await else {
                return Frame::Error("ERR the cluster has no storage nodes".into());
            };

            let refused = match self.forward(&node, request).await {
                Ok(reply) => match Refusal::from_frame(&reply) {
                    None => return reply,
                    Some(Refusal::Ask(target)) => {
                        self.routes.note("ask");
                        match self.ask(&target, request).await {
                            Ok(answer) => return answer,
                            Err(refused) => refused,
                        }
                    }
                    Some(refusal) => {
                        self.learn_from(&node, &refusal).await;
                        reply
                    }
                },
                Err(failure) => {
                    // A node only goes away after it has been removed, and by
                    // then it owns nothing and refuses every command. A node
                    // replies as soon as it has run a command, and the reply
                    // arrives before the connection's end. So if the node has
                    // left the ring, it can't have run this command, and
                    // trying its new owner can't apply it twice. If the node
                    // is still in the ring, we can't tell, so we give up.
                    //
                    // This relies on a removed node sending every reply
                    // before it exits. A node that ran a command, then lost
                    // the key to a new view and exited before replying, would
                    // make us run that command a second time on the new
                    // owner. Shutting down after remove-node must wait for
                    // those replies.
                    self.routes.refresh().await;
                    if self.routes.current().ring.contains(&node) {
                        return failure.into_frame();
                    }
                    // It has left the ring: try the key's new owner.
                    failure.into_frame()
                }
            };

            // Retry at once if we just learned a newer view, and start counting
            // again. Otherwise pause, so a node that is behind, a key that is
            // still on its way, or two nodes that disagree for a moment, aren't
            // hammered. Views only move forward and each change ends, so
            // learning can't go on for ever.
            let learned = self.routes.current().epoch > view.epoch;
            if learned {
                waited = Duration::ZERO;
                pause = FIRST_PAUSE;
            } else if !first_retry {
                if waited >= self.routes.patience {
                    let Frame::Error(last) = refused else {
                        unreachable!("we only retry after an error")
                    };
                    return Frame::Error(format!(
                        "TRYAGAIN gave up after {:?} of refusals (last: {last})",
                        self.routes.patience
                    ));
                }
                tokio::time::sleep(pause).await;
                waited += pause;
                pause = (pause * 2).min(LONGEST_PAUSE);
            }
            first_retry = false;
        }
    }

    /// After `ASK target`: sends `request` to `target` once, without changing
    /// our view. Gives `Ok` with the answer to pass to the client, or `Err`
    /// with the refusal if we should pause and start again.
    async fn ask(&mut self, target: &str, request: &Frame) -> Result<Frame, Frame> {
        match self.forward(target, request).await {
            Ok(reply) => match Refusal::from_frame(&reply) {
                None => Ok(reply),
                Some(refusal) => {
                    self.learn_from(target, &refusal).await;
                    Err(reply)
                }
            },
            // Nothing was sent, so starting again is safe.
            Err(Failure::Unreachable(message)) => Err(Frame::Error(message)),
            // The command may have run. Unlike above, "has the node left the
            // ring?" doesn't tell us anything here: a node being added isn't
            // in the ring until the end. So we never resend.
            Err(lost @ Failure::Lost(_)) => Ok(lost.into_frame()),
        }
    }

    /// Catches up if `node`'s refusal shows it has a newer view than ours.
    /// (If the node is *behind* us, it will catch up soon; we just wait a
    /// little and try again.)
    async fn learn_from(&mut self, node: &str, refusal: &Refusal) {
        self.routes.note(match refusal {
            Refusal::Moved(_) => "moved",
            Refusal::Ask(_) => "ask",
            Refusal::TryAgain => "tryagain",
        });
        if let Refusal::Moved(moved) = refusal
            && moved.epoch > self.routes.current().epoch
        {
            self.catch_up_from(node).await;
        }
    }

    /// EXISTS may name keys that live on different nodes. Ask each node about
    /// its own keys and add up the answers. (A key named twice is counted twice,
    /// as in Redis, because it's sent twice.)
    async fn exists(&mut self, keys: &[Vec<u8>]) -> Frame {
        let view = self.routes.current();
        let mut by_node: BTreeMap<String, Vec<&[u8]>> = BTreeMap::new();
        for key in keys {
            match self.owner(&view, key).await {
                Some(node) => by_node.entry(node).or_default().push(key),
                None => return Frame::Error("ERR the cluster has no storage nodes".into()),
            }
        }

        let mut total = 0;
        for (node, keys) in by_node {
            let reply = self.forward(&node, &exists_request(&keys)).await;
            match reply {
                Ok(Frame::Integer(count)) => total += count,
                // Our view was behind, or some of the keys are moving. They
                // may now be spread differently, so ask about each one on its
                // own, with the usual catching up and retrying.
                Ok(ref refused) if Refusal::from_frame(refused).is_some() => {
                    for key in keys {
                        match self.route(key, &exists_request(&[key])).await {
                            Frame::Integer(count) => total += count,
                            other => return other,
                        }
                    }
                }
                Ok(other) => return other, // an error: pass it on
                Err(failure) => return failure.into_frame(),
            }
        }
        Frame::Integer(total)
    }

    /// Adopts `node`'s view, if it's newer than ours.
    async fn catch_up_from(&mut self, node: &str) {
        let request = Frame::Array(
            Internal::View
                .to_words()
                .into_iter()
                .map(Frame::Bulk)
                .collect(),
        );
        // If this fails we learn nothing, and the retry will find out why.
        if let Ok(reply) = self.forward(node, &request).await
            && let Ok(view) = View::from_frame(reply)
        {
            self.routes.offer(view);
        }
    }

    /// The node that owns `key` under `view`. If the ring is empty, the
    /// cluster may have gained nodes since, so we check with the coordinator.
    async fn owner(&self, view: &View, key: &[u8]) -> Option<String> {
        if let Some(node) = view.ring.owner(key) {
            return Some(node.to_string());
        }
        self.routes.refresh().await;
        self.routes.current().ring.owner(key).map(str::to_string)
    }

    /// Sends `request` to `node` once and returns its reply.
    ///
    /// If the connection breaks we do NOT simply send the command again: the
    /// node may already have run it, and running an RPUSH twice would add the
    /// item twice. (`route` decides whether a retry is safe.)
    async fn forward(&mut self, node: &str, request: &Frame) -> Result<Frame, Failure> {
        if !self.nodes.contains_key(node) {
            match Client::connect(node).await {
                Ok(client) => {
                    self.nodes.insert(node.to_string(), client);
                }
                Err(e) => {
                    return Err(Failure::Unreachable(format!(
                        "ERR cannot reach node {node}: {e}"
                    )));
                }
            }
        }

        let client = self.nodes.get_mut(node).expect("connected just above");
        match client.send(request).await {
            Ok(reply) => Ok(reply),
            Err(e) => {
                self.nodes.remove(node);
                Err(Failure::Lost(format!(
                    "ERR lost connection to node {node}: {e}"
                )))
            }
        }
    }
}

fn exists_request(keys: &[&[u8]]) -> Frame {
    let words = std::iter::once(&b"EXISTS"[..]).chain(keys.iter().copied());
    Frame::Array(words.map(|w| Frame::Bulk(w.to_vec())).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::Node;
    use crate::ring::Ring;
    use crate::server;
    use std::collections::HashSet;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::time::Instant;

    const VNODES: u32 = 50;

    fn view_of(epoch: u64, nodes: &[String]) -> View {
        View {
            epoch,
            ring: Ring::new(nodes, VNODES),
        }
    }

    async fn free_listener() -> (TcpListener, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        (listener, address)
    }

    /// Starts `count` storage nodes on free ports, each already holding
    /// epoch 1 with all of them in it (as if the coordinator had sent it).
    async fn start_nodes(count: usize) -> (Vec<String>, Vec<Node>) {
        let mut listeners = Vec::new();
        for _ in 0..count {
            listeners.push(free_listener().await);
        }
        let addresses: Vec<String> = listeners.iter().map(|(_, a)| a.clone()).collect();
        let mut nodes = Vec::new();
        for (listener, address) in listeners {
            let node = Node::new(address);
            node.set_view(view_of(1, &addresses)).unwrap();
            tokio::spawn(server::run(listener, node.clone()));
            nodes.push(node);
        }
        (addresses, nodes)
    }

    /// Stands in for the coordinator: answers every request with `view`,
    /// which the test can change whenever it likes.
    struct FakeCoordinator {
        address: String,
        view: Arc<Mutex<View>>,
        /// How many times it has been asked.
        asked: Arc<AtomicUsize>,
        /// How many connections have been made to it.
        connections: Arc<AtomicUsize>,
    }

    impl FakeCoordinator {
        async fn start(view: View) -> FakeCoordinator {
            let (listener, address) = free_listener().await;
            let view = Arc::new(Mutex::new(view));
            let asked = Arc::new(AtomicUsize::new(0));
            let connections = Arc::new(AtomicUsize::new(0));
            let (shared, counter) = (view.clone(), asked.clone());
            let connected = connections.clone();
            tokio::spawn(async move {
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    connected.fetch_add(1, AtomicOrdering::SeqCst);
                    let (view, counter) = (shared.clone(), counter.clone());
                    tokio::spawn(async move {
                        let mut connection = Connection::new(socket);
                        while let Ok(Some(_)) = connection.read_frame().await {
                            counter.fetch_add(1, AtomicOrdering::SeqCst);
                            let reply = view.lock().unwrap().to_frame();
                            connection.write_frame(&reply).await.unwrap();
                        }
                    });
                }
            });
            FakeCoordinator {
                address,
                view,
                asked,
                connections,
            }
        }

        fn set(&self, view: View) {
            *self.view.lock().unwrap() = view;
        }
    }

    /// Starts a router that starts out with `view`; returns its address.
    async fn start_router(routes: Arc<Routes>) -> String {
        let (listener, address) = free_listener().await;
        tokio::spawn(run(listener, routes));
        address
    }

    struct Cluster {
        addresses: Vec<String>,
        nodes: Vec<Node>,
        coordinator: FakeCoordinator,
        routes: Arc<Routes>,
        router: String,
    }

    /// Nodes, a (fake) coordinator, and a router, all at epoch 1.
    async fn start_cluster(count: usize) -> Cluster {
        let (addresses, nodes) = start_nodes(count).await;
        let coordinator = FakeCoordinator::start(view_of(1, &addresses)).await;
        let routes = Routes::with_patience(
            view_of(1, &addresses),
            &coordinator.address,
            Duration::from_millis(500),
        );
        let router = start_router(routes.clone()).await;
        Cluster {
            addresses,
            nodes,
            coordinator,
            routes,
            router,
        }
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

    fn ok() -> Frame {
        Frame::Simple("OK".into())
    }

    /// A key that `owner` owns under `view`.
    fn key_owned_by(view: &View, owner: &str) -> String {
        (0..)
            .map(|i| format!("key:{i}"))
            .find(|key| view.ring.owner(key.as_bytes()) == Some(owner))
            .unwrap()
    }

    /// An address where nothing is listening.
    async fn dead_address() -> String {
        free_listener().await.1 // the listener is dropped, so the port is closed
    }

    /// Two clients may catch up at once and the slower one may bring back an
    /// older view; it must not replace the newer one.
    #[test]
    fn the_router_view_only_moves_forward() {
        let routes = Routes::new(view_of(3, &[]), "127.0.0.1:1");
        routes.offer(view_of(2, &["127.0.0.1:7001".to_string()]));
        assert_eq!(*routes.current(), view_of(3, &[]));
        routes.offer(view_of(4, &[]));
        assert_eq!(routes.current().epoch, 4);
    }

    #[tokio::test]
    async fn each_key_is_stored_only_on_its_owner() {
        let cluster = start_cluster(3).await;
        let view = view_of(1, &cluster.addresses);
        let mut client = connect(&cluster.router).await;

        let keys: Vec<String> = (0..60).map(|i| format!("key:{i}")).collect();
        for key in &keys {
            assert_eq!(call(&mut client, &["SET", key, "v"]).await, ok());
        }

        let mut used = HashSet::new();
        for key in &keys {
            let owner = view.ring.owner(key.as_bytes()).unwrap();
            used.insert(owner.to_string());
            // The other nodes don't even admit to knowing the key.
            let moved = Frame::Error(format!("MOVED 1 {owner}"));
            for node in &cluster.addresses {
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
        let cluster = start_cluster(3).await;
        let mut client = connect(&cluster.router).await;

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
        let cluster = start_cluster(3).await;
        let view = view_of(1, &cluster.addresses);
        let mut client = connect(&cluster.router).await;

        // Find keys owned by at least two different nodes.
        let keys: Vec<String> = (0..20).map(|i| format!("k{i}")).collect();
        let owners: HashSet<_> = keys
            .iter()
            .map(|k| view.ring.owner(k.as_bytes()).unwrap())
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
        let coordinator = FakeCoordinator::start(view_of(1, &[])).await;
        let router = start_router(Routes::new(view_of(1, &[]), &coordinator.address)).await;
        let mut client = connect(&router).await;

        assert_eq!(
            call(&mut client, &["PING"]).await,
            Frame::Simple("PONG".into())
        );
        assert_eq!(call(&mut client, &["PING", "hi"]).await, bulk("hi"));
        assert_eq!(call(&mut client, &["ECHO", "hi"]).await, bulk("hi"));
        assert_eq!(call(&mut client, &["SELECT", "0"]).await, ok());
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
    async fn reports_what_it_has_been_doing() {
        let cluster = start_cluster(2).await;
        let mut client = connect(&cluster.router).await;
        call(&mut client, &["SET", "name", "Ada"]).await;
        call(&mut client, &["PING"]).await;

        // A second connection that only asks for activity, as
        // `cluster-ctl watch` does, isn't counted as a client.
        let mut watcher = connect(&cluster.router).await;
        let reply = call(&mut watcher, &["CLUSTER", "ACTIVITY", "0"]).await;
        let report = Report::from_frame(&reply).unwrap();
        assert_eq!(report.counter("commands"), 2);
        assert_eq!(report.counter("clients"), 1);
        assert_eq!(report.counter("epoch"), 1);

        // Catching up is an event.
        cluster.routes.offer(view_of(2, &cluster.addresses));
        let reply = call(&mut watcher, &["CLUSTER", "ACTIVITY", "0"]).await;
        let report = Report::from_frame(&reply).unwrap();
        assert_eq!(report.events.last().unwrap().text, "caught up: epoch 1 → 2");
        drop(client);
    }

    #[tokio::test]
    async fn errors_are_passed_back_to_the_client() {
        let cluster = start_cluster(3).await;
        let mut client = connect(&cluster.router).await;

        // Caught by the router itself.
        assert_eq!(
            call(&mut client, &["FLY"]).await,
            Frame::Error("ERR unknown command 'FLY'".into())
        );
        assert_eq!(
            call(&mut client, &["CLUSTER", "VIEW"]).await,
            Frame::Error("ERR a router only answers CLUSTER ACTIVITY".into())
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
    async fn an_unreachable_node_still_in_the_ring_gives_an_error_not_a_hang() {
        let dead = vec![dead_address().await];
        let coordinator = FakeCoordinator::start(view_of(1, &dead)).await;
        let router = start_router(Routes::new(view_of(1, &dead), &coordinator.address)).await;
        let mut client = connect(&router).await;

        let Frame::Error(message) = call(&mut client, &["GET", "k"]).await else {
            panic!("expected an error");
        };
        assert!(message.starts_with("ERR cannot reach node"), "{message}");
    }

    /// The main case: a node leaves the ring, the nodes and coordinator move
    /// to epoch 2, and the router is still at epoch 1.
    #[tokio::test]
    async fn a_stale_router_catches_up_when_refused() {
        let cluster = start_cluster(3).await;
        let old = view_of(1, &cluster.addresses);
        let new = view_of(2, &cluster.addresses[..2]);
        for node in &cluster.nodes {
            node.set_view(new.clone()).unwrap();
        }
        cluster.coordinator.set(new.clone());

        // The router thinks the third node owns this key, but it no longer does.
        let key = key_owned_by(&old, &cluster.addresses[2]);
        let mut client = connect(&cluster.router).await;
        assert_eq!(call(&mut client, &["SET", &key, "v"]).await, ok());
        assert_eq!(cluster.routes.current().epoch, 2);

        // It landed on the key's new owner.
        let owner = new.ring.owner(key.as_bytes()).unwrap();
        assert_eq!(
            call(&mut connect(owner).await, &["GET", &key]).await,
            bulk("v")
        );
        assert_eq!(call(&mut client, &["GET", &key]).await, bulk("v"));
    }

    /// The nodes are already at epoch 2 but the coordinator hasn't said so
    /// yet. The router catches up from the node that refused it.
    #[tokio::test]
    async fn catches_up_from_the_node_even_if_the_coordinator_is_behind() {
        let cluster = start_cluster(3).await;
        let old = view_of(1, &cluster.addresses);
        let new = view_of(2, &cluster.addresses[..2]);
        for node in &cluster.nodes {
            node.set_view(new.clone()).unwrap();
        }

        let key = key_owned_by(&old, &cluster.addresses[2]);
        let mut client = connect(&cluster.router).await;
        assert_eq!(call(&mut client, &["SET", &key, "v"]).await, ok());
        assert_eq!(cluster.routes.current().epoch, 2);
        let owner = new.ring.owner(key.as_bytes()).unwrap();
        assert_eq!(
            call(&mut connect(owner).await, &["GET", &key]).await,
            bulk("v")
        );
    }

    /// The router is ahead of a node (the node hasn't installed the new view
    /// yet): the router waits and retries until the node catches up.
    #[tokio::test]
    async fn retries_a_node_that_is_behind_until_it_catches_up() {
        let cluster = start_cluster(3).await;
        let (extra_listener, extra) = free_listener().await;
        let extra_node = Node::new(&extra); // epoch 0: owns nothing yet
        tokio::spawn(server::run(extra_listener, extra_node.clone()));

        let mut everyone = cluster.addresses.clone();
        everyone.push(extra.clone());
        let new = view_of(2, &everyone);
        cluster.coordinator.set(new.clone());
        for node in &cluster.nodes {
            node.set_view(new.clone()).unwrap();
        }
        let key = key_owned_by(&new, &extra);
        // The router (at epoch 1) asks the key's old owner, which refuses and
        // names the extra node. The router catches up to epoch 2 and asks the
        // extra node, which refuses (it's at epoch 0) until this runs.
        let late = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            extra_node.set_view(new).unwrap();
        });

        let mut client = connect(&cluster.router).await;
        let started = Instant::now();
        assert_eq!(call(&mut client, &["SET", &key, "v"]).await, ok());
        assert!(started.elapsed() >= Duration::from_millis(100));
        late.await.unwrap();
    }

    /// Starts a proxy to `target` that holds back everything coming back by
    /// `delay`; returns its address.
    async fn start_slow_link(target: String, delay: Duration) -> String {
        let (listener, address) = free_listener().await;
        tokio::spawn(async move {
            loop {
                let (client, _) = listener.accept().await.unwrap();
                let target = target.clone();
                tokio::spawn(async move {
                    let node = TcpStream::connect(&target).await.unwrap();
                    let (mut client_read, mut client_write) = client.into_split();
                    let (mut node_read, mut node_write) = node.into_split();
                    tokio::spawn(async move {
                        tokio::io::copy(&mut client_read, &mut node_write).await
                    });
                    let mut buffer = vec![0u8; 64 * 1024];
                    loop {
                        use tokio::io::{AsyncReadExt, AsyncWriteExt};
                        let n = match node_read.read(&mut buffer).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        tokio::time::sleep(delay).await;
                        if client_write.write_all(&buffer[..n]).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        address
    }

    /// A router that was paused (SIGSTOP) holding a command wakes up with an
    /// old view, and the first refusal comes after more than its patience
    /// has gone by. That time was not spent being refused, so it still
    /// catches up and retries. Here a slow link in front of a removed node
    /// makes that refusal late, as a pause would.
    #[tokio::test]
    async fn a_late_refusal_still_gets_a_retry() {
        let (real_listener, real) = free_listener().await;
        let patience = Duration::from_millis(300);
        let slow = start_slow_link(real, patience * 2).await;
        let (mut addresses, mut nodes) = start_nodes(2).await;
        let leaving = Node::new(&slow);
        tokio::spawn(server::run(real_listener, leaving.clone()));
        let old = view_of(1, &[addresses.clone(), vec![slow.clone()]].concat());
        let new = view_of(2, &addresses);
        nodes.push(leaving);
        addresses.push(slow.clone());
        for node in &nodes {
            node.set_view(new.clone()).unwrap();
        }
        let coordinator = FakeCoordinator::start(new.clone()).await;
        let routes = Routes::with_patience(old.clone(), &coordinator.address, patience);
        let router = start_router(routes.clone()).await;

        let key = key_owned_by(&old, &slow);
        let mut client = connect(&router).await;
        assert_eq!(call(&mut client, &["SET", &key, "v"]).await, ok());
        assert_eq!(routes.current().epoch, 2);
    }

    /// Many clients refused at the same moment: they all catch up, and none
    /// of them needs the coordinator to do it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn catching_up_does_not_load_the_coordinator() {
        let cluster = start_cluster(3).await;
        let old = view_of(1, &cluster.addresses);
        let new = view_of(2, &cluster.addresses[..2]);
        for node in &cluster.nodes {
            node.set_view(new.clone()).unwrap();
        }
        cluster.coordinator.set(new);

        let moving: Vec<String> = (0..)
            .map(|i| format!("key:{i}"))
            .filter(|key| old.ring.owner(key.as_bytes()) == Some(&cluster.addresses[2]))
            .take(50)
            .collect();
        let mut clients = Vec::new();
        for key in moving {
            let router = cluster.router.clone();
            clients.push(tokio::spawn(async move {
                let mut client = connect(&router).await;
                call(&mut client, &["SET", &key, "v"]).await
            }));
        }
        for client in clients {
            assert_eq!(client.await.unwrap(), ok());
        }
        assert_eq!(cluster.routes.current().epoch, 2);
        assert_eq!(cluster.coordinator.asked.load(AtomicOrdering::SeqCst), 0);
    }

    /// When the router does need the coordinator (here: the ring is empty,
    /// so every command makes it check whether nodes have joined since), it
    /// reuses one connection. A new connection per question used up every
    /// free local port under redis-benchmark.
    #[tokio::test]
    async fn the_coordinator_is_asked_over_one_connection() {
        let coordinator = FakeCoordinator::start(view_of(1, &[])).await;
        let router = start_router(Routes::new(view_of(1, &[]), &coordinator.address)).await;
        let mut client = connect(&router).await;
        for _ in 0..20 {
            call(&mut client, &["GET", "k"]).await;
        }
        assert_eq!(coordinator.asked.load(AtomicOrdering::SeqCst), 20);
        assert_eq!(coordinator.connections.load(AtomicOrdering::SeqCst), 1);
    }

    /// A router that started while the cluster was empty notices when nodes
    /// join, without being told.
    #[tokio::test]
    async fn a_router_that_started_empty_finds_new_nodes() {
        let (addresses, _) = start_nodes(2).await;
        let coordinator = FakeCoordinator::start(view_of(0, &[])).await;
        let router = start_router(Routes::new(view_of(0, &[]), &coordinator.address)).await;
        let mut client = connect(&router).await;
        assert_eq!(
            call(&mut client, &["SET", "k", "v"]).await,
            Frame::Error("ERR the cluster has no storage nodes".into())
        );
        coordinator.set(view_of(1, &addresses));
        assert_eq!(call(&mut client, &["SET", "k", "v"]).await, ok());
    }

    #[tokio::test]
    async fn gives_up_if_refusals_never_end() {
        let cluster = start_cluster(2).await;
        // Both nodes now say the other one owns everything... which can't
        // happen in a real cluster, but shows the router doesn't loop forever.
        let (a, b) = (&cluster.addresses[0], &cluster.addresses[1]);
        cluster.nodes[0]
            .set_view(view_of(5, std::slice::from_ref(b)))
            .unwrap();
        cluster.nodes[1]
            .set_view(view_of(5, std::slice::from_ref(a)))
            .unwrap();

        let mut client = connect(&cluster.router).await;
        let started = Instant::now();
        let Frame::Error(message) = call(&mut client, &["SET", "k", "v"]).await else {
            panic!("expected an error");
        };
        assert!(message.starts_with("TRYAGAIN"), "{message}");
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn exists_catches_up_too() {
        let cluster = start_cluster(3).await;
        let mut client = connect(&cluster.router).await;
        let keys: Vec<String> = (0..30).map(|i| format!("k{i}")).collect();
        for key in &keys {
            call(&mut client, &["SET", key, "v"]).await;
        }

        // The third node leaves and the router hasn't heard. (There's no
        // migration in this test, so the third node's keys are simply gone.)
        let new = view_of(2, &cluster.addresses[..2]);
        for node in &cluster.nodes {
            node.set_view(new.clone()).unwrap();
        }
        cluster.coordinator.set(new.clone());
        let surviving = keys
            .iter()
            .filter(|k| {
                view_of(1, &cluster.addresses).ring.owner(k.as_bytes())
                    != Some(&cluster.addresses[2])
            })
            .count();

        let mut words = vec!["EXISTS"];
        words.extend(keys.iter().map(String::as_str));
        assert_eq!(
            call(&mut client, &words).await,
            Frame::Integer(surviving as i64)
        );
        assert_eq!(cluster.routes.current().epoch, 2);
    }

    /// A node that was removed and then shut down: the router can't reach
    /// it, learns that it has left the ring, and goes to the new owner.
    #[tokio::test]
    async fn a_removed_node_that_is_gone_is_routed_around() {
        let (addresses, nodes) = start_nodes(2).await;
        let gone = dead_address().await;
        let mut all = addresses.clone();
        all.push(gone.clone());
        let old = view_of(1, &all);
        // The live nodes and the coordinator are at epoch 2, without it.
        let new = view_of(2, &addresses);
        for node in &nodes {
            node.set_view(new.clone()).unwrap();
        }
        let coordinator = FakeCoordinator::start(new).await;
        let routes = Routes::new(old.clone(), &coordinator.address);
        let router = start_router(routes.clone()).await;

        let key = key_owned_by(&old, &gone);
        let mut client = connect(&router).await;
        assert_eq!(call(&mut client, &["SET", &key, "v"]).await, ok());
        assert_eq!(routes.current().epoch, 2);
    }

    /// Like above, but the connection breaks after the command was sent.
    /// If the node is still in the ring, the router must NOT resend it.
    #[tokio::test]
    async fn a_lost_connection_is_retried_only_if_the_node_left_the_ring() {
        // A "node" that reads one command and hangs up without answering.
        let (listener, flaky) = free_listener().await;
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let mut connection = Connection::new(socket);
                let _ = connection.read_frame().await;
            }
        });
        let (live, _) = start_nodes(1).await;
        let both = view_of(1, &[live[0].clone(), flaky.clone()]);
        let key = key_owned_by(&both, &flaky);

        // Still in the ring: an error, not a retry.
        let coordinator = FakeCoordinator::start(both.clone()).await;
        let router = start_router(Routes::new(both.clone(), &coordinator.address)).await;
        let mut client = connect(&router).await;
        let Frame::Error(message) = call(&mut client, &["RPUSH", &key, "x"]).await else {
            panic!("expected an error");
        };
        assert!(message.starts_with("ERR lost connection"), "{message}");

        // Gone from the ring (the live node knows): retried on the new owner.
        let without = view_of(2, &live);
        let mut admin = connect(&live[0]).await;
        let set = crate::internal::Internal::SetView(without.clone()).to_words();
        assert_eq!(admin.call(set).await.unwrap(), ok());
        coordinator.set(without);
        assert_eq!(
            call(&mut client, &["RPUSH", &key, "x"]).await,
            Frame::Integer(1)
        );
    }

    // ---- While keys move (docs/migration.md) ----

    /// Node S at epoch 1 (alone in the ring, holding `count` keys that move
    /// to D), and D, fresh, both started on the move to epoch 2 = {S, D}.
    async fn moving_to_a_new_node(count: usize) -> (Node, Node, View, Vec<String>) {
        let (addresses, nodes) = start_nodes(1).await;
        let source = nodes[0].clone();
        let (listener, d) = free_listener().await;
        let destination = Node::new(&d);
        tokio::spawn(server::run(listener, destination.clone()));
        let old = view_of(1, &addresses);
        let next = view_of(2, &[addresses[0].clone(), d.clone()]);
        destination.set_view(old).unwrap();
        let moving: Vec<String> = (0..)
            .map(|i| format!("key:{i}"))
            .filter(|key| next.ring.owner(key.as_bytes()) == Some(d.as_str()))
            .take(count)
            .collect();
        for key in &moving {
            source.run(Command::Set {
                key: key.clone().into_bytes(),
                value: b"before".to_vec(),
            });
        }
        source.begin(next.clone()).unwrap();
        destination.begin(next.clone()).unwrap();
        (source, destination, next, moving)
    }

    /// The source has handed its keys over but nobody has told the router
    /// (still at epoch 1): it follows the source's ASK to the new owner.
    #[tokio::test]
    async fn follows_ask_to_the_key_that_has_left() {
        let (source, destination, _, moving) = moving_to_a_new_node(20).await;
        assert_eq!(source.migrate(2).await, Ok(20));
        let coordinator = FakeCoordinator::start(view_of(1, &[source.id().into()])).await;
        let routes = Routes::new(view_of(1, &[source.id().into()]), &coordinator.address);
        let mut client = connect(&start_router(routes.clone()).await).await;

        for key in &moving {
            assert_eq!(call(&mut client, &["GET", key]).await, bulk("before"));
            assert_eq!(call(&mut client, &["SET", key, "after"]).await, ok());
        }
        // The writes landed on the new owner, and the router's view hasn't
        // changed: ASK is a one-off, not a new ring.
        for key in &moving {
            let get = Command::Get {
                key: key.clone().into_bytes(),
            };
            assert_eq!(destination.run(get), bulk("after"));
        }
        assert_eq!(routes.current().epoch, 1);
        let mut words = vec!["EXISTS"];
        words.extend(moving.iter().map(String::as_str));
        assert_eq!(call(&mut client, &words).await, Frame::Integer(20));
    }

    /// The new owner says TRYAGAIN until the key arrives; the router waits
    /// rather than failing. (Here the router already has epoch 2, which a
    /// real router can't have this early, so that it goes straight to the
    /// new owner before the keys are there.)
    #[tokio::test]
    async fn waits_for_a_key_that_is_on_its_way() {
        let (source, _, next, moving) = moving_to_a_new_node(5).await;
        let coordinator = FakeCoordinator::start(next.clone()).await;
        let router = start_router(Routes::new(next, &coordinator.address)).await;
        let late = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            source.migrate(2).await
        });

        let mut client = connect(&router).await;
        let started = Instant::now();
        assert_eq!(
            call(&mut client, &["GET", &moving[0]]).await,
            bulk("before")
        );
        assert!(started.elapsed() >= Duration::from_millis(100));
        assert_eq!(late.await.unwrap(), Ok(5));
    }

    /// If the connection breaks after following an ASK, the command may have
    /// run, so it must not be sent again: the client gets an error.
    #[tokio::test]
    async fn a_command_sent_after_ask_is_never_resent() {
        // A "node" that counts the commands it reads and hangs up after each.
        let (listener, flaky) = free_listener().await;
        let received = Arc::new(AtomicUsize::new(0));
        let counter = received.clone();
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let mut connection = Connection::new(socket);
                if let Ok(Some(_)) = connection.read_frame().await {
                    counter.fetch_add(1, AtomicOrdering::SeqCst);
                }
            }
        });
        // A "node" that sends everything to the flaky one with ASK.
        let (listener, asker) = free_listener().await;
        let redirect = flaky.clone();
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let redirect = redirect.clone();
                tokio::spawn(async move {
                    let mut connection = Connection::new(socket);
                    while let Ok(Some(_)) = connection.read_frame().await {
                        let ask = Refusal::Ask(redirect.clone()).to_frame();
                        connection.write_frame(&ask).await.unwrap();
                    }
                });
            }
        });

        let only = view_of(1, &[asker]);
        let coordinator = FakeCoordinator::start(only.clone()).await;
        let router = start_router(Routes::new(only, &coordinator.address)).await;
        let mut client = connect(&router).await;
        let Frame::Error(message) = call(&mut client, &["RPUSH", "q", "x"]).await else {
            panic!("expected an error");
        };
        assert!(message.starts_with("ERR lost connection"), "{message}");
        assert_eq!(received.load(AtomicOrdering::SeqCst), 1);
    }
}

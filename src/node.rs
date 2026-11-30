//! A storage node's state: its data and its view of the ring.
//!
//! Routers can be wrong about who owns a key, so the node checks for itself:
//! it runs a command only if its own view says it owns the command's key, and
//! otherwise refuses with a `MOVED` error.
//!
//! The data and the view sit behind ONE lock, and each command holds it from
//! the ownership check until it has finished. So a command and a change of
//! view can never overlap: every command runs entirely under one view, and
//! a node never answers for a key after its view says the key is gone.

use crate::command::Command;
use crate::db::Db;
use crate::execute::execute;
use crate::frame::Frame;
use crate::internal::Internal;
use crate::status::NodeInfo;
use crate::view::View;
use std::cmp::Ordering;
use std::sync::{Arc, Mutex};

/// A handle to one node's state. Cloning it is cheap: every clone (one per
/// connected client) points at the same state.
#[derive(Clone)]
pub struct Node {
    /// The node's name in the ring: the `host:port` it was started with.
    id: Arc<str>,
    state: Arc<Mutex<State>>,
}

struct State {
    view: View,
    db: Db,
}

/// A node's answer to a command for a key it doesn't own:
/// `-MOVED <epoch> <owner>`, where `epoch` is the node's own epoch and `owner`
/// is who owns the key under that epoch (left out if the ring is empty).
#[derive(Debug, Clone, PartialEq)]
pub struct Moved {
    pub epoch: u64,
    pub owner: Option<String>,
}

impl Moved {
    pub fn to_frame(&self) -> Frame {
        match &self.owner {
            Some(owner) => Frame::Error(format!("MOVED {} {owner}", self.epoch)),
            None => Frame::Error(format!("MOVED {}", self.epoch)),
        }
    }

    /// Recognises a `MOVED` reply. Any other reply gives `None`.
    pub fn from_frame(frame: &Frame) -> Option<Moved> {
        let Frame::Error(message) = frame else {
            return None;
        };
        let mut words = message.split(' ');
        if words.next() != Some("MOVED") {
            return None;
        }
        let epoch = words.next()?.parse().ok()?;
        let owner = words.next().map(str::to_string);
        if words.next().is_some() {
            return None;
        }
        Some(Moved { epoch, owner })
    }
}

impl Node {
    /// A node with no data and no view (epoch 0), so it owns nothing until
    /// the coordinator tells it otherwise.
    pub fn new(id: impl Into<String>) -> Node {
        Node {
            id: id.into().into(),
            state: Arc::new(Mutex::new(State {
                view: View::empty(),
                db: Db::default(),
            })),
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn view(&self) -> View {
        self.state.lock().unwrap().view.clone()
    }

    /// Runs a client command, unless one of its keys isn't ours.
    pub fn run(&self, command: Command) -> Frame {
        let mut state = self.state.lock().unwrap();

        let keys: Vec<&[u8]> = match &command {
            // We refuse the whole EXISTS if any key isn't ours, so that its
            // count is from one instant on one node. (The router splits EXISTS
            // by owner, so this only happens when the router is behind.)
            Command::Exists { keys } => keys.iter().map(Vec::as_slice).collect(),
            // PING and SELECT have no key, so they're never refused.
            other => other.key().into_iter().collect(),
        };
        for key in keys {
            if let Some(moved) = self.refusal(&state.view, key) {
                return moved.to_frame();
            }
        }

        execute(command, &mut state.db)
    }

    /// Why we won't serve `key` under `view`, or `None` if we own it.
    fn refusal(&self, view: &View, key: &[u8]) -> Option<Moved> {
        match view.ring.owner(key) {
            Some(owner) if owner == &*self.id => None,
            owner => Some(Moved {
                epoch: view.epoch,
                owner: owner.map(str::to_string),
            }),
        }
    }

    /// Runs one of the commands our own processes send (see `internal.rs`).
    pub fn run_internal(&self, command: Internal) -> Frame {
        match command {
            Internal::MyId => Frame::Bulk(self.id.as_bytes().to_vec()),
            Internal::View => self.view().to_frame(),
            Internal::SetView(view) => match self.set_view(view) {
                Ok(()) => Frame::Simple("OK".into()),
                Err(message) => Frame::Error(message),
            },
            Internal::Info => self.info().to_frame(),
            Internal::Status => {
                Frame::Error("ERR this is a storage node: ask the coordinator for STATUS".into())
            }
        }
    }

    pub fn info(&self) -> NodeInfo {
        let state = self.state.lock().unwrap();
        NodeInfo {
            keys: state.db.key_count() as u64,
        }
    }

    /// Installs a newer view. Views only ever move forward: an older one is
    /// refused, and the same one again is accepted (so a retry is harmless).
    pub fn set_view(&self, view: View) -> Result<(), String> {
        let mut state = self.state.lock().unwrap();
        match view.epoch.cmp(&state.view.epoch) {
            Ordering::Less => Err(format!(
                "ERR stale view: epoch {} is older than this node's epoch {}",
                view.epoch, state.view.epoch
            )),
            Ordering::Equal if view != state.view => Err(format!(
                "ERR this node already has a different view for epoch {}",
                view.epoch
            )),
            Ordering::Equal => Ok(()),
            Ordering::Greater => {
                state.view = view;
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ring::Ring;

    const ME: &str = "127.0.0.1:7001";
    const OTHER: &str = "127.0.0.1:7002";

    fn bytes(text: &str) -> Vec<u8> {
        text.as_bytes().to_vec()
    }

    fn get(key: &str) -> Command {
        Command::Get { key: bytes(key) }
    }

    fn set(key: &str, value: &str) -> Command {
        Command::Set {
            key: bytes(key),
            value: bytes(value),
        }
    }

    fn view(epoch: u64, nodes: &[&str]) -> View {
        View {
            epoch,
            ring: Ring::new(nodes.iter().copied(), 20),
        }
    }

    /// A key that `owner` owns under `view`.
    fn key_owned_by(view: &View, owner: &str) -> String {
        (0..)
            .map(|i| format!("key:{i}"))
            .find(|key| view.ring.owner(key.as_bytes()) == Some(owner))
            .unwrap()
    }

    fn ok() -> Frame {
        Frame::Simple("OK".into())
    }

    fn moved(epoch: u64, owner: Option<&str>) -> Frame {
        Moved {
            epoch,
            owner: owner.map(str::to_string),
        }
        .to_frame()
    }

    #[test]
    fn a_new_node_owns_nothing_but_still_answers_ping() {
        let node = Node::new(ME);
        assert_eq!(node.run(get("k")), moved(0, None));
        assert_eq!(node.run(set("k", "v")), moved(0, None));
        assert_eq!(node.run(Command::Ping(None)), Frame::Simple("PONG".into()));
        assert_eq!(node.run(Command::Select { index: 0 }), ok());
    }

    #[test]
    fn serves_its_own_keys_and_refuses_the_others() {
        let node = Node::new(ME);
        let view = view(1, &[ME, OTHER]);
        node.set_view(view.clone()).unwrap();
        let mine = key_owned_by(&view, ME);
        let theirs = key_owned_by(&view, OTHER);

        assert_eq!(node.run(set(&mine, "v")), ok());
        assert_eq!(node.run(get(&mine)), Frame::Bulk(bytes("v")));
        assert_eq!(node.run(set(&theirs, "v")), moved(1, Some(OTHER)));
        assert_eq!(node.run(get(&theirs)), moved(1, Some(OTHER)));
    }

    #[test]
    fn exists_is_refused_if_any_key_is_not_ours() {
        let node = Node::new(ME);
        let view = view(1, &[ME, OTHER]);
        node.set_view(view.clone()).unwrap();
        let mine = bytes(&key_owned_by(&view, ME));
        let theirs = bytes(&key_owned_by(&view, OTHER));
        node.run(Command::Set {
            key: mine.clone(),
            value: bytes("v"),
        });

        let both = Command::Exists {
            keys: vec![mine.clone(), theirs],
        };
        assert_eq!(node.run(both), moved(1, Some(OTHER)));
        let only_mine = Command::Exists {
            keys: vec![mine.clone(), mine],
        };
        assert_eq!(node.run(only_mine), Frame::Integer(2));
    }

    #[test]
    fn a_key_given_away_by_a_new_view_is_refused_at_once() {
        let node = Node::new(ME);
        let old = view(1, &[ME]);
        node.set_view(old).unwrap();
        let new = view(2, &[ME, OTHER]);
        let moving = key_owned_by(&new, OTHER);
        node.run(set(&moving, "v"));

        node.set_view(new).unwrap();
        assert_eq!(node.run(get(&moving)), moved(2, Some(OTHER)));
    }

    #[test]
    fn views_only_move_forward() {
        let node = Node::new(ME);
        node.set_view(view(2, &[ME])).unwrap();

        // The same view again is fine (a harmless retry).
        assert_eq!(node.set_view(view(2, &[ME])), Ok(()));
        // An older view, or a different view with the same epoch, is refused.
        assert!(node.set_view(view(1, &[ME, OTHER])).is_err());
        assert!(node.set_view(view(2, &[ME, OTHER])).is_err());
        assert_eq!(node.view(), view(2, &[ME]));

        node.set_view(view(3, &[ME, OTHER])).unwrap();
        assert_eq!(node.view(), view(3, &[ME, OTHER]));
    }

    #[test]
    fn answers_internal_commands() {
        let node = Node::new(ME);
        assert_eq!(node.run_internal(Internal::MyId), Frame::Bulk(bytes(ME)));
        assert_eq!(node.run_internal(Internal::SetView(view(1, &[ME]))), ok());
        assert_eq!(node.run_internal(Internal::View), view(1, &[ME]).to_frame());
        node.run(set("k", "v"));
        assert_eq!(
            node.run_internal(Internal::Info),
            NodeInfo { keys: 1 }.to_frame()
        );
        assert!(matches!(
            node.run_internal(Internal::Status),
            Frame::Error(_)
        ));
        assert!(matches!(
            node.run_internal(Internal::SetView(view(0, &[]))),
            Frame::Error(_)
        ));
    }

    #[test]
    fn clones_share_the_same_state() {
        // Each client task gets its own clone, and they must all see one node.
        let node = Node::new(ME);
        node.set_view(view(1, &[ME])).unwrap();
        let other_client = node.clone();
        other_client.run(set("name", "Ada"));
        assert_eq!(node.run(get("name")), Frame::Bulk(bytes("Ada")));
    }

    #[test]
    fn moved_replies_can_be_read_back() {
        for owner in [Some(OTHER), None] {
            let frame = moved(4, owner);
            assert_eq!(
                Moved::from_frame(&frame),
                Some(Moved {
                    epoch: 4,
                    owner: owner.map(str::to_string)
                })
            );
        }
        assert_eq!(Moved::from_frame(&Frame::Error("ERR nope".into())), None);
        assert_eq!(Moved::from_frame(&Frame::Error("MOVED x".into())), None);
        assert_eq!(Moved::from_frame(&Frame::Simple("MOVED 1".into())), None);
    }
}

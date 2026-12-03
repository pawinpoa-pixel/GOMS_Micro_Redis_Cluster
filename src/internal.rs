//! Commands our own processes send each other (never clients).
//!
//! They all start with the word `CLUSTER`, so a server can tell them apart
//! from client commands. Routers never forward them: a router answers
//! `CLUSTER ACTIVITY` and `CLUSTER VIEW` itself, and refuses the rest.

use crate::command::{CommandError, into_words};
use crate::frame::Frame;
use crate::migration::Import;
use crate::view::View;

#[derive(Debug, PartialEq)]
pub enum Internal {
    /// `CLUSTER MYID`: which name the node goes by in the ring.
    MyId,
    /// `CLUSTER VIEW`: the epoch and ring the process currently believes in.
    View,
    /// `CLUSTER SETVIEW epoch vnodes node...`: the coordinator telling a node
    /// about a new view.
    SetView(View),
    /// `CLUSTER INFO`: a storage node's numbers, such as how many keys it
    /// holds (see `status.rs`).
    Info,
    /// `CLUSTER STATUS`: cluster-ctl asking the coordinator for the state of
    /// the whole cluster (see `status.rs`).
    Status,
    /// `CLUSTER ADDNODE host:port`: cluster-ctl asking the coordinator to
    /// add a fresh storage node. Answered once the change has finished.
    AddNode(String),
    /// `CLUSTER REMOVENODE host:port`: cluster-ctl asking the coordinator to
    /// take a storage node out. Answered once the node serves nothing and
    /// owes no replies.
    RemoveNode(String),
    /// `CLUSTER BEGIN epoch vnodes node...`: the coordinator telling a node
    /// to start the transition to this (next) view.
    Begin(View),
    /// `CLUSTER MIGRATE epoch`: the coordinator telling a node to send away
    /// every key it loses in the change to `epoch`. Answered once it has,
    /// with how many keys it sent.
    Migrate(u64),
    /// `CLUSTER IMPORT source below [key value]...`: a node handing keys to
    /// the node that is taking them over (see `migration.rs`).
    Import(Import),
    /// `CLUSTER ACTIVITY since`: what the process has been doing, for
    /// `cluster-ctl watch` (see `activity.rs`). Every process answers it.
    Activity(u64),
    /// `CLUSTER ROUTER host:port`: a router telling the coordinator it
    /// exists, so that `cluster-ctl watch` can find it.
    Router(String),
    /// `CLUSTER ROUTERS`: the routers the coordinator has heard from.
    Routers,
}

/// Whether `frame` is one of our internal commands.
pub fn is_internal(frame: &Frame) -> bool {
    match frame {
        Frame::Array(items) => {
            matches!(items.first(), Some(Frame::Bulk(word)) if word.eq_ignore_ascii_case(b"CLUSTER"))
        }
        _ => false,
    }
}

impl Internal {
    pub fn from_frame(frame: Frame) -> Result<Internal, CommandError> {
        let words = into_words(frame)?;
        let subcommand = words.get(1).map(|word| word.to_ascii_uppercase());
        match (subcommand.as_deref(), &words[2.min(words.len())..]) {
            (Some(b"MYID"), []) => Ok(Internal::MyId),
            (Some(b"VIEW"), []) => Ok(Internal::View),
            (Some(b"INFO"), []) => Ok(Internal::Info),
            (Some(b"STATUS"), []) => Ok(Internal::Status),
            (Some(b"ROUTERS"), []) => Ok(Internal::Routers),
            (Some(b"ACTIVITY"), [since]) => std::str::from_utf8(since)
                .ok()
                .and_then(|since| since.parse().ok())
                .map(Internal::Activity)
                .ok_or_else(|| CommandError::new("ERR the event number is not a number")),
            (Some(b"ROUTER"), [router]) => String::from_utf8(router.clone())
                .map(Internal::Router)
                .map_err(|_| CommandError::new("ERR the router address is not text")),
            (Some(b"MIGRATE"), [epoch]) => std::str::from_utf8(epoch)
                .ok()
                .and_then(|epoch| epoch.parse().ok())
                .map(Internal::Migrate)
                .ok_or_else(|| CommandError::new("ERR the epoch is not a number")),
            (Some(b"SETVIEW"), view) => View::from_words(view)
                .map(Internal::SetView)
                .map_err(|e| CommandError::new(format!("ERR bad view: {e}"))),
            (Some(b"BEGIN"), view) => View::from_words(view)
                .map(Internal::Begin)
                .map_err(|e| CommandError::new(format!("ERR bad view: {e}"))),
            (Some(b"ADDNODE"), [node]) => String::from_utf8(node.clone())
                .map(Internal::AddNode)
                .map_err(|_| CommandError::new("ERR the node address is not text")),
            (Some(b"REMOVENODE"), [node]) => String::from_utf8(node.clone())
                .map(Internal::RemoveNode)
                .map_err(|_| CommandError::new("ERR the node address is not text")),
            (Some(b"IMPORT"), import) => Import::from_words(import)
                .map(Internal::Import)
                .map_err(|e| CommandError::new(format!("ERR bad import: {e}"))),
            _ => Err(CommandError::new(format!(
                "ERR unknown cluster command '{}'",
                String::from_utf8_lossy(&words[1..].join(&b' '))
            ))),
        }
    }

    /// The words to send for this command.
    pub fn to_words(&self) -> Vec<Vec<u8>> {
        let mut words = vec![b"CLUSTER".to_vec()];
        match self {
            Internal::MyId => words.push(b"MYID".to_vec()),
            Internal::View => words.push(b"VIEW".to_vec()),
            Internal::Info => words.push(b"INFO".to_vec()),
            Internal::Status => words.push(b"STATUS".to_vec()),
            Internal::Migrate(epoch) => {
                words.push(b"MIGRATE".to_vec());
                words.push(epoch.to_string().into_bytes());
            }
            Internal::SetView(view) => {
                words.push(b"SETVIEW".to_vec());
                words.extend(view.to_words());
            }
            Internal::Begin(view) => {
                words.push(b"BEGIN".to_vec());
                words.extend(view.to_words());
            }
            Internal::AddNode(node) => {
                words.push(b"ADDNODE".to_vec());
                words.push(node.as_bytes().to_vec());
            }
            Internal::RemoveNode(node) => {
                words.push(b"REMOVENODE".to_vec());
                words.push(node.as_bytes().to_vec());
            }
            Internal::Import(import) => {
                words.push(b"IMPORT".to_vec());
                words.extend(import.to_words());
            }
            Internal::Activity(since) => {
                words.push(b"ACTIVITY".to_vec());
                words.push(since.to_string().into_bytes());
            }
            Internal::Router(router) => {
                words.push(b"ROUTER".to_vec());
                words.push(router.as_bytes().to_vec());
            }
            Internal::Routers => words.push(b"ROUTERS".to_vec()),
        }
        words
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ring::Ring;

    fn frame(words: &[&str]) -> Frame {
        Frame::Array(
            words
                .iter()
                .map(|w| Frame::Bulk(w.as_bytes().to_vec()))
                .collect(),
        )
    }

    fn parse(words: &[&str]) -> Result<Internal, CommandError> {
        Internal::from_frame(frame(words))
    }

    #[test]
    fn recognises_internal_commands() {
        assert!(is_internal(&frame(&["CLUSTER", "VIEW"])));
        assert!(is_internal(&frame(&["cluster", "view"])));
        assert!(!is_internal(&frame(&["GET", "cluster"])));
        assert!(!is_internal(&frame(&[])));
    }

    #[test]
    fn parses_each_command() {
        assert_eq!(parse(&["CLUSTER", "MYID"]), Ok(Internal::MyId));
        assert_eq!(parse(&["cluster", "view"]), Ok(Internal::View));
        assert_eq!(
            parse(&["CLUSTER", "SETVIEW", "3", "10", "a:1", "b:2"]),
            Ok(Internal::SetView(View {
                epoch: 3,
                ring: Ring::new(["a:1", "b:2"], 10)
            }))
        );
    }

    #[test]
    fn to_words_is_what_from_frame_reads() {
        let view = View {
            epoch: 2,
            ring: Ring::new(["a:1"], 5),
        };
        let import = Import {
            source: "a:1".into(),
            below: crate::migration::Cursor::Below(7),
            entries: vec![(b"k".to_vec(), crate::db::Value::String(b"v".to_vec()))],
        };
        let commands = [
            Internal::MyId,
            Internal::View,
            Internal::SetView(view.clone()),
            Internal::Info,
            Internal::Status,
            Internal::AddNode("b:2".into()),
            Internal::RemoveNode("b:2".into()),
            Internal::Begin(view),
            Internal::Migrate(2),
            Internal::Import(import),
            Internal::Activity(42),
            Internal::Router("r:1".into()),
            Internal::Routers,
        ];
        for command in commands {
            let words = command.to_words();
            let frame = Frame::Array(words.into_iter().map(Frame::Bulk).collect());
            assert_eq!(Internal::from_frame(frame), Ok(command));
        }
    }

    #[test]
    fn rejects_unknown_and_malformed_commands() {
        assert!(parse(&["CLUSTER"]).is_err());
        assert!(parse(&["CLUSTER", "FLY"]).is_err());
        assert!(parse(&["CLUSTER", "VIEW", "extra"]).is_err());
        assert!(parse(&["CLUSTER", "SETVIEW", "x", "10"]).is_err());
        assert!(parse(&["CLUSTER", "ADDNODE"]).is_err());
        assert!(parse(&["CLUSTER", "MIGRATE"]).is_err());
        assert!(parse(&["CLUSTER", "MIGRATE", "now"]).is_err());
        assert!(parse(&["CLUSTER", "IMPORT", "a:1"]).is_err());
    }
}

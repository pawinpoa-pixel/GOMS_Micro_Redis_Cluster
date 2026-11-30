//! Commands our own processes send each other (never clients).
//!
//! They all start with the word `CLUSTER`, so a server can tell them apart
//! from client commands. Routers never forward them: a client that sends one
//! to a router just gets "unknown command".

use crate::command::{CommandError, into_words};
use crate::frame::Frame;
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
            (Some(b"SETVIEW"), view) => View::from_words(view)
                .map(Internal::SetView)
                .map_err(|e| CommandError::new(format!("ERR bad view: {e}"))),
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
            Internal::SetView(view) => {
                words.push(b"SETVIEW".to_vec());
                words.extend(view.to_words());
            }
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
        let set_view = Internal::SetView(View {
            epoch: 2,
            ring: Ring::new(["a:1"], 5),
        });
        let commands = [
            Internal::MyId,
            Internal::View,
            set_view,
            Internal::Info,
            Internal::Status,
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
    }
}

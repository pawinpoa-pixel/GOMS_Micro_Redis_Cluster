//! A *view* of the cluster: a ring plus the epoch (version number) it belongs to.
//!
//! The coordinator holds the authoritative view. Every storage node and every
//! router holds its own copy, which may be behind. Each membership change makes
//! a new ring with a higher epoch, so comparing epochs tells two parties whose
//! copy is newer without comparing the rings themselves.

use crate::client::Client;
use crate::frame::Frame;
use crate::ring::Ring;
use std::io;
use std::time::Duration;

#[derive(Debug, Clone, PartialEq)]
pub struct View {
    /// Starts at 1 for the cluster's first ring and goes up by one per change.
    /// 0 means "no ring yet": a freshly started node has this view.
    pub epoch: u64,
    pub ring: Ring,
}

impl View {
    /// The view of a node that hasn't been told anything: no ring, so it owns no keys.
    pub fn empty() -> View {
        View {
            epoch: 0,
            ring: Ring::new(Vec::<String>::new(), 1),
        }
    }

    /// The view as words to send over the network: `epoch vnodes node...`.
    ///
    /// The ring's points aren't sent: anyone can rebuild them from the nodes
    /// and the number of virtual nodes (see `ring.rs`).
    pub fn to_words(&self) -> Vec<Vec<u8>> {
        let mut words = vec![
            self.epoch.to_string().into_bytes(),
            self.ring.vnodes().to_string().into_bytes(),
        ];
        words.extend(self.ring.nodes().map(|node| node.as_bytes().to_vec()));
        words
    }

    /// Reads back what `to_words` wrote.
    pub fn from_words(words: &[Vec<u8>]) -> Result<View, String> {
        let [epoch, vnodes, nodes @ ..] = words else {
            return Err("a view needs an epoch and a vnode count".into());
        };
        let epoch: u64 = number(epoch).ok_or("the epoch is not a number")?;
        let vnodes: u32 = number(vnodes).ok_or("the vnode count is not a number")?;
        if vnodes == 0 {
            return Err("the vnode count must be at least 1".into());
        }
        let nodes = nodes
            .iter()
            .map(|node| String::from_utf8(node.clone()).map_err(|_| "a node address is not text"))
            .collect::<Result<Vec<String>, _>>()?;
        Ok(View {
            epoch,
            ring: Ring::new(nodes, vnodes),
        })
    }

    /// The view as a reply frame: an array of bulk strings.
    pub fn to_frame(&self) -> Frame {
        Frame::Array(self.to_words().into_iter().map(Frame::Bulk).collect())
    }

    /// Reads back what `to_frame` wrote.
    pub fn from_frame(frame: Frame) -> Result<View, String> {
        let Frame::Array(items) = frame else {
            return Err(format!("expected a view, got {frame:?}"));
        };
        let words = items
            .into_iter()
            .map(|item| match item {
                Frame::Bulk(word) => Ok(word),
                other => Err(format!("expected a view, got {other:?}")),
            })
            .collect::<Result<Vec<_>, _>>()?;
        View::from_words(&words)
    }
}

/// Asks the process at `address` (the coordinator, or a storage node) for its view.
pub async fn fetch(address: &str) -> io::Result<View> {
    let mut client = Client::connect(address).await?;
    let reply = client
        .call_within(Duration::from_secs(2), ["CLUSTER", "VIEW"])
        .await?;
    View::from_frame(reply).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn number<T: std::str::FromStr>(word: &[u8]) -> Option<T> {
    std::str::from_utf8(word).ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(items: &[&str]) -> Vec<Vec<u8>> {
        items.iter().map(|item| item.as_bytes().to_vec()).collect()
    }

    #[test]
    fn a_view_survives_the_round_trip() {
        let view = View {
            epoch: 7,
            ring: Ring::new(["127.0.0.1:7002", "127.0.0.1:7001"], 64),
        };
        assert_eq!(
            view.to_words(),
            words(&["7", "64", "127.0.0.1:7001", "127.0.0.1:7002"])
        );
        assert_eq!(View::from_words(&view.to_words()), Ok(view.clone()));
        assert_eq!(View::from_frame(view.to_frame()), Ok(view));
    }

    #[test]
    fn the_empty_view_survives_the_round_trip() {
        let empty = View::empty();
        assert_eq!(View::from_words(&empty.to_words()), Ok(empty));
    }

    #[test]
    fn bad_views_are_rejected() {
        assert!(View::from_words(&words(&["1"])).is_err());
        assert!(View::from_words(&words(&["one", "10", "a:1"])).is_err());
        assert!(View::from_words(&words(&["-1", "10", "a:1"])).is_err());
        assert!(View::from_words(&words(&["1", "0", "a:1"])).is_err());
        assert!(View::from_frame(Frame::Error("ERR nope".into())).is_err());
    }
}

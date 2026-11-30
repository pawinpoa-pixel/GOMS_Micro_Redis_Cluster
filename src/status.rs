//! What `cluster-ctl status` shows, and how it travels.
//!
//! cluster-ctl sends `CLUSTER STATUS` to the coordinator. The coordinator
//! asks each storage node for its `CLUSTER INFO` and answers with a `Status`.

use crate::frame::Frame;
use std::fmt;

/// A storage node's answer to `CLUSTER INFO`: `*2 $4 keys :<count>`.
///
/// It's a list of name/value pairs so that later stages can add numbers
/// (like migration progress) without breaking older readers.
#[derive(Debug, Clone, PartialEq)]
pub struct NodeInfo {
    /// How many keys the node holds right now.
    pub keys: u64,
}

impl NodeInfo {
    pub fn to_frame(&self) -> Frame {
        Frame::Array(vec![
            Frame::Bulk(b"keys".to_vec()),
            Frame::Integer(self.keys as i64),
        ])
    }

    pub fn from_frame(frame: &Frame) -> Result<NodeInfo, String> {
        let Frame::Array(items) = frame else {
            return Err(describe(frame));
        };
        for pair in items.chunks(2) {
            if let [Frame::Bulk(name), Frame::Integer(value)] = pair
                && name == b"keys"
            {
                return Ok(NodeInfo {
                    keys: u64::try_from(*value).map_err(|_| describe(frame))?,
                });
            }
        }
        Err(describe(frame))
    }
}

/// The state of the whole cluster, as the coordinator sees it.
#[derive(Debug, Clone, PartialEq)]
pub struct Status {
    pub epoch: u64,
    pub vnodes: u32,
    /// Every storage node in the ring, with how many keys it holds, or why
    /// we couldn't find out.
    pub nodes: Vec<(String, Result<u64, String>)>,
    /// The membership change underway, if any, in words.
    pub change: Option<String>,
}

impl Status {
    /// `*4 :epoch :vnodes <change or null> *N(*2 $node <:keys or -error>)`
    pub fn to_frame(&self) -> Frame {
        let nodes = self
            .nodes
            .iter()
            .map(|(node, keys)| {
                let keys = match keys {
                    Ok(keys) => Frame::Integer(*keys as i64),
                    Err(why) => Frame::Error(why.clone()),
                };
                Frame::Array(vec![Frame::Bulk(node.as_bytes().to_vec()), keys])
            })
            .collect();
        let change = match &self.change {
            Some(change) => Frame::Bulk(change.as_bytes().to_vec()),
            None => Frame::Null,
        };
        Frame::Array(vec![
            Frame::Integer(self.epoch as i64),
            Frame::Integer(self.vnodes.into()),
            change,
            Frame::Array(nodes),
        ])
    }

    pub fn from_frame(frame: &Frame) -> Result<Status, String> {
        let bad = || describe(frame);
        let Frame::Array(items) = frame else {
            return Err(bad());
        };
        let [
            Frame::Integer(epoch),
            Frame::Integer(vnodes),
            change,
            Frame::Array(nodes),
        ] = items.as_slice()
        else {
            return Err(bad());
        };
        let change = match change {
            Frame::Bulk(text) => Some(String::from_utf8_lossy(text).into_owned()),
            Frame::Null => None,
            _ => return Err(bad()),
        };
        let nodes = nodes
            .iter()
            .map(|node| match node {
                Frame::Array(pair) => match pair.as_slice() {
                    [Frame::Bulk(name), Frame::Integer(keys)] => {
                        let keys = u64::try_from(*keys).map_err(|_| bad())?;
                        Ok((String::from_utf8_lossy(name).into_owned(), Ok(keys)))
                    }
                    [Frame::Bulk(name), Frame::Error(why)] => {
                        Ok((String::from_utf8_lossy(name).into_owned(), Err(why.clone())))
                    }
                    _ => Err(bad()),
                },
                _ => Err(bad()),
            })
            .collect::<Result<_, _>>()?;
        Ok(Status {
            epoch: u64::try_from(*epoch).map_err(|_| bad())?,
            vnodes: u32::try_from(*vnodes).map_err(|_| bad())?,
            nodes,
            change,
        })
    }
}

/// What cluster-ctl prints, e.g.
///
/// ```text
/// epoch 1, 100 virtual nodes per storage node
/// 3 storage nodes, 3000 keys:
///   127.0.0.1:7001   1012 keys  (33.7%)
///   127.0.0.1:7002    988 keys  (32.9%)
///   127.0.0.1:7003   1000 keys  (33.3%)
/// no membership change in progress
/// ```
impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        writeln!(
            f,
            "epoch {}, {} virtual nodes per storage node",
            self.epoch, self.vnodes
        )?;
        let total: u64 = self
            .nodes
            .iter()
            .filter_map(|(_, keys)| keys.as_ref().ok())
            .sum();
        let plural = if self.nodes.len() == 1 { "" } else { "s" };
        writeln!(
            f,
            "{} storage node{plural}, {total} keys:",
            self.nodes.len()
        )?;

        let name_width = self
            .nodes
            .iter()
            .map(|(node, _)| node.len())
            .max()
            .unwrap_or(0);
        let count_width = self
            .nodes
            .iter()
            .filter_map(|(_, keys)| keys.as_ref().ok())
            .map(|keys| keys.to_string().len())
            .max()
            .unwrap_or(1);
        for (node, keys) in &self.nodes {
            match keys {
                Ok(keys) => {
                    let share = if total == 0 {
                        0.0
                    } else {
                        100.0 * *keys as f64 / total as f64
                    };
                    writeln!(
                        f,
                        "  {node:name_width$}  {keys:>count_width$} keys  ({share:.1}%)"
                    )?;
                }
                Err(why) => writeln!(f, "  {node:name_width$}  ? keys  ({why})")?,
            }
        }
        match &self.change {
            Some(change) => write!(f, "{change}"),
            None => write!(f, "no membership change in progress"),
        }
    }
}

fn describe(frame: &Frame) -> String {
    match frame {
        Frame::Error(message) => message.clone(),
        other => format!("unexpected reply {other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Status {
        Status {
            epoch: 3,
            vnodes: 100,
            nodes: vec![
                ("127.0.0.1:7001".into(), Ok(1012)),
                ("127.0.0.1:7002".into(), Ok(988)),
                ("127.0.0.1:7003".into(), Err("no answer within 2s".into())),
            ],
            change: None,
        }
    }

    #[test]
    fn node_info_survives_the_round_trip() {
        let info = NodeInfo { keys: 42 };
        assert_eq!(NodeInfo::from_frame(&info.to_frame()), Ok(info));
        // Fields it doesn't know are skipped.
        let longer = Frame::Array(vec![
            Frame::Bulk(b"later".to_vec()),
            Frame::Integer(7),
            Frame::Bulk(b"keys".to_vec()),
            Frame::Integer(5),
        ]);
        assert_eq!(NodeInfo::from_frame(&longer), Ok(NodeInfo { keys: 5 }));
        assert!(NodeInfo::from_frame(&Frame::Error("ERR nope".into())).is_err());
    }

    #[test]
    fn status_survives_the_round_trip() {
        let mut status = sample();
        assert_eq!(Status::from_frame(&status.to_frame()), Ok(status.clone()));
        status.change = Some("adding 127.0.0.1:7004: 40% done".into());
        assert_eq!(Status::from_frame(&status.to_frame()), Ok(status));
    }

    #[test]
    fn an_error_reply_is_reported_as_it_is() {
        let reply = Frame::Error("ERR this is a storage node".into());
        assert_eq!(
            Status::from_frame(&reply),
            Err("ERR this is a storage node".into())
        );
    }

    #[test]
    fn prints_one_line_per_node() {
        assert_eq!(
            sample().to_string(),
            "epoch 3, 100 virtual nodes per storage node\n\
             3 storage nodes, 2000 keys:\n  \
               127.0.0.1:7001  1012 keys  (50.6%)\n  \
               127.0.0.1:7002   988 keys  (49.4%)\n  \
               127.0.0.1:7003  ? keys  (no answer within 2s)\n\
             no membership change in progress"
        );
    }
}

//! What `cluster-ctl status` shows, and how it travels.
//!
//! cluster-ctl sends `CLUSTER STATUS` to the coordinator. The coordinator
//! asks each storage node for its `CLUSTER INFO` and answers with a `Status`.

use crate::frame::Frame;
use std::fmt;

/// A storage node's answer to `CLUSTER INFO`: a list of name/value pairs,
/// `keys :<count>`, then, while it is handing keys over, `sent`, `done` and
/// `total` (see `Sending`). A reader skips names it doesn't know, so fields
/// can be added later.
#[derive(Debug, Clone, PartialEq)]
pub struct NodeInfo {
    /// How many keys the node holds right now.
    pub keys: u64,
    /// While the node is handing keys to other nodes: how far it has got.
    pub sending: Option<Sending>,
}

/// How far a node has got in handing its moving keys over.
///
/// A node gives away some stretches of the ring and walks through them in
/// order. `done` is how much of them lies behind its cursor, and `total` how
/// much there is in all. Keys are spread evenly around the ring (their
/// positions are hashes), so `done / total` is a fair estimate of the share
/// of its moving keys already sent. Both are in units of 2^16 positions, so
/// that several nodes' numbers can be added up without overflowing.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sending {
    /// Keys handed over so far.
    pub sent: u64,
    pub done: u64,
    pub total: u64,
}

impl Sending {
    /// How far through, from 0 to 100.
    pub fn percent(&self) -> f64 {
        percent(self.done, self.total)
    }
}

fn percent(done: u64, total: u64) -> f64 {
    if total == 0 {
        100.0
    } else {
        100.0 * done as f64 / total as f64
    }
}

impl NodeInfo {
    pub fn to_frame(&self) -> Frame {
        let mut fields = vec![("keys", self.keys)];
        if let Some(sending) = &self.sending {
            fields.extend([
                ("sent", sending.sent),
                ("done", sending.done),
                ("total", sending.total),
            ]);
        }
        Frame::Array(
            fields
                .into_iter()
                .flat_map(|(name, value)| {
                    [
                        Frame::Bulk(name.as_bytes().to_vec()),
                        Frame::Integer(value as i64),
                    ]
                })
                .collect(),
        )
    }

    pub fn from_frame(frame: &Frame) -> Result<NodeInfo, String> {
        let Frame::Array(items) = frame else {
            return Err(describe(frame));
        };
        let mut fields = std::collections::HashMap::new();
        for pair in items.chunks(2) {
            if let [Frame::Bulk(name), Frame::Integer(value)] = pair {
                let value = u64::try_from(*value).map_err(|_| describe(frame))?;
                fields.insert(name.as_slice(), value);
            }
        }
        let keys = *fields.get(&b"keys"[..]).ok_or_else(|| describe(frame))?;
        let sending = match (
            fields.get(&b"sent"[..]),
            fields.get(&b"done"[..]),
            fields.get(&b"total"[..]),
        ) {
            (Some(&sent), Some(&done), Some(&total)) => Some(Sending { sent, done, total }),
            _ => None,
        };
        Ok(NodeInfo { keys, sending })
    }
}

/// The state of the whole cluster, as the coordinator sees it.
#[derive(Debug, Clone, PartialEq)]
pub struct Status {
    pub epoch: u64,
    pub vnodes: u32,
    /// Every storage node in the ring (during a change, in either view),
    /// with what it told us, or why we couldn't find out.
    pub nodes: Vec<(String, Result<NodeInfo, String>)>,
    /// The membership change underway, if any, in words.
    pub change: Option<String>,
}

impl Status {
    /// `*4 :epoch :vnodes <change or null> *N(*2 $node <info or -error>)`
    pub fn to_frame(&self) -> Frame {
        let nodes = self
            .nodes
            .iter()
            .map(|(node, keys)| {
                let keys = match keys {
                    Ok(info) => info.to_frame(),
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
                    [Frame::Bulk(name), info @ Frame::Array(_)] => Ok((
                        String::from_utf8_lossy(name).into_owned(),
                        Ok(NodeInfo::from_frame(info)?),
                    )),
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
/// 4 storage nodes, 3000 keys:
///   127.0.0.1:7001  812 keys  (27.1%)  sending: 200 keys so far, 25% done
///   127.0.0.1:7002  788 keys  (26.3%)  sending: 212 keys so far, 26% done
///   127.0.0.1:7003  800 keys  (26.7%)  sending: 200 keys so far, 25% done
///   127.0.0.1:7004  600 keys  (20.0%)
/// adding 127.0.0.1:7004: moving keys, about 25% done (612 keys moved)
/// ```
///
/// With no change underway, the last line is "no membership change in
/// progress", and no node is sending.
impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        writeln!(
            f,
            "epoch {}, {} virtual nodes per storage node",
            self.epoch, self.vnodes
        )?;
        let infos = || self.nodes.iter().filter_map(|(_, info)| info.as_ref().ok());
        let total: u64 = infos().map(|info| info.keys).sum();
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
        let count_width = infos()
            .map(|info| info.keys.to_string().len())
            .max()
            .unwrap_or(1);
        for (node, info) in &self.nodes {
            match info {
                Ok(info) => {
                    let share = if total == 0 {
                        0.0
                    } else {
                        100.0 * info.keys as f64 / total as f64
                    };
                    write!(
                        f,
                        "  {node:name_width$}  {:>count_width$} keys  ({share:.1}%)",
                        info.keys
                    )?;
                    if let Some(sending) = &info.sending {
                        write!(
                            f,
                            "  sending: {} keys so far, {:.0}% done",
                            sending.sent,
                            sending.percent()
                        )?;
                    }
                    writeln!(f)?;
                }
                Err(why) => writeln!(f, "  {node:name_width$}  ? keys  ({why})")?,
            }
        }

        let Some(change) = &self.change else {
            return write!(f, "no membership change in progress");
        };
        write!(f, "{change}")?;
        let sending: Vec<&Sending> = infos().filter_map(|info| info.sending.as_ref()).collect();
        if !sending.is_empty() {
            let done = sending.iter().map(|s| s.done).sum();
            let all = sending.iter().map(|s| s.total).sum();
            let sent: u64 = sending.iter().map(|s| s.sent).sum();
            write!(
                f,
                ", about {:.0}% done ({sent} keys moved)",
                percent(done, all)
            )?;
        }
        Ok(())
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
                ("127.0.0.1:7001".into(), Ok(keys(1012))),
                ("127.0.0.1:7002".into(), Ok(keys(988))),
                ("127.0.0.1:7003".into(), Err("no answer within 2s".into())),
            ],
            change: None,
        }
    }

    fn keys(keys: u64) -> NodeInfo {
        NodeInfo {
            keys,
            sending: None,
        }
    }

    #[test]
    fn node_info_survives_the_round_trip() {
        let info = keys(42);
        assert_eq!(NodeInfo::from_frame(&info.to_frame()), Ok(info));
        let sending = NodeInfo {
            keys: 42,
            sending: Some(Sending {
                sent: 7,
                done: 1,
                total: 4,
            }),
        };
        assert_eq!(NodeInfo::from_frame(&sending.to_frame()), Ok(sending));
        // Fields it doesn't know are skipped.
        let longer = Frame::Array(vec![
            Frame::Bulk(b"later".to_vec()),
            Frame::Integer(7),
            Frame::Bulk(b"keys".to_vec()),
            Frame::Integer(5),
        ]);
        assert_eq!(NodeInfo::from_frame(&longer), Ok(keys(5)));
        assert!(NodeInfo::from_frame(&Frame::Error("ERR nope".into())).is_err());
    }

    #[test]
    fn status_survives_the_round_trip() {
        let mut status = sample();
        assert_eq!(Status::from_frame(&status.to_frame()), Ok(status.clone()));
        status.change = Some("adding 127.0.0.1:7004: moving keys".into());
        status.nodes[0].1 = Ok(NodeInfo {
            keys: 3,
            sending: Some(Sending {
                sent: 2,
                done: 5,
                total: 10,
            }),
        });
        assert_eq!(Status::from_frame(&status.to_frame()), Ok(status));
    }

    #[test]
    fn shows_the_progress_of_a_change() {
        let sending = |keys, sent, done| NodeInfo {
            keys,
            sending: Some(Sending {
                sent,
                done,
                total: 100,
            }),
        };
        let status = Status {
            epoch: 1,
            vnodes: 10,
            nodes: vec![
                ("a:1".into(), Ok(sending(80, 20, 20))),
                ("b:2".into(), Ok(sending(60, 40, 40))),
                ("c:3".into(), Ok(keys(60))),
            ],
            change: Some("adding c:3: moving keys".into()),
        };
        assert_eq!(
            status.to_string(),
            "epoch 1, 10 virtual nodes per storage node\n\
             3 storage nodes, 200 keys:\n  \
               a:1  80 keys  (40.0%)  sending: 20 keys so far, 20% done\n  \
               b:2  60 keys  (30.0%)  sending: 40 keys so far, 40% done\n  \
               c:3  60 keys  (30.0%)\n\
             adding c:3: moving keys, about 30% done (60 keys moved)"
        );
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

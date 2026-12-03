//! What a process has been doing lately, for `cluster-ctl watch`.
//!
//! Storage nodes, routers and the coordinator each keep an `Activity`: some
//! running counters (commands run, refusals sent, ...) and the last few
//! events (a command on a key, a new epoch, a change finished). They answer
//! `CLUSTER ACTIVITY <since>` with a `Report`: every counter, and the events
//! numbered after `since` that are still kept. The watcher asks again and
//! again with the last number it saw, so it gets each event once, and can
//! tell from a gap in the numbers how many it missed.
//!
//! None of this takes part in routing or moving keys; it is only looked at.

use crate::frame::Frame;
use std::collections::{BTreeMap, VecDeque};
use std::fmt::Write as _;
use std::time::{SystemTime, UNIX_EPOCH};

/// How many recent events of each sort a process keeps: commands, which
/// can come by the hundred thousand a second, are kept apart from everything
/// else, so they can never push a change or an error out before it's seen.
pub const KEPT: usize = 64;

/// The longest key shown in an event; longer ones are cut short.
const LONGEST_KEY: usize = 40;

/// What sort of thing happened, which the watcher shows in its own colour.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// A command that changes data (SET, LPUSH, RPUSH).
    Write,
    /// A command that only reads (GET, LRANGE, LLEN, EXISTS).
    Read,
    /// A command refused or redirected: MOVED, ASK, TRYAGAIN.
    Redirect,
    /// The cluster changing: a new epoch, a node added or removed, keys sent.
    Change,
    /// Something went wrong.
    Error,
}

impl Kind {
    fn word(self) -> &'static str {
        match self {
            Kind::Write => "write",
            Kind::Read => "read",
            Kind::Redirect => "redirect",
            Kind::Change => "change",
            Kind::Error => "error",
        }
    }

    fn from_word(word: &[u8]) -> Option<Kind> {
        Some(match word {
            b"write" => Kind::Write,
            b"read" => Kind::Read,
            b"redirect" => Kind::Redirect,
            b"change" => Kind::Change,
            b"error" => Kind::Error,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    /// Numbers go up by one per event, from 1.
    pub seq: u64,
    /// When it happened, in milliseconds since 1970 (UTC).
    pub at_ms: u64,
    pub kind: Kind,
    pub text: String,
}

/// A process's counters and recent events.
#[derive(Debug, Default)]
pub struct Activity {
    counters: BTreeMap<&'static str, u64>,
    /// Kind::Write, Read and Redirect.
    commands: VecDeque<Event>,
    /// Kind::Change and Error.
    events: VecDeque<Event>,
    last_seq: u64,
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

impl Activity {
    /// Adds `by` to the counter `name` (which starts at 0).
    pub fn count(&mut self, name: &'static str, by: u64) {
        *self.counters.entry(name).or_default() += by;
    }

    /// Sets the counter `name`, for numbers that go down as well as up.
    pub fn set(&mut self, name: &'static str, value: u64) {
        self.counters.insert(name, value);
    }

    /// Records an event, forgetting the oldest one if `KEPT` are kept.
    pub fn record(&mut self, kind: Kind, text: impl std::fmt::Display) {
        self.record_with(kind, |out| {
            let _ = write!(out, "{text}");
        });
    }

    /// Records a command on a key, e.g. `SET name`, plus `then` if given
    /// (e.g. `→ MOVED 127.0.0.1:7402`).
    ///
    /// This runs for every command a node serves, so it reuses the oldest
    /// event's text instead of allocating once the log is full.
    pub fn record_command(&mut self, kind: Kind, name: &str, key: &[u8], then: Option<&str>) {
        self.record_with(kind, |out| {
            out.push_str(name);
            out.push(' ');
            let shown = &key[..key.len().min(LONGEST_KEY)];
            for chunk in shown.utf8_chunks() {
                for c in chunk.valid().chars() {
                    // Keep control characters out of the terminal.
                    out.push(if c.is_control() { '·' } else { c });
                }
                if !chunk.invalid().is_empty() {
                    out.push('·');
                }
            }
            if key.len() > LONGEST_KEY {
                out.push('…');
            }
            if let Some(then) = then {
                out.push(' ');
                out.push_str(then);
            }
        });
    }

    fn record_with(&mut self, kind: Kind, write: impl FnOnce(&mut String)) {
        let log = match kind {
            Kind::Write | Kind::Read | Kind::Redirect => &mut self.commands,
            Kind::Change | Kind::Error => &mut self.events,
        };
        let mut text = if log.len() >= KEPT {
            let mut old = log.pop_front().map(|e| e.text).unwrap_or_default();
            old.clear();
            old
        } else {
            String::new()
        };
        write(&mut text);
        self.last_seq += 1;
        log.push_back(Event {
            seq: self.last_seq,
            at_ms: now_ms(),
            kind,
            text,
        });
    }

    /// Every counter, and the kept events numbered after `since`, oldest
    /// first.
    pub fn report(&self, since: u64) -> Report {
        let mut events: Vec<Event> = self
            .events
            .iter()
            .chain(self.commands.iter())
            .filter(|event| event.seq > since)
            .cloned()
            .collect();
        events.sort_by_key(|event| event.seq);
        Report {
            counters: self
                .counters
                .iter()
                .map(|(name, value)| (name.to_string(), *value))
                .collect(),
            events,
            last_seq: self.last_seq,
        }
    }
}

/// The answer to `CLUSTER ACTIVITY <since>`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Report {
    pub counters: BTreeMap<String, u64>,
    /// Oldest first.
    pub events: Vec<Event>,
    /// The number of the latest event, kept or not.
    pub last_seq: u64,
}

impl Report {
    pub fn counter(&self, name: &str) -> u64 {
        self.counters.get(name).copied().unwrap_or(0)
    }

    /// `*3 *N($name :value ...) *M(*4 :seq :at_ms $kind $text) :last_seq`
    pub fn to_frame(&self) -> Frame {
        let counters = self
            .counters
            .iter()
            .flat_map(|(name, value)| {
                [
                    Frame::Bulk(name.as_bytes().to_vec()),
                    Frame::Integer(*value as i64),
                ]
            })
            .collect();
        let events = self
            .events
            .iter()
            .map(|event| {
                Frame::Array(vec![
                    Frame::Integer(event.seq as i64),
                    Frame::Integer(event.at_ms as i64),
                    Frame::Bulk(event.kind.word().as_bytes().to_vec()),
                    Frame::Bulk(event.text.as_bytes().to_vec()),
                ])
            })
            .collect();
        Frame::Array(vec![
            Frame::Array(counters),
            Frame::Array(events),
            Frame::Integer(self.last_seq as i64),
        ])
    }

    pub fn from_frame(frame: &Frame) -> Result<Report, String> {
        let bad = || format!("not an activity report: {frame:?}");
        let Frame::Array(parts) = frame else {
            return Err(bad());
        };
        let [
            Frame::Array(counters),
            Frame::Array(events),
            Frame::Integer(last_seq),
        ] = parts.as_slice()
        else {
            return Err(bad());
        };
        let mut report = Report {
            last_seq: *last_seq as u64,
            ..Report::default()
        };
        for pair in counters.chunks(2) {
            let [Frame::Bulk(name), Frame::Integer(value)] = pair else {
                return Err(bad());
            };
            report
                .counters
                .insert(String::from_utf8_lossy(name).into_owned(), *value as u64);
        }
        for event in events {
            let Frame::Array(fields) = event else {
                return Err(bad());
            };
            let [
                Frame::Integer(seq),
                Frame::Integer(at_ms),
                Frame::Bulk(kind),
                Frame::Bulk(text),
            ] = fields.as_slice()
            else {
                return Err(bad());
            };
            report.events.push(Event {
                seq: *seq as u64,
                at_ms: *at_ms as u64,
                kind: Kind::from_word(kind).ok_or_else(bad)?,
                text: String::from_utf8_lossy(text).into_owned(),
            });
        }
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_and_sets() {
        let mut activity = Activity::default();
        activity.count("served", 1);
        activity.count("served", 2);
        activity.set("clients", 5);
        activity.set("clients", 4);
        let report = activity.report(0);
        assert_eq!(report.counter("served"), 3);
        assert_eq!(report.counter("clients"), 4);
        assert_eq!(report.counter("never"), 0);
    }

    #[test]
    fn keeps_only_the_latest_events_and_numbers_them_all() {
        let mut activity = Activity::default();
        for i in 0..KEPT + 10 {
            activity.record(Kind::Change, format!("event {i}"));
        }
        let report = activity.report(0);
        assert_eq!(report.events.len(), KEPT);
        assert_eq!(report.events[0].seq, 11);
        assert_eq!(report.events[0].text, "event 10");
        assert_eq!(report.last_seq, (KEPT + 10) as u64);
        // Asking again from the last number seen gives only what's new.
        activity.record(Kind::Error, "one more");
        let newer = activity.report(report.last_seq);
        assert_eq!(newer.events.len(), 1);
        assert_eq!(newer.events[0].text, "one more");
    }

    #[test]
    fn commands_never_push_out_changes() {
        let mut activity = Activity::default();
        activity.record(Kind::Change, "now at epoch 2");
        for _ in 0..10 * KEPT {
            activity.record_command(Kind::Write, "SET", b"k", None);
        }
        activity.record(Kind::Error, "oops");
        let report = activity.report(0);
        assert_eq!(report.events.len(), 2 + KEPT);
        assert_eq!(report.events[0].text, "now at epoch 2");
        assert_eq!(report.events.last().unwrap().text, "oops");
        assert!(report.events.windows(2).all(|w| w[0].seq < w[1].seq));
    }

    #[test]
    fn commands_show_a_short_safe_key() {
        let mut activity = Activity::default();
        activity.record_command(Kind::Write, "SET", b"name", None);
        activity.record_command(Kind::Read, "GET", b"bad\x1b[2Jkey\xff", Some("→ ASK b:2"));
        activity.record_command(Kind::Read, "GET", &[b'k'; 50], None);
        let texts: Vec<String> = activity
            .report(0)
            .events
            .into_iter()
            .map(|e| e.text)
            .collect();
        assert_eq!(texts[0], "SET name");
        assert_eq!(texts[1], "GET bad·[2Jkey· → ASK b:2");
        assert_eq!(texts[2], format!("GET {}…", "k".repeat(LONGEST_KEY)));
    }

    #[test]
    fn a_report_survives_the_round_trip() {
        let mut activity = Activity::default();
        activity.count("served", 7);
        activity.record(Kind::Change, "now at epoch 2");
        activity.record_command(Kind::Redirect, "GET", b"k", Some("→ TRYAGAIN"));
        let report = activity.report(0);
        assert_eq!(Report::from_frame(&report.to_frame()), Ok(report));
        assert!(Report::from_frame(&Frame::Integer(1)).is_err());
    }
}

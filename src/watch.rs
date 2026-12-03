//! `cluster-ctl watch`: a live view of the whole cluster in a terminal.
//!
//! A few times a second it asks the coordinator for the cluster's status and
//! the routers it knows, and asks every storage node, every router and the
//! coordinator what they have been doing (`CLUSTER ACTIVITY`, see
//! `activity.rs`). Then it redraws the screen: the nodes and their keys,
//! the routers and their epochs, any change underway, the cluster's recent
//! events, and the latest commands.
//!
//! A process that doesn't answer (a router paused with SIGSTOP, say) is
//! never asked twice at once: its question stays open, the screen shows how
//! long it has been waiting, and the answer is picked up whenever it comes.
//!
//! Only reads. Nothing here changes the cluster.

use crate::activity::{Kind, Report, now_ms};
use crate::client::Client;
use crate::frame::Frame;
use crate::internal::Internal;
use crate::status::Status;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;

/// After this long without an answer, a process is shown as not answering.
const SILENT_AFTER: Duration = Duration::from_millis(600);

/// Rates are worked out over about this much time, so they don't flicker.
const RATE_WINDOW: Duration = Duration::from_millis(1500);

/// How many cluster events and commands to remember for the screen.
const KEEP_EVENTS: usize = 100;
const KEEP_COMMANDS: usize = 300;

/// What one round of questions to a process brought back.
struct Reply {
    report: Report,
    /// From the coordinator only.
    status: Option<Status>,
    routers: Option<Vec<String>>,
}

type Answer = (Option<Client>, Result<Reply, String>);

/// A process we keep asking.
struct Source {
    address: String,
    is_coordinator: bool,
    /// A connection kept open between questions.
    client: Option<Client>,
    /// The question we're waiting on, and when it was asked.
    pending: Option<(Instant, JoinHandle<Answer>)>,
    /// The number of the last event we've seen from it.
    since: u64,
    /// Its counters over the last moments, for rates.
    samples: VecDeque<(Instant, BTreeMap<String, u64>)>,
    /// Why the last question failed, if it did.
    problem: Option<String>,
    answered: bool,
}

impl Source {
    fn new(address: &str, is_coordinator: bool) -> Source {
        Source {
            address: address.to_string(),
            is_coordinator,
            client: None,
            pending: None,
            since: 0,
            samples: VecDeque::new(),
            problem: None,
            answered: false,
        }
    }

    /// Picks up an answer if one has come, and asks again if nothing is
    /// outstanding. Returns what came back, if anything.
    async fn tick(&mut self, now: Instant) -> Option<Reply> {
        let mut got = None;
        if self
            .pending
            .as_ref()
            .is_some_and(|(_, handle)| handle.is_finished())
        {
            let (_, handle) = self.pending.take().unwrap();
            let (client, result) = handle
                .await
                .unwrap_or_else(|e| (None, Err(format!("the question failed: {e}"))));
            self.client = client;
            match result {
                Ok(reply) => {
                    self.problem = None;
                    self.answered = true;
                    self.since = reply.report.last_seq;
                    self.samples.push_back((now, reply.report.counters.clone()));
                    while self.samples.len() > 2
                        && now.duration_since(self.samples[1].0) >= RATE_WINDOW
                    {
                        self.samples.pop_front();
                    }
                    got = Some(reply);
                }
                Err(why) => self.problem = Some(why),
            }
        }
        if self.pending.is_none() {
            let question = ask(
                self.address.clone(),
                self.client.take(),
                self.since,
                self.is_coordinator,
            );
            self.pending = Some((now, tokio::spawn(question)));
        }
        got
    }

    /// How long the current question has gone unanswered, once that is
    /// longer than `SILENT_AFTER`.
    fn silent_for(&self, now: Instant) -> Option<Duration> {
        let (asked, _) = self.pending.as_ref()?;
        let waited = now.duration_since(*asked);
        (waited >= SILENT_AFTER).then_some(waited)
    }

    fn latest(&self, counter: &str) -> u64 {
        self.samples
            .back()
            .and_then(|(_, counters)| counters.get(counter).copied())
            .unwrap_or(0)
    }

    /// How fast the sum of `counters` has grown lately, per second.
    fn rate(&self, counters: &[&str]) -> f64 {
        let (Some((t0, first)), Some((t1, last))) = (self.samples.front(), self.samples.back())
        else {
            return 0.0;
        };
        let seconds = t1.duration_since(*t0).as_secs_f64();
        if seconds < 0.2 {
            return 0.0;
        }
        let sum = |c: &BTreeMap<String, u64>| -> u64 {
            counters
                .iter()
                .map(|n| c.get(*n).copied().unwrap_or(0))
                .sum()
        };
        sum(last).saturating_sub(sum(first)) as f64 / seconds
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        if let Some((_, handle)) = &self.pending {
            handle.abort();
        }
    }
}

async fn ask(address: String, client: Option<Client>, since: u64, is_coordinator: bool) -> Answer {
    let mut client = match client {
        Some(client) => client,
        None => match Client::connect(&address).await {
            Ok(client) => client,
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => {
                return (None, Err("not running".into()));
            }
            Err(e) => return (None, Err(e.to_string())),
        },
    };
    let result = async {
        let report = match client.call(Internal::Activity(since).to_words()).await {
            Ok(Frame::Error(why)) => return Err(why),
            Ok(frame) => Report::from_frame(&frame)?,
            Err(e) => return Err(format!("connection lost: {e}")),
        };
        let (mut status, mut routers) = (None, None);
        if is_coordinator {
            let reply = client
                .call(Internal::Status.to_words())
                .await
                .map_err(|e| format!("connection lost: {e}"))?;
            status = Some(Status::from_frame(&reply)?);
            let reply = client
                .call(Internal::Routers.to_words())
                .await
                .map_err(|e| format!("connection lost: {e}"))?;
            routers = Some(match reply {
                Frame::Array(items) => items
                    .into_iter()
                    .filter_map(|item| match item {
                        Frame::Bulk(name) => String::from_utf8(name).ok(),
                        _ => None,
                    })
                    .collect(),
                other => return Err(format!("unexpected reply {other:?}")),
            });
        }
        Ok(Reply {
            report,
            status,
            routers,
        })
    }
    .await;
    // After a broken connection, don't reuse it.
    let keep = result.is_ok() || matches!(&result, Err(why) if !why.starts_with("connection"));
    (keep.then_some(client), result)
}

/// One line of the event or command list.
struct Entry {
    at_ms: u64,
    source: String,
    kind: Kind,
    text: String,
}

/// Everything the screen shows, gathered over time.
pub struct Watcher {
    coordinator: Source,
    status: Option<Status>,
    nodes: BTreeMap<String, Source>,
    routers: BTreeMap<String, Source>,
    events: VecDeque<Entry>,
    commands: VecDeque<Entry>,
}

impl Watcher {
    pub fn new(coordinator: &str) -> Watcher {
        Watcher {
            coordinator: Source::new(coordinator, true),
            status: None,
            nodes: BTreeMap::new(),
            routers: BTreeMap::new(),
            events: VecDeque::new(),
            commands: VecDeque::new(),
        }
    }

    /// One round: collect whatever answers have come, and ask again.
    pub async fn tick(&mut self) {
        let now = Instant::now();
        if let Some(reply) = self.coordinator.tick(now).await {
            if let Some(status) = reply.status {
                let wanted: BTreeSet<String> =
                    status.nodes.iter().map(|(n, _)| n.clone()).collect();
                self.nodes.retain(|node, _| wanted.contains(node));
                for node in wanted {
                    self.nodes
                        .entry(node.clone())
                        .or_insert_with(|| Source::new(&node, false));
                }
                self.status = Some(status);
            }
            for router in reply.routers.unwrap_or_default() {
                self.routers
                    .entry(router.clone())
                    .or_insert_with(|| Source::new(&router, false));
            }
            self.take_events("coordinator", reply.report);
        }

        let mut replies = Vec::new();
        for (name, source) in self.nodes.iter_mut().chain(self.routers.iter_mut()) {
            if let Some(reply) = source.tick(now).await {
                replies.push((name.clone(), reply.report));
            }
        }
        for (name, report) in replies {
            self.take_events(&name, report);
        }
    }

    /// Why the coordinator couldn't be asked, if it couldn't.
    pub fn coordinator_problem(&self) -> Option<&str> {
        self.coordinator.problem.as_deref()
    }

    /// Whether every process asked so far has answered at least once, failed,
    /// or gone quiet: for `--once`, which waits for that before drawing.
    pub fn settled(&self) -> bool {
        let now = Instant::now();
        self.coordinator.answered
            && self
                .nodes
                .values()
                .chain(self.routers.values())
                .all(|s| s.answered || s.problem.is_some() || s.silent_for(now).is_some())
    }

    fn take_events(&mut self, source: &str, report: Report) {
        for event in report.events {
            let entry = Entry {
                at_ms: event.at_ms,
                source: source.to_string(),
                kind: event.kind,
                text: event.text,
            };
            match event.kind {
                Kind::Change | Kind::Error => self.events.push_back(entry),
                Kind::Write | Kind::Read | Kind::Redirect => self.commands.push_back(entry),
            }
        }
        self.commands.make_contiguous().sort_by_key(|e| e.at_ms);
        self.events.make_contiguous().sort_by_key(|e| e.at_ms);
        while self.commands.len() > KEEP_COMMANDS {
            self.commands.pop_front();
        }
        while self.events.len() > KEEP_EVENTS {
            self.events.pop_front();
        }
    }

    /// The screen, `width` columns by `height` rows, with or without colour.
    ///
    /// With `fill`, empty lines push the legend to the bottom of the screen.
    pub fn draw(&self, width: usize, height: usize, colour: bool, fill: bool) -> String {
        let now = Instant::now();
        let mut top = Vec::new();
        let width = width.max(40);

        // Title bar.
        let epoch = self.status.as_ref().map(|s| s.epoch);
        let mut title = Line::new();
        title.add(Style::Title, " ◆ MICRO-REDIS CLUSTER ");
        match &self.status {
            Some(status) => {
                title.add(Style::Bold, format!("  epoch {}", status.epoch));
                title.add(Style::Dim, format!(" · {} vnodes per node", status.vnodes));
            }
            None => title.add(Style::Dim, "  waiting for the coordinator…"),
        }
        title.add(
            Style::Dim,
            format!(" · coordinator {}", self.coordinator.address),
        );
        let clock = clock(now_ms(), false);
        title.pad_to(width.saturating_sub(clock.chars().count() + 1));
        title.add(Style::Bold, clock);
        top.push(title);
        if let Some(problem) = &self.coordinator.problem {
            let mut line = Line::new();
            line.add(Style::Error, format!("  ✗ coordinator: {problem}"));
            top.push(line);
        } else if let Some(waited) = self.coordinator.silent_for(now) {
            let mut line = Line::new();
            line.add(
                Style::Warn,
                format!(
                    "  ⏸ the coordinator hasn't answered for {:.1} s",
                    waited.as_secs_f64()
                ),
            );
            top.push(line);
        }
        top.push(Line::new());

        // Storage nodes.
        let change = self.status.as_ref().and_then(|s| s.change.clone());
        let total_keys: u64 = self
            .status
            .iter()
            .flat_map(|s| s.nodes.iter())
            .filter_map(|(_, info)| info.as_ref().ok().map(|i| i.keys))
            .sum();
        let most_keys = self
            .status
            .iter()
            .flat_map(|s| s.nodes.iter())
            .filter_map(|(_, info)| info.as_ref().ok().map(|i| i.keys))
            .max()
            .unwrap_or(0)
            .max(1);
        let served: f64 = self.nodes.values().map(|s| s.rate(&["served"])).sum();
        let mut header = Line::new();
        header.add(Style::Heading, "STORAGE NODES");
        if let Some(status) = &self.status {
            header.add(
                Style::Dim,
                format!(
                    "   {} {} · {} {} · {} commands/s",
                    status.nodes.len(),
                    plural(status.nodes.len() as u64, "node"),
                    thousands(total_keys),
                    plural(total_keys, "key"),
                    thousands(served.round() as u64)
                ),
            );
        }
        top.push(header);
        let name_width = self
            .nodes
            .keys()
            .chain(self.routers.keys())
            .map(|n| n.chars().count())
            .max()
            .unwrap_or(14)
            .max(14);
        for (node, info) in self.status.iter().flat_map(|s| s.nodes.iter()) {
            let source = self.nodes.get(node);
            let joining = change
                .as_deref()
                .is_some_and(|c| c.starts_with(&format!("adding {node}")));
            let leaving = change
                .as_deref()
                .is_some_and(|c| c.starts_with(&format!("removing {node}")));
            let mut line = Line::new();
            let (dot, dot_style) = match info {
                Err(_) => ("✗", Style::Error),
                Ok(_) if joining || leaving => ("◐", Style::Warn),
                Ok(_) => ("●", Style::Good),
            };
            line.add(dot_style, format!("  {dot} "));
            line.add(Style::Bold, format!("{node:<name_width$}"));
            match info {
                Err(why) => line.add(Style::Error, format!("  {why}")),
                Ok(info) => {
                    let bar = 16;
                    let filled =
                        ((info.keys as f64 / most_keys as f64) * bar as f64).round() as usize;
                    line.add(Style::Plain, "  ");
                    line.add(Style::Bar, "█".repeat(filled.min(bar)));
                    line.add(Style::Dim, "░".repeat(bar - filled.min(bar)));
                    let share = if total_keys == 0 {
                        0.0
                    } else {
                        100.0 * info.keys as f64 / total_keys as f64
                    };
                    line.add(
                        Style::Plain,
                        format!(" {:>9} {}", thousands(info.keys), plural(info.keys, "key")),
                    );
                    line.add(Style::Dim, format!(" {share:>5.1}%"));
                    let rate = source.map_or(0.0, |s| s.rate(&["served"]));
                    line.add(
                        Style::Plain,
                        format!("  {:>8}/s", thousands(rate.round() as u64)),
                    );
                    if joining {
                        line.add(Style::Warn, "  joining");
                    }
                    if leaving {
                        line.add(Style::Warn, "  leaving");
                    }
                    if let Some(sending) = &info.sending {
                        line.add(
                            Style::Change,
                            format!("  sending {:.0}%", sending.percent().min(100.0)),
                        );
                    }
                    let refused = source.map_or(0.0, |s| s.rate(&["moved", "ask", "tryagain"]));
                    if refused >= 0.5 {
                        line.add(
                            Style::Warn,
                            format!("  ↪ {} redirects/s", thousands(refused.round() as u64)),
                        );
                    }
                }
            }
            if let Some(waited) = source.and_then(|s| s.silent_for(now)) {
                line.add(
                    Style::Warn,
                    format!("  ⏸ no answer for {:.1} s", waited.as_secs_f64()),
                );
            }
            top.push(line);
        }
        top.push(Line::new());

        // Routers.
        let mut header = Line::new();
        header.add(Style::Heading, "ROUTERS");
        let routed: f64 = self.routers.values().map(|s| s.rate(&["commands"])).sum();
        header.add(
            Style::Dim,
            format!(
                "   {} {} · {} commands/s",
                self.routers.len(),
                plural(self.routers.len() as u64, "router"),
                thousands(routed.round() as u64)
            ),
        );
        top.push(header);
        if self.routers.is_empty() {
            let mut line = Line::new();
            line.add(
                Style::Dim,
                "  none has announced itself to the coordinator yet",
            );
            top.push(line);
        }
        for (router, source) in &self.routers {
            let mut line = Line::new();
            let silent = source.silent_for(now);
            let (dot, dot_style) = if source.problem.is_some() {
                ("✗", Style::Error)
            } else if silent.is_some() {
                ("⏸", Style::Warn)
            } else {
                ("●", Style::Good)
            };
            line.add(dot_style, format!("  {dot} "));
            line.add(Style::Bold, format!("{router:<name_width$}"));
            if let Some(problem) = &source.problem {
                line.add(Style::Error, format!("  {problem}"));
            } else if source.answered {
                let router_epoch = source.latest("epoch");
                let behind = epoch.is_some_and(|e| router_epoch < e);
                line.add(
                    if behind { Style::Warn } else { Style::Plain },
                    format!("  epoch {router_epoch:<3}"),
                );
                let clients = source.latest("clients");
                line.add(
                    Style::Dim,
                    format!(" {:>4} {}", thousands(clients), plural(clients, "client")),
                );
                line.add(
                    Style::Plain,
                    format!(
                        "  {:>8}/s",
                        thousands(source.rate(&["commands"]).round() as u64)
                    ),
                );
                let redirects = [("moved", "MOVED"), ("ask", "ASK"), ("tryagain", "TRYAGAIN")];
                for (counter, name) in redirects {
                    let rate = source.rate(&[counter]);
                    if rate >= 0.5 {
                        line.add(
                            Style::Warn,
                            format!("  {name} {}/s", thousands(rate.round() as u64)),
                        );
                    }
                }
                if behind && silent.is_none() {
                    line.add(Style::Warn, "  behind: catches up on its next refusal");
                }
            }
            if let Some(waited) = silent {
                line.add(
                    Style::Warn,
                    format!("  no answer for {:.1} s (paused?)", waited.as_secs_f64()),
                );
            }
            top.push(line);
        }
        top.push(Line::new());

        // The change underway.
        let mut line = Line::new();
        line.add(Style::Heading, "CHANGE");
        line.add(Style::Plain, "  ");
        match &change {
            Some(change) => {
                let (mut sent, mut done, mut total) = (0, 0, 0);
                for (_, info) in self.status.iter().flat_map(|s| s.nodes.iter()) {
                    if let Some(sending) = info.as_ref().ok().and_then(|i| i.sending) {
                        sent += sending.sent;
                        done += sending.done;
                        total += sending.total;
                    }
                }
                let what = change.split(": ").next().unwrap_or(change);
                line.add(Style::Change, format!("⟳ {what}  "));
                if total > 0 {
                    let percent = (100.0 * done as f64 / total as f64).min(100.0);
                    let bar = 24;
                    let filled = (percent / 100.0 * bar as f64).round() as usize;
                    line.add(Style::Change, "▓".repeat(filled));
                    line.add(Style::Dim, "░".repeat(bar - filled));
                    line.add(
                        Style::Bold,
                        format!(" {percent:.0}%  {} keys moved", thousands(sent)),
                    );
                } else {
                    line.add(Style::Dim, "getting ready");
                }
            }
            None => line.add(Style::Dim, "none underway"),
        }
        top.push(line);
        top.push(Line::new());

        // The rest of the screen: cluster events, then the latest commands.
        let footer = 2;
        let left = height.saturating_sub(top.len() + footer);
        let event_rows = (left / 2).clamp(1, 8).min(left.saturating_sub(3).max(1));
        let command_rows = left.saturating_sub(event_rows + 3);
        let source_width = self
            .events
            .iter()
            .chain(self.commands.iter())
            .map(|e| short(&e.source).chars().count())
            .max()
            .unwrap_or(5);

        let mut lines = top;
        let mut header = Line::new();
        header.add(Style::Heading, "CLUSTER EVENTS");
        header.add(Style::Dim, "   newest last");
        lines.push(header);
        let shown: Vec<&Entry> = self.events.iter().rev().take(event_rows).collect();
        if shown.is_empty() {
            let mut line = Line::new();
            line.add(Style::Dim, "  nothing yet");
            lines.push(line);
        }
        for entry in shown.into_iter().rev() {
            lines.push(entry_line(entry, source_width));
        }
        lines.push(Line::new());

        let mut header = Line::new();
        header.add(Style::Heading, "LATEST COMMANDS");
        header.add(
            Style::Dim,
            format!(
                "   {} commands/s on the storage nodes · newest last",
                thousands(served.round() as u64)
            ),
        );
        lines.push(header);
        let shown: Vec<&Entry> = self.commands.iter().rev().take(command_rows).collect();
        if shown.is_empty() && command_rows > 0 {
            let mut line = Line::new();
            line.add(Style::Dim, "  none yet: try redis-cli -p 6379 set name Ada");
            lines.push(line);
        }
        for entry in shown.into_iter().rev() {
            lines.push(entry_line(entry, source_width));
        }

        // Footer, at the bottom of the screen.
        while fill && lines.len() + footer < height {
            lines.push(Line::new());
        }
        lines.push(Line::new());
        let mut legend = Line::new();
        legend.add(Style::Dim, " Ctrl-C to quit  ·  ");
        legend.add(Style::Write, "write");
        legend.add(Style::Dim, "  ");
        legend.add(Style::Read, "read");
        legend.add(Style::Dim, "  ");
        legend.add(Style::Warn, "redirected");
        legend.add(Style::Dim, "  ");
        legend.add(Style::Change, "cluster change");
        legend.add(Style::Dim, "  ");
        legend.add(Style::Error, "error");
        lines.push(legend);

        lines.truncate(height.max(1));
        let mut out = String::new();
        for (i, line) in lines.iter().enumerate() {
            line.render(&mut out, width, colour);
            if i + 1 < lines.len() {
                out.push('\n');
            }
        }
        out
    }
}

fn entry_line(entry: &Entry, source_width: usize) -> Line {
    let mut line = Line::new();
    line.add(Style::Dim, format!("  {}  ", clock(entry.at_ms, true)));
    line.add(
        Style::Plain,
        format!("{:<source_width$}  ", short(&entry.source)),
    );
    let style = match entry.kind {
        Kind::Write => Style::Write,
        Kind::Read => Style::Read,
        Kind::Redirect => Style::Warn,
        Kind::Change => Style::Change,
        Kind::Error => Style::Error,
    };
    line.add(style, entry.text.clone());
    line
}

/// `127.0.0.1:7402` → `:7402`, since on one machine the host says nothing.
fn short(source: &str) -> &str {
    source.strip_prefix("127.0.0.1").unwrap_or(source)
}

/// `key` or `keys`, `client` or `clients`.
fn plural(n: u64, word: &str) -> String {
    if n == 1 {
        word.to_string()
    } else {
        format!("{word}s")
    }
}

/// `12345678` → `12,345,678`.
pub fn thousands(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// The local time of day for `at_ms` (milliseconds since 1970), as
/// `14:03:07`, or `14:03:07.250` with `millis`.
fn clock(at_ms: u64, millis: bool) -> String {
    let seconds = (at_ms / 1000) as libc::time_t;
    // SAFETY: localtime_r only writes the struct we hand it.
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    let ok = unsafe { !libc::localtime_r(&seconds, &mut tm).is_null() };
    let (h, m, s) = if ok {
        (tm.tm_hour, tm.tm_min, tm.tm_sec)
    } else {
        let day = (at_ms / 1000) % 86_400;
        (
            (day / 3600) as i32,
            (day / 60 % 60) as i32,
            (day % 60) as i32,
        )
    };
    if millis {
        format!("{h:02}:{m:02}:{s:02}.{:03}", at_ms % 1000)
    } else {
        format!("{h:02}:{m:02}:{s:02}")
    }
}

/// The size to draw at: the terminal's, or else `COLUMNS` and `LINES`, or
/// else 120 by 50.
pub fn screen_size() -> (usize, usize) {
    terminal_size().unwrap_or_else(|| {
        let env = |name: &str, default: usize| {
            std::env::var(name)
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(default)
        };
        (env("COLUMNS", 120), env("LINES", 50))
    })
}

/// The terminal's size in columns and rows, if standard output is one.
pub fn terminal_size() -> Option<(usize, usize)> {
    // SAFETY: TIOCGWINSZ only writes the struct we hand it.
    let mut size: libc::winsize = unsafe { std::mem::zeroed() };
    let ok = unsafe { libc::ioctl(libc::STDOUT_FILENO, libc::TIOCGWINSZ, &mut size) } == 0;
    (ok && size.ws_col > 0 && size.ws_row > 0)
        .then_some((size.ws_col as usize, size.ws_row as usize))
}

#[derive(Clone, Copy)]
enum Style {
    Plain,
    Dim,
    Bold,
    Title,
    Heading,
    Good,
    Warn,
    Error,
    Change,
    Write,
    Read,
    Bar,
}

impl Style {
    /// The ANSI SGR code: the 16 basic colours, which every terminal has and
    /// which follow its own light or dark theme.
    fn code(self) -> &'static str {
        match self {
            Style::Plain => "",
            Style::Dim => "2",
            Style::Bold => "1",
            Style::Title => "1;30;46",
            Style::Heading => "1;36",
            Style::Good => "32",
            Style::Warn => "33",
            Style::Error => "1;31",
            Style::Change => "35",
            Style::Write => "32",
            Style::Read => "36",
            Style::Bar => "34",
        }
    }
}

/// A line of styled text.
struct Line(Vec<(Style, String)>);

impl Line {
    fn new() -> Line {
        Line(Vec::new())
    }

    fn add(&mut self, style: Style, text: impl Into<String>) {
        self.0.push((style, text.into()));
    }

    fn width(&self) -> usize {
        self.0.iter().map(|(_, t)| t.chars().count()).sum()
    }

    fn pad_to(&mut self, column: usize) {
        let width = self.width();
        if width < column {
            self.add(Style::Plain, " ".repeat(column - width));
        } else {
            self.add(Style::Plain, " ");
        }
    }

    /// Appends the line to `out`, cut at `width` columns.
    fn render(&self, out: &mut String, width: usize, colour: bool) {
        let mut left = width;
        for (style, text) in &self.0 {
            if left == 0 {
                break;
            }
            let count = text.chars().count();
            let shown: String = if count > left {
                let mut cut: String = text.chars().take(left.saturating_sub(1)).collect();
                cut.push('…');
                cut
            } else {
                text.clone()
            };
            left -= shown.chars().count().min(left);
            let code = style.code();
            if colour && !code.is_empty() {
                out.push_str(&format!("\x1b[{code}m{shown}\x1b[0m"));
            } else {
                out.push_str(&shown);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::activity::{Activity, Kind};
    use crate::status::NodeInfo;

    #[test]
    fn numbers_get_thousands_separators() {
        assert_eq!(thousands(0), "0");
        assert_eq!(thousands(999), "999");
        assert_eq!(thousands(1000), "1,000");
        assert_eq!(thousands(1234567), "1,234,567");
    }

    #[test]
    fn lines_are_cut_to_the_width() {
        let mut line = Line::new();
        line.add(Style::Bold, "abcdef");
        line.add(Style::Plain, "ghij");
        let mut out = String::new();
        line.render(&mut out, 5, false);
        assert_eq!(out, "abcd…");
        let mut out = String::new();
        line.render(&mut out, 20, true);
        assert_eq!(out, "\x1b[1mabcdef\x1b[0mghij");
    }

    fn watcher_with_a_cluster() -> Watcher {
        let mut watcher = Watcher::new("127.0.0.1:7400");
        watcher.status = Some(Status {
            epoch: 2,
            vnodes: 100,
            nodes: vec![
                (
                    "127.0.0.1:7401".into(),
                    Ok(NodeInfo {
                        keys: 300,
                        sending: None,
                    }),
                ),
                (
                    "127.0.0.1:7411".into(),
                    Ok(NodeInfo {
                        keys: 100,
                        sending: None,
                    }),
                ),
                ("127.0.0.1:7402".into(), Err("no answer".into())),
            ],
            change: Some("adding 127.0.0.1:7411: moving keys".into()),
        });
        let mut activity = Activity::default();
        activity.record(Kind::Change, "now at epoch 2");
        activity.record_command(Kind::Write, "SET", b"name", None);
        watcher.take_events("127.0.0.1:7401", activity.report(0));
        watcher
    }

    #[test]
    fn draws_every_part_of_the_cluster() {
        let screen = watcher_with_a_cluster().draw(100, 30, false, true);
        for expected in [
            "MICRO-REDIS CLUSTER",
            "epoch 2",
            "127.0.0.1:7401",
            "300 keys",
            "75.0%",
            "joining",
            "no answer",
            "ROUTERS",
            "adding 127.0.0.1:7411",
            "now at epoch 2",
            "SET name",
        ] {
            assert!(
                screen.contains(expected),
                "{expected:?} missing from:\n{screen}"
            );
        }
        assert_eq!(screen.lines().count(), 30);
        assert!(!screen.contains('\x1b'));
    }

    #[test]
    fn fits_any_size_of_terminal() {
        let watcher = watcher_with_a_cluster();
        for (width, height) in [(1, 1), (40, 5), (80, 24), (200, 60)] {
            let screen = watcher.draw(width, height, true, true);
            assert!(screen.lines().count() <= height.max(1));
        }
        for line in watcher.draw(60, 30, false, false).lines() {
            assert!(line.chars().count() <= 60, "{line:?}");
        }
    }
}

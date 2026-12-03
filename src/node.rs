//! A storage node's state: its data and its view of the ring.
//!
//! Routers can be wrong about who owns a key, so the node checks for itself:
//! it runs a command only if its own state says it should serve the
//! command's key, and otherwise refuses (see `Refusal`).
//!
//! The data, the view and the state of a membership change all sit behind
//! ONE lock, and each command holds it from the check until it has finished.
//! So a command never overlaps a change of view or a batch of keys leaving or
//! arriving: a refused command has not run, and every command that ran saw
//! one consistent state. The argument that this loses no writes is in
//! `docs/migration.md`; the comments here point to its parts.

use crate::activity::{Activity, Kind};
use crate::client::Client;
use crate::command::Command;
use crate::db::{Budget, Db, Entry};
use crate::execute::execute;
use crate::frame::Frame;
use crate::internal::Internal;
use crate::migration::{self, Cursor, Import, Move};
use crate::ring::key_position;
use crate::status::{NodeInfo, Sending};
use crate::view::View;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// The most a source takes out of its data, and sends, in one batch. Small
/// enough that the lock is held only briefly, big enough that a move doesn't
/// take a round trip per key.
pub const BATCH: Budget = Budget {
    keys: 100,
    bytes: 1 << 20,
};

/// How long to wait for a destination's reply to one `IMPORT`.
const IMPORT_REPLY_PATIENCE: Duration = Duration::from_secs(10);
/// How long to keep retrying a destination that can't be reached.
const IMPORT_PATIENCE: Duration = Duration::from_secs(30);

/// A handle to one node's state. Cloning it is cheap: every clone (one per
/// connected client) points at the same state.
#[derive(Clone)]
pub struct Node {
    /// The node's name in the ring: the `host:port` it was started with.
    id: Arc<str>,
    state: Arc<Mutex<State>>,
    batch: Budget,
    /// How many data commands have run whose replies haven't been written
    /// yet (see `ReplyOwed`).
    unreplied: Arc<AtomicUsize>,
}

/// A reply the node owes: a data command has run, and its reply hasn't been
/// written to the connection yet. Drop it once the reply is written (or the
/// connection is gone).
///
/// A node that is leaving the ring waits until it owes nothing before it
/// reports its part done. Routers rely on that: when a connection to a node
/// breaks and the node has left the ring, they resend the command to the new
/// owner, which is only safe if a node that has left never ran a command
/// without writing its reply first. (See "remove-node" in the design.)
#[must_use = "drop it once the reply is written"]
pub struct ReplyOwed(Arc<AtomicUsize>);

impl Drop for ReplyOwed {
    fn drop(&mut self) {
        self.0.fetch_sub(1, AtomicOrdering::SeqCst);
    }
}

struct State {
    view: View,
    db: Db,
    /// Set from `BEGIN` until the next view is installed.
    transition: Option<Transition>,
    /// What the node has been doing, for `cluster-ctl watch`.
    activity: Activity,
}

/// What a node knows while the cluster moves from its view (epoch E) to
/// `next` (epoch E+1). Its view stays E until the end, so `CLUSTER VIEW`
/// still answers E.
struct Transition {
    next: View,

    // As a source:
    /// The stretches of the ring it is giving away, in ring order.
    outgoing: Vec<Move>,
    /// Who it gives them to. Every batch goes to each of them, even with no
    /// keys for one, so that each knows how far this node has got.
    destinations: Vec<String>,
    /// `sent_below` in the design: every moving key below this has been
    /// taken out of `db`. Moves forward in the same lock hold as the take.
    sent_below: Cursor,
    /// The batch taken out of `db` that not every destination has confirmed
    /// yet. It is kept until they have, so the keys are never only "on the
    /// wire": if sending fails, a later `MIGRATE` sends it again.
    in_flight: Option<Arc<Batch>>,
    /// Whether a `MIGRATE` is running now (only one may).
    migrating: bool,
    /// How many keys it has handed over (confirmed by their new owners).
    sent_keys: u64,

    // As a destination:
    /// `received_below[S]` in the design, for each source S that gives this
    /// node keys: everything S sends from below this is stored here.
    received_below: HashMap<String, Cursor>,
}

/// One batch of a source's keys: for each destination, the keys going there.
/// After it, the source's cursor is `below`.
struct Batch {
    below: Cursor,
    entries: BTreeMap<String, Vec<Entry>>,
}

impl Batch {
    fn len(&self) -> usize {
        self.entries.values().map(Vec::len).sum()
    }
}

/// Why a node won't run a command on a key.
#[derive(Debug, Clone, PartialEq)]
pub enum Refusal {
    /// `-MOVED <epoch> <owner>`: the key isn't ours under our view.
    Moved(Moved),
    /// `-ASK <node>`: the key was ours, but has left (or is leaving) for `node`.
    Ask(String),
    /// `-TRYAGAIN ...`: the key is on its way to us, but hasn't arrived.
    TryAgain,
}

impl Refusal {
    pub fn to_frame(&self) -> Frame {
        match self {
            Refusal::Moved(moved) => moved.to_frame(),
            Refusal::Ask(node) => Frame::Error(format!("ASK {node}")),
            Refusal::TryAgain => Frame::Error("TRYAGAIN this key is still on its way here".into()),
        }
    }

    /// Recognises a refusal. Any other reply gives `None`.
    pub fn from_frame(frame: &Frame) -> Option<Refusal> {
        if let Some(moved) = Moved::from_frame(frame) {
            return Some(Refusal::Moved(moved));
        }
        let Frame::Error(message) = frame else {
            return None;
        };
        if let Some(node) = message.strip_prefix("ASK ")
            && !node.is_empty()
            && !node.contains(' ')
        {
            return Some(Refusal::Ask(node.to_string()));
        }
        if message == "TRYAGAIN" || message.starts_with("TRYAGAIN ") {
            return Some(Refusal::TryAgain);
        }
        None
    }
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

impl State {
    /// Why node `me` won't serve `key` right now, or `None` if it will.
    /// This is the table "Who serves a key" in `docs/migration.md`.
    fn refusal(&self, me: &str, key: &[u8]) -> Option<Refusal> {
        let position = key_position(key);
        let old = self.view.ring.owner_at(position);
        let moved = || {
            Refusal::Moved(Moved {
                epoch: self.view.epoch,
                owner: old.map(str::to_string),
            })
        };
        let Some(transition) = &self.transition else {
            return (old != Some(me)).then(moved);
        };

        match (old, transition.next.ring.owner_at(position)) {
            // Not moving: as before.
            (Some(old), Some(new)) if old == me && new == me => None,
            // Moving away from us: ours until our cursor passes it.
            (Some(old), Some(new)) if old == me => transition
                .sent_below
                .has_passed(position)
                .then(|| Refusal::Ask(new.to_string())),
            // Moving to us: ours once everything below it has arrived.
            (Some(old), Some(new)) if new == me => {
                let arrived = transition
                    .received_below
                    .get(old)
                    .is_some_and(|received| received.has_passed(position));
                (!arrived).then_some(Refusal::TryAgain)
            }
            // Someone else's, before and after.
            _ => Some(moved()),
        }
    }

    /// Takes the next batch of moving keys out of the data, and moves the
    /// cursor past them, in this one lock hold. From now on these keys are
    /// refused with `ASK` (step 4.1 of add-node in the design).
    fn take_batch(&mut self, budget: Budget) -> Batch {
        let State { db, transition, .. } = self;
        let transition = transition
            .as_mut()
            .expect("only called during a transition");
        let mut budget = budget;
        let mut entries: BTreeMap<String, Vec<Entry>> = transition
            .destinations
            .iter()
            .map(|destination| (destination.clone(), Vec::new()))
            .collect();

        let mut below = Cursor::End;
        if let Cursor::Below(cursor) = transition.sent_below {
            for stretch in transition.outgoing.iter().filter(|m| m.last >= cursor) {
                let first = stretch.first.max(cursor);
                let (taken, stopped_before) = db.take(first, stretch.last, &mut budget);
                entries
                    .get_mut(&stretch.to)
                    .expect("every destination has a list")
                    .extend(taken);
                if let Some(position) = stopped_before {
                    below = Cursor::Below(position);
                    break;
                }
            }
        }
        transition.sent_below = below;
        Batch { below, entries }
    }
}

impl Transition {
    /// How far this node has got in handing keys over, if it has any to
    /// hand over (see `Sending`).
    fn sending(&self) -> Option<Sending> {
        if self.outgoing.is_empty() {
            return None;
        }
        // Spans are counted in u128: a stretch can be the whole ring, 2^64
        // positions, one more than a u64 holds.
        let (mut done, mut total) = (0u128, 0u128);
        for stretch in &self.outgoing {
            let span = u128::from(stretch.last - stretch.first) + 1;
            total += span;
            done += match self.sent_below {
                Cursor::End => span,
                Cursor::Below(cursor) if cursor > stretch.last => span,
                Cursor::Below(cursor) => u128::from(cursor.saturating_sub(stretch.first)),
            };
        }
        Some(Sending {
            sent: self.sent_keys,
            done: (done >> 16) as u64,
            total: (total >> 16) as u64,
        })
    }

    /// What this node still has to do before it can install `next`, if anything.
    fn unfinished(&self) -> Option<String> {
        if !self.outgoing.is_empty() && (self.sent_below != Cursor::End || self.in_flight.is_some())
        {
            return Some("it is still sending keys".into());
        }
        let waiting: BTreeSet<&str> = self
            .received_below
            .iter()
            .filter(|(_, received)| **received != Cursor::End)
            .map(|(source, _)| source.as_str())
            .collect();
        if !waiting.is_empty() {
            return Some(format!("it is still receiving keys from {waiting:?}"));
        }
        None
    }
}

impl Node {
    /// A node with no data and no view (epoch 0), so it owns nothing until
    /// the coordinator tells it otherwise.
    pub fn new(id: impl Into<String>) -> Node {
        Node::with_batch(id, BATCH)
    }

    /// Like `new`, but sends keys in batches of at most `batch`.
    pub fn with_batch(id: impl Into<String>, batch: Budget) -> Node {
        Node {
            id: id.into().into(),
            state: Arc::new(Mutex::new(State {
                view: View::empty(),
                db: Db::default(),
                transition: None,
                activity: Activity::default(),
            })),
            batch,
            unreplied: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    pub fn view(&self) -> View {
        self.lock().view.clone()
    }

    /// Runs a client command, unless we shouldn't serve one of its keys.
    pub fn run(&self, command: Command) -> Frame {
        self.run_owing(command).0
    }

    /// Like `run`, but if the command ran on a key, also returns the reply
    /// it now owes, to be dropped once the reply has been written.
    pub fn run_owing(&self, command: Command) -> (Frame, Option<ReplyOwed>) {
        let mut state = self.lock();

        let keys: Vec<&[u8]> = match &command {
            // We refuse the whole EXISTS if any key would be refused, so that
            // its count is from one instant on one node. (The router splits
            // EXISTS by owner, so this only happens when the router is behind
            // or a key is moving.)
            Command::Exists { keys } => keys.iter().map(Vec::as_slice).collect(),
            // PING and SELECT have no key, so they're never refused.
            other => other.key().into_iter().collect(),
        };
        for key in &keys {
            if let Some(refusal) = state.refusal(&self.id, key) {
                let (counter, then) = match &refusal {
                    Refusal::Moved(moved) => (
                        "moved",
                        format!(
                            "→ MOVED {} (epoch {})",
                            moved.owner.as_deref().unwrap_or("nobody"),
                            moved.epoch
                        ),
                    ),
                    Refusal::Ask(node) => ("ask", format!("→ ASK {node} (already sent)")),
                    Refusal::TryAgain => ("tryagain", "→ TRYAGAIN (not here yet)".into()),
                };
                state.activity.count(counter, 1);
                state
                    .activity
                    .record_command(Kind::Redirect, command.name(), key, Some(&then));
                return (refusal.to_frame(), None);
            }
        }
        if let Some(key) = keys.first() {
            let kind = if command.writes() {
                Kind::Write
            } else {
                Kind::Read
            };
            let more = (keys.len() > 1).then(|| format!("(+{} more)", keys.len() - 1));
            let State { activity, .. } = &mut *state;
            activity.count("served", 1);
            activity.record_command(kind, command.name(), key, more.as_deref());
        }

        // Counted under the lock, so a node that has just handed over its
        // last keys knows no command it ran can be missing from the count.
        // (PING, ECHO and SELECT touch no data, so they don't matter.)
        let owed = (!keys.is_empty()).then(|| {
            self.unreplied.fetch_add(1, AtomicOrdering::SeqCst);
            ReplyOwed(self.unreplied.clone())
        });
        (execute(command, &mut state.db), owed)
    }

    /// Runs one of the commands our own processes send (see `internal.rs`).
    pub async fn run_internal(&self, command: Internal) -> Frame {
        let result = match command {
            Internal::MyId => return Frame::Bulk(self.id.as_bytes().to_vec()),
            Internal::View => return self.view().to_frame(),
            Internal::Info => return self.info().to_frame(),
            Internal::Activity(since) => return self.lock().activity.report(since).to_frame(),
            Internal::SetView(view) => self.set_view(view),
            Internal::Begin(next) => self.begin(next),
            Internal::Import(import) => self.import(import),
            Internal::Migrate(epoch) => {
                return match self.migrate(epoch).await {
                    Ok(sent) => Frame::Integer(sent as i64),
                    Err(message) => Frame::Error(message),
                };
            }
            Internal::Status
            | Internal::AddNode(_)
            | Internal::RemoveNode(_)
            | Internal::Router(_)
            | Internal::Routers => Err(
                "ERR this is a storage node: send membership commands to the coordinator".into(),
            ),
        };
        match result {
            Ok(()) => Frame::Simple("OK".into()),
            Err(message) => Frame::Error(message),
        }
    }

    pub fn info(&self) -> NodeInfo {
        let state = self.lock();
        NodeInfo {
            keys: state.db.key_count() as u64,
            sending: state.transition.as_ref().and_then(Transition::sending),
        }
    }

    /// Installs a newer view. Views only ever move forward: an older one is
    /// refused, and the same one again is accepted (so a retry is harmless).
    ///
    /// During a transition, the only view it takes is the one it is moving
    /// to, and only once its own part is done: so a mistake elsewhere can't
    /// make it give up keys it hasn't handed over, or serve keys it hasn't
    /// received.
    pub fn set_view(&self, view: View) -> Result<(), String> {
        let mut state = self.lock();
        if let Some(transition) = &state.transition {
            if view == state.view {
                return Ok(()); // a retry of the view we already have
            }
            if view != transition.next {
                return Err(format!(
                    "ERR this node is moving to a different view for epoch {}",
                    transition.next.epoch
                ));
            }
            if let Some(unfinished) = transition.unfinished() {
                return Err(format!(
                    "ERR this node can't switch to epoch {} yet: {unfinished}",
                    view.epoch
                ));
            }
            let epoch = view.epoch;
            state.view = view;
            state.transition = None;
            state.activity.set("epoch", epoch);
            state
                .activity
                .record(Kind::Change, format_args!("now at epoch {epoch}"));
            return Ok(());
        }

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
                let epoch = view.epoch;
                state.view = view;
                state.activity.set("epoch", epoch);
                state
                    .activity
                    .record(Kind::Change, format_args!("now at epoch {epoch}"));
                Ok(())
            }
        }
    }

    /// `CLUSTER BEGIN`: starts the transition to `next`. Nothing changes
    /// hands yet: with every cursor at the start, the node serves exactly
    /// what it served before. A retry is harmless.
    pub fn begin(&self, next: View) -> Result<(), String> {
        let mut state = self.lock();
        if state.view == next {
            return Ok(()); // this transition has already finished here
        }
        if let Some(transition) = &state.transition {
            return if transition.next == next {
                Ok(())
            } else {
                Err(format!(
                    "ERR this node is already moving to a different view for epoch {}",
                    transition.next.epoch
                ))
            };
        }
        if next.epoch != state.view.epoch + 1 {
            return Err(format!(
                "ERR this node is at epoch {}, so it can't move to epoch {}",
                state.view.epoch, next.epoch
            ));
        }

        let moves = migration::moves(&state.view.ring, &next.ring);
        let outgoing: Vec<Move> = moves
            .iter()
            .filter(|stretch| stretch.from == *self.id)
            .cloned()
            .collect();
        let destinations: BTreeSet<String> = outgoing.iter().map(|m| m.to.clone()).collect();
        let received_below: HashMap<String, Cursor> = moves
            .iter()
            .filter(|stretch| stretch.to == *self.id)
            .map(|stretch| (stretch.from.clone(), Cursor::START))
            .collect();
        let plan = if !destinations.is_empty() {
            format!("will send keys to {}", list(&destinations))
        } else if !received_below.is_empty() {
            format!(
                "will receive keys from {}",
                list(&received_below.keys().cloned().collect::<BTreeSet<_>>())
            )
        } else {
            "no keys move here".into()
        };
        state.activity.record(
            Kind::Change,
            format_args!("moving to epoch {}: {plan}", next.epoch),
        );
        state.transition = Some(Transition {
            next,
            outgoing,
            destinations: destinations.into_iter().collect(),
            sent_below: Cursor::START,
            in_flight: None,
            migrating: false,
            sent_keys: 0,
            received_below,
        });
        Ok(())
    }

    /// `CLUSTER IMPORT`, on a destination: stores the keys and moves the
    /// source's `received_below` forward, in one lock hold. From then on we
    /// serve those keys (step 4.2 of add-node in the design).
    ///
    /// A key we have already received (below the old `received_below`) is
    /// skipped, not stored again: it may have been written since it arrived.
    /// That makes sending the same `IMPORT` twice harmless, so a source can
    /// safely resend one whose reply it never got.
    pub fn import(&self, import: Import) -> Result<(), String> {
        let mut state = self.lock();
        let State {
            view,
            db,
            transition,
            activity,
        } = &mut *state;
        let Some(transition) = transition else {
            return Err("ERR this node isn't in a membership change".into());
        };
        let Some(received) = transition.received_below.get_mut(&import.source) else {
            return Err(format!(
                "ERR {} has no keys to give this node",
                import.source
            ));
        };
        if import.below < *received {
            return Err(format!(
                "ERR {} went backwards: it already sent keys below {:?}",
                import.source, received
            ));
        }
        // Check every key before storing any, so a bad IMPORT changes nothing.
        for (key, _) in &import.entries {
            let position = key_position(key);
            let ours = view.ring.owner_at(position) == Some(import.source.as_str())
                && transition.next.ring.owner_at(position) == Some(&*self.id)
                && import.below.has_passed(position);
            if !ours {
                return Err(format!(
                    "ERR {} sent a key that doesn't move from it to this node",
                    import.source
                ));
            }
        }

        let first = *received == Cursor::START;
        let mut stored = 0;
        for (key, value) in import.entries {
            if !received.has_passed(key_position(&key)) {
                db.insert(key, value);
                stored += 1;
            }
        }
        *received = import.below;
        activity.count("received", stored);
        if first {
            activity.record(
                Kind::Change,
                format_args!("receiving keys from {}", import.source),
            );
        }
        if import.below == Cursor::End {
            activity.record(
                Kind::Change,
                format_args!("has every key from {}", import.source),
            );
        }
        Ok(())
    }

    /// `CLUSTER MIGRATE <epoch>`, on a source: hands every key it is losing
    /// in the change to `epoch` to its new owner, a batch at a time, and
    /// returns how many keys it has sent in this change (counting any
    /// earlier, interrupted `MIGRATE`). Only one runs at a time.
    ///
    /// If it fails part way, nothing is lost: the batch being sent stays in
    /// `in_flight`, and running `MIGRATE` again carries on from there. If
    /// the node has already installed `epoch`, there is nothing left to do.
    pub async fn migrate(&self, epoch: u64) -> Result<u64, String> {
        let leaving;
        {
            let mut state = self.lock();
            if state.view.epoch == epoch && state.transition.is_none() {
                return Ok(0); // finished earlier
            }
            match &mut state.transition {
                Some(transition) if transition.next.epoch == epoch => {
                    if transition.migrating {
                        return Err("ERR this node is already sending its keys".into());
                    }
                    transition.migrating = true;
                    leaving = !transition.next.ring.contains(&self.id);
                }
                _ => {
                    return Err(format!(
                        "ERR this node isn't moving to epoch {epoch} (did BEGIN reach it?)"
                    ));
                }
            }
        }

        let result = self.send_moving_keys().await;
        if result.is_ok() && leaving {
            self.wait_until_every_reply_is_written().await;
        }
        let mut state = self.lock();
        if let Some(transition) = &mut state.transition {
            transition.migrating = false;
        }
        match &result {
            Ok(sent) => state.activity.record(
                Kind::Change,
                format_args!("sent all {sent} of its moving keys"),
            ),
            Err(why) => state
                .activity
                .record(Kind::Error, format_args!("sending keys failed: {why}")),
        }
        drop(state);
        result
    }

    /// For a node leaving the ring, once all its keys are gone: waits until
    /// every data command it ran has had its reply written. It serves no
    /// key any more, so no new command can add to the count, and the count
    /// only goes down. Writing a reply only waits for room in the kernel's
    /// send buffer, so this is quick, even if a router is paused.
    async fn wait_until_every_reply_is_written(&self) {
        while self.unreplied.load(AtomicOrdering::SeqCst) > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    async fn send_moving_keys(&self) -> Result<u64, String> {
        let mut links: HashMap<String, Client> = HashMap::new();
        loop {
            let batch = {
                let mut state = self.lock();
                let transition = state.transition.as_mut().expect("migrating");
                match &transition.in_flight {
                    Some(batch) => batch.clone(),
                    None if transition.sent_below == Cursor::End => {
                        return Ok(transition.sent_keys);
                    }
                    None => {
                        let batch = Arc::new(state.take_batch(self.batch));
                        let transition = state.transition.as_mut().expect("migrating");
                        transition.in_flight = Some(batch.clone());
                        batch
                    }
                }
            };

            // Without the lock: hand the batch to every destination at once,
            // each over its own connection, and wait for every OK. Each
            // destination still gets its batches one at a time, in order,
            // which is all the design needs (assumption 2).
            let mut sends = tokio::task::JoinSet::new();
            for (destination, entries) in &batch.entries {
                let mut words = vec![b"CLUSTER".to_vec(), b"IMPORT".to_vec()];
                words.extend(migration::import_words(&self.id, batch.below, entries));
                let mut link = links.remove(destination);
                let destination = destination.clone();
                sends.spawn(async move {
                    let result = send_import(&mut link, &destination, &words).await;
                    (destination, link, result)
                });
            }
            // On an error we return at once, which stops the other sends
            // (dropping a JoinSet aborts its tasks). That's safe: the batch
            // stays in flight, and sending an IMPORT again is harmless.
            while let Some(done) = sends.join_next().await {
                let (destination, link, result) = done.expect("sending doesn't panic");
                if let Some(link) = link {
                    links.insert(destination, link);
                }
                result?;
            }

            let mut state = self.lock();
            let transition = state.transition.as_mut().expect("migrating");
            transition.in_flight = None;
            transition.sent_keys += batch.len() as u64;
        }
    }
}

/// Sends one `IMPORT` to `destination` over `link` until it is confirmed,
/// connecting again if the connection fails. Sending it twice is harmless
/// (see `Node::import`).
async fn send_import(
    link: &mut Option<Client>,
    destination: &str,
    words: &[Vec<u8>],
) -> Result<(), String> {
    let deadline = Instant::now() + IMPORT_PATIENCE;
    let mut pause = Duration::from_millis(10);
    loop {
        let reply = match link {
            Some(client) => client.call_within(IMPORT_REPLY_PATIENCE, words).await,
            None => match Client::connect(destination).await {
                Ok(client) => {
                    link.insert(client)
                        .call_within(IMPORT_REPLY_PATIENCE, words)
                        .await
                }
                Err(e) => Err(e),
            },
        };
        match reply {
            Ok(Frame::Simple(ok)) if ok == "OK" => return Ok(()),
            Ok(other) => {
                return Err(format!("ERR {destination} refused the keys: {other:?}"));
            }
            Err(e) => {
                *link = None;
                if Instant::now() >= deadline {
                    return Err(format!("ERR cannot hand keys to {destination}: {e}"));
                }
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(Duration::from_secs(1));
            }
        }
    }
}

/// `a, b and c`, for messages.
fn list<'a>(items: impl IntoIterator<Item = &'a String>) -> String {
    let items: Vec<&str> = items.into_iter().map(String::as_str).collect();
    match items.as_slice() {
        [] => String::new(),
        [one] => one.to_string(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ring::Ring;
    use crate::ring::key_position;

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

    #[tokio::test]
    async fn reports_what_it_has_been_doing() {
        let node = Node::new(ME);
        node.set_view(view(1, &[ME])).unwrap();
        let theirs = key_owned_by(&view(2, &[ME, OTHER]), OTHER);
        node.run(set("mine", "v"));
        node.run(get("mine"));
        node.set_view(view(2, &[ME, OTHER])).unwrap();
        node.run(get(&theirs));

        let reply = node.run_internal(Internal::Activity(0)).await;
        let report = crate::activity::Report::from_frame(&reply).unwrap();
        assert_eq!(report.counter("served"), 2);
        assert_eq!(report.counter("moved"), 1);
        assert_eq!(report.counter("epoch"), 2);
        let texts: Vec<&str> = report.events.iter().map(|e| e.text.as_str()).collect();
        assert_eq!(
            texts,
            [
                "now at epoch 1",
                "SET mine",
                "GET mine",
                "now at epoch 2",
                &format!("GET {theirs} → MOVED {OTHER} (epoch 2)"),
            ]
        );
        // Asking again from the last number gives nothing old.
        let again = node.run_internal(Internal::Activity(report.last_seq)).await;
        let again = crate::activity::Report::from_frame(&again).unwrap();
        assert!(again.events.is_empty());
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

    #[tokio::test]
    async fn answers_internal_commands() {
        let node = Node::new(ME);
        let run = |command| node.run_internal(command);
        assert_eq!(run(Internal::MyId).await, Frame::Bulk(bytes(ME)));
        assert_eq!(run(Internal::SetView(view(1, &[ME]))).await, ok());
        assert_eq!(run(Internal::View).await, view(1, &[ME]).to_frame());
        node.run(set("k", "v"));
        let info = NodeInfo {
            keys: 1,
            sending: None,
        };
        assert_eq!(run(Internal::Info).await, info.to_frame());
        for wrong in [
            Internal::Status,
            Internal::AddNode(OTHER.into()),
            Internal::SetView(view(0, &[])),
            Internal::Migrate(5),
        ] {
            assert!(matches!(run(wrong).await, Frame::Error(_)));
        }
        assert_eq!(run(Internal::Begin(view(2, &[ME, OTHER]))).await, ok());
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
    fn refusals_can_be_read_back() {
        for refusal in [
            Refusal::Moved(Moved {
                epoch: 3,
                owner: Some(OTHER.into()),
            }),
            Refusal::Ask(OTHER.into()),
            Refusal::TryAgain,
        ] {
            assert_eq!(Refusal::from_frame(&refusal.to_frame()), Some(refusal));
        }
        for other in ["ERR nope", "ASK", "ASK a b", "TRYAGAINX"] {
            assert_eq!(Refusal::from_frame(&Frame::Error(other.into())), None);
        }
        assert_eq!(Refusal::from_frame(&Frame::Simple("ASK a".into())), None);
    }

    // ---- Moving keys (docs/migration.md) ----

    const NEW: &str = "127.0.0.1:7003";

    fn tryagain() -> Frame {
        Refusal::TryAgain.to_frame()
    }

    fn ask(node: &str) -> Frame {
        Refusal::Ask(node.into()).to_frame()
    }

    /// ME and OTHER at epoch 1, both starting the move to epoch 2 with NEW
    /// added, and NEW, fresh, given epoch 1 first (as the coordinator does).
    /// ME holds `count` keys, of which some move to NEW.
    fn adding_new(count: usize) -> (Node, Node, Vec<String>) {
        let old = view(1, &[ME, OTHER]);
        let next = view(2, &[ME, OTHER, NEW]);
        let (me, new) = (Node::new(ME), Node::new(NEW));
        me.set_view(old.clone()).unwrap();
        new.set_view(old.clone()).unwrap();
        let keys: Vec<String> = (0..)
            .map(|i| format!("key:{i}"))
            .filter(|key| old.ring.owner(key.as_bytes()) == Some(ME))
            .take(count)
            .collect();
        for key in &keys {
            assert_eq!(me.run(set(key, "v1")), ok());
        }
        me.begin(next.clone()).unwrap();
        new.begin(next).unwrap();
        (me, new, keys)
    }

    fn moves_to_new(key: &str) -> bool {
        view(2, &[ME, OTHER, NEW]).ring.owner(key.as_bytes()) == Some(NEW)
    }

    /// Takes ME's next batch and hands it to NEW, as `MIGRATE` would.
    fn hand_over_one_batch(me: &Node, new: &Node, keys: usize) -> Cursor {
        let budget = Budget {
            keys,
            bytes: usize::MAX,
        };
        let batch = me.lock().take_batch(budget);
        let entries = batch.entries.get(NEW).cloned().unwrap_or_default();
        new.import(Import {
            source: ME.into(),
            below: batch.below,
            entries,
        })
        .unwrap();
        batch.below
    }

    #[test]
    fn begin_changes_nothing_by_itself() {
        let (me, new, keys) = adding_new(200);
        for key in &keys {
            assert_eq!(me.run(get(key)), Frame::Bulk(bytes("v1")));
            let at_new = if moves_to_new(key) {
                tryagain()
            } else {
                moved(1, Some(ME))
            };
            assert_eq!(new.run(get(key)), at_new);
        }
        // Keys that are OTHER's stay OTHER's on both.
        let theirs = key_owned_by(&view(2, &[ME, OTHER, NEW]), OTHER);
        assert_eq!(me.run(get(&theirs)), moved(1, Some(OTHER)));
        // Views still say epoch 1.
        assert_eq!(me.view().epoch, 1);
        assert_eq!(new.view().epoch, 1);
    }

    #[test]
    fn progress_goes_from_nothing_to_everything() {
        let (me, new, _) = adding_new(300);
        let progress = |node: &Node| node.info().sending;
        let start = progress(&me).expect("ME is giving keys away");
        assert_eq!((start.sent, start.done), (0, 0));
        assert!(start.total > 0);
        assert_eq!(progress(&new), None, "NEW gives nothing away");

        let mut last = start;
        loop {
            let below = hand_over_one_batch(&me, &new, 20);
            // (Sending is only counted once confirmed; do it as MIGRATE would.)
            let taken = new.info().keys - last.sent;
            me.lock().transition.as_mut().unwrap().sent_keys += taken;
            let now = progress(&me).unwrap();
            assert!(now.done >= last.done && now.sent >= last.sent);
            last = now;
            if below == Cursor::End {
                break;
            }
        }
        assert_eq!(last.done, last.total);
        assert_eq!(last.percent(), 100.0);
        assert_eq!(last.sent, new.info().keys);
    }

    /// The table in the design, checked after every batch: exactly one of
    /// ME and NEW serves each moving key, and it has every write.
    #[test]
    fn each_moving_key_is_served_by_exactly_one_node_at_every_step() {
        let (me, new, keys) = adding_new(300);
        let moving: Vec<&String> = keys.iter().filter(|key| moves_to_new(key)).collect();
        assert!(moving.len() > 20, "only {} keys move", moving.len());

        let mut round = 0;
        loop {
            let below = hand_over_one_batch(&me, &new, 7);
            round += 1;
            for key in &moving {
                let (at_me, at_new) = (me.run(get(key)), new.run(get(key)));
                let served = [&at_me, &at_new]
                    .iter()
                    .filter(|reply| Refusal::from_frame(reply).is_none())
                    .count();
                assert_eq!(
                    served, 1,
                    "{key} after round {round}: {at_me:?} / {at_new:?}"
                );
                if below.has_passed(key_position(key.as_bytes())) {
                    assert_eq!(at_me, ask(NEW));
                    // A write at the new owner lands on top of the old value.
                    assert_eq!(new.run(set(key, &format!("v{round}"))), ok());
                } else {
                    assert_eq!(at_new, tryagain());
                    assert_eq!(me.run(set(key, &format!("v{round}"))), ok());
                }
            }
            if below == Cursor::End {
                break;
            }
        }
        assert!(round > 3, "expected several batches, got {round}");
        // Every key ended up at the right place with its last write.
        for key in &keys {
            let (holder, other) = if moves_to_new(key) {
                (&new, &me)
            } else {
                (&me, &new)
            };
            let reply = holder.run(get(key));
            assert!(matches!(reply, Frame::Bulk(_)), "{key}: {reply:?}");
            assert!(Refusal::from_frame(&other.run(get(key))).is_some());
        }
        assert_eq!(
            me.info().keys + new.info().keys,
            keys.len() as u64,
            "no key is held twice or lost"
        );
    }

    #[test]
    fn a_repeated_import_does_not_undo_newer_writes() {
        let (me, new, keys) = adding_new(100);
        let batch = me.lock().take_batch(BATCH);
        assert_eq!(batch.below, Cursor::End);
        let import = Import {
            source: ME.into(),
            below: batch.below,
            entries: batch.entries[NEW].clone(),
        };
        new.import(import.clone()).unwrap();
        let key = keys.iter().find(|key| moves_to_new(key)).unwrap();
        assert_eq!(new.run(set(key, "newer")), ok());
        // The same IMPORT again (say its first reply was lost) changes nothing.
        new.import(import).unwrap();
        assert_eq!(new.run(get(key)), Frame::Bulk(bytes("newer")));
    }

    #[test]
    fn a_bad_import_is_refused_and_changes_nothing() {
        let (me, new, keys) = adding_new(100);
        let staying = keys.iter().find(|key| !moves_to_new(key)).unwrap();
        let moving = keys.iter().find(|key| moves_to_new(key)).unwrap();
        let entry = |key: &str| (bytes(key), crate::db::Value::String(bytes("x")));
        let bad = [
            // A key that isn't moving to NEW.
            Import {
                source: ME.into(),
                below: Cursor::End,
                entries: vec![entry(moving), entry(staying)],
            },
            // From a node that isn't in the ring at all.
            Import {
                source: "127.0.0.1:9999".into(),
                below: Cursor::End,
                entries: vec![],
            },
            // A key beyond the cursor it claims.
            Import {
                source: ME.into(),
                below: Cursor::START,
                entries: vec![entry(moving)],
            },
        ];
        for import in bad {
            assert!(new.import(import).is_err());
        }
        assert_eq!(new.info().keys, 0);
        assert_eq!(new.run(get(moving)), tryagain());

        // Going backwards is refused too.
        hand_over_one_batch(&me, &new, usize::MAX);
        let backwards = Import {
            source: ME.into(),
            below: Cursor::START,
            entries: vec![],
        };
        assert!(new.import(backwards).is_err());
    }

    #[test]
    fn the_next_view_is_refused_until_the_node_has_done_its_part() {
        let (me, new, _) = adding_new(100);
        let next = view(2, &[ME, OTHER, NEW]);
        assert!(
            me.set_view(next.clone()).is_err(),
            "it hasn't sent anything"
        );
        assert!(
            new.set_view(next.clone()).is_err(),
            "it hasn't received anything"
        );
        assert!(
            me.set_view(view(3, &[ME])).is_err(),
            "not the view it is moving to"
        );

        hand_over_one_batch(&me, &new, usize::MAX);
        // OTHER gives NEW keys too, and hasn't finished.
        assert!(
            new.set_view(next.clone()).is_err(),
            "OTHER hasn't sent anything"
        );
        assert_eq!(me.set_view(next.clone()), Ok(()));
        assert_eq!(me.view(), next);

        // OTHER holds no keys here, so its whole part is one empty IMPORT.
        new.import(Import {
            source: OTHER.into(),
            below: Cursor::End,
            entries: vec![],
        })
        .unwrap();
        assert_eq!(new.set_view(next.clone()), Ok(()));
        // And a retry of SETVIEW or BEGIN afterwards is harmless.
        assert_eq!(new.set_view(next.clone()), Ok(()));
        assert_eq!(new.begin(next), Ok(()));
    }

    #[test]
    fn begin_is_harmless_to_repeat_but_checks_the_epoch() {
        let (me, _, _) = adding_new(10);
        assert_eq!(me.begin(view(2, &[ME, OTHER, NEW])), Ok(()));
        assert!(me.begin(view(2, &[ME, NEW])).is_err());
        let fresh = Node::new(ME);
        fresh.set_view(view(1, &[ME])).unwrap();
        assert!(fresh.begin(view(3, &[ME, NEW])).is_err());
    }

    #[test]
    fn only_commands_that_ran_on_a_key_owe_a_reply() {
        let node = Node::new(ME);
        let old = view(1, &[ME, OTHER]);
        node.set_view(old.clone()).unwrap();
        let (_, owed) = node.run_owing(set(&key_owned_by(&old, ME), "v"));
        assert!(owed.is_some());
        assert_eq!(node.unreplied.load(AtomicOrdering::SeqCst), 1);
        drop(owed);
        assert_eq!(node.unreplied.load(AtomicOrdering::SeqCst), 0);
        // Refused, or touching no data: nothing owed.
        assert!(
            node.run_owing(set(&key_owned_by(&old, OTHER), "v"))
                .1
                .is_none()
        );
        assert!(node.run_owing(Command::Ping(None)).1.is_none());
    }

    /// Starts a node that serves on a free port; returns it and its address.
    async fn serving_node() -> (Node, String) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let node = Node::new(&address);
        tokio::spawn(crate::server::run(listener, node.clone()));
        (node, address)
    }

    #[tokio::test]
    async fn a_leaving_node_reports_done_only_once_every_reply_is_written() {
        let (stays, other) = serving_node().await;
        let leaves = Node::new(ME); // it only sends, so it needn't listen
        let old = view(1, &[ME, &other]);
        let next = view(2, &[&other]);
        leaves.set_view(old.clone()).unwrap();
        stays.set_view(old.clone()).unwrap();
        let key = key_owned_by(&old, ME);
        // A command has run, and its reply hasn't been written yet.
        let (reply, owed) = leaves.run_owing(set(&key, "v"));
        assert_eq!(reply, ok());

        leaves.begin(next.clone()).unwrap();
        stays.begin(next).unwrap();
        let migrating = leaves.clone();
        let migrate = tokio::spawn(async move { migrating.migrate(2).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        // The key has been handed over; only the reply is outstanding.
        assert_eq!(stays.run(get(&key)), Frame::Bulk(bytes("v")));
        assert!(
            !migrate.is_finished(),
            "it reported done while owing a reply"
        );

        drop(owed);
        let done = tokio::time::timeout(Duration::from_secs(2), migrate).await;
        assert_eq!(done.expect("it never reported done").unwrap(), Ok(1));
    }

    #[tokio::test]
    async fn a_node_that_stays_does_not_wait_for_replies() {
        // Under load a staying node always owes some reply, so waiting would
        // never end. Only a leaving node needs to wait.
        let (new, other) = serving_node().await;
        let stays = Node::new(ME);
        let old = view(1, &[ME]);
        let next = view(2, &[ME, &other]);
        stays.set_view(old.clone()).unwrap();
        new.set_view(old).unwrap();
        let kept = key_owned_by(&next, ME);
        let (_, owed) = stays.run_owing(set(&kept, "v"));
        stays.begin(next.clone()).unwrap();
        new.begin(next).unwrap();
        let done = tokio::time::timeout(Duration::from_secs(2), stays.migrate(2)).await;
        assert!(matches!(done, Ok(Ok(_))), "{done:?}");
        drop(owed);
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

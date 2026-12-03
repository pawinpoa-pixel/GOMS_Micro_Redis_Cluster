# Moving keys: the migration design

This is the plan for `cluster-ctl add-node` and `remove-node`. It was
written before any of it was built, and says which messages are sent, in
what order, and why no acknowledged write can be lost. add-node and
remove-node are now built (stages 8 to 10); the details settled while
building them are listed in
[Settled while building](#settled-while-building), and the steps below
name the code that carries them out. The README gives a shorter version of
the argument.

## What has to hold

From the assignment:

1. **No lost writes.** Once a write is acknowledged it survives, including
   while its key moves. When the cluster goes quiet, every read of a key sees
   its last acknowledged write (or a later one).
2. **No key is ever served by two nodes at once.**
3. **Don't stop the world.** Commands on keys that aren't moving carry on as
   before. Commands on keys that are moving may stall, but only briefly.
4. **Routers may be behind**, or paused with `SIGSTOP` and resumed later.
5. **One change at a time.** Nothing crashes; messages arrive, perhaps
   slowly.

## What already exists (stages 5a and 5b)

- A **view** is a ring plus an epoch. The coordinator holds the real one.
  Each node and router has its own copy, which may be behind.
- A node keeps its data and its view behind **one lock**. A command's
  ownership check and the command itself run under that one lock, so a
  refused command has not run, and no command can straddle a change of view.
- A node refuses a key it doesn't own with `-MOVED <epoch> <owner>`. A router
  that gets a newer epoch fetches that node's view and retries.
- The coordinator installs a new view on every node *before* it hands the
  view to routers. So a router is never ahead of the nodes.

## The idea in one paragraph

A change from epoch E (ring R) to epoch E+1 (ring R′) goes through a
**transition**. During it the nodes still use epoch E, but each one also
knows R′. A key **moves** if its owner under R (its *source*) differs from
its owner under R′ (its *destination*). Each source walks around the ring
from position 0 upwards, taking its moving keys out of its own data a batch
at a time and sending them to their destinations. Its **cursor** marks how
far it has got: every moving key below the cursor has left. A destination
serves a moving key only once it has received everything below that key's
position. Once every source is done, the coordinator ends the transition by
installing epoch E+1 everywhere.

## Which keys move

A key's position is `xxh3(key)`, as now. Key `k` moves if
`owner_R(k) ≠ owner_R′(k)`. Every node can work this out by itself from R and
R′, so nobody sends lists of keys around.

- **add-node N:** every moving key goes from its old owner to N.
- **remove-node X:** every key X owned goes to its new owner, and nothing
  else moves.

To find "my moving keys from position c onwards" without scanning all its
data, a node will keep its data ordered by ring position (a `BTreeMap` keyed
by `(position, key)` instead of today's `HashMap`). Taking the next batch is
then a range lookup, so holding the lock for it takes time in proportion to
the batch, not to the size of the database.

## A node's state during a transition

Alongside its view (E, R), a node in a transition has:

- **next**: the view it is moving to (E+1, R′). Its view stays E until the
  transition ends: `CLUSTER VIEW` still answers E, so a router that catches
  up from a node can't get ahead of the keys;
- as a source, **`sent_below`**: its cursor. Every moving key it owned with a
  position below this has been taken out of its data and sent. It starts at
  0, and "done" means past the top of the ring;
- as a destination, **`received_below[S]`** for each source S. Everything S
  sent from below this position has been stored here. Each starts at 0.

## Who serves a key

Every data command checks this under the node's one lock, before running
(`State::refusal` in `src/node.rs`). For key `k` at position `p`, on node Y
in a transition:

| `owner_R(p)` | `owner_R′(p)` | Y does |
|---|---|---|
| Y | Y | serves it (the key isn't moving) |
| Y | D ≠ Y | Y is the source: serves it if `p ≥ sent_below`, otherwise replies `-ASK D` |
| S ≠ Y | Y | Y is the destination: serves it if `p < received_below[S]`, otherwise replies `-TRYAGAIN` |
| anyone else | anyone else | `-MOVED E owner_R(p)`, as today |

Outside a transition, nothing changes from today. A multi-key `EXISTS` is
refused as a whole if any of its keys would be.

## Messages

All are RESP commands starting with `CLUSTER`, like the ones that exist now.

| From → to | Command | Meaning |
|---|---|---|
| cluster-ctl → coordinator | `CLUSTER ADDNODE <addr>` / `CLUSTER REMOVENODE <addr>` | Make the change. Replies only once it has finished, with how many keys moved. A second change while one is running gets an error. |
| cluster-ctl → coordinator | `CLUSTER STATUS` | Each node's key count, and the progress of a change (see [below](#what-cluster-ctl-status-shows)). |
| coordinator → every node | `CLUSTER BEGIN <view E+1>` | Start the transition: next = E+1, cursor 0, nothing received. The node must be at epoch E. |
| coordinator → each source | `CLUSTER MIGRATE <E+1>` | Move all your moving keys for the change to E+1. Replies when done, with how many keys moved (0 if the node has already installed E+1). |
| source → destination | `CLUSTER IMPORT <source> <below> [<key> <value>]...` | Store these keys, then set `received_below[source] = below`. Keys below the old `received_below[source]` are skipped (see below). Replies OK once stored. |
| coordinator → every node | `CLUSTER SETVIEW <view E+1>` | Exists already. Ends the transition. A node refuses it if its own part isn't finished. |
| node → router | `-ASK <node>` | "This key has left me; it is at (or on its way to) that node." |
| node → router | `-TRYAGAIN ...` | "This key is on its way to me but hasn't arrived." |

## add-node, step by step

1. cluster-ctl sends `CLUSTER ADDNODE N`. The coordinator refuses if another
   change is running.
2. The coordinator checks that N is fresh: epoch 0 (`CLUSTER VIEW`) and no
   keys (`CLUSTER INFO`). An empty node can't bring back old data. Then it
   checks that N is the node it says it is (`CLUSTER MYID`, as at startup)
   and installs the current view E on N (`CLUSTER SETVIEW`), so that N knows
   ring R too. N isn't in R, so it still owns nothing. If anything fails up
   to here, nothing has changed, and the coordinator simply forgets the
   change.
3. It sends `CLUSTER BEGIN <E+1, R + N>` to every node, N included, and waits
   for all of them to answer. Nothing has moved yet, and with every cursor at
   0 each node serves exactly what it served under E. So it doesn't matter
   that nodes start the transition one at a time.
4. It sends `CLUSTER MIGRATE <E+1>` to every source (every old node) at
   once. Each source runs this loop until it reaches the top of the ring
   (`Node::migrate` in `src/node.rs`):
   1. Under its lock: take up to one batch of its moving keys at positions
      ≥ `sent_below` (say 100 keys or 1 MB). Remove them from its data. Set
      `sent_below` to just past the last position taken, or to "done" if
      none are left. If several keys share that last position, they are all
      taken together.
   2. Without the lock: send the batch to each destination in a
      `CLUSTER IMPORT` along with the new `sent_below`, and wait for OK.
      (For add-node there is one destination.) The destination stores it and
      moves `received_below[S]` under its own lock (`Node::import`). Until
      every destination has said OK, the source keeps the batch in memory
      (`in_flight`), so the keys are never only "on the wire".
5. When every source has answered, the coordinator sends
   `CLUSTER SETVIEW <E+1>` to every node. Then it starts handing out E+1,
   and replies OK to cluster-ctl.

## Settled while building

These came up while writing stage 8. None changes the argument above, but
each is a decision about the protocol, so they are listed here.

- **Every step is safe to repeat.** `BEGIN` again with the same view is
  accepted (also once the node has already installed it); `SETVIEW` again
  is accepted; `MIGRATE` names the epoch it is for, so a repeat after the
  node has finished just answers 0. If a change fails after step 3, the
  coordinator remembers it as unfinished, refuses any other change, and
  running the same `ADDNODE` again carries on. `cluster-ctl status` says so.
- **Sending an `IMPORT` twice is harmless.** If a source gets no reply (say
  the connection broke), it can't tell whether the destination stored the
  batch, so it sends it again. The destination stores only the keys at or
  above its old `received_below[S]`: those below have already arrived, and
  may have been written since, so overwriting them would lose writes. A
  source retries a destination it can't reach for 30 s; after that its
  `MIGRATE` fails, but the batch stays `in_flight`, so nothing is lost and
  a later `MIGRATE` sends it again.
- **A destination checks what it is sent.** An `IMPORT` is refused, with
  nothing stored, if any key doesn't move from that source to this node, or
  lies beyond the cursor it comes with, or if the cursor goes backwards.
- **Only the right view ends a transition.** During a transition a node
  takes no view but the one it is moving to, and only once its own part is
  done: as a source, its cursor is at the end and nothing is in flight; as
  a destination, every source's `received_below` is at the end.
- **Batch size.** At most 100 keys or 1 MB per batch, set by
  `storage-node --batch-keys`. A batch never splits the keys at one ring
  position.
- **During a change, `status` lists the nodes of both views**, so a node
  being added or removed shows how many keys it has so far.
- **A removed node can't simply be added back.** It isn't fresh any more
  (it has epoch E+1), so it has to be restarted empty first.

## How it is tested

- `src/node.rs` walks one source and one destination through a transition
  a batch at a time, and after every batch checks that each moving key is
  served by exactly one of them, with every write it was given.
- `tests/migration.rs` runs nodes, a coordinator and two routers over TCP,
  with eight clients writing (mostly `RPUSH`, so a lost or doubled write
  shows for good) to keys that are about to move, while a node is added to
  three, or one of four is removed. It then checks every acknowledged
  write, and that each key is on exactly its new owner. Every node that
  receives keys sits behind a proxy that slows down only `IMPORT` traffic.
  On one machine an `IMPORT` nearly always arrives before a command sent
  there by `ASK`, so without the slow link this test passed even with the
  destination serving keys before they arrived.
- To check that these tests can fail, three bugs were planted one at a
  time: the destination serves a moving key before it arrives; the source
  keeps serving a key it has taken out; the source stops serving only after
  the `IMPORT` is confirmed ("copy, then delete"). Each made both the
  add-node and the remove-node test fail in every run.
- `src/node.rs` checks that a leaving node doesn't answer `MIGRATE` while
  it owes a reply (that test fails if the wait is taken out), and that a
  node that stays doesn't wait.
- With the real binaries and `redis-benchmark` running 100 clients, a node
  was removed (about 72,000 keys moved in 0.6 s) and its process killed at
  once; the benchmark saw no errors, and 200,000 known keys all read back
  correctly through both routers. Repeated through the scripts and
  `cluster-ctl` (stage 10): add-node moved 75,715 keys in 0.25 s and
  remove-node 67,752 in 0.11 s, both under the same load, with the same
  result.
- `tests/migration.rs` also polls `CLUSTER STATUS` while a node leaves over
  slow links, and checks that it shows the change part way through, that
  only the leaving node is sending, and that its count never goes back. With
  the progress frozen at zero, it fails.
- `tests/scripts.rs` does what mrc-check does: starts a node with
  `start-node.sh`, runs `cluster-ctl add-node` and then `remove-node`, and
  checks the exit codes (1 for a change that can't be made) and that every
  key is still there.
- The course's own checker, mrc-check, passes: its default schedule, and
  `--strict` runs with no rate limit (about 55,000 requests a second) that
  repeat pause-a-router, add, remove and stop-the-node for a minute. The
  hardest kept a router paused through three adds and three removes, so it
  woke six epochs behind with three of its nodes gone; with 200,000 more
  keys loaded, each of the 48 changes moved tens of thousands of keys. No
  request failed, and no violation was found. `tests/scripts.rs` runs
  mrc-check when `MRC_CHECK` points at it; with a planted bug (a
  destination that drops one key of every `IMPORT`) it fails with lost
  writes.

## remove-node, step by step

The same, with ring R − X, and X as the only source (`Coordinator::carry_out`
runs both). The coordinator refuses to remove a node that isn't in the ring,
or the last one (its keys would have nowhere to go). Three differences:

- There is no step 2: X is already known.
- X has several destinations. Each batch goes to every destination, possibly
  with no keys, so that each one's `received_below[X]` keeps up. A batch is
  sent to all of them at once, each over its own connection; each
  destination still gets X's batches one at a time, in order.
- **X must send every reply before it reports done.** The router assumes
  that a node which has left the ring cannot have run a command whose
  connection then broke (see `route` in `src/router.rs`). That holds only
  if X never exits between running a command and replying to it. So before
  X answers `CLUSTER MIGRATE`, it waits until every data command it ran has
  had its reply written. Each data command that runs is counted, under the
  node's lock, as a reply owed (`ReplyOwed` in `src/node.rs`), and stops
  counting once its reply is written. Once X has sent its last batch it
  serves no key, so nothing new is counted and the count only goes down.
  (Replies to refused commands don't matter: a refused command never ran.)
  Only a node that is leaving waits: one that stays always owes some reply
  under load, and doesn't need to.

At step 5, X gets `SETVIEW E+1` like everyone else. It then owns nothing,
so a router that is still behind gets `MOVED E+1` from it and catches up.
After `remove-node` returns, X serves nothing and owes no replies, so it can
be shut down safely, as the assignment requires.

**Why "written" is enough, even if X is then shut down at once.** A
written reply sits in the kernel's send buffer. When a process exits, the
kernel still sends what is buffered, then closes the connection, unless the
connection also has bytes the process never read, in which case it may
reset it and drop the buffer. A router sends a node one command at a time
and waits for each reply. So on any one connection, either X still owes a
reply (and the router has sent nothing since, so there is nothing unread,
and the reply is delivered), or the router has its reply (and anything
unread is a command X never ran, which the router can safely send to the
new owner once it sees X has left the ring).

## One key, from start to finish

Key `k` moves from S to D during add-node. A router R1 still has epoch E
throughout. Time goes down the page.

```text
 S (source)                        D (destination)                 router R1 (epoch E)
 ---------------------------------------------------------------------------------------
 BEGIN: sent_below = 0             BEGIN: received_below[S] = 0
 serves k (p ≥ 0)                  refuses k (p ≥ 0)
                                                                   SET k a → S: OK      (1)
 [lock] takes k = "a" in a batch,
 sent_below = p+1 [unlock]
                                                                   SET k b → S: ASK D   (2)
                                                                     → D: TRYAGAIN
 IMPORT(S, p+1, k="a") ──────────▶ [lock] stores k = "a",
                                   received_below[S] = p+1 [unlock]
                                                                   (pause 1 ms, start over)
                                                                   SET k b → S: ASK D
                                                                     → D: OK            (3)
 ... every source done ...
 SETVIEW E+1                       SETVIEW E+1
                                                                   GET k → S: MOVED E+1 (4)
                                                                   catches up, → D: "b"
```

1. Before the take, only S serves `k`, and its write lands in S's data.
2. Between the take and the import, nobody serves `k`. The command is
   refused, so it hasn't run, and the router tries again. This gap is the
   brief stall: one `IMPORT` round trip.
3. After the import, only D serves `k`. It already holds `"a"`, so `b` lands
   on top of it.
4. A router still at epoch E after the change catches up exactly as in stage
   5b.

## Why no acknowledged write is lost

- A write is acknowledged only after it has run on some node, under that
  node's lock, and that node's ownership check passed in the same lock hold.
- For a moving key at position p, S serves it only while `p ≥ sent_below`.
  D serves it only while `p < received_below[S]`. D's value can only reach
  S's (D learns it from S's own message, sent after S set it), so
  `received_below[S] ≤ sent_below`. **At most one of them serves `k` at any
  moment, and once S stops, it never starts again.**
- S stops serving `k` in the same lock hold in which it takes `k`'s value out
  of its data. So the value taken includes every write S ever acknowledged
  for `k`.
- D starts serving `k` in the same lock hold in which it stores that value.
  So the first command D runs on `k` sees every write S acknowledged.
- If `k` didn't exist on S, nothing is sent. Nobody serves it between S
  stopping and D starting, so no write can land in between and get lost.
- Keys that don't move never change hands, so nothing above applies to them.
- Ending the transition doesn't change who serves anything. Once every
  source is done, the table above gives exactly the E+1 owners. So the order
  in which nodes install E+1 doesn't matter. A node refuses `SETVIEW E+1`
  until its own part of the transition is finished, so a mistake in the
  coordinator can't make it throw keys away.

## Why no key is served by two nodes

Non-moving keys have the same owner under R and R′. For moving keys, see the
second point above: the source serves `p ≥ sent_below` and the destination
serves `p < received_below[S] ≤ sent_below`, which never overlap.

## What routers do

- **`MOVED` with a newer epoch:** fetch that node's view and retry, as now.
- **`ASK D`:** send the same command to D once, without changing the view.
  This is what keeps the stall short. Without it, a router at epoch E would
  keep going back to S until the whole migration ended.
- **`TRYAGAIN`:** pause (1 ms, doubling up to 50 ms) and start again from
  the router's own view. The router gives up only after 5 s of such pauses
  (see below for why that is not measured by the clock).
- **Lost connection after an `ASK`:** never resend. D isn't in ring E (for
  add-node), so the "the node has left the ring" rule would wrongly call a
  resend safe. With no crashes this shouldn't happen anyway.
- **`EXISTS`:** if a node refuses a group of keys with `ASK` or `TRYAGAIN`,
  ask about each key on its own, as is done for `MOVED` today.

**Stale and paused routers.** Nodes never look at a router's epoch: they
decide from their own state alone. A router older than E gets `MOVED` with
a newer epoch and catches up, as now. While a router holds E, the table above
sends it to the right node by `ASK`. Once all sources
are done, a router at E+1 goes straight to the new owners, who already serve
everything. That holds even if it caught up from a node that installed E+1
before the others did. A router paused with `SIGSTOP` keeps the replies that
reached it before the pause (the kernel holds them), and after it resumes
it is just a stale router.

**Patience is not clock time** (stage 12). The router's 5 s of patience
counts only the pauses it chooses to make between refusals that taught it
nothing, and learning a newer view starts the count again. At first it
was a deadline set when a command arrived. A router paused for longer than
5 s while holding a command then woke up, got its first refusal (its view
was now old), found the deadline passed, and sent the client an error
without even catching up once. mrc-check never hit this, because it pauses
a router just before a change and the window is tiny; a unit test with a
slow link in front of a removed node showed it.

## How long things stall

- **Keys that aren't moving:** only while a source holds its lock to take a
  batch. With batches of about 100 keys, that is microseconds.
- **A key that is moving:** from the take until the import is stored (one
  round trip between two nodes), plus the router's first 1 ms pause.
- The latency experiment measured both while a node was added
  ([experiments](experiments/README.md#latency-during-migration)): moving
  keys went from 230 to 330 µs at p50 and 350 to 580 µs at p99, the cost of
  one `ASK` hop; keys not moving, 230 to 263 µs at p50. No command needed
  even the router's first 1 ms pause, so neither the batch size nor the
  pauses needed tuning.

## What `cluster-ctl status` shows

The coordinator asks every node for `CLUSTER INFO`. A node that is sending
keys adds three numbers to its key count: how many keys its destinations
have confirmed so far, and how much of its moving stretches lies below its
cursor out of how much there is in all. Keys sit at hash positions, so they
are spread evenly around the ring, and that share is a fair estimate of how
far through the node is. The coordinator adds the sources up:

```
  127.0.0.1:7401    9352 keys  (3.1%)  sending: 58300 keys so far, 86% done
removing 127.0.0.1:7401: moving keys, about 86% done (58300 keys moved)
```

The share is counted in units of 2^16 positions, so that a stretch as big
as the whole ring (2^64 positions) fits, and several nodes' shares add up
without overflowing.

## Other designs considered

- **Freeze, copy, flip:** freeze all moving keys, copy them, switch epoch.
  Simplest to argue, but every moving key is stuck for the whole copy, and
  that grows with the data.
- **Copy live, then catch up:** copy while serving, log the writes made
  during the copy, replay the log, then switch. It never blocks, but it needs
  a write log and a "final catch-up" step that is easy to get subtly wrong.
- **Redis Cluster's `ASK`, key by key:** close to this design. Redis needs an
  extra `ASKING` command before the redirected command, because its
  destination can't tell whether a key has arrived. Here the destination can
  tell from `received_below`, so it decides on its own.

## Please check these when reviewing

This is where an assistant's reasoning is most likely to be confidently
wrong, so these are the assumptions the argument rests on:

1. Each node runs every data command, and every change to its migration
   state (take, store, cursor), under its one lock.
2. A source sends its `IMPORT`s to a destination one at a time, never
   starting the next before the last is confirmed (a retry after a broken
   connection resends the same one). So `received_below` only ever grows,
   and never passes `sent_below`.
3. The coordinator sends `MIGRATE` only after every node has answered
   `BEGIN`, and `SETVIEW E+1` only after every source has answered
   `MIGRATE`.
4. Every process computes the same position for a key (xxh3, seed 0) and the
   same ring from the same nodes. Both are already true.
5. Nothing crashes. If something did, a transition could be left half done;
   the assignment doesn't ask us to handle that.

## How it was built

- **Stage 8 (done):** the data ordered by position, the transition state
  and the serving table on nodes, `BEGIN` / `MIGRATE` / `IMPORT`, `ASK` and
  `TRYAGAIN` in the router, and add-node in the coordinator. Tests drive a
  migration with traffic running and check every acknowledged write
  afterwards.
- **Stage 9 (done):** remove-node, including waiting for every reply
  before reporting done.
- **Stage 10 (done):** `cluster-ctl add-node` / `remove-node`, and progress
  in `status`.
- **Stage 11 (done):** pass mrc-check, plus `scripts/stop-node.sh` for its
  `--stop-node`.
- **Stage 12 (done):** several routers, any of them paused. The router's
  patience fix above; mrc-check passes in strict mode with three routers,
  each paused in turn for 8 s while a node is added and another removed.
- **Stage 13 (done):** the balance and movement experiments, in
  [experiments](experiments/README.md).
- **Stage 14 (done):** the latency-during-migration and router-overhead
  experiments, run by `docs/experiments/live.sh`.
- **Stage 15 (done):** the final README, and a last check of everything
  from a fresh build.

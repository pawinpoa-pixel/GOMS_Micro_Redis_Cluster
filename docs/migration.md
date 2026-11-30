# Moving keys: the migration design

This is the plan for `cluster-ctl add-node` and `remove-node`, written
before any of it is built. It says which messages are sent, in what order,
and why no acknowledged write can be lost. The README will take its
argument from here once the code exists.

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

Every data command checks this under the node's one lock, before running.
For key `k` at position `p`, on node Y in a transition:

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
| cluster-ctl → coordinator | `CLUSTER ADDNODE <addr>` / `CLUSTER REMOVENODE <addr>` | Make the change. Replies only once it has finished. A second change while one is running gets an error. |
| cluster-ctl → coordinator | `CLUSTER STATUS` | Exists already. Will also show the progress of a change. |
| coordinator → every node | `CLUSTER BEGIN <view E+1>` | Start the transition: next = E+1, cursor 0, nothing received. The node must be at epoch E. |
| coordinator → each source | `CLUSTER MIGRATE` | Move all your moving keys. Replies when done, with how many keys moved. |
| source → destination | `CLUSTER IMPORT <source> <below> [<key> <value>]...` | Store these keys, then set `received_below[source] = below`. Replies OK once stored. |
| coordinator → every node | `CLUSTER SETVIEW <view E+1>` | Exists already. Ends the transition. A node refuses it if its own part isn't finished. |
| node → router | `-ASK <node>` | "This key has left me; it is at (or on its way to) that node." |
| node → router | `-TRYAGAIN ...` | "This key is on its way to me but hasn't arrived." |

## add-node, step by step

1. cluster-ctl sends `CLUSTER ADDNODE N`. The coordinator refuses if another
   change is running.
2. The coordinator checks that N is the node it says it is (`CLUSTER MYID`,
   as at startup), and that it is fresh: epoch 0 and no keys
   (`CLUSTER INFO`). An empty node can't bring back old data. Then it
   installs the current view E on N (`CLUSTER SETVIEW`, as at startup), so
   that N knows ring R too. N isn't in R, so it still owns nothing.
3. It sends `CLUSTER BEGIN <E+1, R + N>` to every node, N included, and waits
   for all of them to answer. Nothing has moved yet, and with every cursor at
   0 each node serves exactly what it served under E. So it doesn't matter
   that nodes start the transition one at a time.
4. It sends `CLUSTER MIGRATE` to every source (every old node) at once.
   Each source runs this loop until it reaches the top of the ring:
   1. Under its lock: take up to one batch of its moving keys at positions
      ≥ `sent_below` (say 100 keys or 1 MB). Remove them from its data. Set
      `sent_below` to just past the last position taken, or to "done" if
      none are left. If several keys share that last position, they are all
      taken together.
   2. Without the lock: send the batch to each destination in a
      `CLUSTER IMPORT` along with the new `sent_below`, and wait for OK.
      (For add-node there is one destination.)
5. When every source has answered, the coordinator sends
   `CLUSTER SETVIEW <E+1>` to every node. Then it starts handing out E+1,
   and replies OK to cluster-ctl.

## remove-node, step by step

The same, with ring R − X, and X as the only source. Two differences:

- X has several destinations. Each batch goes to every destination, possibly
  with no keys, so that each one's `received_below[X]` keeps up.
- **X must send every reply before it reports done.** The router assumes
  that a node which has left the ring cannot have run a command whose
  connection then broke (see `route` in `src/router.rs`). That holds only
  if X never exits between running a command and replying to it. So before
  X answers `CLUSTER MIGRATE`, it waits until every data command it ran has
  had its reply written. (A count of commands between "ran" and "reply
  written" does this. Replies to refused commands don't matter: a refused
  command never ran.) After `remove-node` returns, X serves nothing and owes
  no replies, so it can be shut down safely, as the assignment requires.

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
  the router's own view. As now, the router gives up only after 5 s.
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

## How long things stall

- **Keys that aren't moving:** only while a source holds its lock to take a
  batch. With batches of about 100 keys, that is microseconds.
- **A key that is moving:** from the take until the import is stored (one
  round trip between two nodes), plus the router's first 1 ms pause.
- The latency experiment (p50 and p99, for moving and non-moving keys while
  a node is added) will measure both, and will show whether the batch size
  or the router's pauses need tuning.

## What `cluster-ctl status` will show

The coordinator asks each source for its cursor. Because the cursor moves
around the ring, the share of a source's moving range that lies below it
gives a percentage. For example: `adding 127.0.0.1:7411: 37% (1234 keys
moved)`.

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
2. A source sends its `IMPORT`s to a destination over one connection, one at
   a time, waiting for each OK. So `received_below` only ever grows, and
   never passes `sent_below`.
3. The coordinator sends `MIGRATE` only after every node has answered
   `BEGIN`, and `SETVIEW E+1` only after every source has answered
   `MIGRATE`.
4. Every process computes the same position for a key (xxh3, seed 0) and the
   same ring from the same nodes. Both are already true.
5. Nothing crashes. If something did, a transition could be left half done;
   the assignment doesn't ask us to handle that.

## How it will be built

- **Stage 8:** the data ordered by position, the transition state and the
  serving table on nodes, `BEGIN` / `MIGRATE` / `IMPORT`, `ASK` and
  `TRYAGAIN` in the router, and add-node in the coordinator. Tests drive a
  migration with traffic running and check every acknowledged write
  afterwards.
- **Stage 9:** remove-node, including waiting for every reply before
  reporting done.
- **Stage 10:** `cluster-ctl add-node` / `remove-node`, and progress in
  `status`.
- **Stage 11:** pass mrc-check.

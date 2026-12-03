# Micro-Redis Cluster

Micro-Redis (GOMS Mini 2) turned into a cluster that can grow and shrink
while it serves traffic, without losing an acknowledged write.

- **Storage nodes** hold the keys. Keys are spread over a consistent-hash
  ring: a key's position is the 64-bit xxh3 hash of its bytes (seed 0), and
  each node sits at 100 points on the ring (virtual nodes).
- **Routers** speak RESP to clients (`redis-cli`, `redis-benchmark`, any
  Redis client) and forward each command to the node that owns its key.
  Any number can run; they share nothing and may fall behind.
- The **coordinator** holds the authoritative ring and carries out
  membership changes.
- **`cluster-ctl`** asks the coordinator for its status, or to add or remove a
  node.

Each is a separate process, and they talk over TCP.

```text
  redis-cli ──▶ router :6379 ─┐               ┌─▶ storage node :7401
  redis-cli ──▶ router :6380 ─┼──────────────┼─▶ storage node :7402
                              │               └─▶ storage node :7403
                              └─ ring from ─▶ coordinator :7400 ◀── cluster-ctl
```

Contents: [Run it](#run-it) ·
[Use it](#use-it) ·
[Add and remove nodes](#add-and-remove-nodes) ·
[Watch it live](#watch-it-live) ·
[Check it with mrc-check](#check-it-with-mrc-check) ·
[How it works](#how-it-works) ·
[Experiments](#experiments) ·
[Test it](#test-it) ·
[Where AI got it wrong](#where-ai-got-it-wrong) ·
[What's where](#whats-where)

## Run it

You need Rust (stable, edition 2024) and, to talk to the cluster,
`redis-cli` (it comes with Redis: `brew install redis` on macOS).

**1. Start a cluster.** From the repository's folder:

```bash
scripts/start-cluster.sh
```

This builds the release binaries (about 15 s the first time) and starts
three storage nodes (127.0.0.1:7401–7403), a coordinator (127.0.0.1:7400)
and two routers (127.0.0.1:6379 and 6380), all in the background, and
returns once every one of them answers. Logs and pid files go to `run/`.
The ports aren't the 7000s of the assignment's example because macOS's
AirPlay Receiver listens on port 7000.

**2. Talk to it** through either router:

```bash
redis-cli -p 6379 set name Ada
redis-cli -p 6380 get name
```

**3. Look at it:**

```bash
target/release/cluster-ctl status
```

```text
epoch 1, 100 virtual nodes per storage node
3 storage nodes, 2 keys:
  127.0.0.1:7401  1 keys  (50.0%)
  127.0.0.1:7402  1 keys  (50.0%)
  127.0.0.1:7403  0 keys  (0.0%)
no membership change in progress
```

For a live view that keeps updating, run `target/release/cluster-ctl watch`
in a second terminal (see [Watch it live](#watch-it-live)).

**4. Stop it:**

```bash
scripts/stop-cluster.sh
```

This stops every process the scripts started, including nodes added later
and paused routers, and keeps the logs. Nothing is saved to disk, so the
next cluster starts empty.

`start-cluster.sh` can be changed with environment variables, for example
five nodes and three routers:

```bash
NODE_PORTS="7401 7402 7403 7404 7405" ROUTER_PORTS="6379 6380 6381" scripts/start-cluster.sh
```

| Variable | Default | |
|---|---|---|
| `NODE_PORTS` | `7401 7402 7403` | the first storage nodes |
| `ROUTER_PORTS` | `6379 6380` | the routers |
| `COORDINATOR_PORT` | `7400` | |
| `VNODES` | `100` | virtual nodes per storage node |
| `MRC_RUN_DIR` | `run` | where logs and pid files go |
| `MRC_BIN_DIR` | `target/release` | use these binaries instead of building |

### Running the programs yourself

The scripts only start the four programs with the right flags. To run them
by hand, for example on several machines, start the storage nodes first,
then the coordinator (it waits until every node has the ring), then the
routers:

```bash
target/release/storage-node --addr 10.0.0.1:7401        # on each node's machine
target/release/coordinator  --addr 10.0.0.9:7400 --vnodes 100 \
    --node 10.0.0.1:7401 --node 10.0.0.2:7401 --node 10.0.0.3:7401
target/release/router       --addr 10.0.0.9:6379 --coordinator 10.0.0.9:7400
```

A storage node's `--addr` is also its name in the cluster, so it must be an
address that the other processes can reach (not `0.0.0.0`). Prefer an IP
address, or a hostname with only one address: a process listens on just
the first address its name resolves to. Every program has `--help`.

Nothing in the code assumes one machine: each process listens on, and is
known by, only the address it is given. It has only been run on one
machine, though. The closest check gave every process a different kind of
address (`127.0.0.1`, IPv6 `[::1]`, and `localhost`), then added and
removed a node under `redis-benchmark` load; every key read back
correctly. Nothing is encrypted or authenticated, so keep it on a network
you trust.

## Use it

Through a router, the cluster speaks the subset of Redis that Micro-Redis
supports. Its replies were compared with a real Redis 7.4's, command by
command, and match apart from `SELECT` (below) and the wording of the
error for an unknown command.

| Command | |
|---|---|
| `PING [message]`, `ECHO message` | |
| `GET key`, `SET key value` | strings |
| `EXISTS key [key ...]` | keys may live on different nodes |
| `LPUSH key value [value ...]`, `RPUSH ...` | lists |
| `LRANGE key start stop`, `LLEN key` | |
| `SELECT 0` | as in Redis Cluster, only database 0 exists |

```text
$ redis-cli -p 6379
127.0.0.1:6379> rpush queue a b c
(integer) 3
127.0.0.1:6379> lrange queue 0 -1
1) "a"
2) "b"
3) "c"
127.0.0.1:6379> exists name queue nope
(integer) 2
127.0.0.1:6379> select 1
(error) ERR SELECT is not allowed in cluster mode
```

Not supported: `DEL`, `INCR`, expiry (`SET ... EX`), `BLPOP`/`BRPOP` and
transactions. A storage node can be asked directly, but it only answers
for keys it owns; for the others it says who does, as Redis Cluster does:

```text
$ redis-cli -p 7401 get name
(error) MOVED 1 127.0.0.1:7402
```

## Add and remove nodes

**Add a node.** `scripts/start-node.sh` starts one more empty storage node
(on 127.0.0.1:7411, or the next free port) and prints its address.
`cluster-ctl add-node` adds it, and returns once every key that now
belongs to it has moved there:

```bash
target/release/cluster-ctl add-node "$(scripts/start-node.sh | tail -1)"
```

```text
added 127.0.0.1:7411: 20294 keys moved to it in 12.9ms
```

**Remove a node.** `remove-node` moves every key off a node. Once it
returns, the node serves nothing and owes no replies, so it can be stopped:

```bash
target/release/cluster-ctl remove-node 127.0.0.1:7401
scripts/stop-node.sh 127.0.0.1:7401
```

```text
removed 127.0.0.1:7401: 21934 keys moved off it in 32.3ms; it can be shut down now
stopped 127.0.0.1:7401
```

Clients can keep going the whole time: no command fails and none is lost.
Both commands exit with 0 when the change is done, and with 1 and a reason
on stderr if it can't be made: the node is already in the cluster, isn't
in it, isn't a fresh empty node, is the last one, or another change is
still running:

```text
cluster-ctl: ERR 127.0.0.1:7411 is already in the cluster
```

While keys move, `cluster-ctl status` from another terminal shows how far
it has got:

```text
removing 127.0.0.1:7401: moving keys, about 86% done (58300 keys moved)
```

A removed node can't be added back as it is: restart it empty first (it
remembers the ring it left). `cluster-ctl --coordinator host:port` talks
to a coordinator that isn't on 127.0.0.1:7400.

## Watch it live

`redis-cli` only shows the reply to each command you type. To see what the
whole cluster is doing, open a second terminal next to it and run:

```bash
target/release/cluster-ctl watch
```

That terminal becomes a live, coloured view, redrawn four times a second,
until you press Ctrl-C:

- **Storage nodes:** each one's keys and share (the bar compares it with
  the fullest node), commands per second, how far it has got sending keys
  in a change, and how many commands it redirects (`MOVED`, `ASK`,
  `TRYAGAIN`).
- **Routers:** each one's epoch (yellow if it's behind), clients, commands
  per second and redirects it is following. A router paused with
  `kill -STOP` shows as not answering, with for how long.
- **Change:** the add or remove underway, with a progress bar.
- **Cluster events:** epochs, changes starting and finishing, nodes sending
  and receiving keys, routers catching up.
- **Latest commands:** each command as a storage node runs it, coloured by
  kind: writes green, reads cyan, redirected yellow, errors red.

Type a command into `redis-cli` and it shows up within a quarter of a
second, along with the node that ran it. Routers find the dashboard on
their own: each announces itself to the coordinator when it starts.

Here it is in the middle of adding a node, under `redis-benchmark` load,
with router 6391 paused (on spare ports, with nodes sending one key per
batch so the move lasts a few seconds; the command list is cut short):

```text
 ◆ MICRO-REDIS CLUSTER   epoch 1 · 100 vnodes per node · coordinator 127.0.0.1:7500        23:59:06

STORAGE NODES   4 nodes · 350,280 keys · 45,611 commands/s
  ● 127.0.0.1:7501  ███████████████░   100,992 keys  28.8%    13,831/s  sending 35%  ↪ 1,237 redirects/s
  ● 127.0.0.1:7502  ██████████████░░    95,153 keys  27.2%    13,012/s  sending 62%  ↪ 1,273 redirects/s
  ● 127.0.0.1:7503  ████████████████   109,596 keys  31.3%    15,009/s  sending 65%  ↪ 1,250 redirects/s
  ◐ 127.0.0.1:7504  ███████░░░░░░░░░    44,539 keys  12.7%     3,760/s  joining

ROUTERS   2 routers · 45,611 commands/s
  ● 127.0.0.1:6390  epoch 1     10 clients    45,611/s  ASK 3,760/s
  ⏸ 127.0.0.1:6391  no answer for 1.1 s (paused?)

CHANGE  ⟳ adding 127.0.0.1:7504  ▓▓▓▓▓▓▓▓▓▓▓▓░░░░░░░░░░░░ 50%  43,230 keys moved

CLUSTER EVENTS   newest last
  23:59:05.473  :7501        moving to epoch 2: will send keys to 127.0.0.1:7504
  23:59:05.473  :7504        moving to epoch 2: will receive keys from 127.0.0.1:7501, 127.0.0.1:7502 and 127.0.0.1:7503
  23:59:05.474  :7504        receiving keys from 127.0.0.1:7502
  …
LATEST COMMANDS   45,611 commands/s on the storage nodes · newest last
  23:59:06.897  :7503        SET key:000000142572 → ASK 127.0.0.1:7504 (already sent)
  23:59:06.897  :7503        SET key:000000240646
  23:59:06.897  :7504        SET key:000000142572
```

The last lines show the protocol at work: `key:000000142572` has already
left 7503, so 7503 answers `ASK`, and the router sends the same `SET` to
7504, where the key now is.

`cluster-ctl watch --once` draws the view a single time and exits, which is
also what it does when its output isn't a terminal. `NO_COLOR=1` turns the
colours off. Watching costs the cluster nothing measurable: with it, the
router-overhead benchmark gave the same numbers as before.

## Check it with mrc-check

mrc-check is the course's black-box checker, in the course tools repository
(`goms-2026-t1-tools`). Build it there once:

```bash
cd /path/to/goms-2026-t1-tools
cargo build --release -p mrc-check
```

Then, from this repository, with a cluster started by
`scripts/start-cluster.sh` (replace the path with yours):

```bash
/path/to/goms-2026-t1-tools/target/release/mrc-check run \
  --router 127.0.0.1:6379 --router 127.0.0.1:6380 \
  --node 127.0.0.1:7401 --node 127.0.0.1:7402 --node 127.0.0.1:7403 \
  --start-node ./scripts/start-node.sh \
  --stop-node ./scripts/stop-node.sh \
  --ctl './target/release/cluster-ctl --coordinator 127.0.0.1:7400' \
  --router-pid @run/router-6380.pid
```

This runs mrc-check's default schedule for 60 s: pause router 6380, add a
node while it's paused, resume it, then remove the oldest node and stop it.
It ends with `PASS` and exit status 0. Run `scripts/stop-cluster.sh` and
`scripts/start-cluster.sh` between runs, since the nodes it removed are
gone.

For the demo, add `--schedule "" --duration 10m` so that mrc-check only
sends traffic, and make the changes by hand in another terminal:

```bash
target/release/cluster-ctl add-node "$(scripts/start-node.sh | tail -1)"
target/release/cluster-ctl remove-node 127.0.0.1:7401 && scripts/stop-node.sh 127.0.0.1:7401
```

To pause a router by hand, as mrc-check does: `kill -STOP $(cat
run/router-6380.pid)`, and `kill -CONT` with the same pid to resume it.

Harder runs that have passed too: `--strict` (stale reads also fail the
run), `--rate 0 --clients 32` (about 55,000 requests a second), and
`--repeat` with schedules that add and remove up to three nodes each while
a router is paused, `--router-pid` given for three routers. The longest
made 48 membership changes in 48 s, each moving tens of thousands of keys,
with no failed request. (With `--rate 0`, mrc-check's history grows by
gigabytes a minute and checking it takes a long time; a `--rate` of
20000 is plenty.)

## How it works

The full design, written before the code and kept up to date, is in
[docs/migration.md](docs/migration.md). This is the short version.

### The ring

A key's position is `xxh3_64(key)`. Virtual node *i* of a node is at
`xxh3_64("<address>#<i>")`, so a ring depends only on the set of node
addresses and the number of virtual nodes. Every process rebuilds the same
ring from those, and a ring travels over the network as just that list. A
key belongs to the first point at or after its position, going clockwise.
A **view** is a ring plus an **epoch**, a number that goes up by one with
each membership change; comparing epochs says whose view is newer.

### How ownership is checked

Every storage node holds its own view, and checks every data command
against it **before running it, under the same lock that guards its data**.
So a command is either refused and has had no effect, or it ran on a node
that owned its key at that moment. No command can straddle a change of
view. A node refuses a key it doesn't own with `MOVED <epoch> <owner>`.
A fresh node has no view and owns nothing, so it can't serve a key by
accident. Nodes never trust a router's idea of the ring: a router can be
arbitrarily out of date and still never get a wrong answer.

### How stale routers catch up

A router holds a view that may be behind, either because it hasn't heard of a
change yet, or because it was paused (`SIGSTOP`) through one or more. It
is never told about changes; it finds out when a node refuses it:

1. A node answers `MOVED` with an epoch newer than the router's. The router
   asks **that node** for its view (`CLUSTER VIEW`) over the connection it
   already has, and tries again. Every view a node holds came from the
   coordinator, and the coordinator installs a new view on every node
   *before* handing it to routers, so a router can never get ahead of the
   nodes.
2. If a node it needs can't be reached (it was removed and stopped while
   the router was paused), or the router's ring has no nodes, it asks the
   coordinator instead.
3. While keys are moving, nodes answer `ASK <node>` ("this key has left me
   for that node": the router sends the command there, once) or `TRYAGAIN`
   ("on its way to me": the router tries again at once, then pauses 1 ms,
   doubling up to 50 ms, between further tries).

Retrying is always safe, because a refused command never ran. A router
gives up on a command only after 5 s of its own pauses with nothing new
learned. That is not 5 s of clock time, so a router paused for minutes
while holding a command still catches up and answers it when resumed.

### Moving keys without losing a write

A change from epoch E (ring R) to E+1 (ring R′) is a **transition**. A key
*moves* if its owner under R (its source) differs from its owner under R′
(its destination); every node works this out for itself. Nodes keep their
data ordered by ring position.

1. The coordinator sends `CLUSTER BEGIN <E+1 view>` to every node. Nothing
   moves yet: each node still serves exactly what it served under E.
2. It sends `CLUSTER MIGRATE` to every source. Each source walks the ring
   upwards. Under its lock, it **takes** its next batch of moving keys (up to
   100) out of its data and moves its cursor `sent_below` past them. Then,
   outside the lock, it sends them in `CLUSTER IMPORT`, which the
   destination stores, and advances its own `received_below[source]` to
   match, under its lock. The source keeps the batch until the destination
   confirms, so a key is never only "on the wire".
3. When every source is done, the coordinator installs E+1 on every node
   (`CLUSTER SETVIEW`), then hands it to routers, then answers `cluster-ctl`.

During the transition, for a moving key at position *p*:

| Node | Serves the key when | Otherwise answers |
|---|---|---|
| source | *p* ≥ `sent_below` (not taken yet) | `ASK <destination>` |
| destination | *p* < `received_below[source]` (arrived) | `TRYAGAIN` |

**Why no acknowledged write is lost:**

- A write is acknowledged only after it ran on a node that passed its
  ownership check in the same lock hold.
- The destination learns `received_below` only from the source's own
  messages, sent after the source moved `sent_below`, so
  `received_below ≤ sent_below` always. The two conditions in the table
  can't both hold: **at most one node serves a key at any moment**, and once
  the source stops, it never starts again.
- The source stops serving a key in the same lock hold in which it takes
  the key's value out. So the value it sends includes every write it ever
  acknowledged for that key.
- The destination starts serving a key in the same lock hold in which it
  stores that value. So its first command on the key sees every write the
  source acknowledged.
- Between the two, nobody serves the key, so a write can't land anywhere and
  be forgotten; it is refused, and the router retries. That gap is the
  "brief stall": one `IMPORT` round trip.
- Ending the transition changes no one's answer, because once every
  source is done the table already gives the E+1 owners. A node refuses
  `SETVIEW E+1` until its own part is finished.
- An `IMPORT` sent twice (after a broken connection) is harmless: the
  destination skips keys below its `received_below`, which have arrived
  and may have been written since.
- **remove-node:** the leaving node doesn't report done until every reply
  it owes has been written. A router may resend a command to the new owner
  if its connection to a removed node broke; that is safe only if the
  removed node can't have run the command without replying. A written
  reply is delivered even if the process is stopped straight after.

The design doc follows one key through a change step by step, and lists the
assumptions this rests on.

### How it is tested

Unit tests walk a source and destination through a transition batch by
batch, checking after each that every moving key is served by exactly one
of them with every write. End-to-end tests run the real processes with
clients writing to keys that are about to move (mostly `RPUSH`, so a lost
or doubled write shows), while nodes are added and removed, then check
every acknowledged write. Each destination sits behind a proxy that slows
only `IMPORT` traffic; without it, on one machine, the dangerous window is
too short to hit (see [below](#where-ai-got-it-wrong)). Three deliberately
planted bugs each made those tests fail in every run, and mrc-check passes,
including strict runs with three routers paused in turn.

## Experiments

All four are described, with tables and the commands to rerun them, in
[docs/experiments](docs/experiments/README.md). Measured on one machine (a
10-core MacBook Pro, M1 Pro).

**Balance.** With one point per node, the fullest node holds up to 3× its
fair share. Each tenfold increase in virtual nodes cuts the spread by about
√10. At the default of 100, the fullest node is within 7–14% of average.

![Fullest node's share relative to the average, for 1 to 1,000 virtual nodes](docs/experiments/balance.svg)

**Movement.** Adding or removing a node moves within about one percentage
point of the ideal 1/N of the keys, and no key ever moves between two
nodes that both stay. `hash mod N` moves 67–91%. The experiment predicted
exactly how many keys the live cluster would move (47,062 and 50,346), and
`cluster-ctl` reported the same numbers.

![Share of keys that move when a node is added](docs/experiments/movement.svg)

**Latency during migration.** 16 clients through a router while a node is
added to three holding 500,000 keys (118,097 move, in about 108 ms; median
of five runs):

| Keys | p50 before → during | p99 before → during | Slowest |
|---|---|---|---|
| moving | 230 → 330 µs | 350 → 579 µs | 0.83 ms |
| not moving | 230 → 263 µs | 348 → 416 µs | 0.57 ms |

Nothing stops. A moving key costs one extra hop (`ASK`) once it has left its
old node; no command had to wait for a key to arrive. Everything is back
to normal as soon as the change ends.

![Latency of moving and staying keys around the change](docs/experiments/latency.svg)

**Router overhead.** `redis-benchmark` SET and GET, 50 clients:

| | Direct to a storage node | Through a router |
|---|---:|---:|
| one command at a time | 103,000/s | 77,700/s (−25%) |
| 16 commands pipelined | 360,000/s | 101,000/s (−72%) |

Without pipelining, a router costs a quarter of the throughput, because
every command makes two trips instead of one. The router forwards each
client's commands one at a time, so pipelining (not required by the
assignment) gains it little.

![Throughput straight to a storage node and through a router](docs/experiments/overhead.svg)

## Test it

```bash
cargo test
```

This runs 195 tests (about 15 s once built), including end-to-end tests
that start the real binaries through the scripts above, on free ports.

One more end-to-end test runs mrc-check itself. mrc-check lives outside this
repository, so that test only runs when you point it at the binary:

```bash
MRC_CHECK=/path/to/goms-2026-t1-tools/target/release/mrc-check \
  cargo test --release --test scripts -- --ignored
```

## Where AI got it wrong

This project was built with an AI assistant (Claude) writing most of the
code. It was wrong in several places that matter, and the pattern is
worth knowing: **every one of these passed the tests that existed when it
was written.** Each was caught by a real-load run, by a test designed to
fail, or by reading the code against the design.

1. **A migration test that couldn't fail.** The first end-to-end add-node
   test (clients writing during the change, then every acknowledged write
   checked) passed. It also passed with a bug planted on purpose: the new
   node serving keys before they arrived. On one machine the `IMPORT`
   carrying a key almost always arrives before the redirected command, so
   the dangerous window was never hit. *Caught by planting bugs to check the
   test.* Fix: a test proxy that slows only `IMPORT` traffic. With it, that
   bug and two others (the source keeps serving a key it has sent; "copy,
   then stop serving") each fail every run. Lesson: a passing migration
   test proves little until a planted bug makes it fail.
2. **A router that gave up on a command it was holding.** The router's 5 s
   of patience was a clock deadline set when a command arrived. A router
   paused longer than that, while holding a command, woke up, got one
   refusal from its old view, saw the deadline had passed, and returned an
   error without even trying to catch up. mrc-check never hit it (3.4
   million operations, 8 s pauses): the window is tiny. *Caught by reading
   the code against the design, then proven with a unit test* (a slow link
   in front of a removed node). Fix: count only the router's own pauses,
   and start again whenever it learns a newer view.
3. **A router that ran out of ports.** On every `MOVED`, the first router
   opened a new connection to the coordinator to ask for the ring, one at a
   time behind a lock. Unit tests passed. Under `redis-benchmark`, SET fell
   from 66,000 to 10,000 requests a second, and then macOS ran out of local
   ports (`Can't assign requested address`). *Caught by benchmarking the
   real binaries.* Fix: catch up from the node that refused, over the
   connection already open.
4. **Flaws in the written design.** The first draft said a node must be at
   epoch E to begin a change, but a freshly started node is at epoch 0
   (fixed: the coordinator first installs E on it). It claimed routers can
   only ever hold E or E+1, but a paused router can be many epochs behind.
   An earlier idea, that a node with no view should serve every key, would
   have let a fresh node serve keys it didn't own once add-node existed.
   *Caught in review of the design, before code was written.*
5. **An unstated assumption.** The router resends a command to the new
   owner when its connection to a removed node breaks. That's only safe if
   a removed node never exits between running a command and replying. The
   design didn't say so, and nothing enforced it. *Caught in a review pass.*
   Fix: a leaving node waits until every reply it owes is written before it
   reports done, with a test that fails if the wait is taken out.
6. **Smaller ones.** Replies differed from Redis: `LRANGE` and `SELECT`
   accepted `+1`, `01` and `-0` (Rust's integer parsing), which Redis
   rejects; *caught by comparing every command with a real Redis*. A
   check that ran no tests at all (a command stored in a zsh variable, which
   zsh doesn't split into words) and a home-made checker that reported
   "0 operations, PASS" both looked like passes; lesson: a pass with no work
   done is a bug. A step that undid a planted bug copied from the wrong
   path with its errors silenced, so the bug stayed in; *caught by checking
   that the original lines were back*.

## What's where

| Path | |
|---|---|
| `src/ring.rs`, `src/view.rs` | the ring, and a view (ring + epoch) |
| `src/node.rs` | a storage node: ownership checks, the transition, `IMPORT`, migrating |
| `src/router.rs` | routing, `MOVED` / `ASK` / `TRYAGAIN`, catching up |
| `src/coordinator.rs` | the authoritative view, add-node and remove-node |
| `src/activity.rs`, `src/watch.rs` | what each process reports, and the `cluster-ctl watch` view |
| `src/command.rs`, `src/execute.rs`, `src/db.rs` | the Micro-Redis commands |
| `src/frame.rs`, `src/parser.rs`, `src/connection.rs` | RESP |
| `src/bin/` | the four programs |
| `scripts/` | start and stop a cluster or a single node |
| `tests/` | end-to-end tests over TCP |
| `examples/` | the experiments |
| `docs/migration.md` | the migration design and its argument |
| `docs/experiments/` | experiment results, charts, and the scripts that make them |

# Micro-Redis Cluster

Micro-Redis (GOMS Mini 2) turned into a cluster: storage nodes hold the
keys, spread over a consistent-hash ring with virtual nodes; routers speak
RESP to clients and forward each command to the node that owns its key; a
coordinator holds the authoritative ring. Each is a separate process, and
they talk over TCP.

Work in progress. Nodes can be added and removed while the cluster is
serving, with `cluster-ctl` (see below).
How keys move without losing writes is in
[docs/migration.md](docs/migration.md).

## Run it

You need Rust (stable) and, to talk to the cluster, `redis-cli`.

```bash
scripts/start-cluster.sh
```

This builds the release binaries and starts three storage nodes
(127.0.0.1:7401–7403), a coordinator (127.0.0.1:7400) and two routers
(127.0.0.1:6379 and 6380) in the background. Logs and pid files go to `run/`.
(The ports aren't the 7000s used in the assignment's example, because macOS's
AirPlay Receiver listens on port 7000.)

```bash
redis-cli -p 6379 set name Ada
redis-cli -p 6380 get name
target/release/cluster-ctl status
scripts/stop-cluster.sh
```

`scripts/start-node.sh` starts one more empty storage node and prints its
address. This is what mrc-check's `--start-node` runs. `cluster-ctl
add-node` adds it to the cluster, and returns once every key that now
belongs to it has moved there:

```bash
target/release/cluster-ctl add-node "$(scripts/start-node.sh | tail -1)"
```

`remove-node` moves every key off a node. Once it returns, the node serves
nothing and owes no replies, so it can be stopped (`scripts/stop-node.sh`
is what mrc-check's `--stop-node` runs):

```bash
target/release/cluster-ctl remove-node 127.0.0.1:7401
scripts/stop-node.sh 127.0.0.1:7401
```

Both exit with 0 when the change is done, and with 1 and a sentence on
stderr if it can't be made (the node is already in the cluster, isn't in
it, or another change is running). While keys move, `cluster-ctl status`
from another terminal shows how far it has got:

```
removing 127.0.0.1:7401: moving keys, about 86% done (58300 keys moved)
```

## Check it with mrc-check

mrc-check is the course's black-box checker, in the course tools repository
(`goms-2026-t1-tools`). Build it there once:

```bash
cd /path/to/goms-2026-t1-tools
cargo build --release -p mrc-check
```

Then, from this repository, with the cluster started by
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

Harder runs that have passed too: `--strict` (stale reads also fail the
run), `--rate 0 --clients 32` (about 55,000 requests a second), and
`--repeat` with schedules that add and remove up to three nodes each while
a router is paused, `--router-pid` given for both routers. The longest
made 48 membership changes in 48 s, each moving tens of thousands of keys,
with no failed request.

## Experiments

How evenly keys spread across nodes, and how many move when a node joins or
leaves, measured with the cluster's own ring code and checked against the
live cluster: [docs/experiments](docs/experiments/README.md).

## Test it

```bash
cargo test
```

This includes end-to-end tests that run the real binaries through the
scripts above, on free ports.

One more end-to-end test runs mrc-check itself. It lives outside this
repository, so that test only runs when you point it at the binary:

```bash
MRC_CHECK=/path/to/goms-2026-t1-tools/target/release/mrc-check \
  cargo test --release --test scripts -- --ignored
```

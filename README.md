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
nothing and owes no replies, so it can be stopped:

```bash
target/release/cluster-ctl remove-node 127.0.0.1:7401
kill "$(cat run/node-7401.pid)"
```

Both exit with 0 when the change is done, and with 1 and a sentence on
stderr if it can't be made (the node is already in the cluster, isn't in
it, or another change is running). While keys move, `cluster-ctl status`
from another terminal shows how far it has got:

```
removing 127.0.0.1:7401: moving keys, about 86% done (58300 keys moved)
```

## Test it

```bash
cargo test
```

This includes end-to-end tests that run the real binaries through the
scripts above, on free ports.

# Micro-Redis Cluster

Micro-Redis (GOMS Mini 2) turned into a cluster: storage nodes hold the
keys, spread over a consistent-hash ring with virtual nodes; routers speak
RESP to clients and forward each command to the node that owns its key; a
coordinator holds the authoritative ring. Each is a separate process, and
they talk over TCP.

Work in progress. Nodes can be added and removed while the cluster is
serving (see below); `cluster-ctl add-node` / `remove-node` come next.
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
address. This is what mrc-check's `--start-node` runs. To add it to the
cluster (until `cluster-ctl add-node` exists), ask the coordinator directly;
it answers once the keys have moved, with how many did:

```bash
redis-cli -p 7400 CLUSTER ADDNODE "$(scripts/start-node.sh | tail -1)"
```

Removing a node works the same way. Once it answers, the node serves
nothing and owes no replies, so it can be stopped:

```bash
redis-cli -p 7400 CLUSTER REMOVENODE 127.0.0.1:7401
kill "$(cat run/node-7401.pid)"
```

## Test it

```bash
cargo test
```

This includes end-to-end tests that run the real binaries through the
scripts above, on free ports.

# Experiments

Each experiment can be run again from this repository. Balance and movement
use the cluster's own `Ring` code, the same code the coordinator, routers
and storage nodes run, so they measure this cluster rather than a model of
it. A live run below checks that. Latency and router overhead are measured
on a running cluster, on one machine (a 10-core MacBook Pro, M1 Pro).

```bash
cargo run --release --example balance  > docs/experiments/balance.csv
cargo run --release --example movement > docs/experiments/movement.csv
docs/experiments/live.sh                # latency and router overhead, about 3 minutes
python3 docs/experiments/plot.py        # redraws the charts (standard library only)
```

`live.sh` starts and stops its own clusters on the usual ports, so stop any
running cluster first. It needs `redis-benchmark`, which comes with Redis.

Balance and movement use a million keys named like real ones (`key:0`,
`key:1`, ...). Where a storage node's virtual nodes land depends on its
address, which is hashed, so every setting is tried with 20 different sets
of node addresses.

## Balance

How evenly are keys spread across storage nodes as the number of virtual
nodes per storage node varies? The measure is the fullest node's share
divided by the average share: 1.0× is perfect, and 2.0× means one node
holds twice its fair share.

![Fullest node's share relative to the average, for 1 to 1,000 virtual nodes](balance.svg)

| Storage nodes | Virtual nodes each | Fullest ÷ average (mean of 20) | Fullest ÷ average (worst of 20) | Emptiest ÷ average (mean) | Spread (std. dev. ÷ average) |
|---:|---:|---:|---:|---:|---:|
| 3 | 1 | 1.66× | 2.65× | 0.41× | 54% |
| 3 | 10 | 1.30× | 1.64× | 0.75× | 23% |
| 3 | 100 | 1.07× | 1.15× | 0.92× | 6.3% |
| 3 | 1,000 | 1.03× | 1.08× | 0.97× | 2.3% |
| 5 | 1 | 2.16× | 3.35× | 0.23× | 74% |
| 5 | 10 | 1.35× | 1.63× | 0.68× | 24% |
| 5 | 100 | 1.12× | 1.27× | 0.88× | 8.7% |
| 5 | 1,000 | 1.04× | 1.08× | 0.96× | 2.9% |
| 10 | 1 | 2.93× | 3.99× | 0.10× | 86% |
| 10 | 10 | 1.52× | 1.85× | 0.58× | 29% |
| 10 | 100 | 1.14× | 1.21× | 0.87× | 8.3% |
| 10 | 1,000 | 1.05× | 1.11× | 0.95× | 3.0% |

With one point per node, balance is mostly luck: a node can own almost
nothing, and with 10 nodes the fullest one averages three times its share.
Each tenfold increase in virtual nodes cuts the spread by about √10 ≈ 3.2,
as expected when a node's share is the sum of that many random gaps. This
cluster's default of 100 keeps the fullest node within about 7–14% of
average (27% at worst). Going to 1,000 costs little, since it means more
points on a ring that is rebuilt only when membership changes. Set
`VNODES=1000` for `start-cluster.sh` to use it; the 100 default stays
because 10% is already well inside what matters at this size.

## Movement

When a storage node is added or removed, what fraction of the keys moves?
Ideally only the new node's fair share, 1/(N+1), moves when one joins N
others, and only the leaver's keys, 1/N, when one of N leaves. Naive
`hash mod N` placement is shown for comparison. Both use 100 virtual nodes
per storage node, the default.

![Share of keys that move when a node is added, for consistent hashing, hash mod N and the ideal](movement.svg)

| Storage nodes before | Add: this cluster | Add: ideal | Add: hash mod N | Remove: this cluster | Remove: ideal | Remove: hash mod N |
|---:|---:|---:|---:|---:|---:|---:|
| 2 | 34.6% | 33.3% | 66.8% | 51.4% | 50.0% | 50.0% |
| 3 | 25.1% | 25.0% | 75.0% | 33.1% | 33.3% | 66.8% |
| 4 | 20.5% | 20.0% | 80.0% | 24.9% | 25.0% | 75.0% |
| 5 | 16.6% | 16.7% | 83.4% | 19.9% | 20.0% | 80.0% |
| 6 | 14.9% | 14.3% | 85.7% | 16.0% | 16.7% | 83.4% |
| 7 | 12.9% | 12.5% | 87.4% | 13.7% | 14.3% | 85.7% |
| 8 | 11.3% | 11.1% | 88.9% | 12.6% | 12.5% | 87.4% |
| 9 | 9.5% | 10.0% | 90.0% | 11.0% | 11.1% | 88.9% |
| 10 | 9.0% | 9.1% | 90.9% | 10.1% | 10.0% | 90.0% |

The ring moves within a point or so of the ideal. Every key that moved
went to the new node (when adding) or came from the removed one (when
removing): across all 360 changes tried, none moved between two nodes that
both stayed. `hash mod N` moves most of the data on every change, and the
more nodes there are, the worse it gets (N/(N+1) of all keys when adding),
because changing N renumbers the owner of almost every key.

**Checked against the live cluster.** For the cluster `start-cluster.sh`
starts, `cargo run --example movement` predicts exactly how many of the
200,000 keys `known:0`..`known:199999` should move: 47,062 when
`start-node.sh`'s first node is added, then 50,346 when 127.0.0.1:7401 is
removed. With those keys loaded, `cluster-ctl` reported
`added 127.0.0.1:7411: 47062 keys moved to it in 44.9ms` and
`removed 127.0.0.1:7401: 50346 keys moved off it in 75.4ms`: the same
numbers, to the key, and every key still read back correctly.

## Latency during migration

What do p50 and p99 latencies look like, for keys that are moving and for
keys that aren't, while a node is being added?
[`examples/latency.rs`](../../examples/latency.rs) loads 500,000 keys into
a three-node cluster through a router, then runs 16 clients through that
router, each sending one GET or SET at a time: 8 on keys that will move to
the new node, 8 on keys that will stay. After 2 seconds it adds a fourth
node, as `cluster-ctl add-node` does, and keeps going for 2 more. Every
command is timed, and counted in the phase in which it started.

The change moved 118,097 keys, exactly the number the example predicted from
the ring, and took 107–110 ms each time. The run was repeated five times on
a fresh cluster; the table gives the median of the five runs' figures.

![Latency of moving and staying keys in 10 ms slices around the change](latency.svg)

| Phase | Keys | Commands per run | p50 | p99 | p99.9 | Slowest (of all 5 runs) |
|---|---|---:|---:|---:|---:|---:|
| before | moving | 68,336 | 230 µs | 350 µs | 415 µs | 1.1 ms |
| before | staying | 68,354 | 230 µs | 348 µs | 416 µs | 1.2 ms |
| **during** | **moving** | 2,527 | **330 µs** | **579 µs** | **700 µs** | **0.83 ms** |
| during | staying | 3,189 | 263 µs | 416 µs | 482 µs | 0.57 ms |
| after | moving | 67,681 | 232 µs | 350 µs | 406 µs | 0.59 ms |
| after | staying | 68,079 | 231 µs | 346 µs | 400 µs | 0.57 ms |

Nothing stops. While keys move, commands on them take about 100 µs longer
at the median and 230 µs longer at p99, and the slowest of over 12,000 took
0.83 ms. The extra is one more hop: once the old owner has sent a key, it
answers `ASK` and the router sends the command to the new owner instead.
The chart shows that cost growing through the change, as more of the moving
keys have already been sent. No command waited for a key to arrive: the
router retries a first `TRYAGAIN` at once and pauses 1 ms before any
later one, and no command took that long. Keys that aren't moving slow
down a little too (p50 230 → 263 µs), because the same nodes and the same
machine are busy copying keys. Once the change is over, both are back to
where they started.

On one machine the copying is fast. Over a slower network the change would
take longer, and moving keys would pay the extra hop for longer; the tests
in `tests/migration.rs` that put a slow link in front of a node (described in
[docs/migration.md](../migration.md)) check that it stays correct then.

## Router overhead

How much throughput is lost by going through a router, compared with
talking to a single storage node directly? `redis-benchmark` sends SET and
GET with random keys from 50 connections (`-t set,get -n 200000 -r 100000
-c 50`), five times each. For the direct runs the cluster has a single
storage node, so that node owns every key and answers everything itself (in
a bigger cluster it would refuse the keys it doesn't own).

![Throughput straight to a storage node and through a router, with and without pipelining](overhead.svg)

| Setup | Pipelining | Requests/s (median of 5) | p50 | p99 | Throughput vs direct |
|---|---:|---:|---:|---:|---:|
| storage node, directly | none | 103,000 | 0.27 ms | 0.35 ms | — |
| through a router | none | 77,700 | 0.55 ms | 0.78 ms | −25% |
| router, three storage nodes | none | 74,000 | 0.62 ms | 0.83 ms | −28% |
| storage node, directly | 16 commands | 360,000 | 1.77 ms | 3.52 ms | — |
| through a router | 16 commands | 101,000 | 0.89 ms | 1.21 ms | −72% |
| router, three storage nodes | 16 commands | 94,600 | 0.94 ms | 1.24 ms | −74% |

SET and GET are within 1% of each other in every setup, so the table
gives the median over both.

With one command at a time, a router costs a quarter of the throughput and
doubles latency (0.27 → 0.55 ms at p50): every command makes two trips
instead of one, client to router and router to node, and the router spends
CPU on both. Three storage nodes behind the router make little difference
on one machine; they spread the data, but the router is the bottleneck.

Pipelining is where the router falls short. A storage node answers a
pipelined batch in one go, so 16 commands at a time gives it 3.5× the
throughput. The router reads a client's commands one at a time and waits for
each reply before forwarding the next, so pipelining gains it only 30%.
Forwarding a batch to each node at once would close much of that gap; it
wasn't needed for correctness, so it wasn't done. Clients can also be spread
over several routers (`ROUTER_PORTS` starts more), since routers share
nothing; that wasn't measured here.

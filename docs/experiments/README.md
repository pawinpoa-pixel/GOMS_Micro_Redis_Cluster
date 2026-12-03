# Experiments

Each experiment can be run again from this repository. Balance and movement
use the cluster's own `Ring` code, the same code the coordinator, routers
and storage nodes run, so they measure this cluster rather than a model of
it. A live run below checks that.

```bash
cargo run --release --example balance  > docs/experiments/balance.csv
cargo run --release --example movement > docs/experiments/movement.csv
python3 docs/experiments/plot.py        # redraws the charts (standard library only)
```

Both use a million keys named like real ones (`key:0`, `key:1`, ...). Where a
storage node's virtual nodes land depends on its address, which is hashed,
so every setting is tried with 20 different sets of node addresses.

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

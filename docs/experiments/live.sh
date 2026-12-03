#!/usr/bin/env bash
# Runs the two experiments that need a live cluster, on this machine, and
# writes their CSVs next to this script:
#
#   latency.csv, latency-timeline.csv   latency while a node is added
#   overhead.csv                        throughput through a router vs direct
#
# Each part starts its own cluster on the usual ports (start-cluster.sh
# refuses if one is already running) and stops it afterwards. Logs go to
# run/experiments/. Takes about two minutes. Then redraw the charts with
# python3 docs/experiments/plot.py
#
# Environment (all optional):
#   RUNS  how many times to repeat each measurement, default 5

set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
RUNS=${RUNS:-5}
export MRC_BIN_DIR="$ROOT/target/release"
export MRC_RUN_DIR="$ROOT/run/experiments"
command -v redis-benchmark >/dev/null || {
    echo "redis-benchmark not found (it comes with Redis: brew install redis)" >&2
    exit 1
}

echo "building..."
(cd "$ROOT" && cargo build --release --quiet && cargo build --release --quiet --example latency)
trap '"$ROOT/scripts/stop-cluster.sh" >/dev/null' EXIT

# Latency: a fresh three-node cluster each run, then one node added.
echo "run,phase,class,ops,p50_us,p99_us,p999_us,max_us" >"$HERE/latency.csv"
for run in $(seq "$RUNS"); do
    echo "latency, run $run of $RUNS"
    "$ROOT/scripts/start-cluster.sh" >/dev/null
    new=$("$ROOT/scripts/start-node.sh" | tail -n 1)
    timeline=/dev/null
    [ "$run" = 1 ] && timeline="$HERE/latency-timeline.csv"
    "$MRC_BIN_DIR/examples/latency" --new-node "$new" --timeline "$timeline" 2>&1 >"$MRC_RUN_DIR/latency.csv" |
        grep -E "^(added|the change)" | sed 's/^/  /'
    tail -n +2 "$MRC_RUN_DIR/latency.csv" | sed "s/^/$run,/" >>"$HERE/latency.csv"
    "$ROOT/scripts/stop-cluster.sh" >/dev/null
done

# Router overhead: redis-benchmark straight at a storage node, and through a
# router. The node is the cluster's only one, so it owns every key and
# answers everything itself (a node in a bigger cluster refuses keys it
# doesn't own).
bench() { # SETUP PIPELINE PORT
    for run in $(seq "$RUNS"); do
        # It asks for CONFIG, which the cluster doesn't support, and warns.
        redis-benchmark -p "$3" -t set,get -n 200000 -r 100000 -c 50 -P "$2" -q --csv \
            2> >(grep -v "Could not fetch server CONFIG" >&2) |
            tail -n +2 | tr -d '"' |
            awk -F, -v s="$1" -v p="$2" -v r="$run" '{ print s "," p "," r "," $1 "," $2 "," $5 "," $7 }'
    done
}
echo "setup,pipeline,run,command,rps,p50_ms,p99_ms" >"$HERE/overhead.csv"
echo "router overhead: one storage node"
NODE_PORTS=7401 ROUTER_PORTS=6379 "$ROOT/scripts/start-cluster.sh" >/dev/null
for pipeline in 1 16; do
    bench direct "$pipeline" 7401 >>"$HERE/overhead.csv"
    bench router "$pipeline" 6379 >>"$HERE/overhead.csv"
done
"$ROOT/scripts/stop-cluster.sh" >/dev/null
echo "router overhead: three storage nodes"
ROUTER_PORTS=6379 "$ROOT/scripts/start-cluster.sh" >/dev/null
for pipeline in 1 16; do
    bench router-3-nodes "$pipeline" 6379 >>"$HERE/overhead.csv"
done
echo "wrote latency.csv, latency-timeline.csv and overhead.csv in ${HERE#"$ROOT"/}"

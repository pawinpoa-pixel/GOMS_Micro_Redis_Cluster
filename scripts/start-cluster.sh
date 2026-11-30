#!/usr/bin/env bash
# Builds the binaries and starts a small cluster on this machine: three
# storage nodes, a coordinator and two routers, all in the background.
# Logs and pid files go to run/ (e.g. run/router-6380.pid, for mrc-check).
# Stop it with scripts/stop-cluster.sh.
#
# The coordinator and nodes use ports 7400-7403 rather than the 7000-7003 of
# the assignment's example, because macOS's AirPlay Receiver listens on 7000
# (and 5000) on most Macs.
#
# Environment (all optional):
#   NODE_PORTS        default "7401 7402 7403"
#   COORDINATOR_PORT  default 7400
#   ROUTER_PORTS      default "6379 6380"
#   VNODES            virtual nodes per storage node, default 100
#   MRC_BIN_DIR       use these binaries instead of building target/release
#   MRC_RUN_DIR       put logs and pid files here instead of run/

set -euo pipefail
source "$(dirname "$0")/common.sh"

read -r -a nodes <<<"${NODE_PORTS:-7401 7402 7403}"
coordinator=${COORDINATOR_PORT:-7400}
read -r -a routers <<<"${ROUTER_PORTS:-6379 6380}"
vnodes=${VNODES:-100}

if [ -z "${MRC_BIN_DIR:-}" ]; then
    echo "building..."
    (cd "$ROOT" && cargo build --release --quiet)
fi
require_binaries storage-node coordinator router

for port in "${nodes[@]}" "$coordinator" "${routers[@]}"; do
    if listening "$port"; then
        echo "port $port is already in use. Is a cluster already running?" \
            "(stop it with scripts/stop-cluster.sh)" >&2
        exit 1
    fi
done
mkdir -p "$RUN"

# If anything fails to start, stop what we started.
trap 'echo "start-cluster: failed, stopping what was started" >&2;
      "$ROOT/scripts/stop-cluster.sh" >/dev/null' ERR

node_args=()
for port in "${nodes[@]}"; do
    start node "$port" "$BIN/storage-node" --addr "127.0.0.1:$port"
    node_args+=(--node "127.0.0.1:$port")
done
for port in "${nodes[@]}"; do
    wait_until_ready node "$port"
done

start coordinator "$coordinator" "$BIN/coordinator" \
    --addr "127.0.0.1:$coordinator" --vnodes "$vnodes" "${node_args[@]}"
wait_until_ready coordinator "$coordinator"

for port in "${routers[@]}"; do
    start router "$port" "$BIN/router" \
        --addr "127.0.0.1:$port" --coordinator "127.0.0.1:$coordinator"
done
for port in "${routers[@]}"; do
    wait_until_ready router "$port"
done
trap - ERR

list() { printf '127.0.0.1:%s ' "$@"; }
cat <<EOF
cluster is up ($vnodes virtual nodes per storage node)
  routers:        $(list "${routers[@]}")  try: redis-cli -p ${routers[0]}
  coordinator:    $(list "$coordinator")  try: ${BIN#"$ROOT"/}/cluster-ctl --coordinator 127.0.0.1:$coordinator status
  storage nodes:  $(list "${nodes[@]}")
  logs and pid files are in ${RUN#"$ROOT"/}
  stop it with:   scripts/stop-cluster.sh
EOF

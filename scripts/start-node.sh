#!/usr/bin/env bash
# Starts one fresh, empty storage node in the background and prints its
# host:port as the last line of output. This is what mrc-check's
# --start-node runs. The node owns nothing until it's added with
# `cluster-ctl add-node <host:port>`.
#
# The port is 7410 + MRC_NODE_SEQ (mrc-check sets MRC_NODE_SEQ to 1, 2, ...),
# or the next free port after that.
#
# Environment (all optional):
#   MRC_NODE_SEQ        default 1
#   MRC_NODE_BASE_PORT  default 7410
#   MRC_BIN_DIR, MRC_RUN_DIR  as in common.sh

set -euo pipefail
source "$(dirname "$0")/common.sh"

require_binaries storage-node
port=$((${MRC_NODE_BASE_PORT:-7410} + ${MRC_NODE_SEQ:-1}))
while listening "$port"; do
    port=$((port + 1))
done

mkdir -p "$RUN"
start node "$port" "$BIN/storage-node" --addr "127.0.0.1:$port"
wait_until_ready node "$port"
echo "127.0.0.1:$port"

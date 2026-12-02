#!/usr/bin/env bash
# Stops one storage node that start-cluster.sh or start-node.sh started, and
# waits until it has exited. This is what mrc-check's --stop-node runs after
# a remove-node; it passes the address in MRC_NODE_ADDR.
#
# Only stop a node once `cluster-ctl remove-node` has returned for it: until
# then it may still hold keys that exist nowhere else.
#
# Usage: scripts/stop-node.sh [host:port]   (default: $MRC_NODE_ADDR)
#
# Environment (all optional):
#   MRC_NODE_ADDR  the node's address, if not given as an argument
#   MRC_RUN_DIR    as in common.sh

set -uo pipefail
source "$(dirname "$0")/common.sh"

address=${1:-${MRC_NODE_ADDR:-}}
if [ -z "$address" ]; then
    echo "usage: $0 host:port (or set MRC_NODE_ADDR)" >&2
    exit 1
fi
port=${address##*:}
pidfile="$RUN/node-$port.pid"
if [ ! -e "$pidfile" ]; then
    echo "no $pidfile: was $address started by these scripts?" >&2
    exit 1
fi

pid=$(cat "$pidfile")
rm -f "$pidfile"
# Only stop it if it's still a storage node: after a reboot, the same PID may
# belong to some other program.
if ! ps -p "$pid" -o command= 2>/dev/null | grep -q 'storage-node'; then
    echo "$address was not running"
    exit 0
fi
kill -CONT "$pid" 2>/dev/null
kill "$pid" 2>/dev/null
for _ in $(seq 50); do
    kill -0 "$pid" 2>/dev/null || {
        echo "stopped $address"
        exit 0
    }
    sleep 0.1
done
echo "$address (pid $pid) did not exit within 5 s" >&2
exit 1

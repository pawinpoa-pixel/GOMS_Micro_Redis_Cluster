#!/usr/bin/env bash
# Stops every process that start-cluster.sh or start-node.sh started (the
# ones with a pid file in run/), and waits until they have exited.
# Logs are kept.

set -uo pipefail
source "$(dirname "$0")/common.sh"

pids=()
for pidfile in "$RUN"/*.pid; do
    [ -e "$pidfile" ] || continue
    pid=$(cat "$pidfile")
    rm -f "$pidfile"
    # Only stop it if it's still one of ours: after a reboot, the same PID
    # may belong to some other program.
    if ps -p "$pid" -o command= 2>/dev/null | grep -qE 'storage-node|coordinator|router'; then
        # Resume it first, in case it was paused with SIGSTOP (as mrc-check
        # does). Today SIGTERM ends even a paused process, because none of
        # ours catches it; a process that did (to shut down cleanly) could
        # only run its handler once resumed.
        kill -CONT "$pid" 2>/dev/null
        kill "$pid" 2>/dev/null && pids+=("$pid")
    fi
done

for _ in $(seq 50); do
    alive=0
    for pid in ${pids[@]+"${pids[@]}"}; do
        kill -0 "$pid" 2>/dev/null && alive=1
    done
    [ "$alive" = 0 ] && break
    sleep 0.1
done
echo "stopped ${#pids[@]} processes"

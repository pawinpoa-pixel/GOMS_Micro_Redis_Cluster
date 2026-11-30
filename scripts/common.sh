# Helpers shared by the scripts in this folder. Not meant to be run on its own.
#
# Works with the bash that ships with macOS (3.2) as well as newer ones.
#
# Environment (all optional):
#   MRC_BIN_DIR  where the binaries are       (default: target/release)
#   MRC_RUN_DIR  where logs and pid files go  (default: run)

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${MRC_BIN_DIR:-$ROOT/target/release}"
RUN="${MRC_RUN_DIR:-$ROOT/run}"

# Whether something accepts connections on 127.0.0.1:$1.
listening() {
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null
}

# Whether the process on 127.0.0.1:$1 answers PING. Every process in the
# cluster only starts answering once it's ready (a router once it has the
# ring, the coordinator once every node has the ring), so this means "ready".
answers_ping() {
    (
        exec 3<>"/dev/tcp/127.0.0.1/$1" || exit 1
        printf '*1\r\n$4\r\nPING\r\n' >&3
        read -r -t 2 reply <&3 || exit 1
        [[ $reply == "+PONG"* ]]
    ) 2>/dev/null
}

# start NAME PORT COMMAND...
# Runs COMMAND in the background, with its output in $RUN/NAME-PORT.log and
# its PID in $RUN/NAME-PORT.pid. Its input and output are NOT our own, so the
# script can exit while it keeps running (mrc-check waits for the script's
# output to end; a child that kept it open would make mrc-check wait forever).
start() {
    local name=$1 port=$2
    shift 2
    nohup "$@" >"$RUN/$name-$port.log" 2>&1 </dev/null &
    echo $! >"$RUN/$name-$port.pid"
}

# wait_until_ready NAME PORT
# Waits up to 15 s for the process started as NAME on PORT to answer PING.
# If it exits or never answers, prints the end of its log and fails.
wait_until_ready() {
    local name=$1 port=$2 pid
    pid=$(cat "$RUN/$name-$port.pid")
    for _ in $(seq 150); do
        answers_ping "$port" && return 0
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.1
    done
    echo "$name on port $port did not start. The end of $RUN/$name-$port.log:" >&2
    tail -n 5 "$RUN/$name-$port.log" >&2
    return 1
}

# Fails with a hint if the binaries haven't been built.
require_binaries() {
    local binary
    for binary in "$@"; do
        if [ ! -x "$BIN/$binary" ]; then
            echo "$BIN/$binary not found. Build it first: cargo build --release" >&2
            return 1
        fi
    done
}

#!/usr/bin/env bash
# Start, stop, or check the control API in VM mode on workloadgen1.
#   bash scripts/vm/control_api.sh start|stop|status
# It listens on 127.0.0.1:9000 (this machine only); experiments reach it via
# TR_CONTROL_API=http://127.0.0.1:9000. Settings come from scripts/vm/cluster.env.
set -euo pipefail

cd "$(dirname "$0")/../.."
source scripts/vm/cluster.env
BINARY=target/release/control_api
STATE_DIR="$HOME/.twinring"
PID_FILE="$STATE_DIR/control_api.pid"
LOG_FILE="$STATE_DIR/control_api.log"
URL=http://127.0.0.1:9000
mkdir -p "$STATE_DIR"

running() { [[ -f "$PID_FILE" ]] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; }

case "${1:-status}" in
  start)
    if running; then echo "already running (pid $(cat "$PID_FILE"))"; exit 0; fi
    [[ -x "$BINARY" ]] || { echo "missing $BINARY: run cargo build --release first" >&2; exit 1; }
    CONTROL_BACKEND=vm \
    TWINRING_SSH_USER="$SSH_USER" \
    TWINRING_SSH_KEY="$SSH_KEY" \
    TWINRING_CACHE_HOSTS="$(IFS=,; echo "${CACHE_HOSTS[*]}")" \
    TWINRING_CACHE_SERVICE="$CACHE_SERVICE" \
    TWINRING_CASSANDRA_HOST="$CASSANDRA_HOST" \
    TWINRING_CASSANDRA_SERVICE=cassandra \
      nohup "$BINARY" >> "$LOG_FILE" 2>&1 < /dev/null &
    echo $! > "$PID_FILE"
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      curl -s -o /dev/null --max-time 1 "$URL/kill/0" && break
      sleep 0.5
    done
    if running; then
      echo "started (pid $(cat "$PID_FILE")); log: $LOG_FILE"
      tail -1 "$LOG_FILE"
    else
      echo "failed to start; log:" >&2; tail -5 "$LOG_FILE" >&2; exit 1
    fi
    ;;
  stop)
    if running; then kill "$(cat "$PID_FILE")"; rm -f "$PID_FILE"; echo stopped
    else rm -f "$PID_FILE"; echo "not running"; fi
    ;;
  status)
    if running; then echo "running (pid $(cat "$PID_FILE")) on $URL"; else echo "not running"; fi
    ;;
  *) echo "usage: $0 start|stop|status" >&2; exit 2 ;;
esac

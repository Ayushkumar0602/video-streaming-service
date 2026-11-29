#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"

PORT="${STREAM_PORT:-8080}"
MODE="${STREAM_MODE:-all}"
HOST="${STREAM_HOST:-0.0.0.0}"
ACTION="foreground"
REBUILD=0

usage() {
  cat <<'EOF'
Usage: ./scripts/start-local.sh [OPTIONS]

Starts (or manages) the local stream-server with the Studio Web UI.

Options:
  --daemon      Run in the background (logs to data/stream-server.log)
  --stop        Stop a running background/port server
  --status      Check whether the local server is running
  --restart     Stop any existing listener on PORT and start cleanly
  --rebuild     Run 'cargo build --release -p stream-server' before starting
  --port PORT   HTTP port (default: 8080 or $STREAM_PORT)
  --mode MODE   Server mode: all | api | worker (default: all)
  -h, --help    Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --daemon)   ACTION="daemon"; shift ;;
    --stop)     ACTION="stop"; shift ;;
    --status)   ACTION="status"; shift ;;
    --restart)  ACTION="restart"; shift ;;
    --rebuild)  REBUILD=1; shift ;;
    --port)     PORT="${2:?--port requires a value}"; shift 2 ;;
    --mode)     MODE="${2:?--mode requires a value}"; shift 2 ;;
    -h|--help)  usage; exit 0 ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

PID_FILE="$REPO_ROOT/data/stream-server.pid"
LOG_FILE="$REPO_ROOT/data/stream-server.log"
BIN_PATH="$REPO_ROOT/target/release/stream-server"
WEB_DIR="$REPO_ROOT/web"

stop_existing() {
  local stopped=0
  if [[ -f "$PID_FILE" ]]; then
    local pid
    pid="$(cat "$PID_FILE" 2>/dev/null || true)"
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      echo "Stopping stream-server (PID $pid)..."
      kill "$pid" 2>/dev/null || true
      for _ in $(seq 1 20); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.25
      done
      if kill -0 "$pid" 2>/dev/null; then
        kill -9 "$pid" 2>/dev/null || true
      fi
      stopped=1
    fi
    rm -f "$PID_FILE"
  fi

  local port_pids
  port_pids="$(lsof -tiTCP:"$PORT" -sTCP:LISTEN 2>/dev/null || true)"
  if [[ -n "$port_pids" ]]; then
    echo "Stopping listener(s) on port $PORT ($port_pids)..."
    # shellcheck disable=SC2086
    kill $port_pids 2>/dev/null || true
    sleep 0.5
    stopped=1
  fi

  if [[ "$stopped" -eq 0 ]]; then
    echo "No local stream-server found running on port $PORT."
  fi
}

check_status() {
  local port_pids
  port_pids="$(lsof -tiTCP:"$PORT" -sTCP:LISTEN 2>/dev/null || true)"
  if [[ -n "$port_pids" ]]; then
    echo "stream-server is listening on port $PORT (PID: $port_pids)"
    curl -sS "http://127.0.0.1:$PORT/healthz" && echo ""
    return 0
  fi
  echo "stream-server is NOT listening on port $PORT."
  return 1
}

if [[ "$ACTION" == "stop" ]]; then
  stop_existing
  exit 0
fi

if [[ "$ACTION" == "status" ]]; then
  check_status
  exit $?
fi

if [[ "$ACTION" == "restart" ]]; then
  stop_existing
  ACTION="foreground"
fi

existing_pids="$(lsof -tiTCP:"$PORT" -sTCP:LISTEN 2>/dev/null || true)"
if [[ -n "$existing_pids" ]]; then
  echo "Port $PORT is already in use by PID(s): $existing_pids"
  echo "Studio UI: http://127.0.0.1:$PORT/"
  echo "Use '--restart' or '--stop' to replace it."
  exit 0
fi

mkdir -p "$REPO_ROOT/data"

if [[ "$REBUILD" -eq 1 ]] || [[ ! -x "$BIN_PATH" ]]; then
  echo "Building release binary (stream-server)..."
  (cd "$REPO_ROOT" && cargo build --release -p stream-server)
fi

echo "Starting local stream-server ($MODE) on http://127.0.0.1:$PORT/"

if [[ "$ACTION" == "daemon" ]]; then
  (
    cd "$REPO_ROOT"
    nohup env STREAM_SERVER__HOST="$HOST" STREAM_SERVER__PORT="$PORT" "$BIN_PATH" --mode "$MODE" --web-dir "$WEB_DIR" >"$LOG_FILE" 2>&1 &
    echo $! >"$PID_FILE"
  )
  for _ in $(seq 1 30); do
    if curl -sSf "http://127.0.0.1:$PORT/healthz" >/dev/null 2>&1; then
      echo "Local server is ready at http://127.0.0.1:$PORT/ (PID $(cat "$PID_FILE"))"
      echo "Logs: $LOG_FILE"
      exit 0
    fi
    sleep 0.25
  done
  echo "Server started (PID $(cat "$PID_FILE")), check logs at $LOG_FILE"
  exit 1
fi

cd "$REPO_ROOT"
export STREAM_SERVER__HOST="$HOST"
export STREAM_SERVER__PORT="$PORT"
exec "$BIN_PATH" --mode "$MODE" --web-dir "$WEB_DIR"

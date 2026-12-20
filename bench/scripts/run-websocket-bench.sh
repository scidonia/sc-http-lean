#!/usr/bin/env bash
# WebSocket bench driver: builds bench-serving and bench-websocket in bench, compiles the raw TCP
# octet echo ceiling peer into a temporary directory, starts
# `bench-serving --mode h1-carrier-group-pinned-streaming-upgrade` with
# FIFO-held stdin and the ceiling peer on loopback, and runs bench-websocket against both.
#
# Run from the repository root through the dev shell:
#   nix develop "path:$PWD" -c bash bench/scripts/run-websocket-bench.sh
#
# The figures are workstation development-loop baselines; canonical figures come from the leased
# reference gcloud instance.
set -u

mode=h1-carrier-group-pinned-streaming-upgrade
rounds=3
messages=500
upgrades=100
warmup=20
connections=4
in_flight=4
workers=4
out_dir=""

wait_tick_seconds=0.1
port_wait_seconds=60
exit_wait_seconds=30

server_pid=""
ceiling_pid=""
server_fifo=""
server_out=""
server_err=""
ceiling_out=""
ceiling_err=""
driver_err=""
tmp_dir=""
server_fd_open=0

usage() {
  printf 'usage: bash bench/scripts/run-websocket-bench.sh [--mode MODE] [--rounds N] [--messages N] [--upgrades N] [--warmup N] [--connections N] [--in-flight N] [--workers N] [--out DIR]\n' >&2
  printf 'defaults: --mode h1-carrier-group-pinned-streaming-upgrade --rounds 3 --messages 500 --upgrades 100 --warmup 20 --connections 4 --in-flight 4 --workers 4\n' >&2
}

fail() {
  printf 'FAIL %s\n' "$*" >&2
  exit 1
}

canonical_mode() {
  # $1 = canonical mode or legacy mode alias; echoes the canonical mode token.
  case "$1" in
  ws-serve) printf 'h1-carrier-group-pinned-streaming-upgrade\n' ;;
  *) printf '%s\n' "$1" ;;
  esac
}

stop_process() {
  local pid="$1" i=0
  [ -n "$pid" ] || return 0
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || true
    while [ "$i" -lt 50 ] && kill -0 "$pid" 2>/dev/null; do
      i=$((i + 1))
      sleep 0.1
    done
    if kill -0 "$pid" 2>/dev/null; then
      kill -9 "$pid" 2>/dev/null || true
    fi
  fi
  wait "$pid" 2>/dev/null || true
}

# shellcheck disable=SC2329 # invoked through the EXIT/INT/TERM traps below
cleanup() {
  if [ "$server_fd_open" -eq 1 ]; then
    exec 3>&-
    server_fd_open=0
  fi
  stop_process "${server_pid:-}"
  stop_process "${ceiling_pid:-}"
  if [ -n "${tmp_dir:-}" ]; then
    rm -rf "$tmp_dir"
  fi
}
trap 'cleanup' EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

while [ "$#" -gt 0 ]; do
  case "$1" in
  --mode)
    [ "$#" -ge 2 ] || fail "--mode expects a value"
    mode="$2"
    shift 2
    ;;
  --mode=*)
    mode="${1#--mode=}"
    shift
    ;;
  --rounds)
    [ "$#" -ge 2 ] || fail "--rounds expects a value"
    rounds="$2"
    shift 2
    ;;
  --rounds=*)
    rounds="${1#--rounds=}"
    shift
    ;;
  --messages)
    [ "$#" -ge 2 ] || fail "--messages expects a value"
    messages="$2"
    shift 2
    ;;
  --messages=*)
    messages="${1#--messages=}"
    shift
    ;;
  --upgrades)
    [ "$#" -ge 2 ] || fail "--upgrades expects a value"
    upgrades="$2"
    shift 2
    ;;
  --upgrades=*)
    upgrades="${1#--upgrades=}"
    shift
    ;;
  --warmup)
    [ "$#" -ge 2 ] || fail "--warmup expects a value"
    warmup="$2"
    shift 2
    ;;
  --warmup=*)
    warmup="${1#--warmup=}"
    shift
    ;;
  --connections)
    [ "$#" -ge 2 ] || fail "--connections expects a value"
    connections="$2"
    shift 2
    ;;
  --connections=*)
    connections="${1#--connections=}"
    shift
    ;;
  --in-flight)
    [ "$#" -ge 2 ] || fail "--in-flight expects a value"
    in_flight="$2"
    shift 2
    ;;
  --in-flight=*)
    in_flight="${1#--in-flight=}"
    shift
    ;;
  --workers)
    [ "$#" -ge 2 ] || fail "--workers expects a value"
    workers="$2"
    shift 2
    ;;
  --workers=*)
    workers="${1#--workers=}"
    shift
    ;;
  --out)
    [ "$#" -ge 2 ] || fail "--out expects a directory"
    out_dir="$2"
    shift 2
    ;;
  --out=*)
    out_dir="${1#--out=}"
    shift
    ;;
  -h | --help)
    usage
    exit 0
    ;;
  *)
    usage
    fail "unknown argument $1"
    ;;
  esac
done

mode="$(canonical_mode "$mode")"

case "$rounds" in
'' | *[!0-9]*) fail "--rounds expects a positive integer, got '$rounds'" ;;
esac
if [ "$rounds" -lt 2 ]; then
  fail "--rounds must be at least 2, got $rounds"
fi
case "$messages" in
'' | *[!0-9]*) fail "--messages expects a positive integer, got '$messages'" ;;
esac
if [ "$messages" -lt 1 ]; then
  fail "--messages must be at least 1, got $messages"
fi
case "$upgrades" in
'' | *[!0-9]*) fail "--upgrades expects a positive integer, got '$upgrades'" ;;
esac
if [ "$upgrades" -lt 1 ]; then
  fail "--upgrades must be at least 1, got $upgrades"
fi
case "$warmup" in
'' | *[!0-9]*) fail "--warmup expects a non-negative integer, got '$warmup'" ;;
esac
case "$connections" in
'' | *[!0-9]*) fail "--connections expects a positive integer, got '$connections'" ;;
esac
if [ "$connections" -lt 1 ]; then
  fail "--connections must be at least 1, got $connections"
fi
case "$in_flight" in
'' | *[!0-9]*) fail "--in-flight expects a positive integer, got '$in_flight'" ;;
esac
if [ "$in_flight" -lt 1 ]; then
  fail "--in-flight must be at least 1, got $in_flight"
fi
case "$workers" in
'' | *[!0-9]*) fail "--workers expects a positive integer, got '$workers'" ;;
esac
if [ "$workers" -lt 1 ]; then
  fail "--workers must be at least 1, got $workers"
fi

if ! [ -f bench/lakefile.lean ] || ! [ -f bench/WebSocketBench.lean ]; then
  fail "run from the repository root (bench/lakefile.lean not found under $PWD)"
fi
command -v cc >/dev/null 2>&1 || fail "cc not found; run this driver inside the dev shell"

(cd bench && lake build bench-serving bench-websocket) || fail "bench build failed"
server_bin="$PWD/bench/.lake/build/bin/bench-serving"
driver_bin="$PWD/bench/.lake/build/bin/bench-websocket"
[ -x "$server_bin" ] || fail "missing $server_bin"
[ -x "$driver_bin" ] || fail "missing $driver_bin"

tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/run-websocket-bench.XXXXXX")" ||
  fail "could not create a temporary directory"
ceiling_bin="$tmp_dir/ws-ceiling-peer"
cc -O2 -std=c11 -Wall -Wextra -o "$ceiling_bin" bench/scripts/ws-ceiling-peer.c ||
  fail "could not compile ws-ceiling-peer.c"

wait_for_port() {
  # $1 = process pid, $2 = stdout capture; echoes the announced port or nothing.
  local pid="$1" capture="$2" i=0 port=""
  local max_ticks=$((port_wait_seconds * 10))
  while [ "$i" -lt "$max_ticks" ]; do
    kill -0 "$pid" 2>/dev/null || return 1
    port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$capture" | head -n 1)"
    if [ -n "$port" ]; then
      printf '%s\n' "$port"
      return 0
    fi
    i=$((i + 1))
    sleep "$wait_tick_seconds"
  done
  return 1
}

wait_for_exit() {
  # $1 = process pid; succeeds when it exits within the bounded wait.
  local pid="$1" i=0
  local max_ticks=$((exit_wait_seconds * 10))
  while [ "$i" -lt "$max_ticks" ] && kill -0 "$pid" 2>/dev/null; do
    i=$((i + 1))
    sleep "$wait_tick_seconds"
  done
  if kill -0 "$pid" 2>/dev/null; then
    return 1
  fi
  return 0
}

server_fifo="$tmp_dir/server.in"
server_out="$tmp_dir/server.out"
server_err="$tmp_dir/server.err"
ceiling_out="$tmp_dir/ceiling.out"
ceiling_err="$tmp_dir/ceiling.err"
driver_err="$tmp_dir/websocket.err"
mkfifo "$server_fifo" || fail "could not create the server stdin FIFO"

"$server_bin" --mode "$mode" <"$server_fifo" >"$server_out" 2>"$server_err" &
server_pid=$!
# Writer holds the FIFO open; this unblocks once the server opens its stdin.
exec 3>"$server_fifo" || fail "could not open the server stdin FIFO"
server_fd_open=1

ws_port="$(wait_for_port "$server_pid" "$server_out")"
if [ -z "$ws_port" ]; then
  detail="$(tail -n 5 "$server_err" 2>/dev/null | tr '\n' ' ')"
  fail "$mode did not announce PORT within ${port_wait_seconds}s (stderr: ${detail:-empty})"
fi

"$ceiling_bin" >"$ceiling_out" 2>"$ceiling_err" 3>&- &
ceiling_pid=$!
ceiling_port="$(wait_for_port "$ceiling_pid" "$ceiling_out")"
if [ -z "$ceiling_port" ]; then
  detail="$(tail -n 5 "$ceiling_err" 2>/dev/null | tr '\n' ' ')"
  fail "ceiling peer did not announce PORT within ${port_wait_seconds}s (stderr: ${detail:-empty})"
fi

driver_args=(--port "$ws_port" --ceiling-port "$ceiling_port"
  --rounds "$rounds" --messages "$messages" --upgrades "$upgrades" --warmup "$warmup"
  --connections "$connections" --in-flight "$in_flight" --workers "$workers")

log_file=""
if [ -n "$out_dir" ]; then
  mkdir -p "$out_dir" || fail "could not create output directory $out_dir"
  log_file="$out_dir/websocket.log"
  "$driver_bin" "${driver_args[@]}" 2>"$driver_err" 3>&- | tee "$log_file"
  pipe_status=("${PIPESTATUS[@]}")
  driver_rc="${pipe_status[0]}"
  tee_rc="${pipe_status[1]}"
else
  "$driver_bin" "${driver_args[@]}" 2>"$driver_err" 3>&-
  driver_rc=$?
  tee_rc=0
fi

exec 3>&-
server_fd_open=0
server_exited=0
if wait_for_exit "$server_pid"; then
  server_exited=1
fi
if [ "$server_exited" -eq 1 ]; then
  wait "$server_pid" 2>/dev/null
  server_rc=$?
  server_pid=""
else
  server_rc=0
fi

ceiling_died=0
if ! kill -0 "$ceiling_pid" 2>/dev/null; then
  ceiling_died=1
  wait "$ceiling_pid" 2>/dev/null
  ceiling_rc=$?
  ceiling_pid=""
else
  ceiling_rc=0
fi
stop_process "$ceiling_pid"
ceiling_pid=""

if [ "$driver_rc" -ne 0 ]; then
  cat "$driver_err" >&2 2>/dev/null || true
  fail "bench-websocket exited $driver_rc"
fi
if [ "$tee_rc" -ne 0 ]; then
  fail "could not write the driver output to $log_file"
fi
if [ "$server_exited" -ne 1 ]; then
  detail="$(tail -n 5 "$server_err" 2>/dev/null | tr '\n' ' ')"
  fail "$mode did not exit within ${exit_wait_seconds}s after stdin EOF (stderr: ${detail:-empty})"
fi
if [ "$server_rc" -ne 0 ]; then
  detail="$(tail -n 5 "$server_err" 2>/dev/null | tr '\n' ' ')"
  fail "$mode exited $server_rc after stdin EOF (stderr: ${detail:-empty})"
fi
if [ "$ceiling_died" -ne 0 ]; then
  detail="$(tail -n 5 "$ceiling_err" 2>/dev/null | tr '\n' ' ')"
  fail "ceiling peer exited $ceiling_rc before the run completed (stderr: ${detail:-empty})"
fi
exit 0

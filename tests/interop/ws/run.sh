#!/usr/bin/env bash
#
# WebSocket interop against independent loopback peers.
#
# Actor: a client application calling the public `WebSocketStd.connect`, `sendText`, `sendBinary`,
# `receive?` and `close` operations. Boundary: a Python `websockets` server, an independent
# `websocat` mirror and TLS nginx proxying `/ws`, all on dynamically allocated 127.0.0.1 ports,
# plus the Python server's own record of a received close frame and nginx's access log.
#
# The Lean check is a native executable from its own Lake package under `tests/interop/ws/`, for
# the same reason the HTTP/2 TLS and strict-client-identity suites need one: the `wss` route links
# the pinned OpenSSL bridge, which `lake env lean --run` does not link. It asserts the Python text
# and binary echo, server-side fragmented reassembly, the continuation text that follows a
# completed pong waiter, the peer-observed client close, the client-observed server close, the
# independent websocat text echo, and the validated 101 plus echo through the nginx proxy. The
# script then runs an independent Python client directly against the Python server, and asserts
# the server-side records (`client-close|4002|client goodbye`, `PONG`) and the nginx access-log row
# for `/ws` with status 101.
#
# Autobahn `wstest` is not provisioned, and the public API exposes neither outbound fragmentation
# nor an explicit client ping; those are reported as named `GAP` lines by this suite and never as
# passes. Every server, certificate and log lives in the harness per-run temporary root, and every
# started process is registered with the harness so the exit trap stops and reaps it. No public
# network is used.

set -u -o pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
# shellcheck source=tests/interop/harness.sh
source "$REPO/tests/interop/harness.sh"

FAILURES=0

pass() {
  printf 'PASS: %s\n' "$*"
}

fail() {
  printf 'FAIL: %s\n' "$*" >&2
  FAILURES=$((FAILURES + 1))
}

die() {
  fail "$*"
  exit 1
}

trap harness_exit_trap EXIT
trap 'harness_signal_trap 2' INT
trap 'harness_signal_trap 15' TERM
harness_init >/dev/null || die 'harness_init could not create the per-run temporary root'

printf 'GAP ws-autobahn-wstest: no Autobahn wstest peer is provisioned in the dev shell; this suite does not claim an Autobahn conformance run\n'

LOG_DIR="$HARNESS_ROOT/logs"
CERTS="$HARNESS_ROOT/certs"
DOC_ROOT="$HARNESS_ROOT/ws-root"
RECORD="$LOG_DIR/python-records.log"
PYTHON_PORT=
WEBSOCAT_PORT=
NGINX_PORT=
NGINX_ACCESS_LOG=

mkdir -p "$DOC_ROOT" "$LOG_DIR" || die "cannot create the per-run directories below $HARNESS_ROOT"
: >"$RECORD" || die "cannot create the Python record file $RECORD"
printf 'static-control' >"$DOC_ROOT/index.txt" || die "cannot write the static control document"

harness_generate_certificates "$CERTS" ||
  die "the harness could not generate the TLS certificates below $CERTS"
for generated in ca.crt server.crt server.key; do
  [[ -r $CERTS/$generated ]] || die "the generated certificate material $CERTS/$generated is not readable"
done

# Start one server on a dynamically chosen loopback port. The starter function runs in a subshell
# that execs the real server, so the registered pid is the listening process. Readiness requires
# that process to own the listening socket, and a failed start is stopped cleanly and retried on a
# fresh port. Sets START_PORT on success.
START_PORT=
start_on_ephemeral_port() {
  local name=$1 attempts=$2 starter=$3 attempt port log pid
  for ((attempt = 1; attempt <= attempts; attempt++)); do
    port=$(harness_pick_port)
    log="$LOG_DIR/$name-$attempt.log"
    "$starter" "$port" "$log" &
    pid=$!
    harness_register "$pid" "$name"
    if harness_wait_tcp "$pid" 127.0.0.1 "$port" 100 0.05; then
      START_PORT=$port
      return 0
    fi
    if ! harness_stop "$pid" "$name"; then
      printf 'ws: %s pid %s could not be stopped after a failed start; aborting\n' \
        "$name" "$pid" >&2
      return 1
    fi
  done
  printf 'ws: %s could not bind on 127.0.0.1 after %s attempts\n' "$name" "$attempts" >&2
  return 1
}

start_python_peer() {
  local port=$1 log=$2
  exec python3 "$HERE/peer.py" server "$port" "$RECORD" >"$log" 2>&1
}

start_websocat_peer() {
  local port=$1 log=$2
  exec websocat -t "ws-l:127.0.0.1:$port" mirror: >"$log" 2>&1
}

# Poll a bounded number of iterations for one exact record row; no elapsed time is asserted.
wait_for_record() {
  local pattern=$1 attempts=${2:-200} i
  for ((i = 0; i < attempts; i++)); do
    if grep -Fqx -- "$pattern" "$RECORD"; then
      return 0
    fi
    sleep 0.05
  done
  return 1
}

# Poll a bounded number of iterations for nginx's access-log row of the proxied upgrade. The row is
# written when the upgraded connection ends.
wait_for_nginx_upgrade() {
  local attempts=${1:-200} i
  for ((i = 0; i < attempts; i++)); do
    if [[ -r $NGINX_ACCESS_LOG ]] && grep -Fq -- '"GET /ws HTTP/1.1" 101 ' "$NGINX_ACCESS_LOG"; then
      return 0
    fi
    sleep 0.05
  done
  return 1
}

# The wss route links the pinned OpenSSL bridge as a native external library, which the Lean
# interpreter does not link, so build the check as a native executable from its package directory.
if ! build_out=$(cd "$HERE" && lake build ws-interop-check 2>&1); then
  printf '%s\n' "$build_out"
  die 'the WebSocket interop check could not be built'
fi

start_on_ephemeral_port python-peer 20 start_python_peer ||
  die 'the Python websockets server did not start'
PYTHON_PORT=$START_PORT
start_on_ephemeral_port websocat-peer 20 start_websocat_peer ||
  die 'the websocat mirror did not start'
WEBSOCAT_PORT=$START_PORT

start_nginx_ws_proxy "$DOC_ROOT" "$CERTS" "$LOG_DIR" "$PYTHON_PORT" ||
  die 'nginx did not start in WebSocket proxy mode'
NGINX_PORT=$HARNESS_NGINX_PORT
NGINX_ACCESS_LOG=$HARNESS_NGINX_ACCESS_LOG

status=0
out=$(cd "$HERE" && timeout --kill-after=1s 120s lake exe ws-interop-check \
  "$PYTHON_PORT" "$WEBSOCAT_PORT" "$NGINX_PORT" "$CERTS/ca.crt" 2>&1) ||
  status=$?
printf '%s\n' "$out"
if ((status != 0)); then
  fail "the WebSocket interop check exited $status"
fi

# Independent control: a Python websockets client speaks to the Python server directly, with no
# Lean client and no nginx in the path.
status=0
out=$(timeout --kill-after=1s 30s python3 "$HERE/peer.py" client "$PYTHON_PORT" 2>&1) ||
  status=$?
printf '%s\n' "$out"
if ((status != 0)); then
  fail "the independent Python control exited $status"
fi

# server-ping-pong: the Python server records PONG only after its pong waiter completes.
if wait_for_record 'PONG'; then
  pass 'server-ping-pong the Python server observed the answering pong'
else
  fail 'server-ping-pong the Python server recorded no PONG for the server ping'
fi

# client-close-observed: the Python server records the received close frame's code and reason.
if wait_for_record 'client-close|4002|client goodbye'; then
  pass 'client-close-observed the Python server observed the client close code 4002 and reason'
else
  fail "client-close-observed the Python server recorded no matching client close row below $RECORD"
fi

# nginx-upgrade-echo: nginx's own access log binds the proxied upgrade to status 101.
if wait_for_nginx_upgrade; then
  pass 'nginx-upgrade-echo nginx logged the proxied GET /ws upgrade with status 101'
else
  fail "nginx-upgrade-echo nginx logged no GET /ws upgrade row with status 101 below $NGINX_ACCESS_LOG"
fi

if ((FAILURES > 0)); then
  printf 'FAIL: WebSocket interop against loopback peers (%s failed assertions)\n' \
    "$FAILURES" >&2
  exit 1
fi
printf 'PASS: WebSocket interop against loopback peers\n'

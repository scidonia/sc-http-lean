#!/usr/bin/env bash
#
# HTTP/2 interop against nghttpd.
#
# Actor: a client application using the public `Http.H2.Multiplexer` over a loopback
# `Std.Async.TCP.Socket.Client` carrier (h2c) and over the public `TransportStd.H2Carrier` TLS
# route (TLS h2). Boundary: two real loopback nghttpd instances started below and the server's own
# verbose logs.
#
# Each instance is started on a dynamically allocated `127.0.0.1` port with `--echo-upload` and
# `--window-bits=8`, so a POST body is echoed exactly and the stream send window starts at 255
# octets while the connection window keeps the protocol-default 65,535. The Lean check submits
# two gated uploads of 70,000 and 4,096 octets, releases the gate only after both submissions have
# returned, and asserts distinct ordered stream identifiers, status 200, and each stream's own
# echoed body. The log assertions below bind the server's own record of both request paths and
# stream identifiers, the inbound DATA totals, and the WINDOW_UPDATE credit it sent for the
# connection and both streams.
#
# `nghttp -nv` and `h2load` then drive the same two instances as independent HTTP/2 clients. Their
# own output establishes the 200 response, HEADERS and DATA frames, and the selected `h2`/`h2c`
# protocol; the server log is checked for each control path.
#
# GOAWAY is not produced by nghttpd here. The existing `http-h2-check` case
# `h2-multiplexer-goaway` runs against the tracked `fixtures/h2/h2-peer.c` peer and is reported as
# peer-based: nothing in this suite claims nghttpd emitted GOAWAY.
#
# The TLS instance presents a certificate and key generated for this run below the harness per-run
# temporary root, and the Lean check and both TLS controls trust the matching generated CA. No
# public network is used. Every server, generated certificate and log lives in the harness per-run
# temporary root, and every started process is registered with the harness so the exit trap stops
# and reaps it.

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

DOC_ROOT="$HARNESS_ROOT/h2-root"
LOG_DIR="$HARNESS_ROOT/logs"
CERTS="$HARNESS_ROOT/certs"
H2C_PORT=
H2C_LOG=
TLS_PORT=
TLS_LOG=

# Generate one CA and one localhost leaf for this run below the per-run temporary root. The TLS
# nghttpd presents the leaf, and the Lean check and both TLS controls trust only the generated CA.
if ! harness_generate_certificates "$CERTS"; then
  die "the harness could not generate the TLS certificates below $CERTS"
fi
KEY="$CERTS/server.key"
CERT="$CERTS/server.crt"
CA="$CERTS/ca.crt"
for generated in "$KEY" "$CERT" "$CA"; do
  [[ -r $generated ]] || die "the generated TLS certificate $generated is not readable"
done

mkdir -p "$DOC_ROOT" || die "cannot write the document root below $HARNESS_ROOT"
for name in \
  control-h2c-nghttp.txt control-h2c-h2load.txt \
  control-tls-nghttp.txt control-tls-h2load.txt; do
  printf 'control-body' >"$DOC_ROOT/$name" || die "cannot write $DOC_ROOT/$name"
done

# Start one nghttpd in the requested mode on a dynamically chosen loopback port. The h2c mode
# disables TLS; the TLS mode presents the per-run generated server certificate and key. Readiness
# requires the launched process to own the listening socket, and every started process is
# registered so the harness trap stops and reaps it. A failed start is stopped cleanly and retried
# on a fresh port.
start_nghttpd_mode() {
  local mode=$1 root=$2 logdir=$3 attempts=${4:-20} attempt port log pid
  for ((attempt = 1; attempt <= attempts; attempt++)); do
    port=$(harness_pick_port)
    log="$logdir/nghttpd-$mode-$attempt.log"
    if [[ $mode == h2c ]]; then
      nghttpd -v --no-tls -a 127.0.0.1 --echo-upload --window-bits=8 \
        -d "$root" "$port" >"$log" 2>&1 &
    else
      nghttpd -v -a 127.0.0.1 --echo-upload --window-bits=8 \
        -d "$root" "$port" "$KEY" "$CERT" >"$log" 2>&1 &
    fi
    pid=$!
    harness_register "$pid" "nghttpd-$mode"
    if harness_wait_tcp "$pid" 127.0.0.1 "$port" 20 0.05; then
      if [[ $mode == h2c ]]; then
        H2C_PORT=$port
        H2C_LOG=$log
      else
        TLS_PORT=$port
        TLS_LOG=$log
      fi
      return 0
    fi
    if ! harness_stop "$pid" "nghttpd-$mode"; then
      printf 'h2: nghttpd %s pid %s could not be stopped after a failed start; aborting\n' \
        "$mode" "$pid" >&2
      return 1
    fi
  done
  printf 'h2: nghttpd %s could not bind on 127.0.0.1 after %s attempts\n' \
    "$mode" "$attempts" >&2
  return 1
}

# Poll a bounded number of iterations for a log row the server writes after the client has already
# returned. No elapsed-time assertion is made.
wait_for_log() {
  local file=$1 pattern=$2 attempts=${3:-200} i
  for ((i = 0; i < attempts; i++)); do
    if [[ -r $file ]] && grep -Eq -- "$pattern" "$file"; then
      return 0
    fi
    sleep 0.05
  done
  return 1
}

# Copy the rows belonging to the connection that carried `path` into `out`. nghttpd prefixes every
# frame and header row with its connection identifier; continuation rows such as the
# `window_size_increment` value stay with the active connection.
scope_connection() {
  local log=$1 path=$2 out=$3 conn
  conn=$(grep -m1 -F -- ":path: $path" "$log" |
    sed -n 's/^\[id=\([0-9][0-9]*\).*/\1/p')
  [[ -n $conn ]] || return 1
  awk -v id="$conn" '
    /^\[id=[0-9]+\]/ { active = (index($0, "[id=" id "]") == 1) }
    active { print }
  ' "$log" >"$out"
}

# Assert the server-side record of the two-stream upload on one nghttpd instance. This binds the
# request paths to the two stream identifiers, requires both request HEADERS rows before the first
# inbound DATA row, sums the inbound DATA per stream, and requires positive server-sent
# WINDOW_UPDATE credit on the connection and on both streams.
analyze_main_log() {
  local mode=$1 log=$2
  local scoped="$LOG_DIR/main-$mode.log"
  local ok=1
  if ! scope_connection "$log" /upload-large "$scoped"; then
    fail "$mode nghttpd log: no connection row carries /upload-large"
    return
  fi
  if ! grep -Fq -- 'recv (stream_id=1) :path: /upload-large' "$scoped"; then
    fail "$mode nghttpd log: /upload-large is not recorded on stream 1"
    ok=0
  fi
  if ! grep -Fq -- 'recv (stream_id=3) :path: /upload-small' "$scoped"; then
    fail "$mode nghttpd log: /upload-small is not recorded on stream 3"
    ok=0
  fi
  local h1 h3 first_data
  h1=$(grep -m1 -n -- 'recv HEADERS frame .*stream_id=1>' "$scoped" | cut -d: -f1)
  h3=$(grep -m1 -n -- 'recv HEADERS frame .*stream_id=3>' "$scoped" | cut -d: -f1)
  first_data=$(grep -m1 -n -- 'recv DATA frame' "$scoped" | cut -d: -f1)
  if [[ -n $h1 && -n $h3 && -n $first_data ]] &&
    ((h1 < first_data && h3 < first_data)); then
    :
  else
    fail "$mode nghttpd log: both request HEADERS are not recorded before the first inbound DATA"
    ok=0
  fi
  local sums sum1 sum3
  sums=$(sed -n \
    's/.*recv DATA frame <length=\([0-9][0-9]*\),.*stream_id=\([0-9][0-9]*\)>.*/\2 \1/p' \
    "$scoped" | awk '{ total[$1] += $2 } END { printf "%d %d", total[1] + 0, total[3] + 0 }')
  read -r sum1 sum3 <<<"$sums"
  if [[ $sum1 == 70000 && $sum3 == 4096 ]]; then
    :
  else
    fail "$mode nghttpd log: inbound DATA is $sum1 and $sum3 octets, not 70000 and 4096"
    ok=0
  fi
  local window w0 w1 w3 t0 t1 t3
  window=$(awk '
    /send WINDOW_UPDATE frame/ {
      sid = ""
      if (match($0, /stream_id=[0-9]+/)) {
        sid = substr($0, RSTART + 10, RLENGTH - 10)
      }
      pending = sid
      next
    }
    pending != "" && /window_size_increment=[0-9]+/ {
      if (match($0, /window_size_increment=[0-9]+/)) {
        inc = substr($0, RSTART + 22, RLENGTH - 22)
        if (inc + 0 > 0) {
          positive[pending] = 1
          total[pending] += inc
        }
      }
      pending = ""
    }
    END {
      printf "%d %d %d %d %d %d",
        positive[0] + 0, positive[1] + 0, positive[3] + 0,
        total[0] + 0, total[1] + 0, total[3] + 0
    }
  ' "$scoped")
  read -r w0 w1 w3 t0 t1 t3 <<<"$window"
  if ((w0 > 0 && w1 > 0 && w3 > 0)); then
    :
  else
    fail "$mode nghttpd log: no positive WINDOW_UPDATE credit is recorded on streams 0, 1 and 3"
    ok=0
  fi
  if ((ok)); then
    pass "$mode nghttpd log: /upload-large on stream 1 and /upload-small on stream 3, both request HEADERS before any inbound DATA, inbound DATA $sum1 octets on stream 1 and $sum3 octets on stream 3, and server WINDOW_UPDATE increments totalling $t0 octets on the connection, $t1 on stream 1 and $t3 on stream 3"
  fi
}

# One independent `nghttp -nv` control against the server and its log. The client's own output
# establishes the 200 status and the received HEADERS and DATA frames; the server log must carry
# the same control path.
control_nghttp() {
  local mode=$1 port=$2 path=$3 log=$4
  local out="$LOG_DIR/nghttp-$mode.out" status=0 ok=1
  if [[ $mode == tls ]]; then
    SSL_CERT_FILE="$CA" nghttp -nv "https://localhost:$port$path" >"$out" 2>&1 || status=$?
    grep -Fq -- ':scheme: https' "$out" || {
      fail "tls nghttp control $path: the request did not name the https scheme"
      ok=0
    }
  else
    nghttp -nv "http://127.0.0.1:$port$path" >"$out" 2>&1 || status=$?
    grep -Fq -- ':scheme: http' "$out" || {
      fail "h2c nghttp control $path: the request did not name the http scheme"
      ok=0
    }
  fi
  if ((status != 0)); then
    fail "$mode nghttp control $path: nghttp exited $status"
    ok=0
  fi
  grep -Fq -- ':status: 200' "$out" || {
    fail "$mode nghttp control $path: no 200 status was observed"
    ok=0
  }
  grep -Eq -- 'recv HEADERS frame' "$out" || {
    fail "$mode nghttp control $path: no received HEADERS frame was observed"
    ok=0
  }
  grep -Eq -- 'recv DATA frame' "$out" || {
    fail "$mode nghttp control $path: no received DATA frame was observed"
    ok=0
  }
  grep -Fq -- ":path: $path" "$log" || {
    fail "$mode nghttp control $path: nghttpd did not log the control path"
    ok=0
  }
  if ((ok)); then
    pass "$mode independent nghttp control: GET $path returned 200 over received HEADERS and DATA frames, and nghttpd logged the path"
  fi
}

# One independent `h2load` control against the server and its log. `h2load` reports the selected
# protocol and the request and status counts; the server log must carry the control path.
control_h2load() {
  local mode=$1 port=$2 path=$3 log=$4
  local out="$LOG_DIR/h2load-$mode.out" status=0 ok=1 proto
  if [[ $mode == tls ]]; then
    SSL_CERT_FILE="$CA" h2load -n1 -c1 "https://localhost:$port$path" >"$out" 2>&1 || status=$?
    proto='Application protocol: h2'
  else
    h2load -n1 -c1 "http://127.0.0.1:$port$path" >"$out" 2>&1 || status=$?
    proto='Application protocol: h2c'
  fi
  if ((status != 0)); then
    fail "$mode h2load control $path: h2load exited $status"
    ok=0
  fi
  grep -Fq -- "$proto" "$out" || {
    fail "$mode h2load control $path: h2load did not report $proto"
    ok=0
  }
  grep -Fq -- 'requests: 1 total, 1 started, 1 done, 1 succeeded, 0 failed' "$out" || {
    fail "$mode h2load control $path: h2load did not report one succeeded request"
    ok=0
  }
  grep -Fq -- 'status codes: 1 2xx' "$out" || {
    fail "$mode h2load control $path: h2load did not report a 2xx status"
    ok=0
  }
  grep -Fq -- ":path: $path" "$log" || {
    fail "$mode h2load control $path: nghttpd did not log the control path"
    ok=0
  }
  if ((ok)); then
    pass "$mode independent h2load control: GET $path reported $proto, one succeeded request with a 2xx status, and nghttpd logged the path"
  fi
}

# The TLS route links the pinned `sc_tls` OpenSSL bridge as a native external library, and the Lean
# interpreter behind `lake env lean --run` does not link that archive, so the TLS case cannot start
# under it. Build the check as a native executable from its own Lake package under
# `tests/interop/h2/`; that package requires the root `http` package and `packages/transport-std`
# by path, so it links the same pinned dependencies the adapter uses.
if ! build_out=$(cd "$HERE" && lake build h2-interop-check 2>&1); then
  printf '%s\n' "$build_out"
  die 'the HTTP/2 interop check could not be built'
fi

start_nghttpd_mode h2c "$DOC_ROOT" "$LOG_DIR" || die 'the h2c nghttpd did not start'
start_nghttpd_mode tls "$DOC_ROOT" "$LOG_DIR" || die 'the TLS nghttpd did not start'

# Real h2c case. Both cases run the one native executable from its package directory; the TLS case
# takes the per-run generated CA file as its third argument.
status=0
out=$(cd "$HERE" && lake exe h2-interop-check h2c "$H2C_PORT" 2>&1) ||
  status=$?
printf '%s\n' "$out"
if ((status != 0)); then
  fail "the h2c two-stream check exited $status"
fi
control_nghttp h2c "$H2C_PORT" /control-h2c-nghttp.txt "$H2C_LOG"
control_h2load h2c "$H2C_PORT" /control-h2c-h2load.txt "$H2C_LOG"

# Real TLS h2 case, from the same native executable and package directory, trusting the generated
# CA passed as its third argument.
status=0
out=$(cd "$HERE" && lake exe h2-interop-check tls "$TLS_PORT" "$CA" 2>&1) ||
  status=$?
printf '%s\n' "$out"
if ((status != 0)); then
  fail "the TLS two-stream check exited $status"
fi
control_nghttp tls "$TLS_PORT" /control-tls-nghttp.txt "$TLS_LOG"
control_h2load tls "$TLS_PORT" /control-tls-h2load.txt "$TLS_LOG"

wait_for_log "$H2C_LOG" 'recv DATA frame .*stream_id=3>' ||
  fail "h2c nghttpd did not log DATA on stream 3"
wait_for_log "$TLS_LOG" 'recv DATA frame .*stream_id=3>' ||
  fail "TLS nghttpd did not log DATA on stream 3"
analyze_main_log h2c "$H2C_LOG"
analyze_main_log tls "$TLS_LOG"

# GOAWAY comes only from the tracked peer, through the existing suite case. The whole HTTP/2
# suite is the available entry point; this runner asserts the specific case row.
goaway_status=0
goaway_out=$(cd "$REPO/tests/suite" &&
  lake build http-h2-check 2>&1 &&
  lake exe http-h2-check 2>&1) || goaway_status=$?
printf '%s\n' "$goaway_out"
if ((goaway_status == 0)) && grep -Fxq -- 'PASS h2-multiplexer-goaway' <<<"$goaway_out"; then
  pass 'PEER-BASED GOAWAY: the existing h2-multiplexer-goaway case passed against the tracked fixtures/h2/h2-peer.c peer; nghttpd is not claimed to emit GOAWAY'
else
  fail "the existing peer-based h2-multiplexer-goaway row and the HTTP/2 suite exit were not both clean (suite exited $goaway_status)"
fi

if ((FAILURES > 0)); then
  printf 'FAIL: HTTP/2 interop against nghttpd (%s failed assertions)\n' "$FAILURES" >&2
  exit 1
fi
printf 'PASS: HTTP/2 interop against nghttpd\n'

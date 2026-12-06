#!/usr/bin/env bash
#
# HTTP/1.1 interop against nginx.
#
# Actor: a client application calling `Http.Session.Session.run` through the `std` adapter.
# Boundary: one real exchange over 127.0.0.1 with the nginx instance this script starts. The Lean
# check asserts what the client observes; this script asserts the nginx access log, which is the
# server's own record of the method, target, protocol, received bytes, and response framing.
#
# One nginx process listens on three loopback ports: the main listener carries every case, an
# inner listener answers the five method targets so the outer request body is actually read, and a
# dedicated listener answers `/duplicate` with two `Content-Length` fields. `/stall` is proxied to
# a small C stub on a fourth loopback port; the stub records the upstream request and never
# responds, so the client's 1-second deadline is the only thing that ends the exchange.
#
# Only the 1-second deadline case is a real-clock case, and it runs as a child under
# `timeout --kill-after=1s 10s`. The suite invocation itself is not wrapped in a timeout.
#
# The doc root, the certificate-free nginx configuration, the compiled stub and every log live in
# the harness per-run temporary root. No public network is used and no check asserts elapsed time.

set -u -o pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
# shellcheck source=tests/interop/harness.sh
source "$REPO/tests/interop/harness.sh"

FAILURES=0
CURRENT_ROW=-1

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

DOC_ROOT="$HARNESS_ROOT/http1-root"
NGINX_LOG_DIR="$HARNESS_ROOT/logs"
STUB_BIN="$HARNESS_ROOT/http1-stub"
STUB_RECORD="$NGINX_LOG_DIR/http1-stub.record"
NGINX_PORT=
DUP_PORT=
STUB_PORT=
ACCESS_LOG=

# The SSI documents. `$request_uri` is the client's original target, so the body is deterministic
# whether nginx serves the document through its SSI subrequest or directly.
write_document_root() {
  local root=$1
  mkdir -p "$root" || return 1
  printf 'chunked-<!--#echo var="request_uri" -->-end' >"$root/chunked.shtml" || return 1
  printf 'close-<!--#echo var="request_uri" -->-end' >"$root/close.shtml" || return 1
  printf 'plain-body' >"$root/plain.txt" || return 1
}

# Compile the stalling upstream into the per-run root.
compile_stub() {
  cc -O2 -std=c11 -Wall -Wextra -o "$STUB_BIN" "$HERE/stub.c"
}

# Start the stalling upstream on a dynamically chosen loopback port. Readiness requires the
# launched process to own the listening socket, and its probe connection carries no request, so
# the stub discards it and keeps accepting.
start_stall_stub() {
  local attempts=${1:-20} attempt port log pid
  for ((attempt = 1; attempt <= attempts; attempt++)); do
    port=$(harness_pick_port)
    log="$NGINX_LOG_DIR/http1-stub-$attempt.log"
    "$STUB_BIN" "$STUB_RECORD" "$port" >"$log" 2>&1 &
    pid=$!
    harness_register "$pid" http1-stub
    if harness_wait_tcp "$pid" 127.0.0.1 "$port" 20 0.05; then
      STUB_PORT=$port
      return 0
    fi
    if ! harness_stop "$pid" http1-stub; then
      printf 'http1: the stalling stub could not be stopped after a failed start; aborting\n' >&2
      return 1
    fi
  done
  printf 'http1: the stalling stub could not bind on 127.0.0.1 after %s attempts\n' \
    "$attempts" >&2
  return 1
}

# The nginx configuration. Every path is absolute below the per-run root, and every listener is
# loopback-only. The log format binds the server-side observation: the connection serial and its
# request ordinal for reuse, the protocol, method and target, the status, the received request
# length and declared body length, and the framing nginx actually sent.
#
# The five method targets on the main listener are proxied to an inner listener whose access log
# is off. Proxying is what makes nginx read the request body, so `$request_length` on the outer
# row counts the body bytes the client supplied; a `return` in a location answers without reading
# the body, and the received length would then name only the request head.
nginx_config() {
  local prefix=$1 port=$2 dup=$3 echo=$4 root=$5 stub=$6
  cat <<EOF
pid $prefix/nginx.pid;
error_log $prefix/error.log info;
worker_processes 1;
events {
  worker_connections 64;
}
http {
  log_format http1interop '\$connection|\$connection_requests|\$server_protocol|\$request_method|\$request_uri|\$status|\$request_length|\$content_length|\$sent_http_transfer_encoding|\$sent_http_content_length';
  access_log $prefix/access.log http1interop;
  server {
    listen 127.0.0.1:$port;
    server_name localhost;
    root $root;
    location = /method-get { proxy_pass http://127.0.0.1:$echo; }
    location = /method-post { proxy_pass http://127.0.0.1:$echo; }
    location = /method-put { proxy_pass http://127.0.0.1:$echo; }
    location = /method-patch { proxy_pass http://127.0.0.1:$echo; }
    location = /method-delete { proxy_pass http://127.0.0.1:$echo; }
    location = /plain { try_files /plain.txt =404; }
    location = /head { return 200 "head-body-must-not-arrive"; }
    location = /no-content { return 204; }
    location = /not-modified { return 304; }
    location = /redirect { return 302 /target; }
    location = /target { return 200 "redirect-target"; }
    location = /chunked {
      ssi on;
      default_type text/html;
      try_files /chunked.shtml =404;
    }
    location = /close {
      ssi on;
      chunked_transfer_encoding off;
      default_type text/html;
      try_files /close.shtml =404;
    }
    location = /stall {
      proxy_pass http://127.0.0.1:$stub;
      proxy_http_version 1.1;
      proxy_set_header Connection "";
      proxy_connect_timeout 3s;
      proxy_read_timeout 3s;
    }
  }
  server {
    listen 127.0.0.1:$echo;
    server_name localhost;
    access_log off;
    location = /method-get { return 200 "get-ok"; }
    location = /method-post { return 200 "post-ok"; }
    location = /method-put { return 200 "put-ok"; }
    location = /method-patch { return 200 "patch-ok"; }
    location = /method-delete { return 200 "delete-ok"; }
  }
  server {
    listen 127.0.0.1:$dup;
    server_name localhost;
    location = /duplicate {
      add_header Content-Length 1 always;
      return 200 "abc";
    }
  }
}
EOF
}

# Start nginx with a freshly generated configuration. Every listener must be owned by the launched
# process before the suite proceeds; a failed start is stopped cleanly and retried on new ports.
start_nginx_interop() {
  local attempts=${1:-20} attempt port dup echo prefix conf pid
  for ((attempt = 1; attempt <= attempts; attempt++)); do
    port=$(harness_pick_port)
    dup=$(harness_pick_port)
    echo=$(harness_pick_port)
    if [[ $dup == "$port" || $echo == "$port" || $echo == "$dup" || $echo == "$STUB_PORT" ]]; then
      continue
    fi
    prefix="$NGINX_LOG_DIR/nginx-$attempt"
    conf="$prefix/nginx.conf"
    mkdir -p "$prefix" || return 1
    nginx_config "$prefix" "$port" "$dup" "$echo" "$DOC_ROOT" "$STUB_PORT" >"$conf" || return 1
    nginx -p "$prefix" -c "$conf" -g 'daemon off;' >"$prefix/nginx.out" 2>"$prefix/nginx.err" &
    pid=$!
    harness_register "$pid" nginx-http1
    if harness_wait_tcp "$pid" 127.0.0.1 "$port" 20 0.05 &&
      harness_wait_tcp "$pid" 127.0.0.1 "$dup" 20 0.05 &&
      harness_wait_tcp "$pid" 127.0.0.1 "$echo" 20 0.05; then
      NGINX_PORT=$port
      DUP_PORT=$dup
      ACCESS_LOG="$prefix/access.log"
      return 0
    fi
    if ! harness_stop "$pid" nginx-http1; then
      printf 'http1: nginx could not be stopped after a failed start; aborting\n' >&2
      return 1
    fi
  done
  printf 'http1: nginx could not bind every loopback listener after %s attempts\n' \
    "$attempts" >&2
  return 1
}

# Poll for a fixed number of iterations rather than asserting elapsed time. Used only to let the
# server write an access-log row or the stub write its record after the client already returned.
wait_for_rows() {
  local file=$1 count=$2 attempts=${3:-120} i
  for ((i = 0; i < attempts; i++)); do
    if [[ -r $file ]] && (($(wc -l <"$file") >= count)); then
      return 0
    fi
    sleep 0.05
  done
  return 1
}

wait_for_record() {
  local file=$1 line=$2 attempts=${3:-120} i
  for ((i = 0; i < attempts; i++)); do
    if [[ -r $file ]] && grep -Fq -- "$line" "$file"; then
      return 0
    fi
    sleep 0.05
  done
  return 1
}

# Load the access log and split one row into the fields the log format names.
declare -a ROW
load_rows() {
  mapfile -t ROW <"$ACCESS_LOG"
}

row_fields() {
  local index=$1
  CURRENT_ROW=$index
  IFS='|' read -r F_CONN F_ORD F_PROTO F_METHOD F_URI F_STATUS F_REQLEN F_CLEN F_TE F_SENTCL \
    <<<"${ROW[$index]:-}"
}

expect_field() {
  local label=$1 expected=$2 actual=$3
  if [[ $actual == "$expected" ]]; then
    pass "$label"
  else
    fail "$label: expected '$expected', got '$actual' (row $((CURRENT_ROW + 1)): ${ROW[$CURRENT_ROW]:-})"
  fi
}

# Assert the method, target, status and protocol of one access-log row. Row order is request
# order, so the index also binds the observation to the case that produced it.
check_row() {
  local index=$1 method=$2 uri=$3 status=$4
  row_fields "$index"
  expect_field "row $((index + 1)): protocol for $method $uri" "HTTP/1.1" "$F_PROTO"
  expect_field "row $((index + 1)): method $method $uri" "$method" "$F_METHOD"
  expect_field "row $((index + 1)): target $uri" "$uri" "$F_URI"
  expect_field "row $((index + 1)): status for $method $uri" "$status" "$F_STATUS"
}

# Assert that the server received `delta` more request bytes for `left` than for `right`. The two
# requests use the same method and target, so their heads are identical in length and the growth
# is the supplied body's own bytes.
expect_request_growth() {
  local label=$1 delta=$2 left=$3 right=$4
  if [[ $left =~ ^[0-9]+$ && $right =~ ^[0-9]+$ ]] && ((left - right == delta)); then
    pass "$label"
  else
    fail "$label: expected $right + $delta request bytes, got '$left' and '$right'"
  fi
}

write_document_root "$DOC_ROOT" || die "cannot write the document root below $HARNESS_ROOT"
compile_stub || die "cannot compile the stalling stub with cc"
start_stall_stub || die "the stalling stub did not start"
start_nginx_interop || die "nginx did not start"

# Build only the adapter library the check imports, then run the check through that package's
# environment. The check lives under `tests/`, outside this package's root; `lake env lean --run`
# executes it from the package directory without writing an olean, so Lean's root check on an
# output file does not apply.
if ! build_out=$(cd "$REPO/packages/transport-std" && lake build TransportStd 2>&1); then
  printf '%s\n' "$build_out"
  die 'lake build TransportStd failed'
fi

all_status=0
all_out=$(cd "$REPO/packages/transport-std" &&
  lake env lean --run ../../tests/interop/http1/Check.lean all "$NGINX_PORT" "$DUP_PORT" 2>&1) ||
  all_status=$?
printf '%s\n' "$all_out"
if ((all_status != 0)); then
  fail "the HTTP/1.1 client cases exited $all_status"
fi

wait_for_rows "$ACCESS_LOG" 18 || die "nginx did not log the 18 client requests"
load_rows
if ((${#ROW[@]} < 18)); then
  die "nginx logged ${#ROW[@]} requests, expected the 18 client requests"
fi

# C1: the five methods, each on its own target, as HTTP/1.1 with the body only where supplied.
check_row 0 GET /method-get 200
row_fields 0
expect_field 'methods: GET carries no request body' '-' "$F_CLEN"
check_row 1 POST /method-post 200
row_fields 1
expect_field 'methods: POST declares its 4-octet body' '4' "$F_CLEN"
post_small_length=$F_REQLEN
check_row 2 POST /method-post 200
row_fields 2
expect_field 'methods: POST declares its 8-octet body' '8' "$F_CLEN"
expect_request_growth 'methods: the extra 4 octets reached nginx' 4 "$F_REQLEN" "$post_small_length"
check_row 3 PUT /method-put 200
row_fields 3
expect_field 'methods: PUT declares its 5-octet body' '5' "$F_CLEN"
check_row 4 PATCH /method-patch 200
row_fields 4
expect_field 'methods: PATCH declares its 7-octet body' '7' "$F_CLEN"
check_row 5 DELETE /method-delete 200
row_fields 5
expect_field 'methods: DELETE declares its 5-octet body' '5' "$F_CLEN"

# C2: nginx framed its own SSI output with chunked transfer coding.
check_row 6 GET /chunked 200
row_fields 6
expect_field 'chunked: nginx sent chunked transfer coding' 'chunked' "$F_TE"
expect_field 'chunked: nginx sent no content length' '-' "$F_SENTCL"

# C3: nginx close-delimited its own SSI output, and the next request could not reuse the
# connection.
check_row 7 GET /close 200
row_fields 7
expect_field 'close: nginx sent no transfer coding' '-' "$F_TE"
expect_field 'close: nginx sent no content length' '-' "$F_SENTCL"
close_connection=$F_CONN
check_row 8 GET /plain 200
row_fields 8
if [[ $F_CONN != "$close_connection" ]]; then
  pass 'close: the following request opened a new connection'
else
  fail "close: the following request reused connection $F_CONN after a close-delimited response"
fi
expect_field 'close: the new connection carried its first request' '1' "$F_ORD"

# C4: two sequential requests reuse one connection, bound to the same connection serial and
# request ordinals 1 and 2.
check_row 9 GET /plain 200
row_fields 9
reuse_connection=$F_CONN
expect_field 'reuse: the first request was ordinal 1' '1' "$F_ORD"
check_row 10 GET /plain 200
row_fields 10
expect_field 'reuse: the second request used the same connection' "$reuse_connection" "$F_CONN"
expect_field 'reuse: the second request was ordinal 2' '2' "$F_ORD"

# C5: the redirect and the followed target, in that order.
check_row 11 GET /redirect 302
check_row 12 GET /target 200

# C6: nginx saw a HEAD request. The empty body is asserted by the client, whose same body
# comparison accepts the nonempty GET body of C1.
check_row 13 HEAD /head 200

# C7 and C8.
check_row 14 GET /no-content 204
check_row 15 GET /not-modified 304

# C9: the valid control, then the malformed response nginx generated.
check_row 16 GET /plain 200
check_row 17 GET /duplicate 200

# C10: the 1-second deadline case, as the only real-clock case, under a process ceiling.
deadline_status=0
deadline_out=$(cd "$REPO/packages/transport-std" &&
  timeout --kill-after=1s 10s lake env lean --run ../../tests/interop/http1/Check.lean \
    deadline "$NGINX_PORT" 2>&1) ||
  deadline_status=$?
printf '%s\n' "$deadline_out"
if ((deadline_status == 124 || deadline_status == 137)); then
  fail "the deadline case exceeded its 10 s process ceiling (status $deadline_status)"
elif ((deadline_status != 0)); then
  fail "the deadline case exited $deadline_status"
else
  pass 'the deadline case reported its typed failure within the process ceiling'
fi

wait_for_rows "$ACCESS_LOG" 19 || die "nginx did not log the proxied stall request"
load_rows
if ((${#ROW[@]} < 19)); then
  die "nginx logged ${#ROW[@]} requests, expected the proxied stall request as row 19"
fi
row_fields 18
expect_field 'stall: nginx observed the GET method' 'GET' "$F_METHOD"
expect_field 'stall: nginx observed the /stall target' '/stall' "$F_URI"

if wait_for_record "$STUB_RECORD" 'GET /stall'; then
  pass 'stall: the stalling upstream recorded the proxied request'
else
  fail "the stalling upstream did not record the proxied request in $STUB_RECORD"
fi

if ((FAILURES > 0)); then
  printf 'FAIL: HTTP/1.1 interop against nginx (%s failed assertions)\n' "$FAILURES" >&2
  exit 1
fi
printf 'PASS: HTTP/1.1 interop against nginx\n'

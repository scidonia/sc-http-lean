#!/usr/bin/env bash
#
# Strict client-identity interop against nginx.
#
# Actor: a client application calling the public one-shot `TransportStd.exchange` and the public
# `Http.Session.Session.run` boundary through `TransportStd.pooledPool`. Boundary: real exchanges
# over 127.0.0.1 with the nginx instance this script starts, and the server's own access log. The
# Lean check asserts what the client observes; this script asserts the access log.
#
# One nginx listens on a dynamically allocated 127.0.0.1 port with `ssl_verify_client on`, TLS 1.3
# only, and a trusted client certificate authority. The strict configuration is the harness's
# opt-in mTLS mode, and its access-log format records the worker pid, the connection serial and
# request ordinal, the method and target, the status, `$ssl_client_verify`, and
# `$ssl_client_s_dn`. Below the harness per-run temporary root this script generates the server
# authority and localhost leaf, a trusted client authority with one identity, and a separate
# untrusted client authority with its own identity.
#
# The suite drives one trusted one-shot exchange, one missing-identity attempt, one
# untrusted-identity attempt and two sequential requests through one pooled session, in that order.
# The strict listener completes the TLS handshake before verifying the presented identity, so the
# two rejected attempts are answered at the HTTP layer with status 400 and the access log must
# carry all five requests. The three successful requests carry `SUCCESS` and the trusted subject;
# the two pooled requests share one worker pid and one connection serial at request ordinals 1 and
# 2, and their connection is distinct from the one-shot exchange. The missing-identity row carries
# `NONE` and the untrusted-identity row carries a `FAILED:` result. Typed
# `Tls.Error.clientIdentityRequired` and handshake or record-layer TLS refusals are covered by the
# packages' strict-peer runtime checks; nginx is not claimed to produce them here.
#
# Every server, generated certificate and log lives in the harness per-run temporary root, and
# every started process is registered with the harness so the exit trap stops and reaps it. Normal
# cleanup removes the whole root; if a failed cleanup must keep it for its logs, the harness removes
# every private key file first, and removes the whole directory instead when a key cannot be
# removed. No public network is used.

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

# Exercise the harness credential-removal failure paths with injected removal failures before the
# real suite starts; the checks use their own temporary roots and start no process.
scrub_status=0
scrub_out=$(bash "$HERE/scrub-test.sh" 2>&1) || scrub_status=$?
printf '%s\n' "$scrub_out"
if ((scrub_status != 0)); then
  fail "the harness credential-removal checks exited $scrub_status"
fi

DOC_ROOT="$HARNESS_ROOT/mtls-root"
CERTS="$HARNESS_ROOT/certs"
LOG_DIR="$HARNESS_ROOT/logs"
ACCESS_LOG=
CLIENT_DN=

# Poll a bounded number of iterations for the server's access-log rows; no elapsed time is
# asserted. The rows are written after the client has already received the responses.
wait_for_rows() {
  local file=$1 count=$2 attempts=${3:-200} i
  for ((i = 0; i < attempts; i++)); do
    if [[ -r $file ]] && (($(wc -l <"$file") >= count)); then
      return 0
    fi
    sleep 0.05
  done
  return 1
}

# Nginx renders the client subject in the OpenSSL name format of its build. A single-attribute
# subject differs between the two renderings only by the legacy leading slash, so the comparison
# normalises that leader and then binds the whole rendered subject.
normalise_dn() {
  local dn=$1
  printf '%s\n' "${dn#/}"
}

declare -a ROW

load_rows() {
  mapfile -t ROW <"$ACCESS_LOG"
}

row_fields() {
  local index=$1
  IFS='|' read -r F_PID F_CONN F_ORD F_METHOD F_URI F_STATUS F_VERIFY F_DN \
    <<<"${ROW[$index]:-}"
}

expect_field() {
  local label=$1 expected=$2 actual=$3
  if [[ $actual == "$expected" ]]; then
    pass "$label"
  else
    fail "$label: expected '$expected', got '$actual'"
  fi
}

# Assert one successful request row: method, target, status, client-verification result and the
# trusted identity's subject. Leaves the row's fields in the F_* variables for the reuse checks.
check_client_row() {
  local index=$1 label=$2
  row_fields "$index"
  expect_field "$label: nginx observed the GET method" GET "$F_METHOD"
  expect_field "$label: nginx observed the /mtls target" /mtls "$F_URI"
  expect_field "$label: nginx answered 200" 200 "$F_STATUS"
  expect_field "$label: nginx verified the client certificate" SUCCESS "$F_VERIFY"
  expect_field "$label: nginx recorded the trusted subject" "$CLIENT_DN" "$(normalise_dn "$F_DN")"
}

# Assert one refused request row: nginx completed the TLS handshake, refused the request at the
# HTTP layer with status 400, and recorded the presented identity's verification result. A missing
# identity is exactly `NONE`; an untrusted identity is the `FAILED:` prefix followed by its reason.
check_refused_row() {
  local index=$1 label=$2 mode=$3 expected=$4
  row_fields "$index"
  expect_field "$label: nginx observed the GET method" GET "$F_METHOD"
  expect_field "$label: nginx observed the /mtls target" /mtls "$F_URI"
  expect_field "$label: nginx answered 400 after TLS" 400 "$F_STATUS"
  case $mode in
    exact)
      expect_field "$label: nginx recorded the verification result" "$expected" "$F_VERIFY"
      ;;
    prefix)
      if [[ $F_VERIFY == "$expected"* ]]; then
        pass "$label: nginx recorded the verification result"
      else
        fail "$label: expected a verification result starting '$expected', got '$F_VERIFY'"
      fi
      ;;
    *)
      fail "$label: unknown verification comparison mode '$mode'"
      ;;
  esac
}

harness_generate_mtls_certificates "$CERTS" ||
  die "the harness could not generate the client-identity certificates below $CERTS"
for generated in server.crt server.key ca.crt trusted-client-ca.crt trusted-client.crt \
  trusted-client.key untrusted-client.crt untrusted-client.key; do
  [[ -r $CERTS/$generated ]] || die "the generated certificate material $CERTS/$generated is not readable"
done

mkdir -p "$DOC_ROOT" || die "cannot write the document root below $HARNESS_ROOT"
printf 'mtls-body' >"$DOC_ROOT/mtls" || die "cannot write the document root for /mtls"

# The subject the access log must carry for the trusted identity. It is read from the generated
# certificate, so the assertion follows the identity actually presented.
CLIENT_DN=$(openssl x509 -in "$CERTS/trusted-client.crt" -noout -subject -nameopt RFC2253 2>/dev/null |
  sed -n 's/^subject=//p')
[[ -n $CLIENT_DN ]] || die "cannot read the trusted client certificate's subject"
CLIENT_DN=$(normalise_dn "$CLIENT_DN")
expect_field 'the trusted identity carries the generated subject' 'CN=interop-trusted-client' "$CLIENT_DN"

# The TLS route links the pinned `sc_tls` OpenSSL bridge as a native external library, which the
# Lean interpreter behind `lake env lean --run` does not link. Build the check as a native
# executable from its own Lake package under `tests/interop/mtls/`; that package requires the root
# `http` package and `packages/transport-std` by path, so it links the same pinned dependencies the
# adapter uses.
if ! build_out=$(cd "$HERE" && lake build mtls-interop-check 2>&1); then
  printf '%s\n' "$build_out"
  die 'the strict client-identity interop check could not be built'
fi

start_nginx_mtls "$DOC_ROOT" "$CERTS" "$LOG_DIR" "$CERTS/trusted-client-ca.crt" ||
  die 'nginx did not start in strict client-identity mode'
ACCESS_LOG=$HARNESS_NGINX_ACCESS_LOG

status=0
out=$(cd "$HERE" && lake exe mtls-interop-check all "$HARNESS_NGINX_PORT" \
  "$CERTS/ca.crt" "$CERTS/trusted-client.crt" "$CERTS/trusted-client.key" \
  "$CERTS/untrusted-client.crt" "$CERTS/untrusted-client.key" 2>&1) ||
  status=$?
printf '%s\n' "$out"
if ((status != 0)); then
  fail "the strict client-identity client cases exited $status"
fi

wait_for_rows "$ACCESS_LOG" 5 || die 'nginx did not log the five client requests'
load_rows
if ((${#ROW[@]} != 5)); then
  fail "nginx logged ${#ROW[@]} requests, expected exactly the five client requests"
fi

# C1: the trusted one-shot exchange.
if ((${#ROW[@]} >= 1)); then
  check_client_row 0 'trusted one-shot'
  one_shot_connection=$F_CONN
else
  fail 'nginx logged no row for the trusted one-shot request'
  one_shot_connection=
fi

# C2: the missing identity completed TLS and was answered 400 with `$ssl_client_verify` NONE.
if ((${#ROW[@]} >= 2)); then
  check_refused_row 1 'missing identity' exact NONE
else
  fail 'nginx logged no row for the missing-identity request'
fi

# C3: the untrusted identity completed TLS and was answered 400 with a FAILED verification.
if ((${#ROW[@]} >= 3)); then
  check_refused_row 2 'untrusted identity' prefix 'FAILED:'
else
  fail 'nginx logged no row for the untrusted-identity request'
fi

# C4: two sequential pooled requests on one connection at ordinals 1 and 2.
if ((${#ROW[@]} >= 5)); then
  check_client_row 3 'pooled first'
  pooled_pid=$F_PID
  pooled_connection=$F_CONN
  expect_field 'pooled first: the request was ordinal 1' 1 "$F_ORD"
  check_client_row 4 'pooled second'
  expect_field 'pooled second: the request used the same worker pid' "$pooled_pid" "$F_PID"
  expect_field 'pooled second: the request used the same connection' "$pooled_connection" "$F_CONN"
  expect_field 'pooled second: the request was ordinal 2' 2 "$F_ORD"
  if [[ -n $one_shot_connection && $pooled_connection == "$one_shot_connection" ]]; then
    fail 'pooled requests reused the one-shot exchange connection instead of a pooled connection'
  fi
else
  fail 'nginx did not log both pooled requests'
fi

if ((FAILURES > 0)); then
  printf 'FAIL: strict client-identity interop against nginx (%s failed assertions)\n' \
    "$FAILURES" >&2
  exit 1
fi
printf 'PASS: strict client-identity interop against nginx\n'

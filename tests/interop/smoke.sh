#!/usr/bin/env bash
#
# Validation smoke for the loopback interop harness. This is a developer validation harness for
# the interop suites, not a supported client route: it starts real nghttpd and nginx instances on
# 127.0.0.1 with a temporary document root, certificate pair and logs, fetches the same static
# file through independent tools, and then exercises readiness ownership, temp-root failure,
# bounded termination, failed cleanup and signal termination. No public network is used and no
# check asserts elapsed time.

set -uo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=tests/interop/harness.sh
source "$HERE/harness.sh"

pass() {
  printf 'PASS: %s\n' "$*"
}

fail() {
  printf 'FAIL: %s\n' "$*" >&2
  exit 1
}

assert_reaped() {
  local pid=$1 label=$2
  if kill -0 "$pid" 2>/dev/null; then
    fail "$label: pid $pid is still present after stop"
  fi
}

assert_unregistered() {
  local pid=$1 label=$2 entry
  for entry in "${HARNESS_PIDS[@]}"; do
    if [[ $entry == "$pid" ]]; then
      fail "$label: pid $pid remains registered after being reaped"
    fi
  done
}

assert_file_equals() {
  local expected=$1 actual=$2 label=$3
  if ! cmp -s "$expected" "$actual"; then
    fail "$label: $actual differs from $expected"
  fi
  pass "$label"
}

trap harness_exit_trap EXIT
trap 'harness_signal_trap 2' INT
trap 'harness_signal_trap 15' TERM
harness_init || fail 'harness_init could not create the per-run temporary root'

printf 'interop harness static payload\n' >"$HARNESS_ROOT/static/index.txt"
harness_generate_certificates "$HARNESS_ROOT/certs"

# nghttpd over h2c, driven twice by nghttp as an independent control. The verbose run observes
# the request path and the 200 response with downloaded data discarded, because nghttp writes its
# frame log to the same stdout the body would use; a second run with neither verbose output nor
# null-out writes only the response body to stdout. The server log records the bound loopback
# address and the frames it exchanged.
start_nghttpd "$HARNESS_ROOT/static" "$HARNESS_ROOT/logs" ||
  fail "nghttpd did not become ready; see $HARNESS_ROOT/logs"
nghttpd_pid=$HARNESS_NGHTTPD_PID
nghttpd_port=$HARNESS_NGHTTPD_PORT

nghttp_log="$HARNESS_ROOT/logs/nghttp.log"
if ! timeout --kill-after=1s 10s nghttp -nv -t 10 \
  "http://127.0.0.1:$nghttpd_port/index.txt" >"$nghttp_log" 2>&1; then
  fail "nghttp failed against nghttpd; see $nghttp_log"
fi
grep -Fq ':status: 200' "$nghttp_log" || fail "nghttp did not observe :status: 200"
grep -Fq ':path: /index.txt' "$nghttp_log" || fail "nghttp did not request /index.txt"
pass 'nghttp drove a 200 response for /index.txt from nghttpd'

nghttp_body="$HARNESS_ROOT/logs/nghttpd-body"
if ! timeout --kill-after=1s 10s nghttp -t 10 \
  "http://127.0.0.1:$nghttpd_port/index.txt" >"$nghttp_body"; then
  fail "nghttp body fetch from nghttpd failed"
fi
assert_file_equals "$HARNESS_ROOT/static/index.txt" "$nghttp_body" \
  'nghttp fetched the nghttpd static file byte for byte'
[[ -s $HARNESS_NGHTTPD_LOG ]] || fail "nghttpd log $HARNESS_NGHTTPD_LOG is empty"
grep -Fq "listen 127.0.0.1:$nghttpd_port" "$HARNESS_NGHTTPD_LOG" ||
  fail "nghttpd log does not record the loopback bind"
pass 'nghttpd captured its log to a file'

# nginx over TLS with the generated certificate authority, driven by OpenSSL's s_client as an
# independent control. The request is HTTP/1.1 with no ALPN offer, the generated harness CA is
# supplied as a trust anchor, and -verify 5 enables peer certificate-chain verification; the
# leaf's hostname is validated against localhost, and -verify_return_error turns a
# verification failure into a handshake failure and a nonzero exit.
start_nginx "$HARNESS_ROOT/static" "$HARNESS_ROOT/certs" "$HARNESS_ROOT/logs" ||
  fail "nginx did not become ready; see $HARNESS_ROOT/logs"
nginx_pid=$HARNESS_NGINX_PID
nginx_port=$HARNESS_NGINX_PORT
nginx_log=$HARNESS_NGINX_LOG

nginx_tls_request="$HARNESS_ROOT/logs/nginx-tls.request"
nginx_tls_raw="$HARNESS_ROOT/logs/nginx-tls.raw"
nginx_tls_log="$HARNESS_ROOT/logs/nginx-tls.log"
nginx_tls_body="$HARNESS_ROOT/logs/nginx-body"
printf 'GET /index.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n' \
  >"$nginx_tls_request"
if ! timeout --kill-after=1s 10s openssl s_client -quiet \
  -connect "127.0.0.1:$nginx_port" -servername localhost \
  -CAfile "$HARNESS_ROOT/certs/ca.crt" -verify_hostname localhost \
  -verify 5 -verify_return_error <"$nginx_tls_request" >"$nginx_tls_raw" 2>"$nginx_tls_log"; then
  fail "the OpenSSL TLS control did not complete a verified request; see $nginx_tls_log"
fi
# The status line opens the response and the body starts after the blank line that ends the
# headers; keep the body bytes untouched so the comparison is byte for byte.
nginx_status_line=
{
  while IFS= read -r response_line; do
    response_line=${response_line%$'\r'}
    if [[ -z $nginx_status_line ]]; then
      nginx_status_line=$response_line
      continue
    fi
    [[ -z $response_line ]] && break
  done
  cat
} <"$nginx_tls_raw" >"$nginx_tls_body"
[[ $nginx_status_line == 'HTTP/1.1 200 OK' ]] ||
  fail "the OpenSSL TLS control saw '$nginx_status_line' instead of a 200 status line"
assert_file_equals "$HARNESS_ROOT/static/index.txt" "$nginx_tls_body" \
  'the OpenSSL TLS control fetched the nginx static file byte for byte'
[[ -s $nginx_log ]] || fail "nginx error log $nginx_log is empty"
nginx_access_log=$(dirname "$nginx_log")/access.log
grep -Fq 'GET /index.txt HTTP/1.1" 200' "$nginx_access_log" ||
  fail "nginx access log does not record the fetched request"
pass 'nginx captured its logs and served the generated certificate'

# Success path: both servers stop, are reaped, and leave the registry.
harness_stop "$nghttpd_pid" nghttpd || fail 'nghttpd did not stop'
assert_reaped "$nghttpd_pid" 'nghttpd success stop'
assert_unregistered "$nghttpd_pid" 'nghttpd success stop'
harness_stop "$nginx_pid" nginx || fail 'nginx did not stop'
assert_reaped "$nginx_pid" 'nginx success stop'
assert_unregistered "$nginx_pid" 'nginx success stop'
pass 'success path stopped and reaped both servers and unregistered them'

# Readiness failure: a process that never listens must be reported clearly and then reaped.
readiness_port=
for ((attempt = 0; attempt < 20; attempt++)); do
  port=$(harness_pick_port)
  if ! (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
    readiness_port=$port
    break
  fi
done
[[ -n $readiness_port ]] || fail 'no closed ephemeral port was found for the readiness probe'
sleep 600 &
nonlistening_pid=$!
harness_register "$nonlistening_pid" non-listening
if harness_wait_tcp "$nonlistening_pid" 127.0.0.1 "$readiness_port" 5 0.05 \
  >/dev/null 2>"$HARNESS_ROOT/logs/readiness.err"; then
  harness_stop "$nonlistening_pid" non-listening
  fail 'the readiness probe accepted against a process that never listens'
fi
grep -Fq "pid $nonlistening_pid did not accept on 127.0.0.1:$readiness_port after 5 probes" \
  "$HARNESS_ROOT/logs/readiness.err" ||
  fail 'the readiness failure did not name the pid, address and probe count'
pass 'readiness failure reported the pid, address and probe count'
harness_stop "$nonlistening_pid" non-listening || fail 'the non-listening process did not stop'
assert_reaped "$nonlistening_pid" 'non-listening process'
assert_unregistered "$nonlistening_pid" 'non-listening process'
pass 'non-listening process was reaped and unregistered after bounded termination'

# Readiness ownership: a port already occupied by an unrelated listener must not read as
# readiness for the launched process. nghttpd takes the port first and is accepted by the same
# readiness check; a sleeping pid started as a would-be server is probed against that endpoint
# and must be retried and then reported instead of being mistaken for the server.
collision_port=
collision_owner_pid=
for ((attempt = 0; attempt < 10; attempt++)); do
  candidate=$(harness_pick_port)
  if (exec 3<>"/dev/tcp/127.0.0.1/$candidate") 2>/dev/null; then
    continue
  fi
  nghttpd -v --no-tls -a 127.0.0.1 "$candidate" -d "$HARNESS_ROOT/static" \
    >"$HARNESS_ROOT/logs/collision-owner-$attempt.log" 2>&1 &
  pid=$!
  harness_register "$pid" collision-owner
  if harness_wait_tcp "$pid" 127.0.0.1 "$candidate" 20 0.05; then
    collision_port=$candidate
    collision_owner_pid=$pid
    break
  fi
  if ! harness_stop "$pid" collision-owner; then
    fail 'the collision-owner probe process did not stop during retry'
  fi
done
[[ -n $collision_port ]] || fail 'no listener could be started on a closed ephemeral port'
pass 'readiness accepted the launched process that owned the listening socket'

sleep 600 &
collision_victim_pid=$!
harness_register "$collision_victim_pid" collision-victim
if harness_wait_tcp "$collision_victim_pid" 127.0.0.1 "$collision_port" 5 0.05 \
  >/dev/null 2>"$HARNESS_ROOT/logs/collision.err"; then
  fail 'the readiness probe accepted an unrelated listener on the occupied port'
fi
grep -Fq "pid $collision_victim_pid did not accept on 127.0.0.1:$collision_port after 5 probes" \
  "$HARNESS_ROOT/logs/collision.err" ||
  fail 'the listener-collision failure did not name the pid, address and probe count'
pass 'readiness rejected an unrelated listener on the occupied port'
harness_stop "$collision_victim_pid" collision-victim || fail 'the collision victim did not stop'
assert_reaped "$collision_victim_pid" 'collision victim'
assert_unregistered "$collision_victim_pid" 'collision victim'
harness_stop "$collision_owner_pid" collision-owner || fail 'the collision owner did not stop'
assert_reaped "$collision_owner_pid" 'collision owner'
assert_unregistered "$collision_owner_pid" 'collision owner'
pass 'collision probe processes were stopped, reaped and unregistered'

# Failed start: a server that exits before serving is unregistered, so the exit trap cannot later
# signal a process that reused its pid.
registry_size=${#HARNESS_PIDS[@]}
if start_nginx "$HARNESS_ROOT/static" "$HARNESS_ROOT/logs/no-such-certs" \
  "$HARNESS_ROOT/logs" 1 >/dev/null 2>&1; then
  fail 'nginx started with a missing certificate pair'
fi
[[ ${#HARNESS_PIDS[@]} -eq $registry_size ]] ||
  fail 'a failed server start left a pid registered'
pass 'failed server start unregistered its pid'

# Temp-root failure: when mktemp cannot create the per-run directory, harness_init must fail
# before any document root or log path is derived from an empty HARNESS_ROOT, and the caller must
# not continue. The missing parent lives inside the current temp root, so nothing is written
# outside it.
missing_parent="$HARNESS_ROOT/logs/missing-temp-parent"
init_failure_obs="$HARNESS_ROOT/logs/init-failure.observation"
init_failure_err="$HARNESS_ROOT/logs/init-failure.err"
if (
  trap - EXIT INT TERM
  trap harness_exit_trap EXIT
  TMPDIR="$missing_parent"
  export TMPDIR
  harness_init >"$init_failure_obs.out" 2>"$init_failure_err" && exit 1
  printf 'root=%s\n' "${HARNESS_ROOT-}" >"$init_failure_obs"
); then
  :
else
  fail 'harness_init succeeded with a TMPDIR that cannot host the per-run directory'
fi
[[ ! -e $missing_parent ]] || fail 'the temp-root failure path created the missing parent'
[[ ! -s $init_failure_obs.out ]] || fail 'harness_init printed a root after mktemp failed'
grep -Fq 'cannot create the per-run temporary root' "$init_failure_err" ||
  fail 'the temp-root failure was not reported'
grep -Fxq 'root=' "$init_failure_obs" ||
  fail 'harness_init left HARNESS_ROOT set after mktemp failed'
pass 'temp-root failure aborted before any empty-root path was used'

# Timeout path: a process that ignores SIGTERM is killed and reaped by the bounded stop. The
# ready marker is created after the trap is installed and before exec, so the signal cannot
# arrive while the child still has the default disposition.
stubborn_ready="$HARNESS_ROOT/logs/stubborn.ready"
bash -c 'trap "" TERM; : >"$1"; exec sleep 600' _ "$stubborn_ready" &
stubborn_pid=$!
harness_register "$stubborn_pid" sigterm-ignoring
for ((attempt = 0; attempt < 100; attempt++)); do
  [[ -e $stubborn_ready ]] && break
  sleep 0.01
done
[[ -e $stubborn_ready ]] || fail 'the SIGTERM-ignoring process did not reach its ready marker'
harness_stop "$stubborn_pid" sigterm-ignoring 2>"$HARNESS_ROOT/logs/timeout.err" ||
  fail 'the SIGTERM-ignoring process was not reaped'
grep -Fq 'ignored SIGTERM; sending SIGKILL' "$HARNESS_ROOT/logs/timeout.err" ||
  fail 'the timeout path did not report the SIGKILL escalation'
assert_reaped "$stubborn_pid" 'timeout path'
assert_unregistered "$stubborn_pid" 'timeout path'
pass 'timeout path escalated to SIGKILL and reaped the process'

# Cleanup on ordinary success: the exit trap stops a started server and removes its directory.
success_obs="$HARNESS_ROOT/logs/cleanup-success.observation"
if ! (
  trap harness_exit_trap EXIT
  harness_init >/dev/null || exit 1
  printf 'cleanup payload\n' >"$HARNESS_ROOT/static/index.txt"
  start_nghttpd "$HARNESS_ROOT/static" "$HARNESS_ROOT/logs" 1 >/dev/null 2>&1 || exit 1
  printf '%s %s\n' "$HARNESS_NGHTTPD_PID" "$HARNESS_ROOT" >"$success_obs"
); then
  fail 'the success cleanup scenario exited nonzero'
fi
read -r child_pid child_root <"$success_obs" || fail 'the success cleanup scenario left no observation'
assert_reaped "$child_pid" 'success cleanup'
[[ ! -e $child_root ]] || fail "success cleanup left $child_root behind"
pass 'exit cleanup stopped the server and removed the temporary directory on success'

# Cleanup on a forced assertion failure: the exit trap performs the same work on a nonzero exit
# and stops and reaps every registered server, not only the first.
failure_obs="$HARNESS_ROOT/logs/cleanup-failure.observation"
if (
  trap harness_exit_trap EXIT
  harness_init >/dev/null || exit 1
  printf 'cleanup payload\n' >"$HARNESS_ROOT/static/index.txt"
  harness_generate_certificates "$HARNESS_ROOT/certs"
  start_nghttpd "$HARNESS_ROOT/static" "$HARNESS_ROOT/logs" 1 >/dev/null || exit 1
  start_nginx "$HARNESS_ROOT/static" "$HARNESS_ROOT/certs" "$HARNESS_ROOT/logs" 1 >/dev/null || exit 1
  printf '%s %s %s\n' "$HARNESS_NGHTTPD_PID" "$HARNESS_NGINX_PID" "$HARNESS_ROOT" >"$failure_obs"
  false
); then
  fail 'the forced-failure scenario unexpectedly exited zero'
fi
read -r child_nghttpd child_nginx child_root <"$failure_obs" ||
  fail 'the forced-failure scenario left no observation'
assert_reaped "$child_nghttpd" 'failure cleanup nghttpd'
assert_reaped "$child_nginx" 'failure cleanup nginx'
[[ ! -e $child_root ]] || fail "failure cleanup left $child_root behind"
pass 'exit cleanup stopped and reaped both servers and removed the temporary directory on failure'

# Failed-start retry: a stop that fails during a retry must abort the start instead of retrying
# another port or reporting success. harness_stop, harness_wait_tcp and nghttpd are replaced with
# recording stubs in a subshell, so the failing stop is deterministic and no process is created.
retry_obs="$HARNESS_ROOT/logs/start-retry.observation"
retry_log="$HARNESS_ROOT/logs/start-retry-stops.log"
retry_err="$HARNESS_ROOT/logs/start-retry.err"
(
  trap - EXIT INT TERM
  harness_stop() {
    printf '%s\n' "$1" >>"$retry_log"
    return 1
  }
  harness_wait_tcp() { return 1; }
  nghttpd() { return 0; }
  retry_status=0
  start_nghttpd "$HARNESS_ROOT/static" "$HARNESS_ROOT/logs" 5 2>"$retry_err" || retry_status=$?
  printf 'status=%s\n' "$retry_status" >"$retry_obs"
)
grep -Fxq 'status=1' "$retry_obs" ||
  fail 'a failed stop during start retry did not fail the start'
[[ $(wc -l <"$retry_log") -eq 1 ]] ||
  fail 'a failed stop during start retry was retried'
grep -Fq 'could not be stopped after a failed start' "$retry_err" ||
  fail 'a failed stop during start retry was not reported'
pass 'failed stop during start retry aborted the start instead of retrying'

# Failed cleanup: every registered process is attempted even when one stop fails, the failed pid
# stays registered, the per-run directory is kept for its logs, and cleanup returns nonzero.
# harness_stop is replaced with a recording stub, so the failure is deterministic and no process
# is created or left behind.
failed_cleanup_root="$HARNESS_ROOT/logs/cleanup-fail-root"
failed_cleanup_log="$HARNESS_ROOT/logs/cleanup-fail-stops.log"
failed_cleanup_err="$failed_cleanup_root/cleanup.err"
failed_cleanup_obs="$HARNESS_ROOT/logs/cleanup-fail.observation"
# Derive the later diagnostics paths from the parent run directory before the stub subshells
# below assign their own HARNESS_ROOT.
exit_trap_root="$HARNESS_ROOT/logs/exit-trap-root"
exit_trap_log="$HARNESS_ROOT/logs/exit-trap-stops.log"
exit_trap_err="$HARNESS_ROOT/logs/exit-trap.err"
signal_obs="$HARNESS_ROOT/logs/signal.observation"
signal_err="$HARNESS_ROOT/logs/signal.err"
mkdir -p "$failed_cleanup_root"
(
  trap - EXIT INT TERM
  HARNESS_ROOT=$failed_cleanup_root
  HARNESS_PIDS=(701 702 703)
  HARNESS_NAMES=(first second third)
  harness_stop() {
    printf '%s\n' "$1" >>"$failed_cleanup_log"
    if [[ $1 == 702 ]]; then
      return 1
    fi
    harness_unregister "$1"
    return 0
  }
  cleanup_status=0
  harness_cleanup 2>"$failed_cleanup_err" || cleanup_status=$?
  {
    printf 'status=%s\n' "$cleanup_status"
    printf 'registered=%s\n' "${HARNESS_PIDS[*]-}"
    if [[ -d $HARNESS_ROOT ]]; then
      printf 'root=present\n'
    else
      printf 'root=absent\n'
    fi
  } >"$failed_cleanup_obs"
)
grep -Fxq 'status=1' "$failed_cleanup_obs" ||
  fail 'a failed stop did not make cleanup return nonzero'
grep -Fxq 'registered=702' "$failed_cleanup_obs" ||
  fail 'cleanup dropped a pid it could not stop'
grep -Fxq 'root=present' "$failed_cleanup_obs" ||
  fail 'cleanup removed the per-run directory while a process was still running'
expected_stops=$(printf '703\n702\n701')
actual_stops=$(cat "$failed_cleanup_log")
[[ $actual_stops == "$expected_stops" ]] ||
  fail "cleanup did not attempt every stop in reverse order: $actual_stops"
grep -Fq 'cleanup could not stop second pid 702' "$failed_cleanup_err" ||
  fail 'cleanup did not report the failed pid and name'
grep -Fq "$failed_cleanup_root" "$failed_cleanup_err" ||
  fail 'cleanup did not report the retained per-run directory'
rm -rf "$failed_cleanup_root"
pass 'failed cleanup attempted every stop, kept the failed pid and logs, and returned nonzero'

# Exit trap on failed cleanup: the handler must not report success when cleanup failed. The stub
# leaves its pid registered, so the trap exits nonzero and keeps the directory for diagnostics.
mkdir -p "$exit_trap_root"
if (
  trap - EXIT INT TERM
  HARNESS_ROOT=$exit_trap_root
  HARNESS_PIDS=(801)
  HARNESS_NAMES=(stuck)
  # shellcheck disable=SC2329 # invoked indirectly by the EXIT trap through harness_cleanup
  harness_stop() {
    printf '%s\n' "$1" >>"$exit_trap_log"
    return 1
  }
  trap harness_exit_trap EXIT
  true
) 2>"$exit_trap_err"; then
  fail 'the exit trap turned a failed cleanup into success'
fi
[[ $(cat "$exit_trap_log") == 801 ]] ||
  fail 'the exit trap did not attempt the registered stop'
[[ -d $exit_trap_root ]] || fail 'the failed exit trap removed the per-run directory'
grep -Fq "$exit_trap_root" "$exit_trap_err" ||
  fail 'the failed exit trap did not report the kept directory'
rm -rf "$exit_trap_root"
pass 'failed exit cleanup exited nonzero after attempting the registered stop'

# Signal cleanup: a real TERM delivered to a script using the harness handlers must clean up and
# terminate nonzero instead of returning to the script. The child and root are recorded before
# the signal so the parent can verify both were cleaned up.
signal_status=0
# shellcheck disable=SC2016 # the inner script expands these variables itself; the parent must not
timeout --kill-after=1s 30s bash -c '
  source "$1"
  set -uo pipefail
  trap - EXIT INT TERM
  harness_init >/dev/null || exit 1
  sleep 600 &
  child=$!
  harness_register "$child" signal-child
  printf "%s %s\n" "$child" "$HARNESS_ROOT" >"$2"
  trap harness_exit_trap EXIT
  trap "harness_signal_trap 2" INT
  trap "harness_signal_trap 15" TERM
  kill -TERM $$
  exit 99
' _ "$HERE/harness.sh" "$signal_obs" 2>"$signal_err" || signal_status=$?
[[ $signal_status -eq 143 ]] ||
  fail "the TERM handler did not terminate with 128+15 (status $signal_status)"
read -r signal_child signal_root <"$signal_obs" ||
  fail 'the signal scenario left no observation'
assert_reaped "$signal_child" 'signal cleanup'
[[ ! -e $signal_root ]] || fail "signal cleanup left $signal_root behind"
pass 'signal cleanup stopped the child and terminated with 128+15'

pass 'loopback interop harness smoke'

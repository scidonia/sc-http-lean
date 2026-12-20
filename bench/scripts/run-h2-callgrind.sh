#!/usr/bin/env bash
# Gated HTTP/2 callgrind driver: runs one bench-serving h2 arm under callgrind with
# instrumentation turned on only for the request window, drives a fixed number of sequential
# keep-alive h2c requests over one loopback connection, and prints the raw profile summary from
# the Python summarizer.
#
# Run from the repository root through the dev shell:
#   nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh --arm h2-carrier-group-pinned-streaming-inline
#
# The callgrind tools (valgrind, callgrind_control) and taskset are host-gated optional
# dependencies not supplied by the flake dev shell; when any required tool is missing the driver
# refuses with exit status 2 and a `callgrind-tooling-unavailable` diagnostic before any build or
# run. The figures are workstation development-loop baselines; values are recorded, never
# asserted.
set -u

arm="h2-carrier-group-pinned-streaming-inline"
mode="h2-carrier-group-pinned-streaming-inline"
workers=1
requests=200
path="/bench"
server_cpu=2
client_cpu=3
out_dir="bench/results/h2-callgrind"
server_bin="bench/.lake/build/bin/bench-serving"
valgrind_bin="valgrind"
callgrind_control_bin="callgrind_control"
no_build=0

wait_tick_seconds=0.1
port_wait_seconds=120
ready_wait_seconds=60
done_wait_seconds=120
client_exit_wait_seconds=30
server_exit_wait_seconds=30
build_timeout_seconds=600

server_pid=""
client_pid=""
server_fifo=""
client_fifo=""
server_fd_open=0
client_fd_open=0
build_log=""
server_out=""
client_out=""
control_log=""
profile=""
instrumentation_on=0

usage() {
  printf 'usage: bash bench/scripts/run-h2-callgrind.sh [--arm h2-carrier-group-pinned-streaming-inline|h2-carrier-group-pinned-streaming-dispatch-inline] [--workers N] [--requests N] [--path PATH] [--server-cpu N] [--client-cpu N] [--out DIR] [--server-bin PATH] [--valgrind PATH] [--callgrind-control PATH] [--no-build]\n' >&2
  printf 'defaults: --arm h2-carrier-group-pinned-streaming-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3 --out bench/results/h2-callgrind --server-bin bench/.lake/build/bin/bench-serving\n' >&2
}

cleanup_current() {
  if [ "$instrumentation_on" -eq 1 ] && [ -n "$server_pid" ] &&
    kill -0 "$server_pid" 2>/dev/null; then
    "$callgrind_control_bin" -i off "$server_pid" >>"${control_log:-/dev/null}" 2>&1 || true
    instrumentation_on=0
  fi
  if [ "$client_fd_open" -eq 1 ]; then
    exec 4>&-
    client_fd_open=0
  fi
  if [ "$server_fd_open" -eq 1 ]; then
    exec 3>&-
    server_fd_open=0
  fi
  if [ -n "$client_pid" ]; then
    if kill -0 "$client_pid" 2>/dev/null; then
      kill "$client_pid" 2>/dev/null || true
    fi
    wait "$client_pid" 2>/dev/null || true
    client_pid=""
  fi
  if [ -n "$server_pid" ]; then
    if kill -0 "$server_pid" 2>/dev/null; then
      kill "$server_pid" 2>/dev/null || true
    fi
    wait "$server_pid" 2>/dev/null || true
    server_pid=""
  fi
  if [ -n "$client_fifo" ]; then
    rm -f "$client_fifo"
    client_fifo=""
  fi
  if [ -n "$server_fifo" ]; then
    rm -f "$server_fifo"
    server_fifo=""
  fi
  if [ -n "$build_log" ]; then
    rm -f "$build_log"
    build_log=""
  fi
}

fail() {
  printf 'FAIL %s\n' "$*" >&2
  exit 1
}

emit_cg_event() {
  local seq="$1" name="$2" ts
  ts="$(python3 -c 'import time; print(time.monotonic_ns())')" ||
    fail "python3 could not read the monotonic clock for cg-event seq=$seq"
  if ! [[ $ts =~ ^[1-9][0-9]*$ ]]; then
    fail "monotonic clock returned an invalid timestamp '$ts' for cg-event seq=$seq"
  fi
  printf 'cg-event seq=%s name=%s ts_ns=%s\n' "$seq" "$name" "$ts"
}

gate_fail() {
  local label="$1" tool="$2"
  printf 'FAIL callgrind-tooling-unavailable: %s not found (%s); callgrind profiling needs host-gated tools not supplied by the flake dev shell (valgrind, callgrind_control, util-linux taskset) plus node and python3\n' \
    "$label" "$tool" >&2
  exit 2
}

trap 'cleanup_current' EXIT
trap 'cleanup_current; exit 130' INT
trap 'cleanup_current; exit 143' TERM

while [ "$#" -gt 0 ]; do
  case "$1" in
  --arm)
    [ "$#" -ge 2 ] || fail "--arm expects a value"
    arm="$2"
    shift 2
    ;;
  --arm=*)
    arm="${1#--arm=}"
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
  --requests)
    [ "$#" -ge 2 ] || fail "--requests expects a value"
    requests="$2"
    shift 2
    ;;
  --requests=*)
    requests="${1#--requests=}"
    shift
    ;;
  --path)
    [ "$#" -ge 2 ] || fail "--path expects a value"
    path="$2"
    shift 2
    ;;
  --path=*)
    path="${1#--path=}"
    shift
    ;;
  --server-cpu)
    [ "$#" -ge 2 ] || fail "--server-cpu expects a value"
    server_cpu="$2"
    shift 2
    ;;
  --server-cpu=*)
    server_cpu="${1#--server-cpu=}"
    shift
    ;;
  --client-cpu)
    [ "$#" -ge 2 ] || fail "--client-cpu expects a value"
    client_cpu="$2"
    shift 2
    ;;
  --client-cpu=*)
    client_cpu="${1#--client-cpu=}"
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
  --server-bin)
    [ "$#" -ge 2 ] || fail "--server-bin expects a path"
    server_bin="$2"
    shift 2
    ;;
  --server-bin=*)
    server_bin="${1#--server-bin=}"
    shift
    ;;
  --valgrind)
    [ "$#" -ge 2 ] || fail "--valgrind expects a path or command"
    valgrind_bin="$2"
    shift 2
    ;;
  --valgrind=*)
    valgrind_bin="${1#--valgrind=}"
    shift
    ;;
  --callgrind-control)
    [ "$#" -ge 2 ] || fail "--callgrind-control expects a path or command"
    callgrind_control_bin="$2"
    shift 2
    ;;
  --callgrind-control=*)
    callgrind_control_bin="${1#--callgrind-control=}"
    shift
    ;;
  --no-build)
    no_build=1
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

parse_positive_integer() {
  local flag="$1" raw="$2" outvar="$3" value
  if ! [[ $raw =~ ^[0-9]{1,12}$ ]]; then
    fail "$flag expects a positive integer, got '$raw'"
  fi
  value=$((10#$raw))
  if [ "$value" -lt 1 ]; then
    fail "$flag must be at least 1, got $raw"
  fi
  printf -v "$outvar" '%s' "$value"
}

parse_cpu() {
  local flag="$1" raw="$2" outvar="$3"
  if ! [[ $raw =~ ^[0-9]{1,6}$ ]]; then
    fail "$flag expects a nonnegative integer, got '$raw'"
  fi
  printf -v "$outvar" '%s' "$((10#$raw))"
}

raw_arm="$arm"
case "$arm" in
h2-shared) arm="h2-carrier-group-pinned-streaming-inline" ;;
h2-inline) arm="h2-carrier-group-pinned-streaming-dispatch-inline" ;;
esac
case "$arm" in
h2-carrier-group-pinned-streaming-inline | h2-carrier-group-pinned-streaming-dispatch-inline)
  mode="$arm"
  ;;
*)
  usage
  fail "--arm expects h2-carrier-group-pinned-streaming-inline or h2-carrier-group-pinned-streaming-dispatch-inline, got '$raw_arm'"
  ;;
esac
parse_positive_integer "--workers" "$workers" workers
parse_positive_integer "--requests" "$requests" requests
parse_cpu "--server-cpu" "$server_cpu" server_cpu
parse_cpu "--client-cpu" "$client_cpu" client_cpu
if ! [[ $path =~ ^/[^[:space:]]*$ ]]; then
  fail "--path expects a path starting with / without whitespace, got '$path'"
fi
[ -n "$out_dir" ] || fail "--out expects a non-empty directory"
[ -n "$server_bin" ] || fail "--server-bin expects a non-empty path"
[ -n "$valgrind_bin" ] || fail "--valgrind expects a non-empty path or command"
[ -n "$callgrind_control_bin" ] || fail "--callgrind-control expects a non-empty path or command"

if ! [ -f bench/lakefile.lean ] || ! [ -f bench/ServeBench.lean ] ||
  ! [ -f bench/scripts/h2-sequential-client.mjs ] ||
  ! [ -f bench/scripts/h1-callgrind-summarize.py ]; then
  fail "run from the repository root (bench/lakefile.lean not found under $PWD)"
fi

resolve_required_tool() {
  local label="$1" tool="$2"
  if [[ $tool == */* ]]; then
    [ -x "$tool" ] || gate_fail "$label" "$tool"
  else
    command -v "$tool" >/dev/null 2>&1 || gate_fail "$label" "$tool"
  fi
}

resolve_required_tool valgrind "$valgrind_bin"
resolve_required_tool callgrind_control "$callgrind_control_bin"
resolve_required_tool taskset taskset
resolve_required_tool node node
resolve_required_tool python3 python3

command -v nproc >/dev/null 2>&1 || fail "nproc not found"
cpu_count="$(nproc 2>/dev/null)"
if ! [[ $cpu_count =~ ^[0-9]{1,6}$ ]] || [ "$((10#$cpu_count))" -lt 1 ]; then
  fail "nproc returned an invalid CPU count '$cpu_count'"
fi
cpu_count=$((10#$cpu_count))
if [ "$server_cpu" -ge "$cpu_count" ]; then
  fail "--server-cpu $server_cpu must be less than nproc $cpu_count"
fi
if [ "$client_cpu" -ge "$cpu_count" ]; then
  fail "--client-cpu $client_cpu must be less than nproc $cpu_count"
fi
if [ "$server_cpu" -eq "$client_cpu" ]; then
  fail "--server-cpu and --client-cpu must be distinct, both $server_cpu"
fi

build_target="bench-serving"
server_bin_display="$server_bin"

if [ "$no_build" -eq 0 ]; then
  build_log="$(mktemp "${TMPDIR:-/tmp}/bench-h2-callgrind-build.XXXXXX")" ||
    fail "could not create the build log"
  build_rc=0
  (cd bench && timeout --kill-after=10s "${build_timeout_seconds}s" lake build "$build_target") >"$build_log" 2>&1 || build_rc=$?
  if [ "$build_rc" -ne 0 ]; then
    tail -n 30 "$build_log" >&2 || true
    fail "bench build failed for $build_target (exit $build_rc)"
  fi
  rm -f "$build_log"
  build_log=""
fi

if ! [ -x "$server_bin_display" ]; then
  fail "missing bench-serving binary at $server_bin_display"
fi

mkdir -p "$out_dir" || fail "could not create output directory $out_dir"
profile="$out_dir/callgrind.$arm.out"
server_out="$out_dir/callgrind.$arm.server.txt"
client_out="$out_dir/callgrind.$arm.client.txt"
control_log="$out_dir/callgrind.$arm.control.txt"
rm -f "$profile" "$server_out" "$client_out" "$control_log"

timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)" || fail "date -u failed"
uname_out="$(uname -sr 2>/dev/null)" || fail "uname -sr failed"
node_version="$(node --version 2>&1)" || fail "node --version failed"
node_version="$(printf '%s\n' "$node_version" | head -n 1)"
if command -v lean >/dev/null 2>&1; then
  lean_version="$(lean --version 2>&1 | head -n 1)"
else
  lean_version="unknown"
fi
[ -n "$lean_version" ] || lean_version="unknown"
valgrind_version="$("$valgrind_bin" --version 2>&1 | head -n 1)"
[ -n "$valgrind_version" ] || valgrind_version="unknown"
cpu_model="$(lscpu 2>/dev/null | sed -n 's/^Model name:[[:space:]]*//p' | head -n 1)"
[ -n "$cpu_model" ] || cpu_model="unknown"
governor="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null)"
[ -n "$governor" ] || governor="unknown"

printf 'cg-meta timestamp=%s\n' "$timestamp"
printf 'cg-meta arm=%s\n' "$arm"
printf 'cg-meta mode=%s\n' "$mode"
printf 'cg-meta workers=%s\n' "$workers"
printf 'cg-meta server_bin=%s\n' "$server_bin_display"
printf 'cg-meta requests=%s\n' "$requests"
printf 'cg-meta path=%s\n' "$path"
printf 'cg-meta server_cpu=%s\n' "$server_cpu"
printf 'cg-meta client_cpu=%s\n' "$client_cpu"
printf 'cg-meta pinning=taskset -c %s server; taskset -c %s client (disjoint)\n' "$server_cpu" "$client_cpu"
printf 'cg-meta valgrind_version=%s\n' "$valgrind_version"
printf 'cg-meta lean_version=%s\n' "$lean_version"
printf 'cg-meta node_version=%s\n' "$node_version"
printf 'cg-meta uname=%s\n' "$uname_out"
printf 'cg-meta nproc=%s\n' "$cpu_count"
printf 'cg-meta cpu_model=%s\n' "$cpu_model"
printf 'cg-meta governor=%s\n' "$governor"
printf 'cg-meta profile=%s\n' "$profile"
printf 'cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)\n'
printf 'cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted\n'

wait_for_port() {
  local pid="$1" capture="$2" i=0 port="" count=""
  local max_ticks=$((port_wait_seconds * 10))
  while [ "$i" -lt "$max_ticks" ]; do
    if ! kill -0 "$pid" 2>/dev/null; then
      return 1
    fi
    port="$(sed -n 's/^PORT \([0-9][0-9]*\)$/\1/p' "$capture" | head -n 1)"
    if [ -n "$port" ]; then
      count="$(grep -c '^PORT ' "$capture" 2>/dev/null || true)"
      if [ "$count" -ne 1 ]; then
        printf 'server announced %s PORT lines, expected exactly one\n' "$count" >&2
        return 1
      fi
      printf '%s\n' "$port"
      return 0
    fi
    i=$((i + 1))
    sleep "$wait_tick_seconds"
  done
  return 1
}

wait_for_ready() {
  local pid="$1" capture="$2" i=0
  local max_ticks=$((ready_wait_seconds * 10))
  while [ "$i" -lt "$max_ticks" ]; do
    if grep -q '^READY$' "$capture" 2>/dev/null; then
      return 0
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      return 1
    fi
    i=$((i + 1))
    sleep "$wait_tick_seconds"
  done
  return 1
}

wait_for_done() {
  local pid="$1" capture="$2" i=0
  local max_ticks=$((done_wait_seconds * 10))
  while [ "$i" -lt "$max_ticks" ]; do
    if grep -q '^DONE ' "$capture" 2>/dev/null; then
      return 0
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      return 1
    fi
    i=$((i + 1))
    sleep "$wait_tick_seconds"
  done
  return 1
}

wait_for_exit_seconds() {
  local pid="$1" seconds="$2" i=0
  local max_ticks=$((seconds * 10))
  while [ "$i" -lt "$max_ticks" ] && kill -0 "$pid" 2>/dev/null; do
    i=$((i + 1))
    sleep "$wait_tick_seconds"
  done
  if kill -0 "$pid" 2>/dev/null; then
    return 1
  fi
  return 0
}

server_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-h2-callgrind-srv.XXXXXX")" ||
  fail "could not create the server FIFO path"
mkfifo "$server_fifo" || fail "could not create the server FIFO"
taskset -c "$server_cpu" "$valgrind_bin" --tool=callgrind --instr-atstart=no \
  --callgrind-out-file="$profile" "$server_bin_display" --mode "$mode" --workers "$workers" \
  <"$server_fifo" >"$server_out" 2>&1 &
server_pid=$!
exec 3>"$server_fifo" || fail "could not open the server FIFO"
server_fd_open=1

port_rc=0
port="$(wait_for_port "$server_pid" "$server_out")" || port_rc=$?
if [ "$port_rc" -ne 0 ] || [ -z "$port" ]; then
  printf 'server capture:\n' >&2
  tail -n 20 "$server_out" >&2 || true
  fail "server did not announce exactly one PORT line within ${port_wait_seconds}s under valgrind"
fi

client_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-h2-callgrind-cli.XXXXXX")" ||
  fail "could not create the client FIFO path"
mkfifo "$client_fifo" || fail "could not create the client FIFO"
taskset -c "$client_cpu" node bench/scripts/h2-sequential-client.mjs \
  --port "$port" --requests "$requests" --path "$path" --gate-stdin \
  <"$client_fifo" >"$client_out" 2>&1 &
client_pid=$!
exec 4>"$client_fifo" || fail "could not open the client FIFO"
client_fd_open=1

if ! wait_for_ready "$client_pid" "$client_out"; then
  printf 'client capture:\n' >&2
  tail -n 20 "$client_out" >&2 || true
  printf 'server capture:\n' >&2
  tail -n 20 "$server_out" >&2 || true
  fail "client did not report READY within ${ready_wait_seconds}s"
fi
emit_cg_event 1 ready

on_rc=0
"$callgrind_control_bin" -i on "$server_pid" >>"$control_log" 2>&1 || on_rc=$?
if [ "$on_rc" -ne 0 ]; then
  tail -n 20 "$control_log" >&2 || true
  fail "callgrind_control -i on failed for pid $server_pid (exit $on_rc)"
fi
instrumentation_on=1
emit_cg_event 2 instrument_on

printf 'GO\n' >&4
emit_cg_event 3 go

done_rc=0
wait_for_done "$client_pid" "$client_out" || done_rc=$?
if [ "$done_rc" -ne 0 ]; then
  printf 'client capture:\n' >&2
  tail -n 20 "$client_out" >&2 || true
  printf 'server capture:\n' >&2
  tail -n 20 "$server_out" >&2 || true
  fail "client did not print DONE within ${done_wait_seconds}s after GO while stdin remained open"
fi

done_line_count="$(grep -c '^DONE ' "$client_out" 2>/dev/null || true)"
if [ "$done_line_count" -ne 1 ]; then
  tail -n 20 "$client_out" >&2 || true
  fail "client printed $done_line_count DONE rows, expected exactly one"
fi
done_line="$(grep '^DONE ' "$client_out" | head -n 1)"
done_re='^DONE requests=([0-9]+) completed=([0-9]+) errors=([0-9]+)$'
if ! [[ $done_line =~ $done_re ]]; then
  fail "client DONE row has an unexpected shape: $done_line"
fi
done_requests="${BASH_REMATCH[1]}"
done_completed="${BASH_REMATCH[2]}"
done_errors="${BASH_REMATCH[3]}"
if [ "$done_requests" -ne "$requests" ] || [ "$done_completed" -ne "$requests" ] ||
  [ "$done_errors" -ne 0 ]; then
  fail "client DONE row does not bind to the requested count: $done_line (expected requests=$requests completed=$requests errors=0)"
fi
if ! kill -0 "$client_pid" 2>/dev/null; then
  fail "client exited before instrumentation stopped (connection close must wait for stdin EOF)"
fi
emit_cg_event 4 done_validated

off_rc=0
"$callgrind_control_bin" -i off "$server_pid" >>"$control_log" 2>&1 || off_rc=$?
if [ "$off_rc" -ne 0 ]; then
  tail -n 20 "$control_log" >&2 || true
  fail "callgrind_control -i off failed for pid $server_pid (exit $off_rc)"
fi
instrumentation_on=0
emit_cg_event 5 instrument_off

exec 4>&-
client_fd_open=0
emit_cg_event 6 client_stdin_closed
if ! wait_for_exit_seconds "$client_pid" "$client_exit_wait_seconds"; then
  printf 'client capture:\n' >&2
  tail -n 20 "$client_out" >&2 || true
  fail "client did not exit within ${client_exit_wait_seconds}s after stdin EOF"
fi
client_rc=0
wait "$client_pid" || client_rc=$?
client_pid=""
if [ "$client_rc" -ne 0 ]; then
  printf 'client capture:\n' >&2
  tail -n 20 "$client_out" >&2 || true
  fail "client exited with status $client_rc"
fi

final_done_count="$(grep -c '^DONE ' "$client_out" 2>/dev/null || true)"
if [ "$final_done_count" -ne 1 ]; then
  tail -n 20 "$client_out" >&2 || true
  fail "client printed $final_done_count DONE rows after exit, expected exactly one"
fi
emit_cg_event 7 client_exit

exec 3>&-
server_fd_open=0
emit_cg_event 8 server_stdin_closed
if ! wait_for_exit_seconds "$server_pid" "$server_exit_wait_seconds"; then
  printf 'server capture:\n' >&2
  tail -n 20 "$server_out" >&2 || true
  fail "server did not exit within ${server_exit_wait_seconds}s after stdin EOF"
fi
server_rc=0
wait "$server_pid" || server_rc=$?
server_pid=""
if [ "$server_rc" -ne 0 ]; then
  printf 'server capture:\n' >&2
  tail -n 20 "$server_out" >&2 || true
  fail "server exited with status $server_rc under valgrind"
fi
emit_cg_event 9 server_exit

if ! [ -s "$profile" ]; then
  fail "callgrind profile missing or empty at $profile"
fi
cleanup_current

summary_rc=0
python3 bench/scripts/h1-callgrind-summarize.py --profile "$profile" --requests "$requests" || summary_rc=$?
if [ "$summary_rc" -ne 0 ]; then
  fail "callgrind summarizer failed (exit $summary_rc)"
fi

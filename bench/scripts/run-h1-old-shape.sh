#!/usr/bin/env bash
# Old-shape HTTP/1.1 verification driver: runs the old-shape workloads (d1, p16, churn) against
# the serving arms (h1-single-pinned-buffered, h1-compat, node-h1) with a fresh loopback server
# per point, pinned server and client cores, and prints one keyed metadata block plus one keyed
# table row per point. Legacy `h1-shared` is accepted as a deprecated input alias for
# `h1-single-pinned-buffered`; emitted arm labels are canonical.
#
# Run from the repository root through the dev shell:
#   nix develop "path:$PWD" -c bash bench/scripts/run-h1-old-shape.sh
#
# The figures are workstation development-loop baselines; values are recorded, never asserted.
set -u

arms_csv="h1-single-pinned-buffered,h1-compat,node-h1"
workloads_csv="d1,p16,churn"
connections_csv="1,8,32"
duration_ms=5000
server_cpu=2
client_cpu=3
out_dir="bench/results/h1-old-shape"
server_bin="bench/.lake/build/bin/bench-serving"
compat_bin="bench/.lake/build/bin/bench-h1-compat"
no_build=0

wait_tick_seconds=0.1
port_wait_seconds=60
exit_wait_seconds=30
build_timeout_seconds=600

server_pid=""
server_fifo=""
server_fd_open=0
build_log=""

usage() {
  printf 'usage: bash bench/scripts/run-h1-old-shape.sh [--arms LIST] [--workloads LIST] [--connections LIST] [--duration-ms N] [--server-cpu N] [--client-cpu N] [--out DIR] [--server-bin PATH] [--compat-bin PATH] [--no-build]\n' >&2
}

cleanup_current() {
  if [ "$server_fd_open" -eq 1 ]; then
    exec 3>&-
    server_fd_open=0
  fi
  if [ -n "$server_pid" ]; then
    if kill -0 "$server_pid" 2>/dev/null; then
      kill "$server_pid" 2>/dev/null || true
    fi
    wait "$server_pid" 2>/dev/null || true
    server_pid=""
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

trap 'cleanup_current' EXIT
trap 'cleanup_current; exit 130' INT
trap 'cleanup_current; exit 143' TERM

while [ "$#" -gt 0 ]; do
  case "$1" in
  --arms)
    [ "$#" -ge 2 ] || fail "--arms expects a value"
    arms_csv="$2"
    shift 2
    ;;
  --arms=*)
    arms_csv="${1#--arms=}"
    shift
    ;;
  --workloads)
    [ "$#" -ge 2 ] || fail "--workloads expects a value"
    workloads_csv="$2"
    shift 2
    ;;
  --workloads=*)
    workloads_csv="${1#--workloads=}"
    shift
    ;;
  --connections)
    [ "$#" -ge 2 ] || fail "--connections expects a value"
    connections_csv="$2"
    shift 2
    ;;
  --connections=*)
    connections_csv="${1#--connections=}"
    shift
    ;;
  --duration-ms)
    [ "$#" -ge 2 ] || fail "--duration-ms expects a value"
    duration_ms="$2"
    shift 2
    ;;
  --duration-ms=*)
    duration_ms="${1#--duration-ms=}"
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
  --compat-bin)
    [ "$#" -ge 2 ] || fail "--compat-bin expects a path"
    compat_bin="$2"
    shift 2
    ;;
  --compat-bin=*)
    compat_bin="${1#--compat-bin=}"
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

validate_no_list_edge() {
  local flag="$1" raw="$2"
  if [ -z "$raw" ]; then
    fail "$flag expects a non-empty comma-separated list"
  fi
  case "$raw" in
  ,* | *, | *,,*)
    fail "$flag contains an empty list entry in '$raw'"
    ;;
  esac
}

arms=()
arms_joined=""
validate_arms() {
  local raw="$1" token canonical
  local -A seen=()
  validate_no_list_edge "--arms" "$raw"
  IFS=, read -r -a tokens <<<"$raw"
  if [ "${#tokens[@]}" -eq 0 ]; then
    fail "--arms expects at least one arm"
  fi
  for token in "${tokens[@]}"; do
    case "$token" in
    h1-shared) canonical="h1-single-pinned-buffered" ;;
    h1-single-pinned-buffered | h1-compat | node-h1) canonical="$token" ;;
    *)
      fail "--arms unknown arm '$token' (expected h1-single-pinned-buffered, h1-compat, node-h1)"
      ;;
    esac
    if [ -n "${seen[$canonical]+x}" ]; then
      fail "--arms duplicate arm '$canonical'"
    fi
    seen[$canonical]=1
    arms+=("$canonical")
  done
  arms_joined="$(
    IFS=,
    printf '%s' "${arms[*]}"
  )"
}

workloads=()
workloads_joined=""
validate_workloads() {
  local raw="$1" token
  local -A seen=()
  validate_no_list_edge "--workloads" "$raw"
  IFS=, read -r -a tokens <<<"$raw"
  if [ "${#tokens[@]}" -eq 0 ]; then
    fail "--workloads expects at least one workload"
  fi
  for token in "${tokens[@]}"; do
    case "$token" in
    d1 | p16 | churn) ;;
    *)
      fail "--workloads unknown workload '$token' (expected d1, p16, churn)"
      ;;
    esac
    if [ -n "${seen[$token]+x}" ]; then
      fail "--workloads duplicate workload '$token'"
    fi
    seen[$token]=1
    workloads+=("$token")
  done
  workloads_joined="$(
    IFS=,
    printf '%s' "${workloads[*]}"
  )"
}

connections=()
connections_joined=""
validate_connections() {
  local raw="$1" token value
  local -A seen=()
  validate_no_list_edge "--connections" "$raw"
  IFS=, read -r -a tokens <<<"$raw"
  if [ "${#tokens[@]}" -eq 0 ]; then
    fail "--connections expects at least one connection count"
  fi
  for token in "${tokens[@]}"; do
    if ! [[ $token =~ ^[0-9]{1,9}$ ]]; then
      fail "--connections expects positive integers, got '$token'"
    fi
    value=$((10#$token))
    if [ "$value" -lt 1 ]; then
      fail "--connections expects positive integers, got '$token'"
    fi
    if [ -n "${seen[$value]+x}" ]; then
      fail "--connections duplicate count '$value'"
    fi
    seen[$value]=1
    connections+=("$value")
  done
  connections_joined="$(
    IFS=,
    printf '%s' "${connections[*]}"
  )"
}

parse_positive_integer "--duration-ms" "$duration_ms" duration_ms
parse_cpu "--server-cpu" "$server_cpu" server_cpu
parse_cpu "--client-cpu" "$client_cpu" client_cpu

validate_arms "$arms_csv"
validate_workloads "$workloads_csv"
validate_connections "$connections_csv"

[ -n "$out_dir" ] || fail "--out expects a non-empty directory"
[ -n "$server_bin" ] || fail "--server-bin expects a non-empty path"
[ -n "$compat_bin" ] || fail "--compat-bin expects a non-empty path"

if ! [ -f bench/lakefile.lean ] || ! [ -f bench/ServeBench.lean ] ||
  ! [ -f bench/anchor-node/server.mjs ] ||
  ! [ -f bench/scripts/h1-old-shape-client.mjs ]; then
  fail "run from the repository root (bench/lakefile.lean not found under $PWD)"
fi

command -v node >/dev/null 2>&1 || fail "node not found; run this driver inside the dev shell"
command -v taskset >/dev/null 2>&1 ||
  fail "taskset not found; taskset is a host-gated optional tool (util-linux) not supplied by the flake dev shell"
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

if [ "$no_build" -eq 0 ]; then
  build_log="$(mktemp "${TMPDIR:-/tmp}/bench-h1-olds-hape-build.XXXXXX")" ||
    fail "could not create the build log"
  build_rc=0
  (cd bench && timeout --kill-after=10s "${build_timeout_seconds}s" lake build bench-serving bench-h1-compat) >"$build_log" 2>&1 || build_rc=$?
  if [ "$build_rc" -ne 0 ]; then
    tail -n 30 "$build_log" >&2 || true
    fail "bench build failed (exit $build_rc)"
  fi
  rm -f "$build_log"
  build_log=""
fi

uses_h1_single_pinned_buffered=0
uses_h1_compat=0
for arm in "${arms[@]}"; do
  case "$arm" in
  h1-single-pinned-buffered) uses_h1_single_pinned_buffered=1 ;;
  h1-compat) uses_h1_compat=1 ;;
  esac
done

if [ "$uses_h1_single_pinned_buffered" -eq 1 ] && ! [ -x "$server_bin" ]; then
  fail "missing bench-serving binary at $server_bin"
fi
if [ "$uses_h1_compat" -eq 1 ] && ! [ -x "$compat_bin" ]; then
  fail "missing bench-h1-compat binary at $compat_bin"
fi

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
cpu_model="$(lscpu 2>/dev/null | sed -n 's/^Model name:[[:space:]]*//p' | head -n 1)"
[ -n "$cpu_model" ] || cpu_model="unknown"
governor="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null)"
[ -n "$governor" ] || governor="unknown"

mkdir -p "$out_dir" || fail "could not create output directory $out_dir"

printf 'oldshape-meta timestamp=%s\n' "$timestamp"
printf 'oldshape-meta uname=%s\n' "$uname_out"
printf 'oldshape-meta lean_version=%s\n' "$lean_version"
printf 'oldshape-meta node_version=%s\n' "$node_version"
printf 'oldshape-meta nproc=%s\n' "$cpu_count"
printf 'oldshape-meta cpu_model=%s\n' "$cpu_model"
printf 'oldshape-meta governor=%s\n' "$governor"
printf 'oldshape-meta server_cpu=%s\n' "$server_cpu"
printf 'oldshape-meta client_cpu=%s\n' "$client_cpu"
printf 'oldshape-meta pinning=taskset -c %s server; taskset -c %s client (disjoint)\n' "$server_cpu" "$client_cpu"
printf 'oldshape-meta duration_ms=%s\n' "$duration_ms"
printf 'oldshape-meta arms=%s\n' "$arms_joined"
printf 'oldshape-meta workloads=%s\n' "$workloads_joined"
printf 'oldshape-meta connections=%s\n' "$connections_joined"
printf 'oldshape-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted\n'

start_server() {
  local arm="$1" capture="$2"
  server_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-h1-olds-hape-in.XXXXXX")" || return 1
  mkfifo "$server_fifo" || return 1
  case "$arm" in
  h1-single-pinned-buffered)
    taskset -c "$server_cpu" "$server_bin" --mode h1-single-pinned-buffered <"$server_fifo" >"$capture" 2>&1 &
    ;;
  h1-compat)
    taskset -c "$server_cpu" "$compat_bin" <"$server_fifo" >"$capture" 2>&1 &
    ;;
  node-h1)
    taskset -c "$server_cpu" node bench/anchor-node/server.mjs --proto h1 <"$server_fifo" >"$capture" 2>&1 &
    ;;
  *)
    return 1
    ;;
  esac
  server_pid=$!
  exec 3>"$server_fifo" || return 1
  server_fd_open=1
  return 0
}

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

wait_for_exit() {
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

client_re='^client workload=(d1|p16|churn) connections=([0-9]+) requests=([0-9]+) elapsed_ms=([0-9]+\.[0-9]+) req_s=([0-9]+\.[0-9]+) errors=([0-9]+)$'

for arm in "${arms[@]}"; do
  for workload in "${workloads[@]}"; do
    for conn in "${connections[@]}"; do
      point_id="${arm}-${workload}-c${conn}"
      server_out="$out_dir/${point_id}.server.txt"
      client_out="$out_dir/${point_id}.client.txt"
      rm -f "$server_out" "$client_out"

      if ! start_server "$arm" "$server_out"; then
        fail "could not start server for point $point_id"
      fi

      port_rc=0
      port="$(wait_for_port "$server_pid" "$server_out")" || port_rc=$?
      if [ "$port_rc" -ne 0 ] || [ -z "$port" ]; then
        printf 'server capture for %s:\n' "$point_id" >&2
        tail -n 20 "$server_out" >&2 || true
        fail "server did not announce exactly one PORT line within ${port_wait_seconds}s for $point_id"
      fi

      client_timeout_s=$((duration_ms / 1000 + 60))
      client_rc=0
      taskset -c "$client_cpu" timeout --kill-after=5s "${client_timeout_s}s" \
        node bench/scripts/h1-old-shape-client.mjs --port "$port" --workload "$workload" \
        --connections "$conn" --duration-ms "$duration_ms" >"$client_out" 2>&1 || client_rc=$?
      if [ "$client_rc" -ne 0 ]; then
        printf 'client capture for %s:\n' "$point_id" >&2
        tail -n 20 "$client_out" >&2 || true
        printf 'server capture for %s:\n' "$point_id" >&2
        tail -n 20 "$server_out" >&2 || true
        fail "client failed for $point_id (exit $client_rc)"
      fi

      client_line_count="$(grep -c '^client ' "$client_out" 2>/dev/null || true)"
      if [ "$client_line_count" -ne 1 ]; then
        printf 'client capture for %s:\n' "$point_id" >&2
        tail -n 20 "$client_out" >&2 || true
        fail "client for $point_id printed $client_line_count client rows, expected exactly one"
      fi
      client_line="$(grep '^client ' "$client_out" | head -n 1)"
      if ! [[ $client_line =~ $client_re ]]; then
        fail "client row for $point_id has an unexpected shape: $client_line"
      fi
      parsed_workload="${BASH_REMATCH[1]}"
      parsed_connections="${BASH_REMATCH[2]}"
      parsed_requests="${BASH_REMATCH[3]}"
      parsed_elapsed_ms="${BASH_REMATCH[4]}"
      parsed_req_s="${BASH_REMATCH[5]}"
      parsed_errors="${BASH_REMATCH[6]}"

      [ "$parsed_workload" = "$workload" ] ||
        fail "client row for $point_id names workload $parsed_workload, expected $workload"
      [ "$parsed_connections" -eq "$conn" ] ||
        fail "client row for $point_id names connections $parsed_connections, expected $conn"
      [ "$parsed_errors" -eq 0 ] ||
        fail "client row for $point_id reports errors=$parsed_errors"
      [ "$parsed_requests" -gt 0 ] ||
        fail "client row for $point_id reports zero requests"
      if ! awk -v e="$parsed_elapsed_ms" -v r="$parsed_req_s" 'BEGIN { exit !(e > 0 && r > 0) }'; then
        fail "client row for $point_id has non-positive elapsed_ms or req_s"
      fi

      exec 3>&-
      server_fd_open=0
      if ! wait_for_exit "$server_pid"; then
        tail -n 20 "$server_out" >&2 || true
        fail "server for $point_id did not exit within ${exit_wait_seconds}s after stdin EOF"
      fi
      server_rc=0
      wait "$server_pid" || server_rc=$?
      server_pid=""
      if [ "$server_rc" -ne 0 ]; then
        tail -n 20 "$server_out" >&2 || true
        fail "server for $point_id exited with status $server_rc after stdin EOF"
      fi
      cleanup_current

      printf 'oldshape arm=%s workload=%s connections=%s requests=%s elapsed_ms=%s req_s=%s errors=0\n' \
        "$arm" "$parsed_workload" "$parsed_connections" "$parsed_requests" \
        "$parsed_elapsed_ms" "$parsed_req_s"
    done
  done
done

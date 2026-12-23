#!/usr/bin/env bash
# Serving-route matrix driver: runs every bench-serving mode and every anchor arm
# (Node and hyper) with h2load from the dev shell, alternating arms inside one
# run, and prints one keyed summary line per (arm, round) plus the raw h2load
# output under the results directory.
#
# Run from the repository root through the dev shell:
#   nix develop "path:$PWD" -c bash bench/scripts/run-serving-matrix.sh
#   nix develop "path:$PWD" -c bash bench/scripts/run-serving-matrix.sh --profile matched
#
# Two profiles exist:
#   default (default)  the historical 20-arm matrix, including the -m 1 h2load
#                      concurrency twins and the single-process Node anchors.
#   matched            the 26-arm matched-worker matrix: Node cluster, hyper
#                      single/explicit-multi, and Lean carrier-group workers at
#                      1/2/4/8 for H1 and H2 under one fixed h2load construction.
#
# The driver builds bench-serving once in the active dev shell and launches
# the built binary directly for each Lean arm. Every arm's server is started
# with a fresh process per (arm, round); its stdout is captured and its
# `serve-server` metadata is validated against the arm's expected runtime and
# worker count before any measurement row is printed. A missing, duplicate, or
# mismatched metadata row fails the run.
#
# The figures are workstation development-loop baselines; canonical figures come
# from the leased reference gcloud instance.
set -u

profile="default"
rounds=3
nrequests=10000
out_dir="bench/results"

default_arms=(h1-carrier-group-pinned-streaming node-h1 h1-single-pinned-buffered hyper-h1 h1-carrier-group-pinned-dispatch-inline-1 h1-carrier-group-pinned-dispatch-inline-4 h1-carrier-group-pinned-dispatch-mailbox h2-carrier-group-pinned-streaming h2-carrier-group-pinned-streaming-m1 h2-carrier-group-pinned-streaming-4 h2-carrier-group-pinned-streaming-dispatch-inline h2-carrier-group-pinned-streaming-dispatch-inline-m1 h2-carrier-group-pinned-streaming-dispatch-inline-4 h2-carrier-group-pinned-streaming-inline h2-carrier-group-pinned-streaming-inline-m1 h2-carrier-group-pinned-streaming-inline-4 node-h2 node-h2-m1 hyper-h2 hyper-h2-m1)
matched_arms=(node-h1-cluster-1 node-h1-cluster-2 node-h1-cluster-4 node-h1-cluster-8 hyper-h1-single hyper-h1-multi-1 hyper-h1-multi-2 hyper-h1-multi-4 hyper-h1-multi-8 h1-carrier-group-queued-buffered-w1 h1-carrier-group-queued-buffered-w2 h1-carrier-group-queued-buffered-w4 h1-carrier-group-queued-buffered-w8 node-h2-cluster-1 node-h2-cluster-2 node-h2-cluster-4 node-h2-cluster-8 hyper-h2-single hyper-h2-multi-1 hyper-h2-multi-2 hyper-h2-multi-4 hyper-h2-multi-8 h2-carrier-group-pinned-streaming-inline-w1 h2-carrier-group-pinned-streaming-inline-w2 h2-carrier-group-pinned-streaming-inline-w4 h2-carrier-group-pinned-streaming-inline-w8)
arms=("${default_arms[@]}")
skip_arms=()
fixed_clients=4
h2_max_streams=8
warmup_arm=h1-carrier-group-pinned-streaming
warmup_nrequests=1000

wait_tick_seconds=0.1
port_wait_seconds=60
exit_wait_seconds=30
h2load_timeout_seconds=120
hyper_build_timeout_seconds=600

server_pid=""
server_fifo=""
server_out=""
server_fd_open=0
build_log=""

usage() {
  printf 'usage: bash bench/scripts/run-serving-matrix.sh [--profile default|matched] [--rounds N] [--nrequests N] [--out DIR] [--skip-arm NAME]\n' >&2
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
  if [ -n "$server_out" ]; then
    rm -f "$server_out"
    server_out=""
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

canonical_arm() {
  # $1 = canonical arm or legacy arm alias; echoes the canonical arm name.
  case "$1" in
  h1-serve) printf 'h1-carrier-group-pinned-streaming\n' ;;
  h1-shared) printf 'h1-single-pinned-buffered\n' ;;
  h1-dispatched-1) printf 'h1-carrier-group-pinned-dispatch-inline-1\n' ;;
  h1-dispatched-n) printf 'h1-carrier-group-pinned-dispatch-inline-4\n' ;;
  h1-dispatched-mailbox) printf 'h1-carrier-group-pinned-dispatch-mailbox\n' ;;
  h2-serve) printf 'h2-carrier-group-pinned-streaming\n' ;;
  h2-serve-m1) printf 'h2-carrier-group-pinned-streaming-m1\n' ;;
  h2-serve-4) printf 'h2-carrier-group-pinned-streaming-4\n' ;;
  h2-inline) printf 'h2-carrier-group-pinned-streaming-dispatch-inline\n' ;;
  h2-inline-m1) printf 'h2-carrier-group-pinned-streaming-dispatch-inline-m1\n' ;;
  h2-inline-4) printf 'h2-carrier-group-pinned-streaming-dispatch-inline-4\n' ;;
  h2-shared) printf 'h2-carrier-group-pinned-streaming-inline\n' ;;
  h2-shared-m1) printf 'h2-carrier-group-pinned-streaming-inline-m1\n' ;;
  h2-shared-4) printf 'h2-carrier-group-pinned-streaming-inline-4\n' ;;
  *) printf '%s\n' "$1" ;;
  esac
}

lean_server_mode() {
  # $1 = Lean arm; echoes the bench-serving --mode value for it.
  case "$1" in
  h1-carrier-group-pinned-streaming | h1-single-pinned-buffered | h1-carrier-group-pinned-dispatch-inline-1 | h1-carrier-group-pinned-dispatch-inline-4 | h1-carrier-group-pinned-dispatch-mailbox | h2-carrier-group-pinned-streaming | h2-carrier-group-pinned-streaming-dispatch-inline | h2-carrier-group-pinned-streaming-inline)
    printf '%s\n' "$1"
    ;;
  h2-carrier-group-pinned-streaming-m1 | h2-carrier-group-pinned-streaming-4)
    printf 'h2-carrier-group-pinned-streaming\n'
    ;;
  h2-carrier-group-pinned-streaming-dispatch-inline-m1 | h2-carrier-group-pinned-streaming-dispatch-inline-4)
    printf 'h2-carrier-group-pinned-streaming-dispatch-inline\n'
    ;;
  h2-carrier-group-pinned-streaming-inline-m1 | h2-carrier-group-pinned-streaming-inline-4)
    printf 'h2-carrier-group-pinned-streaming-inline\n'
    ;;
  h1-carrier-group-queued-buffered-w*)
    printf 'h1-carrier-group-queued-buffered\n'
    ;;
  h2-carrier-group-pinned-streaming-inline-w*)
    printf 'h2-carrier-group-pinned-streaming-inline\n'
    ;;
  *)
    return 1
    ;;
  esac
}

arm_server_expectation() {
  # $1 = arm; echoes "runtime workers declared mode", where workers/declared are
  # a positive digit string or "auto" (unsized default multi-thread hyper), and
  # mode is the expected Lean `serve-server mode=` value or "-" for anchors.
  case "$1" in
  h1-carrier-group-pinned-streaming | h1-single-pinned-buffered | h1-carrier-group-pinned-dispatch-inline-1 | h1-carrier-group-pinned-dispatch-mailbox | h2-carrier-group-pinned-streaming | h2-carrier-group-pinned-streaming-m1 | h2-carrier-group-pinned-streaming-dispatch-inline | h2-carrier-group-pinned-streaming-dispatch-inline-m1 | h2-carrier-group-pinned-streaming-inline | h2-carrier-group-pinned-streaming-inline-m1)
    printf 'leanin 1 1 %s\n' "$(lean_server_mode "$1")"
    ;;
  h1-carrier-group-pinned-dispatch-inline-4 | h2-carrier-group-pinned-streaming-4 | h2-carrier-group-pinned-streaming-dispatch-inline-4 | h2-carrier-group-pinned-streaming-inline-4)
    printf 'leanin 4 4 %s\n' "$(lean_server_mode "$1")"
    ;;
  h1-carrier-group-queued-buffered-w* | h2-carrier-group-pinned-streaming-inline-w*)
    local n="${1##*-w}"
    printf 'leanin %s %s %s\n' "$n" "$n" "$(lean_server_mode "$1")"
    ;;
  node-h1 | node-h2 | node-h2-m1)
    printf 'single 1 1 -\n'
    ;;
  node-h1-cluster-* | node-h2-cluster-*)
    local n="${1##*-}"
    printf 'cluster %s %s -\n' "$n" "$n"
    ;;
  hyper-h1 | hyper-h2 | hyper-h2-m1)
    printf 'multi auto auto -\n'
    ;;
  hyper-h1-single | hyper-h2-single)
    printf 'single 1 1 -\n'
    ;;
  hyper-h1-multi-* | hyper-h2-multi-*)
    local n="${1##*-}"
    printf 'multi %s %s -\n' "$n" "$n"
    ;;
  *)
    return 1
    ;;
  esac
}

arm_emits_connections() {
  case "$1" in
  h2-carrier-group-pinned-streaming-inline | h2-carrier-group-pinned-streaming-inline-m1 | h2-carrier-group-pinned-streaming-inline-4 | h1-carrier-group-queued-buffered-w* | h2-carrier-group-pinned-streaming-inline-w*)
    return 0
    ;;
  *)
    return 1
    ;;
  esac
}

trap 'cleanup_current' EXIT
trap 'cleanup_current; exit 130' INT
trap 'cleanup_current; exit 143' TERM

while [ "$#" -gt 0 ]; do
  case "$1" in
  --profile)
    [ "$#" -ge 2 ] || fail "--profile expects a value"
    profile="$2"
    shift 2
    ;;
  --profile=*)
    profile="${1#--profile=}"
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
  --nrequests)
    [ "$#" -ge 2 ] || fail "--nrequests expects a value"
    nrequests="$2"
    shift 2
    ;;
  --nrequests=*)
    nrequests="${1#--nrequests=}"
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
  --skip-arm)
    [ "$#" -ge 2 ] || fail "--skip-arm expects an arm name"
    skip_arms+=("$(canonical_arm "$2")")
    shift 2
    ;;
  --skip-arm=*)
    skip_arms+=("$(canonical_arm "${1#--skip-arm=}")")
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

case "$profile" in
default | matched) ;;
*) fail "--profile expects default or matched, got '$profile'" ;;
esac
case "$profile" in
default) arms=("${default_arms[@]}") ;;
matched) arms=("${matched_arms[@]}") ;;
esac
case "$rounds" in
'' | *[!0-9]*) fail "--rounds expects a positive integer, got '$rounds'" ;;
esac
if [ "$rounds" -lt 2 ]; then
  fail "--rounds must be at least 2 (alternation needs two passes), got $rounds"
fi
case "$nrequests" in
'' | *[!0-9]*) fail "--nrequests expects a positive integer, got '$nrequests'" ;;
esac
if [ "$nrequests" -lt 1 ]; then
  fail "--nrequests must be at least 1, got $nrequests"
fi
[ -n "$out_dir" ] || fail "--out expects a non-empty directory"

if [ "${#skip_arms[@]}" -gt 0 ]; then
  kept_arms=()
  for arm in "${arms[@]}"; do
    keep=1
    for skipped in "${skip_arms[@]}"; do
      if [ "$arm" = "$skipped" ]; then keep=0; fi
    done
    if [ "$keep" -eq 1 ]; then kept_arms+=("$arm"); fi
  done
  [ "${#kept_arms[@]}" -gt 0 ] || fail "every declared arm was skipped"
  arms=("${kept_arms[@]}")
fi

if ! [ -f bench/lakefile.lean ] || ! [ -f bench/ServeBench.lean ]; then
  fail "run from the repository root (bench/lakefile.lean not found under $PWD)"
fi

if ! h2load --version >/dev/null 2>&1; then
  fail "h2load --version failed; run this driver inside the dev shell"
fi
h2load_version="$(h2load --version 2>&1 | head -n 1)"

for tool in node cargo rustc; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    fail "$tool not found; run this driver inside the dev shell"
  fi
done
if ! node_version="$(node --version 2>&1)"; then
  fail "node --version failed"
fi
if ! cargo_version="$(cargo --version 2>&1)"; then
  fail "cargo --version failed"
fi
if ! rustc_version="$(rustc --version 2>&1)"; then
  fail "rustc --version failed"
fi

hyper_lockfile="bench/anchor-hyper/Cargo.lock"
if ! [ -f "$hyper_lockfile" ]; then
  fail "hyper anchor lockfile missing at $hyper_lockfile"
fi
extract_lock_version() {
  # $1 = package name; echoes the version from its Cargo.lock package stanza.
  awk -v pkg="$1" '
    /^\[\[package\]\]/ { in_pkg = 0 }
    $0 == "name = \"" pkg "\"" { in_pkg = 1; next }
    in_pkg && /^version = "/ {
      sub(/^version = "/, "")
      sub(/"$/, "")
      print
      exit
    }
  ' "$hyper_lockfile"
}
if ! hyper_version="$(extract_lock_version hyper)"; then
  fail "could not extract hyper_version from $hyper_lockfile"
fi
if [ -z "$hyper_version" ]; then
  fail "hyper_version not found in $hyper_lockfile"
fi
if ! tokio_version="$(extract_lock_version tokio)"; then
  fail "could not extract tokio_version from $hyper_lockfile"
fi
if [ -z "$tokio_version" ]; then
  fail "tokio_version not found in $hyper_lockfile"
fi

hyper_anchor_bin="bench/anchor-hyper/target/release/anchor-hyper"
build_rc=0
timeout --kill-after=10s "${hyper_build_timeout_seconds}s" \
  cargo build --release --quiet --manifest-path bench/anchor-hyper/Cargo.toml || build_rc=$?
if [ "$build_rc" -ne 0 ]; then
  if [ "$build_rc" -eq 124 ] || [ "$build_rc" -eq 137 ]; then
    fail "hyper anchor build timed out after ${hyper_build_timeout_seconds}s"
  fi
  fail "hyper anchor build exited $build_rc"
fi
if ! [ -x "$hyper_anchor_bin" ]; then
  fail "hyper anchor binary missing at $hyper_anchor_bin after build"
fi

server_bin="$PWD/bench/.lake/build/bin/bench-serving"
build_log="$(mktemp "${TMPDIR:-/tmp}/bench-matrix-build.XXXXXX")" || fail "could not create bench-serving build log"
build_rc=0
(cd bench && lake build bench-serving) >"$build_log" 2>&1 || build_rc=$?
if [ "$build_rc" -ne 0 ]; then
  cat "$build_log" >&2
  fail "bench-serving build exited $build_rc"
fi
rm -f "$build_log"
build_log=""
if ! [ -x "$server_bin" ]; then
  fail "bench-serving binary missing at $server_bin after build"
fi

if ! timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)"; then
  fail "date -u failed"
fi
if ! git_head="$(git rev-parse --short HEAD 2>/dev/null)"; then
  fail "git rev-parse --short HEAD failed"
fi
if ! uname_out="$(uname -sr 2>/dev/null)"; then
  fail "uname -sr failed"
fi

mkdir -p "$out_dir" || fail "could not create output directory $out_dir"

printf 'matrix-meta timestamp=%s\n' "$timestamp"
printf 'matrix-meta h2load_version=%s\n' "$h2load_version"
printf 'matrix-meta git_head=%s\n' "$git_head"
printf 'matrix-meta uname=%s\n' "$uname_out"
printf 'matrix-meta node_version=%s\n' "$node_version"
printf 'matrix-meta cargo_version=%s\n' "$cargo_version"
printf 'matrix-meta rustc_version=%s\n' "$rustc_version"
printf 'matrix-meta hyper_version=%s\n' "$hyper_version"
printf 'matrix-meta tokio_version=%s\n' "$tokio_version"
printf 'matrix-meta out_dir=%s\n' "$out_dir"
printf 'matrix-meta profile=%s\n' "$profile"
printf 'matrix-meta arms=%s\n' "${arms[*]}"
if [ "${#skip_arms[@]}" -gt 0 ]; then
  printf 'matrix-meta skipped_arms=%s\n' "${skip_arms[*]}"
fi
server_workers_meta=""
for arm in "${arms[@]}"; do
  expectation="$(arm_server_expectation "$arm")" ||
    fail "no server expectation for arm $arm"
  read -r exp_runtime exp_workers exp_declared exp_mode <<<"$expectation"
  if [ -n "$server_workers_meta" ]; then
    server_workers_meta+=","
  fi
  server_workers_meta+="$arm:$exp_workers"
done
printf 'matrix-meta server_workers=%s\n' "$server_workers_meta"
printf 'matrix-meta construction=%s\n' "fixed h2load construction: -n <nrequests> -c $fixed_clients per arm, H1 --h1, H2 -p h2c -m $h2_max_streams; one fresh server process per (arm, round); only the server worker-count axis varies (Node cluster workers, hyper runtime/threads, Lean workers); warmup $warmup_nrequests requests on $warmup_arm"
printf 'matrix-meta rounds=%s\n' "$rounds"
printf 'matrix-meta nrequests=%s\n' "$nrequests"
printf 'matrix-meta clients=%s\n' "$fixed_clients"
printf 'matrix-meta h2_max_concurrent_streams=%s\n' "$h2_max_streams"
printf 'matrix-meta matched_concurrency=%s\n' "matched -m 1 beside -m 8 for h2 arms at $fixed_clients clients; h1 arms --h1 at $fixed_clients clients"
printf 'matrix-meta warmup_arm=%s\n' "$warmup_arm"
printf 'matrix-meta warmup_nrequests=%s\n' "$warmup_nrequests"
printf 'matrix-meta caveat=%s\n' "these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance"

arm_proto() {
  # $1 = arm name; echoes its HTTP protocol (h1 or h2).
  case "$1" in
  h1-carrier-group-pinned-streaming | h1-single-pinned-buffered | h1-carrier-group-pinned-dispatch-inline-1 | h1-carrier-group-pinned-dispatch-inline-4 | h1-carrier-group-pinned-dispatch-mailbox | node-h1 | hyper-h1 | node-h1-cluster-* | hyper-h1-single | hyper-h1-multi-* | h1-carrier-group-queued-buffered-w*)
    printf 'h1\n'
    ;;
  h2-carrier-group-pinned-streaming | h2-carrier-group-pinned-streaming-m1 | h2-carrier-group-pinned-streaming-4 | h2-carrier-group-pinned-streaming-dispatch-inline | h2-carrier-group-pinned-streaming-dispatch-inline-m1 | h2-carrier-group-pinned-streaming-dispatch-inline-4 | h2-carrier-group-pinned-streaming-inline | h2-carrier-group-pinned-streaming-inline-m1 | h2-carrier-group-pinned-streaming-inline-4 | node-h2 | node-h2-m1 | hyper-h2 | hyper-h2-m1 | node-h2-cluster-* | hyper-h2-single | hyper-h2-multi-* | h2-carrier-group-pinned-streaming-inline-w*)
    printf 'h2\n'
    ;;
  *)
    return 1
    ;;
  esac
}

start_server() {
  # $1 = arm, $2 = stdout capture path. The -m 1 arms are driver-side h2load
  # concurrency flags: they start the same server mode as their matched -m 8 twin.
  local arm="$1" capture="$2" proto mode="" workers=""
  local -a workers_args=()
  server_out="$capture"
  server_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-matrix-in.XXXXXX")" || return 1
  mkfifo "$server_fifo" || return 1
  if ! proto="$(arm_proto "$arm")"; then
    return 1
  fi
  case "$arm" in
  # Default-profile Lean arms (the -4 concurrency twins pass --workers 4 to the
  # base mode; the dispatch-inline-4 mode itself defaults to four carriers).
  h1-carrier-group-pinned-streaming | h1-single-pinned-buffered | h1-carrier-group-pinned-dispatch-inline-1 | h1-carrier-group-pinned-dispatch-inline-4 | h1-carrier-group-pinned-dispatch-mailbox | h2-carrier-group-pinned-streaming | h2-carrier-group-pinned-streaming-m1 | h2-carrier-group-pinned-streaming-4 | h2-carrier-group-pinned-streaming-dispatch-inline | h2-carrier-group-pinned-streaming-dispatch-inline-m1 | h2-carrier-group-pinned-streaming-dispatch-inline-4 | h2-carrier-group-pinned-streaming-inline | h2-carrier-group-pinned-streaming-inline-m1 | h2-carrier-group-pinned-streaming-inline-4)
    mode="$(lean_server_mode "$arm")" || return 1
    case "$arm" in
    h2-carrier-group-pinned-streaming-4 | h2-carrier-group-pinned-streaming-dispatch-inline-4 | h2-carrier-group-pinned-streaming-inline-4)
      workers_args=(--workers 4)
      ;;
    esac
    # Launch the binary built once at driver start rather than starting a dev
    # shell for every Lean arm.
    "$server_bin" --mode "$mode" "${workers_args[@]}" \
      <"$server_fifo" >"$capture" 2>&1 &
    ;;
  h1-carrier-group-queued-buffered-w* | h2-carrier-group-pinned-streaming-inline-w*)
    mode="$(lean_server_mode "$arm")" || return 1
    workers="${arm##*-w}"
    "$server_bin" --mode "$mode" --workers "$workers" \
      <"$server_fifo" >"$capture" 2>&1 &
    ;;
  node-h1 | node-h2 | node-h2-m1)
    node bench/anchor-node/server.mjs --proto "$proto" \
      <"$server_fifo" >"$capture" 2>&1 &
    ;;
  node-h1-cluster-* | node-h2-cluster-*)
    workers="${arm##*-}"
    node bench/anchor-node/server.mjs --proto "$proto" --execution cluster --workers "$workers" \
      <"$server_fifo" >"$capture" 2>&1 &
    ;;
  hyper-h1 | hyper-h2 | hyper-h2-m1)
    "$hyper_anchor_bin" --proto "$proto" \
      <"$server_fifo" >"$capture" 2>&1 &
    ;;
  hyper-h1-single | hyper-h2-single)
    "$hyper_anchor_bin" --proto "$proto" --runtime single \
      <"$server_fifo" >"$capture" 2>&1 &
    ;;
  hyper-h1-multi-* | hyper-h2-multi-*)
    workers="${arm##*-}"
    "$hyper_anchor_bin" --proto "$proto" --runtime multi --tokio-workers "$workers" \
      <"$server_fifo" >"$capture" 2>&1 &
    ;;
  *)
    return 1
    ;;
  esac
  server_pid=$!
  # Writer holds the FIFO open; this unblocks once the server opens its stdin.
  exec 3>"$server_fifo" || return 1
  server_fd_open=1
  return 0
}

wait_for_port() {
  # $1 = server pid, $2 = stdout capture; echoes the announced port or nothing.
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
  # $1 = server pid; succeeds when it exits within the bounded wait.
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

parse_h2load_summary() {
  # $1 = raw h2load output; prints "req_s p50 p99 max succeeded failed errored
  # timeout" with every value bound to its keyed label: the throughput token on
  # the finished line, the median/p99/max columns named in the stats header, and
  # the labelled request counts.
  printf '%s\n' "$1" | awk '
    BEGIN {
      req_s = ""; p50 = ""; p99 = ""; max_lat = ""
      succeeded = ""; failed = ""; errored = ""; timed_out = ""
      header = 0; median_col = 0; p99_col = 0; max_col = 0
    }
    $1 == "finished" && $2 == "in" {
      for (i = 2; i <= NF; i++) {
        if ($i == "req/s," || $i == "req/s") req_s = $(i - 1)
      }
    }
    $1 == "requests:" {
      for (i = 2; i <= NF; i++) {
        if ($i == "succeeded,") succeeded = $(i - 1)
        else if ($i == "failed,") failed = $(i - 1)
        else if ($i == "errored,") errored = $(i - 1)
        else if ($i == "timeout") timed_out = $(i - 1)
      }
    }
    !header {
      m = 0; p = 0; x = 0
      for (i = 1; i <= NF; i++) {
        if ($i == "median") m = i
        if ($i == "p99") p = i
        if ($i == "max") x = i
      }
      if (m > 0 && p > 0 && x > 0) {
        median_col = m
        p99_col = p
        max_col = x
        header = 1
        next
      }
    }
    $1 == "request" && header {
      colon = 0
      for (i = 1; i <= NF; i++) {
        if ($i == ":") colon = i
      }
      if (colon > 0) {
        p50 = $(colon + median_col)
        p99 = $(colon + p99_col)
        max_lat = $(colon + max_col)
      }
    }
    END {
      if (req_s == "" || p50 == "" || p99 == "" || max_lat == "" ||
          succeeded == "" || failed == "" || errored == "" || timed_out == "") {
        exit 1
      }
      printf "%s %s %s %s %s %s %s %s\n", req_s, p50, p99, max_lat, succeeded, failed, errored, timed_out
    }
  '
}

is_number() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]
}

is_latency() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$ ]]
}

run_measurement() {
  # $1 = round token, $2 = arm/mode, $3 = request count, $4 = raw output path
  # (empty to discard), $5 = emit summary line (1 or 0).
  local round="$1" arm="$2" requests="$3" raw_out="$4" emit="$5"
  local label="round=$round arm=$arm"
  local capture port rc parse_result load_out detail proto
  local req_s p50 p99 max_lat succeeded failed errored timed_out
  local carrier_row connection_row row connections connections_sum connections_total
  local expectation exp_runtime exp_workers exp_declared exp_mode
  local meta_line meta_mode meta_runtime meta_workers meta_declared
  local connection_expected=0
  local -a load_args=() carrier_rows=() meta_lines=() connection_rows=() total_rows=()

  capture="$(mktemp "${TMPDIR:-/tmp}/bench-matrix-server.XXXXXX")" ||
    fail "$label: mktemp failed for server capture"
  proto="$(arm_proto "$arm")" || fail "$label: unknown arm $arm"
  if ! start_server "$arm" "$capture"; then
    fail "$label: could not start $arm with FIFO-held stdin"
  fi

  port="$(wait_for_port "$server_pid" "$capture")"
  if [ -z "$port" ]; then
    detail=""
    if [ -f "$capture" ]; then
      detail="$(tail -n 5 "$capture" 2>/dev/null | tr '\n' ' ')"
    fi
    fail "$label: no PORT line within ${port_wait_seconds}s (server output: ${detail:-empty})"
  fi

  load_args=(-n "$requests")
  case "$arm" in
  h1-carrier-group-pinned-streaming | h1-single-pinned-buffered | h1-carrier-group-pinned-dispatch-inline-1 | h1-carrier-group-pinned-dispatch-inline-4 | h1-carrier-group-pinned-dispatch-mailbox | node-h1 | hyper-h1 | node-h1-cluster-* | hyper-h1-single | hyper-h1-multi-* | h1-carrier-group-queued-buffered-w*)
    load_args+=(--h1 -c "$fixed_clients")
    ;;
  h2-carrier-group-pinned-streaming | h2-carrier-group-pinned-streaming-4 | h2-carrier-group-pinned-streaming-dispatch-inline | h2-carrier-group-pinned-streaming-dispatch-inline-4 | h2-carrier-group-pinned-streaming-inline | h2-carrier-group-pinned-streaming-inline-4 | node-h2 | hyper-h2 | node-h2-cluster-* | hyper-h2-single | hyper-h2-multi-* | h2-carrier-group-pinned-streaming-inline-w*)
    load_args+=(-p h2c -m "$h2_max_streams" -c "$fixed_clients")
    ;;
  h2-carrier-group-pinned-streaming-m1 | h2-carrier-group-pinned-streaming-dispatch-inline-m1 | h2-carrier-group-pinned-streaming-inline-m1 | node-h2-m1 | hyper-h2-m1)
    load_args+=(-p h2c -m 1 -c "$fixed_clients")
    ;;
  *)
    fail "$label: no h2load arguments for arm $arm"
    ;;
  esac

  load_out="$(timeout --kill-after=5s "${h2load_timeout_seconds}s" h2load "${load_args[@]}" "http://127.0.0.1:$port/" 2>&1)"
  rc=$?
  if [ "$rc" -ne 0 ]; then
    if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
      fail "$label: h2load timed out after ${h2load_timeout_seconds}s against port $port"
    fi
    detail="$(printf '%s\n' "$load_out" | tail -n 5 | tr '\n' ' ')"
    fail "$label: h2load exited $rc against port $port: $detail"
  fi

  if [ -n "$raw_out" ]; then
    printf '%s\n' "$load_out" >"$raw_out" ||
      fail "$label: could not write raw h2load output to $raw_out"
  fi

  exec 3>&-
  server_fd_open=0
  if ! wait_for_exit "$server_pid"; then
    fail "$label: $arm did not exit within ${exit_wait_seconds}s after stdin EOF (port $port)"
  fi
  wait "$server_pid" 2>/dev/null
  rc=$?
  server_pid=""
  if [ "$rc" -ne 0 ]; then
    fail "$label: $arm exited $rc after stdin EOF (port $port)"
  fi
  carrier_rows=()
  while IFS= read -r carrier_row; do
    carrier_rows+=("$carrier_row")
  done < <(grep '^serve-carrier ' "$capture" 2>/dev/null || true)
  meta_lines=()
  while IFS= read -r row; do
    meta_lines+=("$row")
  done < <(grep '^serve-server ' "$capture" 2>/dev/null || true)
  connection_rows=()
  while IFS= read -r row; do
    connection_rows+=("$row")
  done < <(grep '^serve-connection ' "$capture" 2>/dev/null || true)
  total_rows=()
  while IFS= read -r row; do
    total_rows+=("$row")
  done < <(grep '^serve-connection-total ' "$capture" 2>/dev/null || true)
  cleanup_current

  expectation="$(arm_server_expectation "$arm")" ||
    fail "$label: no server expectation for arm $arm"
  read -r exp_runtime exp_workers exp_declared exp_mode <<<"$expectation"
  if [ "${#meta_lines[@]}" -ne 1 ]; then
    fail "$label: $arm emitted ${#meta_lines[@]} serve-server metadata lines, expected exactly 1"
  fi
  meta_line="${meta_lines[0]}"
  if ! [[ $meta_line =~ ^serve-server( mode=([^ ]+))?[[:space:]]runtime=([^ ]+)[[:space:]]workers=([0-9]+)[[:space:]]declared_workers=([0-9]+|auto)$ ]]; then
    fail "$label: malformed serve-server metadata line '$meta_line'"
  fi
  if [ "$exp_mode" = "-" ]; then
    if [ -n "${BASH_REMATCH[1]}" ]; then
      fail "$label: anchor $arm emitted unexpected mode field in '$meta_line'"
    fi
  else
    if [ -z "${BASH_REMATCH[1]}" ]; then
      fail "$label: $arm serve-server metadata line lacks mode=<canonical> ('$meta_line')"
    fi
  fi
  meta_mode="${BASH_REMATCH[2]}"
  meta_runtime="${BASH_REMATCH[3]}"
  meta_workers="${BASH_REMATCH[4]}"
  meta_declared="${BASH_REMATCH[5]}"
  if [ "$exp_mode" != "-" ] && [ "$meta_mode" != "$exp_mode" ]; then
    fail "$label: $arm server mode=$meta_mode, expected mode=$exp_mode"
  fi
  if [ "$meta_runtime" != "$exp_runtime" ]; then
    fail "$label: $arm server runtime=$meta_runtime, expected runtime=$exp_runtime"
  fi
  if [ "$exp_workers" = "auto" ]; then
    if [ "$meta_workers" -lt 1 ]; then
      fail "$label: $arm server workers=$meta_workers, expected a positive worker count"
    fi
  elif [ "$meta_workers" != "$exp_workers" ]; then
    fail "$label: $arm server workers=$meta_workers, expected workers=$exp_workers"
  fi
  if [ "$exp_declared" = "auto" ]; then
    if [ "$meta_declared" != "auto" ]; then
      fail "$label: $arm server declared_workers=$meta_declared, expected declared_workers=auto"
    fi
  elif [ "$meta_declared" != "$exp_declared" ]; then
    fail "$label: $arm server declared_workers=$meta_declared, expected declared_workers=$exp_declared"
  fi

  if arm_emits_connections "$arm"; then
    connection_expected=1
  fi
  if [ "$connection_expected" -eq 1 ]; then
    if [ "${#connection_rows[@]}" -lt 1 ]; then
      fail "$label: $arm emitted no serve-connection rows"
    fi
    if [ "${#total_rows[@]}" -ne 1 ]; then
      fail "$label: $arm emitted ${#total_rows[@]} serve-connection-total rows, expected exactly 1"
    fi
    connections_sum=0
    for connection_row in "${connection_rows[@]}"; do
      if ! [[ $connection_row =~ (^|[[:space:]])connections=([0-9]+)([[:space:]]|$) ]]; then
        fail "$label: malformed serve-connection row '$connection_row'"
      fi
      connections="${BASH_REMATCH[2]}"
      connections_sum=$((connections_sum + 10#$connections))
    done
    if ! [[ ${total_rows[0]} =~ (^|[[:space:]])connections=([0-9]+)([[:space:]]|$) ]]; then
      fail "$label: malformed serve-connection-total row '${total_rows[0]}'"
    fi
    connections_total="${BASH_REMATCH[2]}"
    if [ "$connections_sum" -ne "$((10#$connections_total))" ]; then
      fail "$label: $arm serve-connection rows sum to $connections_sum but serve-connection-total reports $connections_total"
    fi
  else
    if [ "${#connection_rows[@]}" -ne 0 ] || [ "${#total_rows[@]}" -ne 0 ]; then
      fail "$label: $arm emitted serve-connection rows but is expected to emit none"
    fi
  fi

  parse_result="$(parse_h2load_summary "$load_out")"
  rc=$?
  if [ "$rc" -ne 0 ] || [ -z "$parse_result" ]; then
    fail "$label: could not parse h2load summary (raw output: ${raw_out:-discarded})"
  fi
  read -r req_s p50 p99 max_lat succeeded failed errored timed_out <<<"$parse_result"

  if ! is_number "$req_s"; then
    fail "$label: parsed req_s '$req_s' is not numeric (raw output: ${raw_out:-discarded})"
  fi
  if ! is_latency "$p50" || ! is_latency "$p99" || ! is_latency "$max_lat"; then
    fail "$label: parsed latency p50='$p50' p99='$p99' max='$max_lat' is not numeric with a unit (raw output: ${raw_out:-discarded})"
  fi
  if [ "$succeeded" -ne "$requests" ] || [ "$failed" -ne 0 ] ||
    [ "$errored" -ne 0 ] || [ "$timed_out" -ne 0 ]; then
    fail "$label: h2load did not complete $requests requests cleanly (succeeded=$succeeded failed=$failed errored=$errored timeout=$timed_out)"
  fi

  if [ "$emit" -eq 1 ]; then
    printf 'matrix-server round=%s arm=%s runtime=%s workers=%s declared_workers=%s\n' \
      "$round" "$arm" "$meta_runtime" "$meta_workers" "$meta_declared"
    printf 'matrix %s %s url_port=%s workers=%s runtime=%s req_s=%s p50=%s p99=%s max=%s\n' \
      "$round" "$arm" "$port" "$meta_workers" "$meta_runtime" "$req_s" "$p50" "$p99" "$max_lat"
    if [ "${#carrier_rows[@]}" -gt 0 ]; then
      for carrier_row in "${carrier_rows[@]}"; do
        printf 'matrix-carrier round=%s arm=%s %s\n' \
          "$round" "$arm" "${carrier_row#serve-carrier }"
      done
    fi
    if [ "$connection_expected" -eq 1 ]; then
      for connection_row in "${connection_rows[@]}"; do
        printf 'matrix-connection round=%s arm=%s %s\n' \
          "$round" "$arm" "${connection_row#serve-connection }"
      done
      printf 'matrix-connection-total round=%s arm=%s connections=%s\n' \
        "$round" "$arm" "$((10#$connections_total))"
    fi
  fi
}

# One discard warmup pass against h1-carrier-group-pinned-streaming before round 1.
run_measurement warmup "$warmup_arm" "$warmup_nrequests" "" 0

for ((round = 1; round <= rounds; round++)); do
  for arm in "${arms[@]}"; do
    run_measurement "$round" "$arm" "$nrequests" "$out_dir/$arm-r$round.txt" 1
  done
done

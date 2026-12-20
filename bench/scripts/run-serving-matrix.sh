#!/usr/bin/env bash
# Serving-route matrix driver: runs every bench-serving mode and every anchor arm
# (Node and hyper) with h2load from the dev shell, alternating arms inside one
# run, and prints one keyed summary line per (arm, round) plus the raw h2load
# output under the results directory.
#
# Run from the repository root through the dev shell:
#   nix develop "path:$PWD" -c bash bench/scripts/run-serving-matrix.sh
#
# The driver builds bench-serving once in the active dev shell and launches
# the built binary directly for each Lean arm.
#
# The figures are workstation development-loop baselines; canonical figures come
# from the leased reference gcloud instance.
set -u

rounds=3
nrequests=10000
out_dir="bench/results"

arms=(h1-carrier-group-pinned-streaming node-h1 h1-single-pinned-buffered hyper-h1 h1-carrier-group-pinned-dispatch-inline-1 h1-carrier-group-pinned-dispatch-inline-4 h1-carrier-group-pinned-dispatch-mailbox h2-carrier-group-pinned-streaming h2-carrier-group-pinned-streaming-m1 h2-carrier-group-pinned-streaming-4 h2-carrier-group-pinned-streaming-dispatch-inline h2-carrier-group-pinned-streaming-dispatch-inline-m1 h2-carrier-group-pinned-streaming-dispatch-inline-4 h2-carrier-group-pinned-streaming-inline h2-carrier-group-pinned-streaming-inline-m1 h2-carrier-group-pinned-streaming-inline-4 node-h2 node-h2-m1 hyper-h2 hyper-h2-m1)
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
  printf 'usage: bash bench/scripts/run-serving-matrix.sh [--rounds N] [--nrequests N] [--out DIR] [--skip-arm NAME]\n' >&2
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

trap 'cleanup_current' EXIT
trap 'cleanup_current; exit 130' INT
trap 'cleanup_current; exit 143' TERM

while [ "$#" -gt 0 ]; do
  case "$1" in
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
printf 'matrix-meta arms=%s\n' "${arms[*]}"
if [ "${#skip_arms[@]}" -gt 0 ]; then
  printf 'matrix-meta skipped_arms=%s\n' "${skip_arms[*]}"
fi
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
  h1-carrier-group-pinned-streaming | h1-single-pinned-buffered | h1-carrier-group-pinned-dispatch-inline-1 | h1-carrier-group-pinned-dispatch-inline-4 | h1-carrier-group-pinned-dispatch-mailbox | node-h1 | hyper-h1)
    printf 'h1\n'
    ;;
  h2-carrier-group-pinned-streaming | h2-carrier-group-pinned-streaming-m1 | h2-carrier-group-pinned-streaming-4 | h2-carrier-group-pinned-streaming-dispatch-inline | h2-carrier-group-pinned-streaming-dispatch-inline-m1 | h2-carrier-group-pinned-streaming-dispatch-inline-4 | h2-carrier-group-pinned-streaming-inline | h2-carrier-group-pinned-streaming-inline-m1 | h2-carrier-group-pinned-streaming-inline-4 | node-h2 | node-h2-m1 | hyper-h2 | hyper-h2-m1)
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
  local arm="$1" capture="$2" proto mode=""
  local -a workers_args=()
  server_out="$capture"
  server_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-matrix-in.XXXXXX")" || return 1
  mkfifo "$server_fifo" || return 1
  if ! proto="$(arm_proto "$arm")"; then
    return 1
  fi
  case "$arm" in
  h1-carrier-group-pinned-streaming | h1-single-pinned-buffered | h1-carrier-group-pinned-dispatch-inline-1 | h1-carrier-group-pinned-dispatch-inline-4 | h1-carrier-group-pinned-dispatch-mailbox | h2-carrier-group-pinned-streaming | h2-carrier-group-pinned-streaming-dispatch-inline | h2-carrier-group-pinned-streaming-inline)
    mode="$arm"
    ;;
  h2-carrier-group-pinned-streaming-m1)
    mode="h2-carrier-group-pinned-streaming"
    ;;
  h2-carrier-group-pinned-streaming-4)
    mode="h2-carrier-group-pinned-streaming"
    workers_args=(--workers 4)
    ;;
  h2-carrier-group-pinned-streaming-dispatch-inline-m1)
    mode="h2-carrier-group-pinned-streaming-dispatch-inline"
    ;;
  h2-carrier-group-pinned-streaming-dispatch-inline-4)
    mode="h2-carrier-group-pinned-streaming-dispatch-inline"
    workers_args=(--workers 4)
    ;;
  h2-carrier-group-pinned-streaming-inline-m1)
    mode="h2-carrier-group-pinned-streaming-inline"
    ;;
  h2-carrier-group-pinned-streaming-inline-4)
    mode="h2-carrier-group-pinned-streaming-inline"
    workers_args=(--workers 4)
    ;;
  esac
  case "$arm" in
  h1-carrier-group-pinned-streaming | h1-single-pinned-buffered | h1-carrier-group-pinned-dispatch-inline-1 | h1-carrier-group-pinned-dispatch-inline-4 | h1-carrier-group-pinned-dispatch-mailbox | h2-carrier-group-pinned-streaming | h2-carrier-group-pinned-streaming-m1 | h2-carrier-group-pinned-streaming-4 | h2-carrier-group-pinned-streaming-dispatch-inline | h2-carrier-group-pinned-streaming-dispatch-inline-m1 | h2-carrier-group-pinned-streaming-dispatch-inline-4 | h2-carrier-group-pinned-streaming-inline | h2-carrier-group-pinned-streaming-inline-m1 | h2-carrier-group-pinned-streaming-inline-4)
    # Launch the binary built once at driver start rather than starting a dev
    # shell for every Lean arm.
    "$server_bin" --mode "$mode" "${workers_args[@]}" \
      <"$server_fifo" >"$capture" 2>&1 &
    ;;
  node-h1 | node-h2 | node-h2-m1)
    node bench/anchor-node/server.mjs --proto "$proto" \
      <"$server_fifo" >"$capture" 2>&1 &
    ;;
  hyper-h1 | hyper-h2 | hyper-h2-m1)
    "$hyper_anchor_bin" --proto "$proto" \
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
  # $1 = raw h2load output; prints "req_s p50 p99 succeeded failed errored timeout"
  # with every value bound to its keyed label: the throughput token on the
  # finished line, the median and p99 columns named in the stats header, and the
  # labelled request counts.
  printf '%s\n' "$1" | awk '
    BEGIN {
      req_s = ""; p50 = ""; p99 = ""
      succeeded = ""; failed = ""; errored = ""; timed_out = ""
      header = 0; median_col = 0; p99_col = 0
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
      m = 0; p = 0
      for (i = 1; i <= NF; i++) {
        if ($i == "median") m = i
        if ($i == "p99") p = i
      }
      if (m > 0 && p > 0) {
        median_col = m
        p99_col = p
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
      }
    }
    END {
      if (req_s == "" || p50 == "" || p99 == "" || succeeded == "" ||
          failed == "" || errored == "" || timed_out == "") {
        exit 1
      }
      printf "%s %s %s %s %s %s %s\n", req_s, p50, p99, succeeded, failed, errored, timed_out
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
  local req_s p50 p99 succeeded failed errored timed_out
  local carrier_row
  local -a load_args=() carrier_rows=()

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
  h1-carrier-group-pinned-streaming | h1-single-pinned-buffered | h1-carrier-group-pinned-dispatch-inline-1 | h1-carrier-group-pinned-dispatch-inline-4 | h1-carrier-group-pinned-dispatch-mailbox | node-h1 | hyper-h1)
    load_args+=(--h1 -c "$fixed_clients")
    ;;
  h2-carrier-group-pinned-streaming | h2-carrier-group-pinned-streaming-4 | h2-carrier-group-pinned-streaming-dispatch-inline | h2-carrier-group-pinned-streaming-dispatch-inline-4 | h2-carrier-group-pinned-streaming-inline | h2-carrier-group-pinned-streaming-inline-4 | node-h2 | hyper-h2)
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
  cleanup_current

  parse_result="$(parse_h2load_summary "$load_out")"
  rc=$?
  if [ "$rc" -ne 0 ] || [ -z "$parse_result" ]; then
    fail "$label: could not parse h2load summary (raw output: ${raw_out:-discarded})"
  fi
  read -r req_s p50 p99 succeeded failed errored timed_out <<<"$parse_result"

  if ! is_number "$req_s"; then
    fail "$label: parsed req_s '$req_s' is not numeric (raw output: ${raw_out:-discarded})"
  fi
  if ! is_latency "$p50" || ! is_latency "$p99"; then
    fail "$label: parsed latency p50='$p50' p99='$p99' is not numeric with a unit (raw output: ${raw_out:-discarded})"
  fi
  if [ "$succeeded" -ne "$requests" ] || [ "$failed" -ne 0 ] ||
    [ "$errored" -ne 0 ] || [ "$timed_out" -ne 0 ]; then
    fail "$label: h2load did not complete $requests requests cleanly (succeeded=$succeeded failed=$failed errored=$errored timeout=$timed_out)"
  fi

  if [ "$emit" -eq 1 ]; then
    printf 'matrix %s %s url_port=%s req_s=%s p50=%s p99=%s\n' \
      "$round" "$arm" "$port" "$req_s" "$p50" "$p99"
    if [ "${#carrier_rows[@]}" -gt 0 ]; then
      for carrier_row in "${carrier_rows[@]}"; do
        printf 'matrix-carrier round=%s arm=%s %s\n' \
          "$round" "$arm" "${carrier_row#serve-carrier }"
      done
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

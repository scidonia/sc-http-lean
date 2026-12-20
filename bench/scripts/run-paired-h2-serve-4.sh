#!/usr/bin/env bash
# Paired h2-carrier-group-pinned-streaming-4 driver: runs two bench-serving binaries in alternation on
# the same host in one session (or three when the optional C arm flags are
# supplied), each fresh per run with --mode h2-carrier-group-pinned-streaming --workers 4 under h2load
# -p h2c -m 8 -c 4, discards one warmup pass per arm, and prints keyed metadata
# plus one paired line per measured run with the host load average before and
# after load. Raw h2load output is kept per (round, arm) in the output
# directory.
#
# Without --server-c, --git-head-c, and --leanin-c, rounds run A then B. When
# all three C flags are supplied, warmup runs A, B, then C, and measured rounds
# rotate A B C by one position each round (round 1 A B C, round 2 B C A, round
# 3 C A B). All three C flags are required together.
#
# Run from the repository root through the dev shell:
#   nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serve-4.sh
#
# The figures are workstation development-loop baselines; canonical figures come
# from the leased reference gcloud instance.
set -u

server_a="bench/.lake/build/bin/bench-serving"
server_b="bench/.lake/build/bin/bench-serving"
server_c=""
git_head_a=""
git_head_b=""
git_head_c=""
leanin_a="unknown"
leanin_b="unknown"
leanin_c=""
c_flags_supplied=0
rounds=3
nrequests=4000
warmup=1000
out_dir="bench/results/paired-h2-serve-4"

mode=h2-carrier-group-pinned-streaming
workers=4
fixed_clients=4
h2_max_streams=8

wait_tick_seconds=0.1
port_wait_seconds=60
exit_wait_seconds=30
h2load_timeout_seconds=120

server_pid=""
server_fifo=""
server_out=""
server_fd_open=0

usage() {
  printf 'usage: bash bench/scripts/run-paired-h2-serve-4.sh [--server-a PATH] [--server-b PATH] [--server-c PATH] [--git-head-a REV] [--git-head-b REV] [--git-head-c REV] [--leanin-a REV] [--leanin-b REV] [--leanin-c REV] [--rounds N] [--nrequests N] [--warmup N] [--out DIR]\n' >&2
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
  --server-a)
    [ "$#" -ge 2 ] || fail "--server-a expects a path"
    server_a="$2"
    shift 2
    ;;
  --server-a=*)
    server_a="${1#--server-a=}"
    shift
    ;;
  --server-b)
    [ "$#" -ge 2 ] || fail "--server-b expects a path"
    server_b="$2"
    shift 2
    ;;
  --server-b=*)
    server_b="${1#--server-b=}"
    shift
    ;;
  --server-c)
    [ "$#" -ge 2 ] || fail "--server-c expects a path"
    server_c="$2"
    c_flags_supplied=1
    shift 2
    ;;
  --server-c=*)
    server_c="${1#--server-c=}"
    c_flags_supplied=1
    shift
    ;;
  --git-head-a)
    [ "$#" -ge 2 ] || fail "--git-head-a expects a revision"
    git_head_a="$2"
    shift 2
    ;;
  --git-head-a=*)
    git_head_a="${1#--git-head-a=}"
    shift
    ;;
  --git-head-b)
    [ "$#" -ge 2 ] || fail "--git-head-b expects a revision"
    git_head_b="$2"
    shift 2
    ;;
  --git-head-b=*)
    git_head_b="${1#--git-head-b=}"
    shift
    ;;
  --git-head-c)
    [ "$#" -ge 2 ] || fail "--git-head-c expects a revision"
    git_head_c="$2"
    c_flags_supplied=1
    shift 2
    ;;
  --git-head-c=*)
    git_head_c="${1#--git-head-c=}"
    c_flags_supplied=1
    shift
    ;;
  --leanin-a)
    [ "$#" -ge 2 ] || fail "--leanin-a expects a revision"
    leanin_a="$2"
    shift 2
    ;;
  --leanin-a=*)
    leanin_a="${1#--leanin-a=}"
    shift
    ;;
  --leanin-b)
    [ "$#" -ge 2 ] || fail "--leanin-b expects a revision"
    leanin_b="$2"
    shift 2
    ;;
  --leanin-b=*)
    leanin_b="${1#--leanin-b=}"
    shift
    ;;
  --leanin-c)
    [ "$#" -ge 2 ] || fail "--leanin-c expects a revision"
    leanin_c="$2"
    c_flags_supplied=1
    shift 2
    ;;
  --leanin-c=*)
    leanin_c="${1#--leanin-c=}"
    c_flags_supplied=1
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
  --warmup)
    [ "$#" -ge 2 ] || fail "--warmup expects a value"
    warmup="$2"
    shift 2
    ;;
  --warmup=*)
    warmup="${1#--warmup=}"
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
case "$warmup" in
'' | *[!0-9]*) fail "--warmup expects a positive integer, got '$warmup'" ;;
esac
if [ "$warmup" -lt 1 ]; then
  fail "--warmup must be at least 1, got $warmup"
fi
[ -n "$out_dir" ] || fail "--out expects a non-empty directory"
[ -n "$server_a" ] || fail "--server-a expects a non-empty path"
[ -n "$server_b" ] || fail "--server-b expects a non-empty path"
[ -n "$leanin_a" ] || fail "--leanin-a expects a non-empty revision"
[ -n "$leanin_b" ] || fail "--leanin-b expects a non-empty revision"
if [ "$c_flags_supplied" -eq 1 ]; then
  [ -n "$server_c" ] ||
    fail "--server-c is required with the C arm (needs --server-c, --git-head-c, --leanin-c)"
  [ -n "$git_head_c" ] ||
    fail "--git-head-c is required with the C arm (needs --server-c, --git-head-c, --leanin-c)"
  [ -n "$leanin_c" ] ||
    fail "--leanin-c is required with the C arm (needs --server-c, --git-head-c, --leanin-c)"
fi

if ! [ -f bench/lakefile.lean ] || ! [ -f bench/ServeBench.lean ]; then
  fail "run from the repository root (bench/lakefile.lean not found under $PWD)"
fi

if ! command -v h2load >/dev/null 2>&1; then
  fail "h2load not found; run this driver inside the dev shell"
fi
if ! h2load --version >/dev/null 2>&1; then
  fail "h2load --version failed; run this driver inside the dev shell"
fi
h2load_version="$(h2load --version 2>&1 | head -n 1)"

if ! command -v nproc >/dev/null 2>&1; then
  fail "nproc not found"
fi
nproc_value="$(nproc 2>/dev/null)" || fail "nproc failed"

[ -x "$server_a" ] || fail "server A binary missing or not executable: $server_a"
[ -x "$server_b" ] || fail "server B binary missing or not executable: $server_b"
if [ "$c_flags_supplied" -eq 1 ]; then
  [ -x "$server_c" ] || fail "server C binary missing or not executable: $server_c"
fi

if [ -z "$git_head_a" ]; then
  git_head_a="$(git rev-parse --short HEAD 2>/dev/null)" ||
    fail "git rev-parse --short HEAD failed for --git-head-a"
fi
if [ -z "$git_head_b" ]; then
  git_head_b="$(git rev-parse --short HEAD 2>/dev/null)" ||
    fail "git rev-parse --short HEAD failed for --git-head-b"
fi

timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)" || fail "date -u failed"
lean_version="$(lean --version 2>&1 | head -n 1)" || fail "lean --version failed"
uname_out="$(uname -sr 2>/dev/null)" || fail "uname -sr failed"
cpu_model="$(lscpu 2>/dev/null | sed -n 's/^Model name:[[:space:]]*//p' | head -n 1)"
governor="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || printf unknown)"

mkdir -p "$out_dir" || fail "could not create output directory $out_dir"

printf 'paired-meta timestamp=%s\n' "$timestamp"
printf 'paired-meta h2load_version=%s\n' "$h2load_version"
printf 'paired-meta lean_version=%s\n' "$lean_version"
printf 'paired-meta uname=%s\n' "$uname_out"
printf 'paired-meta nproc=%s\n' "$nproc_value"
printf 'paired-meta cpu_model=%s\n' "$cpu_model"
printf 'paired-meta governor=%s\n' "$governor"
printf 'paired-meta git_head_a=%s\n' "$git_head_a"
printf 'paired-meta git_head_b=%s\n' "$git_head_b"
if [ "$c_flags_supplied" -eq 1 ]; then
  printf 'paired-meta git_head_c=%s\n' "$git_head_c"
fi
printf 'paired-meta leanin_a=%s\n' "$leanin_a"
printf 'paired-meta leanin_b=%s\n' "$leanin_b"
if [ "$c_flags_supplied" -eq 1 ]; then
  printf 'paired-meta leanin_c=%s\n' "$leanin_c"
fi
printf 'paired-meta server_a=%s\n' "$server_a"
printf 'paired-meta server_b=%s\n' "$server_b"
if [ "$c_flags_supplied" -eq 1 ]; then
  printf 'paired-meta server_c=%s\n' "$server_c"
fi
printf 'paired-meta mode=%s\n' "$mode"
printf 'paired-meta workers=%s\n' "$workers"
printf 'paired-meta requests=%s\n' "$nrequests"
printf 'paired-meta warmup=%s\n' "$warmup"
printf 'paired-meta rounds=%s\n' "$rounds"
printf 'paired-meta clients=%s\n' "$fixed_clients"
printf 'paired-meta h2_max_concurrent_streams=%s\n' "$h2_max_streams"
printf 'paired-meta pinning=none\n'
printf 'paired-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance\n'

start_server() {
  # $1 = server binary path, $2 = stdout capture path.
  local binary="$1" capture="$2"
  server_out="$capture"
  server_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-paired-in.XXXXXX")" || return 1
  mkfifo "$server_fifo" || return 1
  "$binary" --mode "$mode" --workers "$workers" \
    <"$server_fifo" >"$capture" 2>&1 &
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

loadavg_first() {
  awk '{print $1}' /proc/loadavg 2>/dev/null
}

run_measurement() {
  # $1 = round token, $2 = arm (A, B, or C), $3 = request count, $4 = raw
  # output path (empty to discard), $5 = emit paired line (1 or 0).
  local round="$1" arm="$2" requests="$3" raw_out="$4" emit="$5"
  local label="round=$round arm=$arm"
  local binary capture port load_out rc parse_result detail
  local req_s p50 p99 succeeded failed errored timed_out load_before load_after

  case "$arm" in
  A) binary="$server_a" ;;
  B) binary="$server_b" ;;
  C) binary="$server_c" ;;
  *) fail "$label: unknown arm $arm" ;;
  esac

  capture="$(mktemp "${TMPDIR:-/tmp}/bench-paired-server.XXXXXX")" ||
    fail "$label: mktemp failed for server capture"
  if ! start_server "$binary" "$capture"; then
    fail "$label: could not start $binary with FIFO-held stdin"
  fi

  port="$(wait_for_port "$server_pid" "$capture")"
  if [ -z "$port" ]; then
    detail=""
    if [ -f "$capture" ]; then
      detail="$(tail -n 5 "$capture" 2>/dev/null | tr '\n' ' ')"
    fi
    fail "$label: no PORT line within ${port_wait_seconds}s (server output: ${detail:-empty})"
  fi

  load_before="$(loadavg_first)"
  [ -n "$load_before" ] || fail "$label: could not read /proc/loadavg before h2load"

  load_out="$(timeout --kill-after=5s "${h2load_timeout_seconds}s" h2load \
    -n "$requests" -p h2c -m "$h2_max_streams" -c "$fixed_clients" \
    "http://127.0.0.1:$port/" 2>&1)"
  rc=$?
  if [ "$rc" -ne 0 ]; then
    if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
      fail "$label: h2load timed out after ${h2load_timeout_seconds}s against port $port"
    fi
    detail="$(printf '%s\n' "$load_out" | tail -n 5 | tr '\n' ' ')"
    fail "$label: h2load exited $rc against port $port: $detail"
  fi

  load_after="$(loadavg_first)"
  [ -n "$load_after" ] || fail "$label: could not read /proc/loadavg after h2load"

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
    printf 'paired round=%s arm=%s url_port=%s req_s=%s p50=%s p99=%s load_before=%s load_after=%s\n' \
      "$round" "$arm" "$port" "$req_s" "$p50" "$p99" "$load_before" "$load_after"
  fi
}

# One discard warmup pass on each arm before round 1.
run_measurement warmup A "$warmup" "" 0
run_measurement warmup B "$warmup" "" 0

if [ "$c_flags_supplied" -eq 1 ]; then
  run_measurement warmup C "$warmup" "" 0
  arms=(A B C)
  for ((round = 1; round <= rounds; round++)); do
    offset=$(((round - 1) % 3))
    for ((slot = 0; slot < 3; slot++)); do
      idx=$(((offset + slot) % 3))
      arm="${arms[$idx]}"
      run_measurement "$round" "$arm" "$nrequests" "$out_dir/$arm-r$round.txt" 1
    done
  done
else
  for ((round = 1; round <= rounds; round++)); do
    run_measurement "$round" A "$nrequests" "$out_dir/A-r$round.txt" 1
    run_measurement "$round" B "$nrequests" "$out_dir/B-r$round.txt" 1
  done
fi

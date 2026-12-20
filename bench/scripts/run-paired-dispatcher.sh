#!/usr/bin/env bash
# Paired dispatcher driver: runs two bench-dispatcher client binaries in
# alternation on the same host in one session, each against a fresh
# bench-serving --mode h2-carrier-group-pinned-streaming peer started with FIFO-held stdin, and prints
# keyed metadata plus one paired line per arm and pass from each measured
# client run with the host load average before and after each run. Client
# order alternates A then B on odd rounds and B then A on even rounds. Raw
# dispatcher output is kept per (round, tree) in the output directory.
#
# Run from the repository root through the dev shell:
#   nix develop "path:$PWD" -c bash bench/scripts/run-paired-dispatcher.sh
#
# The figures are workstation development-loop baselines; values are recorded,
# never asserted.
set -u

peer="bench/.lake/build/bin/bench-serving"
client_a="bench/.lake/build/bin/bench-dispatcher"
client_b="bench/.lake/build/bin/bench-dispatcher"
git_head_a=""
git_head_b=""
leanin_a="unknown"
leanin_b="unknown"
rounds=3
streams=200
out_dir="bench/results/paired-dispatcher"
client_timeout_seconds=120

wait_tick_seconds=0.1
port_wait_seconds=60
exit_wait_seconds=30

peer_pid=""
peer_fifo=""
peer_out=""
peer_fd_open=0
parsed_rows=()

usage() {
  printf 'usage: bash bench/scripts/run-paired-dispatcher.sh [--peer PATH] [--client-a PATH] [--client-b PATH] [--git-head-a REV] [--git-head-b REV] [--leanin-a REV] [--leanin-b REV] [--rounds N] [--streams N] [--timeout SECONDS] [--out DIR]\n' >&2
}

cleanup_current() {
  if [ "$peer_fd_open" -eq 1 ]; then
    exec 3>&-
    peer_fd_open=0
  fi
  if [ -n "$peer_pid" ]; then
    if kill -0 "$peer_pid" 2>/dev/null; then
      kill "$peer_pid" 2>/dev/null || true
    fi
    wait "$peer_pid" 2>/dev/null || true
    peer_pid=""
  fi
  if [ -n "$peer_fifo" ]; then
    rm -f "$peer_fifo"
    peer_fifo=""
  fi
  if [ -n "$peer_out" ]; then
    rm -f "$peer_out"
    peer_out=""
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
  --peer)
    [ "$#" -ge 2 ] || fail "--peer expects a path"
    peer="$2"
    shift 2
    ;;
  --peer=*)
    peer="${1#--peer=}"
    shift
    ;;
  --client-a)
    [ "$#" -ge 2 ] || fail "--client-a expects a path"
    client_a="$2"
    shift 2
    ;;
  --client-a=*)
    client_a="${1#--client-a=}"
    shift
    ;;
  --client-b)
    [ "$#" -ge 2 ] || fail "--client-b expects a path"
    client_b="$2"
    shift 2
    ;;
  --client-b=*)
    client_b="${1#--client-b=}"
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
  --rounds)
    [ "$#" -ge 2 ] || fail "--rounds expects a value"
    rounds="$2"
    shift 2
    ;;
  --rounds=*)
    rounds="${1#--rounds=}"
    shift
    ;;
  --streams)
    [ "$#" -ge 2 ] || fail "--streams expects a value"
    streams="$2"
    shift 2
    ;;
  --streams=*)
    streams="${1#--streams=}"
    shift
    ;;
  --timeout)
    [ "$#" -ge 2 ] || fail "--timeout expects a value"
    client_timeout_seconds="$2"
    shift 2
    ;;
  --timeout=*)
    client_timeout_seconds="${1#--timeout=}"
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
if [ "$rounds" -lt 1 ]; then
  fail "--rounds must be at least 1, got $rounds"
fi
case "$streams" in
'' | *[!0-9]*) fail "--streams expects a positive integer, got '$streams'" ;;
esac
if [ "$streams" -lt 1 ]; then
  fail "--streams must be at least 1, got $streams"
fi
case "$client_timeout_seconds" in
'' | *[!0-9]*) fail "--timeout expects a positive integer, got '$client_timeout_seconds'" ;;
esac
if [ "$client_timeout_seconds" -lt 1 ]; then
  fail "--timeout must be at least 1, got $client_timeout_seconds"
fi
[ -n "$out_dir" ] || fail "--out expects a non-empty directory"
[ -n "$peer" ] || fail "--peer expects a non-empty path"
[ -n "$client_a" ] || fail "--client-a expects a non-empty path"
[ -n "$client_b" ] || fail "--client-b expects a non-empty path"
[ -n "$leanin_a" ] || fail "--leanin-a expects a non-empty revision"
[ -n "$leanin_b" ] || fail "--leanin-b expects a non-empty revision"

if ! [ -f bench/lakefile.lean ] || ! [ -f bench/ServeBench.lean ] ||
  ! [ -f bench/DispatcherBench.lean ]; then
  fail "run from the repository root (bench/lakefile.lean not found under $PWD)"
fi

if ! command -v nproc >/dev/null 2>&1; then
  fail "nproc not found"
fi
nproc_value="$(nproc 2>/dev/null)" || fail "nproc failed"

[ -x "$peer" ] || fail "peer binary missing or not executable: $peer"
[ -x "$client_a" ] || fail "client A binary missing or not executable: $client_a"
[ -x "$client_b" ] || fail "client B binary missing or not executable: $client_b"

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

printf 'pairdisp-meta timestamp=%s\n' "$timestamp"
printf 'pairdisp-meta lean_version=%s\n' "$lean_version"
printf 'pairdisp-meta uname=%s\n' "$uname_out"
printf 'pairdisp-meta nproc=%s\n' "$nproc_value"
printf 'pairdisp-meta cpu_model=%s\n' "$cpu_model"
printf 'pairdisp-meta governor=%s\n' "$governor"
printf 'pairdisp-meta git_head_a=%s\n' "$git_head_a"
printf 'pairdisp-meta git_head_b=%s\n' "$git_head_b"
printf 'pairdisp-meta leanin_a=%s\n' "$leanin_a"
printf 'pairdisp-meta leanin_b=%s\n' "$leanin_b"
printf 'pairdisp-meta peer=%s\n' "$peer"
printf 'pairdisp-meta client_a=%s\n' "$client_a"
printf 'pairdisp-meta client_b=%s\n' "$client_b"
printf 'pairdisp-meta streams=%s\n' "$streams"
printf 'pairdisp-meta rounds=%s\n' "$rounds"
printf 'pairdisp-meta pinning=none\n'
printf 'pairdisp-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance\n'

start_peer() {
  # $1 = stdout capture path.
  local capture="$1"
  peer_out="$capture"
  peer_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-paired-disp-in.XXXXXX")" || return 1
  mkfifo "$peer_fifo" || return 1
  "$peer" --mode h2-carrier-group-pinned-streaming <"$peer_fifo" >"$capture" 2>&1 &
  peer_pid=$!
  # Writer holds the FIFO open; this unblocks once the peer opens its stdin.
  exec 3>"$peer_fifo" || return 1
  peer_fd_open=1
  return 0
}

wait_for_port() {
  # $1 = peer pid, $2 = stdout capture; echoes the announced port or nothing.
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
  # $1 = peer pid; succeeds when it exits within the bounded wait.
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

is_number() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]
}

is_latency() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$ ]]
}

loadavg_first() {
  awk '{print $1}' /proc/loadavg 2>/dev/null
}

parse_dispatcher_output() {
  # $1 = raw client output, $2 = run label; fills parsed_rows with
  # "arm pass streams_s p50 p99" for the four measured client lines.
  local output="$1" label="$2"
  local line arm pass rate p50 p99 key count=0 order=""
  local -A seen=()
  parsed_rows=()
  # The pattern is a fixed program constant, not an expression of this shell.
  # shellcheck disable=SC2016
  local summary_re='^dispatcher (baseline|worker0-contention) ([12]) streams_s=([^ ]+) p50=([^ ]+) p99=([^ ]+)$'
  while IFS= read -r line; do
    case "$line" in
    "dispatcher "*)
      if [[ $line =~ $summary_re ]]; then
        arm="${BASH_REMATCH[1]}"
        pass="${BASH_REMATCH[2]}"
        rate="${BASH_REMATCH[3]}"
        p50="${BASH_REMATCH[4]}"
        p99="${BASH_REMATCH[5]}"
      else
        fail "$label: malformed dispatcher line: $line"
      fi
      if ! is_number "$rate"; then
        fail "$label: dispatcher line has non-numeric streams_s '$rate': $line"
      fi
      if ! is_latency "$p50" || ! is_latency "$p99"; then
        fail "$label: dispatcher line has non-latency percentiles: $line"
      fi
      key="$arm:$pass"
      if [ "${seen[$key]:-0}" -ne 0 ]; then
        fail "$label: duplicate dispatcher line for arm=$arm pass=$pass"
      fi
      seen[$key]=1
      order="$order $arm-$pass"
      parsed_rows+=("$arm $pass $rate $p50 $p99")
      count=$((count + 1))
      ;;
    esac
  done <<<"$output"
  if [ "$count" -ne 4 ]; then
    fail "$label: saw $count measured dispatcher lines, expected 4"
  fi
  if [ "$order" != " baseline-1 worker0-contention-1 baseline-2 worker0-contention-2" ]; then
    fail "$label: dispatcher line order was '$order', expected baseline-1 worker0-contention-1 baseline-2 worker0-contention-2"
  fi
}

run_client() {
  # $1 = round, $2 = tree (A or B), $3 = raw output path.
  local round="$1" tree="$2" raw_out="$3"
  local label="round=$round tree=$tree"
  local binary capture port load_out rc detail load_before load_after row
  local arm pass rate p50 p99

  case "$tree" in
  A) binary="$client_a" ;;
  B) binary="$client_b" ;;
  *) fail "$label: unknown tree $tree" ;;
  esac

  capture="$(mktemp "${TMPDIR:-/tmp}/bench-paired-disp-peer.XXXXXX")" ||
    fail "$label: mktemp failed for peer capture"
  if ! start_peer "$capture"; then
    fail "$label: could not start peer $peer with FIFO-held stdin"
  fi

  port="$(wait_for_port "$peer_pid" "$capture")"
  if [ -z "$port" ]; then
    detail=""
    if [ -f "$capture" ]; then
      detail="$(tail -n 5 "$capture" 2>/dev/null | tr '\n' ' ')"
    fi
    fail "$label: no peer PORT line within ${port_wait_seconds}s (peer output: ${detail:-empty})"
  fi

  load_before="$(loadavg_first)"
  if ! is_number "$load_before"; then
    fail "$label: /proc/loadavg before client is not numeric: '$load_before'"
  fi

  load_out="$(timeout --kill-after=5s "${client_timeout_seconds}s" "$binary" \
    --port "$port" --streams "$streams" 2>&1)"
  rc=$?
  if [ "$rc" -ne 0 ]; then
    if [ -n "$raw_out" ]; then
      printf '%s\n' "$load_out" >"$raw_out" 2>/dev/null || true
    fi
    if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
      fail "$label: client timed out after ${client_timeout_seconds}s against peer port $port"
    fi
    detail="$(printf '%s\n' "$load_out" | tail -n 5 | tr '\n' ' ')"
    fail "$label: client exited $rc against peer port $port: $detail"
  fi

  load_after="$(loadavg_first)"
  if ! is_number "$load_after"; then
    fail "$label: /proc/loadavg after client is not numeric: '$load_after'"
  fi

  if [ -n "$raw_out" ]; then
    printf '%s\n' "$load_out" >"$raw_out" ||
      fail "$label: could not write raw dispatcher output to $raw_out"
  fi

  exec 3>&-
  peer_fd_open=0
  if ! wait_for_exit "$peer_pid"; then
    fail "$label: peer did not exit within ${exit_wait_seconds}s after stdin EOF (port $port)"
  fi
  wait "$peer_pid" 2>/dev/null
  rc=$?
  peer_pid=""
  if [ "$rc" -ne 0 ]; then
    fail "$label: peer exited $rc after stdin EOF (port $port)"
  fi
  cleanup_current

  parse_dispatcher_output "$load_out" "$label"
  for row in "${parsed_rows[@]}"; do
    read -r arm pass rate p50 p99 <<<"$row"
    printf 'pairdisp %s %s arm=%s pass=%s streams_s=%s p50=%s p99=%s load_before=%s load_after=%s\n' \
      "$round" "$tree" "$arm" "$pass" "$rate" "$p50" "$p99" "$load_before" "$load_after"
  done
}

for ((round = 1; round <= rounds; round++)); do
  if [ $((round % 2)) -eq 1 ]; then
    run_client "$round" A "$out_dir/A-r$round.txt"
    run_client "$round" B "$out_dir/B-r$round.txt"
  else
    run_client "$round" B "$out_dir/B-r$round.txt"
    run_client "$round" A "$out_dir/A-r$round.txt"
  fi
done

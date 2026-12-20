#!/usr/bin/env bash
# Stage-decomposition driver: runs the instrumented bench-serving
# h2-carrier-group-pinned-streaming arm with
# H2_STAGE_INSTRUMENT=<dump>|1, drives it with h2load at the idle-connection
# single-request construction, closes the peer's stdin so the route writes its
# dump, and runs bench-h2-stage over the dump and the raw h2load output.
#
# Run from the repository root through the dev shell:
#   nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh
#
# Raw dumps, raw h2load output, and analyzer logs are written under --out.
# The figures are workstation development-loop baselines; canonical figures come
# from the leased reference gcloud instance.
#
# Options: --server-bin PATH runs the supplied server executable instead of the built
# bench-serving binary (validated executable); --no-build skips the bench-serving and
# bench-h2-stage build; --git-head REV records the supplied revision in the
# stage-driver-meta git_head field instead of git rev-parse --short HEAD.
set -u

passes=2
requests=800
mode=h2-carrier-group-pinned-streaming
workers=1
sample_rate=1
out_dir="bench/results/w2-stage"
server_bin=""
server_bin_set=0
no_build=0
git_head_rev=""
git_head_set=0

usage() {
  printf 'usage: bash bench/scripts/run-stage-decomposition.sh [--passes N] [--requests N] [--mode MODE] [--workers N] [--sample-rate N] [--out DIR] [--server-bin PATH] [--no-build] [--git-head REV]\n' >&2
  printf 'defaults: --passes 2 --requests 800 --mode h2-carrier-group-pinned-streaming --workers 1 --sample-rate 1 --out bench/results/w2-stage (builds bench-serving and bench-h2-stage)\n' >&2
}

while [ "$#" -gt 0 ]; do
  case "$1" in
  --passes)
    passes="$2"
    shift 2
    ;;
  --passes=*)
    passes="${1#--passes=}"
    shift
    ;;
  --requests)
    requests="$2"
    shift 2
    ;;
  --requests=*)
    requests="${1#--requests=}"
    shift
    ;;
  --mode)
    mode="$2"
    shift 2
    ;;
  --mode=*)
    mode="${1#--mode=}"
    shift
    ;;
  --workers)
    workers="$2"
    shift 2
    ;;
  --workers=*)
    workers="${1#--workers=}"
    shift
    ;;
  --sample-rate)
    sample_rate="$2"
    shift 2
    ;;
  --sample-rate=*)
    sample_rate="${1#--sample-rate=}"
    shift
    ;;
  --out)
    out_dir="$2"
    shift 2
    ;;
  --out=*)
    out_dir="${1#--out=}"
    shift
    ;;
  --server-bin)
    [ "$#" -ge 2 ] || {
      usage
      exit 2
    }
    server_bin="$2"
    server_bin_set=1
    shift 2
    ;;
  --server-bin=*)
    server_bin="${1#--server-bin=}"
    server_bin_set=1
    shift
    ;;
  --no-build)
    no_build=1
    shift
    ;;
  --git-head)
    [ "$#" -ge 2 ] || {
      usage
      exit 2
    }
    git_head_rev="$2"
    git_head_set=1
    shift 2
    ;;
  --git-head=*)
    git_head_rev="${1#--git-head=}"
    git_head_set=1
    shift
    ;;
  -h | --help)
    usage
    exit 0
    ;;
  *)
    usage
    exit 2
    ;;
  esac
done

fail() {
  printf 'FAIL %s\n' "$*" >&2
  exit 1
}

canonical_mode() {
  # $1 = canonical mode or legacy mode alias; echoes the canonical mode token.
  case "$1" in
  h1-serve) printf 'h1-carrier-group-pinned-streaming\n' ;;
  h1-shared) printf 'h1-single-pinned-buffered\n' ;;
  h1-shared-group) printf 'h1-carrier-group-queued-buffered\n' ;;
  h1-pinned-buffered) printf 'h1-carrier-group-pinned-buffered\n' ;;
  h1-single-pinned) printf 'h1-single-pinned-streaming\n' ;;
  h1-single-queued) printf 'h1-single-queued-buffered\n' ;;
  h1-dispatched-1) printf 'h1-carrier-group-pinned-dispatch-inline-1\n' ;;
  h1-dispatched-n) printf 'h1-carrier-group-pinned-dispatch-inline-4\n' ;;
  h1-dispatched-mailbox) printf 'h1-carrier-group-pinned-dispatch-mailbox\n' ;;
  h2-serve) printf 'h2-carrier-group-pinned-streaming\n' ;;
  h2-inline) printf 'h2-carrier-group-pinned-streaming-dispatch-inline\n' ;;
  h2-shared) printf 'h2-carrier-group-pinned-streaming-inline\n' ;;
  ws-serve) printf 'h1-carrier-group-pinned-streaming-upgrade\n' ;;
  *) printf '%s\n' "$1" ;;
  esac
}

mode="$(canonical_mode "$mode")"

if ! [ -f bench/lakefile.lean ] || ! [ -f bench/ServeBench.lean ]; then
  fail "run from the repository root (bench/lakefile.lean not found under $PWD)"
fi
if ! command -v h2load >/dev/null 2>&1; then
  fail "h2load not found; run this driver inside the dev shell"
fi

if [ "$no_build" -eq 0 ]; then
  (cd bench && lake build bench-serving bench-h2-stage) || fail "bench build failed"
fi
analyzer_bin="$PWD/bench/.lake/build/bin/bench-h2-stage"
if [ "$server_bin_set" -eq 1 ]; then
  [ -n "$server_bin" ] || fail "--server-bin expects a non-empty path"
  [ -x "$server_bin" ] || fail "missing or non-executable server binary: $server_bin"
else
  server_bin="$PWD/bench/.lake/build/bin/bench-serving"
  [ -x "$server_bin" ] || fail "missing $server_bin"
fi
[ -x "$analyzer_bin" ] || fail "missing $analyzer_bin"

mkdir -p "$out_dir" || fail "could not create $out_dir"

timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
lean_version="$(lean --version 2>&1 | head -n 1)"
if [ "$git_head_set" -eq 1 ]; then
  [ -n "$git_head_rev" ] || fail "--git-head expects a non-empty revision"
  git_head="$git_head_rev"
else
  git_head="$(git rev-parse --short HEAD 2>/dev/null)"
fi
uname_out="$(uname -sr 2>/dev/null)"
loadavg="$(cat /proc/loadavg)"
governor="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || printf unknown)"
model="$(lscpu 2>/dev/null | sed -n 's/^Model name:[[:space:]]*//p' | head -n 1)"
cpu_count="$(nproc)"

printf 'stage-driver-meta timestamp=%s\n' "$timestamp"
printf 'stage-driver-meta uname=%s\n' "$uname_out"
printf 'stage-driver-meta lean_version=%s\n' "$lean_version"
printf 'stage-driver-meta git_head=%s\n' "$git_head"
printf 'stage-driver-meta loadavg=%s\n' "$loadavg"
printf 'stage-driver-meta governor=%s\n' "$governor"
printf 'stage-driver-meta cpu_model=%s\n' "$model"
printf 'stage-driver-meta cpu_count=%s\n' "$cpu_count"
printf 'stage-driver-meta pinning=none (cpusplit driver records pinned runs separately)\n'
printf 'stage-driver-meta mode=%s\n' "$mode"
printf 'stage-driver-meta workers=%s\n' "$workers"
printf 'stage-driver-meta requests=%s\n' "$requests"
printf 'stage-driver-meta passes=%s\n' "$passes"
printf 'stage-driver-meta sample_rate=%s\n' "$sample_rate"
printf 'stage-driver-meta instrument=H2_STAGE_INSTRUMENT=<dump>|%s\n' "$sample_rate"
printf 'stage-driver-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance\n'

server_pid=""
server_fifo=""
server_out=""
server_fd_open=0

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
  [ -n "$server_fifo" ] && rm -f "$server_fifo" && server_fifo=""
}
trap 'cleanup_current' EXIT
trap 'cleanup_current; exit 130' INT
trap 'cleanup_current; exit 143' TERM

for pass in $(seq 1 "$passes"); do
  dump="$out_dir/$mode-pass$pass.dump"
  load="$out_dir/$mode-pass$pass.h2load"
  analysis="$out_dir/$mode-pass$pass.analysis.txt"
  server_out="$out_dir/$mode-pass$pass.server.txt"
  server_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-stage-in.XXXXXX")"
  mkfifo "$server_fifo" || fail "pass $pass: mkfifo failed"

  H2_STAGE_INSTRUMENT="$dump|$sample_rate" \
    "$server_bin" --mode "$mode" --workers "$workers" \
    <"$server_fifo" >"$server_out" 2>&1 &
  server_pid=$!
  exec 3>"$server_fifo"
  server_fd_open=1

  port=""
  i=0
  while [ "$i" -lt 300 ]; do
    kill -0 "$server_pid" 2>/dev/null || break
    port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$server_out" | head -n 1)"
    [ -n "$port" ] && break
    i=$((i + 1))
    sleep 0.1
  done
  [ -n "$port" ] || fail "pass $pass: no PORT line within the bounded wait"

  rc=0
  timeout --kill-after=10s 120s \
    h2load -n "$requests" -p h2c -m 1 -c 1 "http://127.0.0.1:$port/" >"$load" 2>&1 || rc=$?
  if [ "$rc" -ne 0 ]; then
    fail "pass $pass: h2load exited $rc"
  fi
  succeeded="$(sed -n 's/^requests:.* \([0-9]*\) succeeded.*/\1/p' "$load" | head -n 1)"
  if [ "$succeeded" != "$requests" ]; then
    fail "pass $pass: h2load completed $succeeded of $requests requests"
  fi

  exec 3>&-
  server_fd_open=0
  i=0
  while [ "$i" -lt 300 ] && kill -0 "$server_pid" 2>/dev/null; do
    i=$((i + 1))
    sleep 0.1
  done
  if kill -0 "$server_pid" 2>/dev/null; then
    fail "pass $pass: server did not exit after stdin EOF"
  fi
  wait "$server_pid" 2>/dev/null
  server_rc=$?
  server_pid=""
  [ "$server_rc" -eq 0 ] || fail "pass $pass: server exited $server_rc"
  [ -s "$dump" ] || fail "pass $pass: dump $dump is missing or empty"

  "$analyzer_bin" --dump "$dump" --load "$load" --pass "$pass" >"$analysis" ||
    fail "pass $pass: bench-h2-stage failed"
  cat "$analysis"
  cleanup_current
done

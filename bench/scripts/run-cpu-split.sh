#!/usr/bin/env bash
# CPU-burn versus waiting split driver: pins bench-serving's
# h2-carrier-group-pinned-streaming arm and
# h2load to disjoint CPU sets, attaches `perf stat -p <server-pid>` (with the
# /proc/<pid>/stat fallback when perf is unavailable or refuses) while h2load
# drives the fixed-concurrency h2c load, and reports server CPU time per
# completed request alongside the raw h2load figures.
#
# Run from the repository root through the dev shell:
#   nix develop "path:$PWD" -c bash bench/scripts/run-cpu-split.sh
#
# The figures are workstation development-loop baselines; canonical figures come
# from the leased reference gcloud instance.
set -u

runs=2
requests=12000
warmup=1000
mode=h2-carrier-group-pinned-streaming
workers=1
server_cpu=2
client_cpus=4-7
out_dir="bench/results/w2-cpu-split"
server_bin_override=""
git_head_override=""

usage() {
  printf 'usage: bash bench/scripts/run-cpu-split.sh [--runs N] [--requests N] [--warmup N] [--mode MODE (default: h2-carrier-group-pinned-streaming)] [--workers N] [--server-cpu N] [--client-cpus LIST] [--out DIR] [--server-bin PATH] [--git-head REV]\n' >&2
}

while [ "$#" -gt 0 ]; do
  case "$1" in
  --runs) runs="$2"; shift 2 ;;
  --runs=*) runs="${1#--runs=}"; shift ;;
  --requests) requests="$2"; shift 2 ;;
  --requests=*) requests="${1#--requests=}"; shift ;;
  --warmup) warmup="$2"; shift 2 ;;
  --warmup=*) warmup="${1#--warmup=}"; shift ;;
  --mode) mode="$2"; shift 2 ;;
  --mode=*) mode="${1#--mode=}"; shift ;;
  --workers) workers="$2"; shift 2 ;;
  --workers=*) workers="${1#--workers=}"; shift ;;
  --server-cpu) server_cpu="$2"; shift 2 ;;
  --server-cpu=*) server_cpu="${1#--server-cpu=}"; shift ;;
  --client-cpus) client_cpus="$2"; shift 2 ;;
  --client-cpus=*) client_cpus="${1#--client-cpus=}"; shift ;;
  --out) out_dir="$2"; shift 2 ;;
  --out=*) out_dir="${1#--out=}"; shift ;;
  --server-bin) server_bin_override="$2"; shift 2 ;;
  --server-bin=*) server_bin_override="${1#--server-bin=}"; shift ;;
  --git-head) git_head_override="$2"; shift 2 ;;
  --git-head=*) git_head_override="${1#--git-head=}"; shift ;;
  -h | --help) usage; exit 0 ;;
  *) usage; exit 2 ;;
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
command -v h2load >/dev/null 2>&1 || fail "h2load not found; run this driver inside the dev shell"
command -v taskset >/dev/null 2>&1 || fail "taskset not found"

if [ -z "$server_bin_override" ]; then
  (cd bench && lake build bench-serving bench-dispatcher) || fail "bench build failed"
  server_bin="$PWD/bench/.lake/build/bin/bench-serving"
else
  server_bin="$server_bin_override"
fi
[ -x "$server_bin" ] || fail "missing $server_bin"
mkdir -p "$out_dir" || fail "could not create $out_dir"

perf_bin=""
if command -v perf >/dev/null 2>&1; then
  perf_bin="$(command -v perf)"
else
  perf_path="$(nix build --no-link --print-out-paths nixpkgs#perf 2>/dev/null | tail -n 1)"
  if [ -n "$perf_path" ] && [ -x "$perf_path/bin/perf" ]; then
    perf_bin="$perf_path/bin/perf"
  fi
fi
perf_available=0
if [ -n "$perf_bin" ] && "$perf_bin" --version >/dev/null 2>&1; then
  perf_available=1
fi
tick="$(getconf CLK_TCK 2>/dev/null || printf 100)"

timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
lean_version="$(lean --version 2>&1 | head -n 1)"
git_head="${git_head_override:-$(git rev-parse --short HEAD 2>/dev/null)}"
uname_out="$(uname -sr 2>/dev/null)"
loadavg="$(cat /proc/loadavg)"
governor="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || printf unknown)"
model="$(lscpu 2>/dev/null | sed -n 's/^Model name:[[:space:]]*//p' | head -n 1)"

printf 'cpusplit-meta timestamp=%s\n' "$timestamp"
printf 'cpusplit-meta uname=%s\n' "$uname_out"
printf 'cpusplit-meta lean_version=%s\n' "$lean_version"
printf 'cpusplit-meta git_head=%s\n' "$git_head"
printf 'cpusplit-meta loadavg=%s\n' "$loadavg"
printf 'cpusplit-meta governor=%s\n' "$governor"
printf 'cpusplit-meta cpu_model=%s\n' "$model"
printf 'cpusplit-meta server_bin=%s\n' "$server_bin"
printf 'cpusplit-meta server_cpu=%s\n' "$server_cpu"
printf 'cpusplit-meta client_cpus=%s\n' "$client_cpus"
printf 'cpusplit-meta pinning=taskset server %s; taskset h2load %s (disjoint)\n' "$server_cpu" "$client_cpus"
printf 'cpusplit-meta perf=%s\n' "$([ "$perf_available" -eq 1 ] && printf available || printf unavailable)"
printf 'cpusplit-meta mode=%s\n' "$mode"
printf 'cpusplit-meta workers=%s\n' "$workers"
printf 'cpusplit-meta requests=%s\n' "$requests"
printf 'cpusplit-meta warmup=%s\n' "$warmup"
printf 'cpusplit-meta runs=%s\n' "$runs"
printf 'cpusplit-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance\n'

server_pid=""
server_fifo=""
perf_pid=""

cleanup_current() {
  if [ -n "$perf_pid" ] && kill -0 "$perf_pid" 2>/dev/null; then
    kill "$perf_pid" 2>/dev/null || true
  fi
  if [ -n "$perf_pid" ]; then wait "$perf_pid" 2>/dev/null || true; perf_pid=""; fi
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

read_proc_cpu_ticks() {
  # $1 = pid; prints utime+stime clock ticks from /proc/<pid>/stat.
  awk '{print $14 + $15}' "/proc/$1/stat" 2>/dev/null || printf 0
}

perf_ns() {
  # $1 = perf output file; prints "task_clock_ns=<n> cycles=<n> instructions=<n> cache_misses=<n> context_switches=<n> cpu_migrations=<n> page_faults=<n>" or nothing.
  awk '
    function tonum(s) { gsub(/,/, "", s); return s + 0 }
    function unit_ns(u) {
      if (u == "nsec") return 1
      if (u == "usec") return 1000
      if (u == "msec") return 1000000
      if (u == "sec" || u == "s") return 1000000000
      return 0
    }
    $0 ~ /Performance counter stats/ { next }
    $0 ~ /^#/ || NF == 0 { next }
    {
      ev = $NF
      sub(/:.*/, "", ev)
      if (ev == "task-clock") {
        v = tonum($1)
        if ($2 ~ /^[0-9.]+$/) { ns = v * unit_ns($3); if (ns == 0) ns = v * unit_ns($2) } else { ns = v * 1000000 }
        task_clock = ns
      }
      else if (ev == "cycles" && $1 ~ /^[0-9,]+$/) cycles = tonum($1)
      else if (ev == "instructions" && $1 ~ /^[0-9,]+$/) instructions = tonum($1)
      else if (ev == "cache-misses" && $1 ~ /^[0-9,]+$/) cache_misses = tonum($1)
      else if (ev == "context-switches" && $1 ~ /^[0-9,]+$/) context_switches = tonum($1)
      else if (ev == "cpu-migrations" && $1 ~ /^[0-9,]+$/) cpu_migrations = tonum($1)
      else if (ev == "page-faults" && $1 ~ /^[0-9,]+$/) page_faults = tonum($1)
    }
    END {
      if (task_clock > 0) {
        printf "task_clock_ns=%d cycles=%d instructions=%d cache_misses=%d context_switches=%d cpu_migrations=%d page_faults=%d\n", task_clock, cycles, instructions, cache_misses, context_switches, cpu_migrations, page_faults
      }
    }
  ' "$1"
}

for run in $(seq 1 "$runs"); do
  load_file="$out_dir/run$run.h2load"
  perf_file="$out_dir/run$run.perf"
  perf_err="$out_dir/run$run.perf.err"
  server_out="$out_dir/run$run.server.txt"
  server_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-cpusplit-in.XXXXXX")"
  mkfifo "$server_fifo" || fail "run $run: mkfifo failed"

  taskset -c "$server_cpu" "$server_bin" --mode "$mode" --workers "$workers" \
    <"$server_fifo" >"$server_out" 2>&1 &
  server_pid=$!
  exec 3>"$server_fifo"

  port=""
  i=0
  while [ "$i" -lt 300 ]; do
    kill -0 "$server_pid" 2>/dev/null || break
    port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$server_out" | head -n 1)"
    [ -n "$port" ] && break
    i=$((i + 1))
    sleep 0.1
  done
  [ -n "$port" ] || fail "run $run: no PORT line within the bounded wait"

  timeout --kill-after=5s 60s taskset -c "$client_cpus" h2load -n "$warmup" -p h2c -m 8 -c 4 \
    "http://127.0.0.1:$port/" >/dev/null 2>&1 || fail "run $run: warmup h2load failed"

  ticks_before="$(read_proc_cpu_ticks "$server_pid")"
  time_before="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  perf_started=0
  if [ "$perf_available" -eq 1 ]; then
    "$perf_bin" stat -p "$server_pid" \
      -e task-clock,cycles,instructions,cache-misses,context-switches,cpu-migrations,page-faults \
      -o "$perf_file" 2>"$perf_err" 3>&- </dev/null &
    perf_pid=$!
    perf_started=1
    sleep 0.3
  fi

  rc=0
  timeout --kill-after=10s 180s taskset -c "$client_cpus" h2load -n "$requests" -p h2c -m 8 -c 4 \
    "http://127.0.0.1:$port/" >"$load_file" 2>&1 3>&- || rc=$?
  ticks_after="$(read_proc_cpu_ticks "$server_pid")"
  time_after="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  if [ "$rc" -ne 0 ]; then
    fail "run $run: h2load exited $rc"
  fi
  succeeded="$(sed -n 's/^requests:.* \([0-9]*\) succeeded.*/\1/p' "$load_file" | head -n 1)"
  req_s="$(sed -n 's/^finished in .*, \([0-9.]*\) req\/s.*/\1/p' "$load_file" | head -n 1)"
  if [ "$succeeded" != "$requests" ]; then
    fail "run $run: h2load completed $succeeded of $requests requests"
  fi

  exec 3>&-
  i=0
  while [ "$i" -lt 300 ] && kill -0 "$server_pid" 2>/dev/null; do
    i=$((i + 1))
    sleep 0.1
  done
  if kill -0 "$server_pid" 2>/dev/null; then
    fail "run $run: server did not exit after stdin EOF"
  fi
  wait "$server_pid" 2>/dev/null
  server_rc=$?
  server_pid=""
  [ "$server_rc" -eq 0 ] || fail "run $run: server exited $server_rc"

  perf_fields=""
  source_name="proc"
  if [ "$perf_started" -eq 1 ]; then
    wait "$perf_pid" 2>/dev/null
    perf_rc=$?
    perf_pid=""
    if [ "$perf_rc" -eq 0 ] && [ -s "$perf_file" ]; then
      perf_fields="$(perf_ns "$perf_file")"
      if [ -n "$perf_fields" ]; then
        source_name="perf"
      fi
    fi
  fi
  delta_ticks=$((ticks_after - ticks_before))
  proc_cpu_ns=$((delta_ticks * 1000000000 / tick))
  if [ "$source_name" = "perf" ]; then
    task_clock_ns="$(printf '%s\n' "$perf_fields" | sed -n 's/.*task_clock_ns=\([0-9]*\).*/\1/p')"
    cpu_ns_per_req=$((task_clock_ns / succeeded))
    printf 'cpusplit row run=%s arm=%s source=perf requests=%s succeeded=%s req_s=%s %s proc_cpu_ns=%s cpu_ns_per_request=%s server_cpu=%s client_cpus=%s start=%s end=%s\n' \
      "$run" "$mode" "$requests" "$succeeded" "$req_s" "$perf_fields" "$proc_cpu_ns" "$cpu_ns_per_req" "$server_cpu" "$client_cpus" "$time_before" "$time_after"
  else
    cpu_ns_per_req=$((proc_cpu_ns / succeeded))
    printf 'cpusplit row run=%s arm=%s source=proc requests=%s succeeded=%s req_s=%s proc_cpu_ns=%s cpu_ns_per_request=%s server_cpu=%s client_cpus=%s start=%s end=%s\n' \
      "$run" "$mode" "$requests" "$succeeded" "$req_s" "$proc_cpu_ns" "$cpu_ns_per_req" "$server_cpu" "$client_cpus" "$time_before" "$time_after"
  fi
  printf 'cpusplit-meta run=%s loadavg_after=%s\n' "$run" "$(cat /proc/loadavg)"
  cleanup_current
done

#!/usr/bin/env bash
# LeanIn counter diagnostics: runs the metered executor modes that print per-carrier
# fired/busyNanoseconds counters, Carriers.metrics ready/parked/carriers readings,
# and Carriers.loopObservations readings. Diagnostic only: metering adds a clock read
# and a lock per item, so these readings corroborate the unmetered headline rows and
# are never headline throughput.
#
#   - bench-serving --mode h2-carrier-group-pinned-streaming --metered, driven by h2load, prints
#     `serve-metrics` lines after the route returns (Carriers.metrics and
#     Carriers.loopObservations, read once at that cadence).
#   - bench-dispatcher --port <peer> --streams 200 --metered runs both arms and
#     prints `dispatcher-metrics` lines after each pass before executor.stop
#     (Executor.observe ready/parked and Executor.metrics per-carrier list),
#     with `perf stat -p <dispatcher-pid>` attached to the whole invocation when
#     perf is available.
#
# Run from the repository root through the dev shell:
#   nix develop "path:$PWD" -c bash bench/scripts/run-metered-diagnostics.sh
#
# The figures are workstation development-loop baselines; canonical figures come
# from the leased reference gcloud instance.
set -u

requests=2000
streams=200
out_dir="bench/results/w2-metered"
server_cpu=2
client_cpus=4-7

usage() {
  printf 'usage: bash bench/scripts/run-metered-diagnostics.sh [--requests N] [--streams N] [--out DIR] [--server-cpu N] [--client-cpus LIST]\n' >&2
}

while [ "$#" -gt 0 ]; do
  case "$1" in
  --requests) requests="$2"; shift 2 ;;
  --requests=*) requests="${1#--requests=}"; shift ;;
  --streams) streams="$2"; shift 2 ;;
  --streams=*) streams="${1#--streams=}"; shift ;;
  --out) out_dir="$2"; shift 2 ;;
  --out=*) out_dir="${1#--out=}"; shift ;;
  --server-cpu) server_cpu="$2"; shift 2 ;;
  --server-cpu=*) server_cpu="${1#--server-cpu=}"; shift ;;
  --client-cpus) client_cpus="$2"; shift 2 ;;
  --client-cpus=*) client_cpus="${1#--client-cpus=}"; shift ;;
  -h | --help) usage; exit 0 ;;
  *) usage; exit 2 ;;
  esac
done

fail() {
  printf 'FAIL %s\n' "$*" >&2
  exit 1
}

if ! [ -f bench/lakefile.lean ] || ! [ -f bench/ServeBench.lean ]; then
  fail "run from the repository root (bench/lakefile.lean not found under $PWD)"
fi
command -v h2load >/dev/null 2>&1 || fail "h2load not found; run this driver inside the dev shell"
command -v taskset >/dev/null 2>&1 || fail "taskset not found"

(cd bench && lake build bench-serving bench-dispatcher) || fail "bench build failed"
server_bin="$PWD/bench/.lake/build/bin/bench-serving"
dispatcher_bin="$PWD/bench/.lake/build/bin/bench-dispatcher"
[ -x "$server_bin" ] || fail "missing $server_bin"
[ -x "$dispatcher_bin" ] || fail "missing $dispatcher_bin"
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

timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
lean_version="$(lean --version 2>&1 | head -n 1)"
git_head="$(git rev-parse --short HEAD 2>/dev/null)"
uname_out="$(uname -sr 2>/dev/null)"
loadavg="$(cat /proc/loadavg)"
governor="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || printf unknown)"

printf 'metered-driver-meta timestamp=%s\n' "$timestamp"
printf 'metered-driver-meta uname=%s\n' "$uname_out"
printf 'metered-driver-meta lean_version=%s\n' "$lean_version"
printf 'metered-driver-meta git_head=%s\n' "$git_head"
printf 'metered-driver-meta loadavg=%s\n' "$loadavg"
printf 'metered-driver-meta governor=%s\n' "$governor"
printf 'metered-driver-meta server_cpu=%s\n' "$server_cpu"
printf 'metered-driver-meta client_cpus=%s\n' "$client_cpus"
printf 'metered-driver-meta cadence=after route return / after each pass before executor.stop; component-wise readings, not atomic snapshots\n'
printf 'metered-driver-meta diagnostic=Executor.newMetered adds per-item clock/lock work; never headline throughput\n'
printf 'metered-driver-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance\n'

server_pid=""
fifo=""
cleanup_current() {
  if [ -n "$server_pid" ]; then
    if kill -0 "$server_pid" 2>/dev/null; then
      kill "$server_pid" 2>/dev/null || true
    fi
    wait "$server_pid" 2>/dev/null || true
    server_pid=""
  fi
  if [ -n "$fifo" ]; then rm -f "$fifo"; fifo=""; fi
}
trap 'cleanup_current' EXIT
trap 'cleanup_current; exit 130' INT
trap 'cleanup_current; exit 143' TERM

wait_port() {
  # $1 = capture path; echoes port or nothing.
  local path="$1" i=0 port=""
  while [ "$i" -lt 300 ]; do
    port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$path" | head -n 1)"
    [ -n "$port" ] && { printf '%s\n' "$port"; return 0; }
    i=$((i + 1))
    sleep 0.1
  done
  return 1
}

# Phase 1: metered h2-carrier-group-pinned-streaming route under h2load; serve-metrics printed after route return.
srv_out="$out_dir/metered-server.txt"
fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-metered-in.XXXXXX")"
mkfifo "$fifo" || fail "mkfifo failed"
taskset -c "$server_cpu" "$server_bin" --mode h2-carrier-group-pinned-streaming --workers 1 --metered \
  <"$fifo" >"$srv_out" 2>&1 &
server_pid=$!
exec 3>"$fifo"
port="$(wait_port "$srv_out")" || fail "metered server: no PORT line"
timeout --kill-after=5s 120s taskset -c "$client_cpus" h2load -n "$requests" -p h2c -m 8 -c 4 \
  "http://127.0.0.1:$port/" >"$out_dir/metered-server.h2load" 2>&1 ||
  fail "metered server: h2load failed against port $port"
exec 3>&-
i=0
while [ "$i" -lt 300 ] && kill -0 "$server_pid" 2>/dev/null; do i=$((i + 1)); sleep 0.1; done
if kill -0 "$server_pid" 2>/dev/null; then fail "metered server did not exit"; fi
wait "$server_pid" 2>/dev/null
server_rc=$?
server_pid=""
rm -f "$fifo"; fifo=""
[ "$server_rc" -eq 0 ] || fail "metered server exited $server_rc"
grep '^serve-metrics' "$srv_out" || fail "metered server printed no serve-metrics lines"

# Phase 2: dispatcher both arms metered, against a plain h2-carrier-group-pinned-streaming peer, with perf attached.
peer_out="$out_dir/peer.txt"
fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-metered-peer.XXXXXX")"
mkfifo "$fifo" || fail "mkfifo failed"
taskset -c "$server_cpu" "$server_bin" --mode h2-carrier-group-pinned-streaming --workers 1 \
  <"$fifo" >"$peer_out" 2>&1 &
server_pid=$!
exec 3>"$fifo"
peer_port="$(wait_port "$peer_out")" || fail "peer: no PORT line"

disp_out="$out_dir/dispatcher-metered.txt"
perf_file="$out_dir/dispatcher-metered.perf"
perf_err="$out_dir/dispatcher-metered.perf.err"
if [ "$perf_available" -eq 1 ]; then
  "$perf_bin" stat \
    -e task-clock,cycles,instructions,cache-misses,context-switches,cpu-migrations,page-faults \
    -o "$perf_file" -- taskset -c "$client_cpus" "$dispatcher_bin" --port "$peer_port" \
    --streams "$streams" --metered >"$disp_out" 2>"$perf_err" 3>&- </dev/null
  disp_rc=$?
else
  taskset -c "$client_cpus" "$dispatcher_bin" --port "$peer_port" --streams "$streams" --metered \
    >"$disp_out" 2>&1 3>&- </dev/null
  disp_rc=$?
fi
exec 3>&-
i=0
while [ "$i" -lt 300 ] && kill -0 "$server_pid" 2>/dev/null; do i=$((i + 1)); sleep 0.1; done
if kill -0 "$server_pid" 2>/dev/null; then kill "$server_pid" 2>/dev/null || true; fi
wait "$server_pid" 2>/dev/null || true
server_pid=""
rm -f "$fifo"; fifo=""
if [ "$disp_rc" -ne 0 ]; then
  cat "$disp_out" >&2
  fail "metered dispatcher exited $disp_rc"
fi
grep -E '^(dispatcher|dispatcher-metrics) ' "$disp_out" || fail "metered dispatcher printed no summary lines"
if [ -s "$perf_file" ]; then
  printf 'metered-driver-perf dispatcher perf-attached=1\n'
  cat "$perf_file"
else
  printf 'metered-driver-perf dispatcher perf-attached=0\n'
fi

#!/usr/bin/env bash
# Focused scaling driver for the H1 and H2 serving arms (carrier-group and single-topology).
#
# Actor: a caller running this driver from the repository root through the dev shell. The
# driver builds bench-serving once and launches the built binary directly for one fresh
# server process per (arm, round).
# Boundary: the server processes' announced PORT and serve-carrier / serve-connection rows,
# h2load's raw output and exit status, the raw h2load files and metadata written under --out,
# and this driver's stdout and exit status. Nothing inside the routes or runtime is reached.
#
# Fixed arms (declared order, 17 total):
#   h1-shared-1 h1-shared-2 h1-shared-4 h1-shared-8
#   h1-pinned-buffered-1 h1-pinned-buffered-2 h1-pinned-buffered-4 h1-pinned-buffered-8
#   h1-single-queued-1 h1-single-queued-2 h1-single-queued-4 h1-single-queued-8
#   h1-single-pinned-1
#   h2-shared-1 h2-shared-2 h2-shared-4 h2-shared-8
# Arm mapping (carrier-group arms: n workers = n carriers = n acceptors, one per carrier/worker;
# h1-single-queued-n: 1 dedicated acceptor on the caller-owned loop + n queued pool workers;
# h1-single-pinned-1: 1 acceptor on the caller-owned loop and worker 0 on that loop):
#   h1-shared-n -> bench-serving --mode h1-shared-group --workers n -> route serveSharedGroup
#                  topology=carrier-group placement=queued handler_contract=buffered protocol=h1
#   h1-pinned-buffered-n -> bench-serving --mode h1-pinned-buffered --workers n
#                           -> route servePinnedBufferedGroup
#                  topology=carrier-group placement=pinned handler_contract=buffered protocol=h1
#   h1-single-queued-n -> bench-serving --mode h1-single-queued --workers n
#                         -> route serveSingleQueuedBuffered
#                  topology=single placement=queued handler_contract=buffered protocol=h1
#   h1-single-pinned-1 -> bench-serving --mode h1-single-pinned --workers 1
#                         -> route serveSinglePinnedStreaming
#                         topology=single placement=pinned handler_contract=streaming protocol=h1
#   h2-shared-n -> bench-serving --mode h2-shared --workers n -> route serveH2Inline
#                  topology=carrier-group placement=pinned handler_contract=streaming protocol=h2
#
# The driver measures these carrier-group and single-topology shapes; the historical single
# shapes (`serveShared`: single / pinned / buffered / h1, `serveH2Shared`: single / pinned /
# streaming / h2) are not arms of this driver.
#
# Each round runs all seventeen arms; odd rounds run the declared order, even rounds the exact
# reverse order. Every run uses one h2load duration-mode invocation with a same-process
# discard warmup (--warm-up-time) and fixed measured window (-D): h1 arms use
# `--h1 -c <clients> -D <measure> --warm-up-time=<warmup>`, h2 arms use
# `-p h2c -m <streams> -c <clients> -D <measure> --warm-up-time=<warmup>`.
#
# Measurement construction: `completed` is h2load's actual measured-phase succeeded count from
# its `requests:` line; `req_s`, `p50`, `p99` cover the measured phase; `wall_s` is the
# driver-observed wall time of the single h2load invocation; `h2load_finished_s` is parsed from
# `finished in Xs` and includes the warmup phase; `server_cpu_s` is the server process's
# /proc/<pid>/stat utime+stime delta over the invocation divided by CLK_TCK; `client_cpu_s` is
# the h2load invocation's user+system time reported by bash `time`; `load_before`/`load_after`
# are the first field of /proc/loadavg; `client_connections` is the configured `-c` value; and
# `server_connections` is the sum of the server's observed accepted-connection rows.
# Raw topology and thread-environment outputs are written to <out>/metadata.txt.
#
# Run from the repository root through the dev shell:
#   nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh
# Short-window local dry-run:
#   nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh \
#     --rounds 2 --warmup-seconds 2 --measure-seconds 1 --out /tmp/shared-scaling-dry
set -u

declared_arms=(h1-shared-1 h1-shared-2 h1-shared-4 h1-shared-8 h1-pinned-buffered-1 h1-pinned-buffered-2 h1-pinned-buffered-4 h1-pinned-buffered-8 h1-single-queued-1 h1-single-queued-2 h1-single-queued-4 h1-single-queued-8 h1-single-pinned-1 h2-shared-1 h2-shared-2 h2-shared-4 h2-shared-8)
rounds=5
warmup_seconds=2
measure_seconds=10
clients=4
h2_streams=8
out_dir="bench/results/shared-scaling"

wait_tick_seconds=0.1
port_wait_seconds=60
exit_wait_seconds=30

server_pid=""
server_fifo=""
server_capture=""
server_fd_open=0
build_log=""
time_file=""

usage() {
  cat <<'EOF'
usage: bash bench/scripts/run-shared-scaling.sh [OPTIONS]

Focused scaling driver for the H1 and H2 arms (carrier-group and single-topology). Run from the
repository root through the dev shell. The driver builds bench-serving once and launches the
built binary directly.

Fixed arms (declared order, 17 total):
  h1-shared-1 h1-shared-2 h1-shared-4 h1-shared-8
  h1-pinned-buffered-1 h1-pinned-buffered-2 h1-pinned-buffered-4 h1-pinned-buffered-8
  h1-single-queued-1 h1-single-queued-2 h1-single-queued-4 h1-single-queued-8
  h1-single-pinned-1
  h2-shared-1 h2-shared-2 h2-shared-4 h2-shared-8

Arm mapping (carrier-group arms: n workers = n carriers = n acceptors, one per carrier/worker;
h1-single-queued-n: 1 dedicated acceptor on the caller-owned loop + n queued pool workers;
h1-single-pinned-1: 1 acceptor on the caller-owned loop and worker 0 on that loop):
  h1-shared-n  -> bench-serving --mode h1-shared-group --workers n -> route=serveSharedGroup
                  topology=carrier-group placement=queued handler_contract=buffered protocol=h1
  h1-pinned-buffered-n -> bench-serving --mode h1-pinned-buffered --workers n
                  -> route=servePinnedBufferedGroup
                  topology=carrier-group placement=pinned handler_contract=buffered protocol=h1
  h1-single-queued-n -> bench-serving --mode h1-single-queued --workers n
                  -> route=serveSingleQueuedBuffered
                  topology=single placement=queued handler_contract=buffered protocol=h1
  h1-single-pinned-1 -> bench-serving --mode h1-single-pinned --workers 1
                  -> route=serveSinglePinnedStreaming
                  topology=single placement=pinned handler_contract=streaming protocol=h1
  h2-shared-n  -> bench-serving --mode h2-shared --workers n -> route=serveH2Inline
                  topology=carrier-group placement=pinned handler_contract=streaming protocol=h2

Only these carrier-group and single-topology shapes are measured; the historical single shapes
(serveShared, serveH2Shared) are not arms of this driver.

Alternation: odd rounds run the declared arm order; even rounds run the exact reverse order.

Options (positive integers unless noted):
  --rounds N           rounds to run (default: 5)
  --warmup-seconds N   same-process discard warmup seconds per run (default: 2)
  --measure-seconds N  measured window seconds per run (default: 10)
  --clients N          h2load client connections (default: 4)
  --h2-streams N       h2load concurrent streams per h2 client (default: 8)
  --out DIR            output directory (default: bench/results/shared-scaling)
  -h, --help           print this usage and exit
EOF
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
  if [ -n "$server_capture" ]; then
    rm -f "$server_capture"
    server_capture=""
  fi
  if [ -n "$build_log" ]; then
    rm -f "$build_log"
    build_log=""
  fi
  if [ -n "$time_file" ]; then
    rm -f "$time_file"
    time_file=""
  fi
}

fail() {
  printf 'FAIL %s\n' "$*" >&2
  exit 1
}

trap 'cleanup_current' EXIT
trap 'cleanup_current; exit 130' INT
trap 'cleanup_current; exit 143' TERM

validate_positive() {
  # $1 = option name, $2 = value
  case "$2" in
  '' | *[!0-9]*) fail "$1 expects a positive integer, got '$2'" ;;
  esac
  if [ "$2" -lt 1 ]; then
    fail "$1 expects a positive integer, got '$2'"
  fi
}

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
  --warmup-seconds)
    [ "$#" -ge 2 ] || fail "--warmup-seconds expects a value"
    warmup_seconds="$2"
    shift 2
    ;;
  --warmup-seconds=*)
    warmup_seconds="${1#--warmup-seconds=}"
    shift
    ;;
  --measure-seconds)
    [ "$#" -ge 2 ] || fail "--measure-seconds expects a value"
    measure_seconds="$2"
    shift 2
    ;;
  --measure-seconds=*)
    measure_seconds="${1#--measure-seconds=}"
    shift
    ;;
  --clients)
    [ "$#" -ge 2 ] || fail "--clients expects a value"
    clients="$2"
    shift 2
    ;;
  --clients=*)
    clients="${1#--clients=}"
    shift
    ;;
  --h2-streams)
    [ "$#" -ge 2 ] || fail "--h2-streams expects a value"
    h2_streams="$2"
    shift 2
    ;;
  --h2-streams=*)
    h2_streams="${1#--h2-streams=}"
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
    usage >&2
    fail "unknown argument $1"
    ;;
  esac
done

validate_positive --rounds "$rounds"
validate_positive --warmup-seconds "$warmup_seconds"
validate_positive --measure-seconds "$measure_seconds"
validate_positive --clients "$clients"
validate_positive --h2-streams "$h2_streams"
[ -n "$out_dir" ] || fail "--out expects a non-empty directory"

if ! [ -f bench/lakefile.lean ] || ! [ -f bench/ServeBench.lean ]; then
  fail "run from the repository root (bench/lakefile.lean and bench/ServeBench.lean not found under $PWD)"
fi

if ! h2load --version >/dev/null 2>&1; then
  fail "h2load --version failed; run this driver inside the dev shell"
fi
h2load_version="$(h2load --version 2>&1 | head -n 1)"

if ! command -v nproc >/dev/null 2>&1; then
  fail "nproc not found; run this driver inside the dev shell"
fi
if ! command -v getconf >/dev/null 2>&1; then
  fail "getconf not found; run this driver inside the dev shell"
fi
if ! [ -r /proc/loadavg ]; then
  fail "/proc/loadavg is not readable"
fi
if ! [ -d /proc ] || ! [ -r /proc/self/stat ]; then
  fail "/proc is not available"
fi

if ! lean_version="$(lean --version 2>&1 | head -n 1)"; then
  fail "lean --version failed; run this driver inside the dev shell"
fi
[ -n "$lean_version" ] || fail "lean --version returned no version"
if ! clk_tck="$(getconf CLK_TCK 2>/dev/null)"; then
  fail "getconf CLK_TCK failed"
fi
case "$clk_tck" in
'' | *[!0-9]*) fail "CLK_TCK is not numeric: '$clk_tck'" ;;
esac
[ "$clk_tck" -ge 1 ] || fail "CLK_TCK is not positive: '$clk_tck'"

if ! timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)"; then
  fail "date -u failed"
fi
if ! git_head="$(git rev-parse --short HEAD 2>/dev/null)"; then
  fail "git rev-parse --short HEAD failed"
fi
if ! uname_sr="$(uname -sr 2>/dev/null)"; then
  fail "uname -sr failed"
fi
if ! uname_a="$(uname -a 2>/dev/null)"; then
  fail "uname -a failed"
fi
if ! nproc_value="$(nproc 2>/dev/null)"; then
  fail "nproc failed"
fi
if ! nproc_all="$(nproc --all 2>/dev/null)"; then
  fail "nproc --all failed"
fi
case "$nproc_value" in
'' | *[!0-9]*) fail "nproc did not report a number: '$nproc_value'" ;;
esac
case "$nproc_all" in
'' | *[!0-9]*) fail "nproc --all did not report a number: '$nproc_all'" ;;
esac

if command -v lscpu >/dev/null 2>&1; then
  lscpu_raw="$(lscpu 2>/dev/null)" || lscpu_raw=""
else
  lscpu_raw=""
fi
lscpu_field() {
  # $1 = lscpu field label; prints its trimmed value or "unavailable".
  local value=""
  if [ -n "$lscpu_raw" ]; then
    value="$(printf '%s\n' "$lscpu_raw" | awk -v k="$1" '
      {
        line = $0
        idx = index(line, ":")
        if (idx > 0) {
          name = substr(line, 1, idx - 1)
          gsub(/^[ \t]+/, "", name)
          gsub(/[ \t]+$/, "", name)
          if (name == k) {
            val = substr(line, idx + 1)
            gsub(/^[ \t]+/, "", val)
            gsub(/[ \t\r]+$/, "", val)
            print val
            exit
          }
        }
      }' 2>/dev/null)"
  fi
  if [ -z "$value" ]; then
    printf 'unavailable\n'
  else
    printf '%s\n' "$value"
  fi
}
lscpu_architecture="$(lscpu_field "Architecture")"
lscpu_cpus="$(lscpu_field "CPU(s)")"
lscpu_online_cpus="$(lscpu_field "On-line CPU(s) list")"
lscpu_threads_per_core="$(lscpu_field "Thread(s) per core")"
lscpu_cores_per_socket="$(lscpu_field "Core(s) per socket")"
lscpu_sockets="$(lscpu_field "Socket(s)")"
lscpu_numa_nodes="$(lscpu_field "NUMA node(s)")"
lscpu_model_name="$(lscpu_field "Model name")"
lscpu_cpu_max_mhz="$(lscpu_field "CPU max MHz")"

if [ -r /sys/devices/system/cpu/online ]; then
  cpu_online="$(cat /sys/devices/system/cpu/online 2>/dev/null)" || cpu_online=""
else
  cpu_online=""
fi
[ -n "$cpu_online" ] || cpu_online="unavailable"

cpus_allowed_list="$(awk '/^Cpus_allowed_list:/ { print $2; exit }' "/proc/$$/status" 2>/dev/null)" || cpus_allowed_list=""
[ -n "$cpus_allowed_list" ] || cpus_allowed_list="unavailable"

omp_num_threads="${OMP_NUM_THREADS:-unset}"
lean_num_threads="${LEAN_NUM_THREADS:-unset}"

server_bin="$PWD/bench/.lake/build/bin/bench-serving"
build_log="$(mktemp "${TMPDIR:-/tmp}/shared-scaling-build.XXXXXX")" || fail "could not create bench-serving build log"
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

mkdir -p "$out_dir" || fail "could not create output directory $out_dir"

{
  printf 'timestamp=%s\n' "$timestamp"
  printf 'h2load_version=%s\n' "$h2load_version"
  printf 'lean_version=%s\n' "$lean_version"
  printf 'git_head=%s\n' "$git_head"
  printf 'uname=%s\n' "$uname_sr"
  printf 'uname_all=%s\n' "$uname_a"
  printf 'nproc=%s\n' "$nproc_value"
  printf 'nproc_all=%s\n' "$nproc_all"
  printf 'cpu_online=%s\n' "$cpu_online"
  printf 'cpus_allowed_list=%s\n' "$cpus_allowed_list"
  printf 'OMP_NUM_THREADS=%s\n' "$omp_num_threads"
  printf 'LEAN_NUM_THREADS=%s\n' "$lean_num_threads"
  printf 'clk_tck=%s\n' "$clk_tck"
  printf '\n--- lscpu ---\n'
  if [ -n "$lscpu_raw" ]; then
    printf '%s\n' "$lscpu_raw"
  else
    printf 'unavailable\n'
  fi
  printf '\n--- process status affinity (pid %s) ---\n' "$$"
  grep -E '^(Cpus_allowed|Cpus_allowed_list|Mems_allowed|Mems_allowed_list):' "/proc/$$/status" 2>/dev/null || true
} >"$out_dir/metadata.txt" || fail "could not write $out_dir/metadata.txt"

arm_mode() {
  case "$1" in
  h1-shared-*) printf 'h1-shared-group\n' ;;
  h1-pinned-buffered-*) printf 'h1-pinned-buffered\n' ;;
  h1-single-queued-*) printf 'h1-single-queued\n' ;;
  h1-single-pinned-*) printf 'h1-single-pinned\n' ;;
  h2-shared-*) printf 'h2-shared\n' ;;
  *) return 1 ;;
  esac
}

arm_route() {
  case "$1" in
  h1-shared-*) printf 'serveSharedGroup\n' ;;
  h1-pinned-buffered-*) printf 'servePinnedBufferedGroup\n' ;;
  h1-single-queued-*) printf 'serveSingleQueuedBuffered\n' ;;
  h1-single-pinned-*) printf 'serveSinglePinnedStreaming\n' ;;
  h2-shared-*) printf 'serveH2Inline\n' ;;
  *) return 1 ;;
  esac
}

arm_workers() {
  printf '%s\n' "${1##*-}"
}

arm_protocol() {
  case "$1" in
  h1-shared-*) printf 'h1\n' ;;
  h1-pinned-buffered-*) printf 'h1\n' ;;
  h1-single-queued-*) printf 'h1\n' ;;
  h1-single-pinned-*) printf 'h1\n' ;;
  h2-shared-*) printf 'h2\n' ;;
  *) return 1 ;;
  esac
}

arm_placement() {
  case "$1" in
  h1-shared-*) printf 'queued\n' ;;
  h1-pinned-buffered-*) printf 'pinned\n' ;;
  h1-single-queued-*) printf 'queued\n' ;;
  h1-single-pinned-*) printf 'pinned\n' ;;
  h2-shared-*) printf 'pinned\n' ;;
  *) return 1 ;;
  esac
}

arm_handler_contract() {
  case "$1" in
  h1-shared-*) printf 'buffered\n' ;;
  h1-pinned-buffered-*) printf 'buffered\n' ;;
  h1-single-queued-*) printf 'buffered\n' ;;
  h1-single-pinned-*) printf 'streaming\n' ;;
  h2-shared-*) printf 'streaming\n' ;;
  *) return 1 ;;
  esac
}

arm_topology() {
  case "$1" in
  h1-shared-* | h1-pinned-buffered-* | h2-shared-*) printf 'carrier-group\n' ;;
  h1-single-queued-* | h1-single-pinned-*) printf 'single\n' ;;
  *) return 1 ;;
  esac
}

arm_acceptors() {
  case "$1" in
  h1-shared-* | h1-pinned-buffered-* | h2-shared-*) printf '%s\n' "${1##*-}" ;;
  h1-single-queued-* | h1-single-pinned-*) printf '1\n' ;;
  *) return 1 ;;
  esac
}

mode_mapping_entries=""
route_mapping_entries=""
workers_entries=""
acceptors_entries=""
for arm in "${declared_arms[@]}"; do
  workers="$(arm_workers "$arm")"
  mode="$(arm_mode "$arm")"
  route="$(arm_route "$arm")"
  placement="$(arm_placement "$arm")"
  handler_contract="$(arm_handler_contract "$arm")"
  protocol="$(arm_protocol "$arm")"
  topology="$(arm_topology "$arm")"
  acceptors="$(arm_acceptors "$arm")"
  mode_entry="$arm=mode:$mode,topology:$topology,placement:$placement,handler_contract:$handler_contract,protocol:$protocol,workers:$workers,acceptors:$acceptors"
  route_entry="$arm=route:$route,topology:$topology,placement:$placement,handler_contract:$handler_contract,protocol:$protocol,workers:$workers,acceptors:$acceptors"
  mode_mapping_entries="${mode_mapping_entries:+$mode_mapping_entries }$mode_entry"
  route_mapping_entries="${route_mapping_entries:+$route_mapping_entries }$route_entry"
  workers_entries="${workers_entries:+$workers_entries,}$arm:$workers"
  acceptors_entries="${acceptors_entries:+$acceptors_entries,}$arm:$acceptors"
done

printf 'scaling-meta timestamp=%s\n' "$timestamp"
printf 'scaling-meta h2load_version=%s\n' "$h2load_version"
printf 'scaling-meta lean_version=%s\n' "$lean_version"
printf 'scaling-meta git_head=%s\n' "$git_head"
printf 'scaling-meta uname=%s\n' "$uname_sr"
printf 'scaling-meta out_dir=%s\n' "$out_dir"
printf 'scaling-meta arms=%s\n' "${declared_arms[*]}"
printf 'scaling-meta rounds=%s\n' "$rounds"
printf 'scaling-meta warmup_seconds=%s\n' "$warmup_seconds"
printf 'scaling-meta measure_seconds=%s\n' "$measure_seconds"
printf 'scaling-meta clients=%s\n' "$clients"
printf 'scaling-meta h2_streams=%s\n' "$h2_streams"
printf 'scaling-meta alternation=%s\n' "odd rounds run the declared arm order; even rounds run the exact reverse order"
printf 'scaling-meta mode_mapping=%s\n' "$mode_mapping_entries"
printf 'scaling-meta route_mapping=%s\n' "$route_mapping_entries"
printf 'scaling-meta count_convention=%s\n' "carrier-group arms: n workers = n carriers = n acceptors, one per carrier (one acceptor per carrier/worker); h1-single-queued-n: 1 dedicated acceptor on the caller-owned loop + n queued pool workers; h1-single-pinned-1: 1 acceptor on the caller-owned loop and worker 0 on that loop; historical single shapes (serveShared, serveH2Shared) are not arms of this driver"
printf 'scaling-meta workers=%s\n' "$workers_entries"
printf 'scaling-meta acceptors=%s\n' "$acceptors_entries"
printf 'scaling-meta nproc=%s\n' "$nproc_value"
printf 'scaling-meta nproc_all=%s\n' "$nproc_all"
printf 'scaling-meta lscpu_architecture=%s\n' "$lscpu_architecture"
printf 'scaling-meta lscpu_cpus=%s\n' "$lscpu_cpus"
printf 'scaling-meta lscpu_online_cpus=%s\n' "$lscpu_online_cpus"
printf 'scaling-meta lscpu_threads_per_core=%s\n' "$lscpu_threads_per_core"
printf 'scaling-meta lscpu_cores_per_socket=%s\n' "$lscpu_cores_per_socket"
printf 'scaling-meta lscpu_sockets=%s\n' "$lscpu_sockets"
printf 'scaling-meta lscpu_numa_nodes=%s\n' "$lscpu_numa_nodes"
printf 'scaling-meta lscpu_model_name=%s\n' "$lscpu_model_name"
printf 'scaling-meta lscpu_cpu_max_mhz=%s\n' "$lscpu_cpu_max_mhz"
printf 'scaling-meta cpu_online=%s\n' "$cpu_online"
printf 'scaling-meta cpus_allowed_list=%s\n' "$cpus_allowed_list"
printf 'scaling-meta OMP_NUM_THREADS=%s\n' "$omp_num_threads"
printf 'scaling-meta LEAN_NUM_THREADS=%s\n' "$lean_num_threads"

read_loadavg() {
  local value
  value="$(awk '{ print $1 }' /proc/loadavg 2>/dev/null)" || return 1
  case "$value" in
  '' | *[!0-9.]*) return 1 ;;
  esac
  printf '%s\n' "$value"
}

read_cpu_ticks() {
  # $1 = process pid; prints utime + stime ticks from /proc/<pid>/stat.
  local pid="$1" ticks
  [ -r "/proc/$pid/stat" ] || return 1
  ticks="$(awk '{
      line = $0
      sub(/^.*\) /, "", line)
      split(line, f, " ")
      print f[12] + f[13]
    }' "/proc/$pid/stat" 2>/dev/null)" || return 1
  case "$ticks" in
  '' | *[!0-9]*) return 1 ;;
  esac
  printf '%s\n' "$ticks"
}

start_server() {
  # $1 = mode, $2 = workers, $3 = capture path.
  local mode="$1" workers="$2" capture="$3"
  server_capture="$capture"
  server_fifo="$(mktemp -u "${TMPDIR:-/tmp}/shared-scaling-in.XXXXXX")" || return 1
  mkfifo "$server_fifo" || return 1
  "$server_bin" --mode "$mode" --workers "$workers" \
    <"$server_fifo" >"$capture" 2>&1 &
  server_pid=$!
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
  # $1 = raw h2load output file; prints
  # "req_s p50 p99 succeeded failed errored timeout finished_s".
  awk '
    BEGIN {
      req_s = ""; p50 = ""; p99 = ""
      succeeded = ""; failed = ""; errored = ""; timed_out = ""; finished_s = ""
      header = 0; median_col = 0; p99_col = 0
    }
    $1 == "finished" && $2 == "in" {
      finished_s = $3
      sub(/,$/, "", finished_s)
      sub(/s$/, "", finished_s)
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
          failed == "" || errored == "" || timed_out == "" || finished_s == "") {
        exit 1
      }
      printf "%s %s %s %s %s %s %s %s\n", req_s, p50, p99, succeeded, failed, errored, timed_out, finished_s
    }
  ' "$1"
}

is_number() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]
}

is_integer() {
  [[ $1 =~ ^[0-9]+$ ]]
}

is_latency() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$ ]]
}

h2load_timeout_seconds=$((warmup_seconds + measure_seconds + 60))

run_measurement() {
  # $1 = round, $2 = arm
  local round="$1" arm="$2"
  local label="round=$round arm=$arm"
  local mode route topology placement handler_contract protocol workers acceptors
  local capture port port_detail load_before load_after
  local ticks_before ticks_after delta_ticks server_cpu_s
  local raw_out wall_start_ns wall_end_ns wall_ns wall_s
  local load_rc client_user client_sys client_cpu_s time_values
  local parse_result req_s p50 p99 succeeded failed errored timed_out finished_s
  local carrier_row carrier_re carrier_seq=0
  local conn_line conn_re conn_total_re
  local loop sortkey conn server_connections=0 conn_total_count=0 conn_total_value=""
  local sorted_entries line
  local -a load_args=()
  local -a carrier_rows=()
  local -a dist_entries=()

  if ! mode="$(arm_mode "$arm")"; then
    fail "$label: unknown arm $arm"
  fi
  route="$(arm_route "$arm")"
  placement="$(arm_placement "$arm")"
  handler_contract="$(arm_handler_contract "$arm")"
  protocol="$(arm_protocol "$arm")"
  workers="$(arm_workers "$arm")"
  topology="$(arm_topology "$arm")"
  acceptors="$(arm_acceptors "$arm")"

  raw_out="$out_dir/$arm-r$round.txt"
  capture="$(mktemp "${TMPDIR:-/tmp}/shared-scaling-server.XXXXXX")" ||
    fail "$label: mktemp failed for server capture"
  if ! start_server "$mode" "$workers" "$capture"; then
    fail "$label: could not start $mode --workers $workers with FIFO-held stdin"
  fi

  port="$(wait_for_port "$server_pid" "$capture")"
  if [ -z "$port" ]; then
    port_detail=""
    if [ -f "$capture" ]; then
      port_detail="$(tail -n 5 "$capture" 2>/dev/null | tr '\n' ' ')"
    fi
    fail "$label: no PORT line within ${port_wait_seconds}s (server output: ${port_detail:-empty})"
  fi

  if ! load_before="$(read_loadavg)"; then
    fail "$label: could not read /proc/loadavg before h2load"
  fi
  if ! ticks_before="$(read_cpu_ticks "$server_pid")"; then
    fail "$label: could not read server CPU ticks before h2load"
  fi

  if [ "$protocol" = h1 ]; then
    load_args=(--h1 -c "$clients" -D "$measure_seconds" "--warm-up-time=$warmup_seconds")
  else
    load_args=(-p h2c -m "$h2_streams" -c "$clients" -D "$measure_seconds" "--warm-up-time=$warmup_seconds")
  fi

  time_file="$(mktemp "${TMPDIR:-/tmp}/shared-scaling-time.XXXXXX")" ||
    fail "$label: mktemp failed for client timing"
  wall_start_ns="$(date +%s%N)" || fail "$label: date +%s%N failed"
  {
    TIMEFORMAT='%U %S'
    time timeout --kill-after=5s "${h2load_timeout_seconds}s" h2load "${load_args[@]}" \
      "http://127.0.0.1:$port/" >"$raw_out" 2>&1
  } 2>"$time_file"
  load_rc=$?
  wall_end_ns="$(date +%s%N)" || fail "$label: date +%s%N failed"

  if [ "$load_rc" -ne 0 ]; then
    if [ "$load_rc" -eq 124 ] || [ "$load_rc" -eq 137 ]; then
      fail "$label: h2load timed out after ${h2load_timeout_seconds}s against port $port (raw output: $raw_out)"
    fi
    port_detail="$(tail -n 5 "$raw_out" 2>/dev/null | tr '\n' ' ')"
    fail "$label: h2load exited $load_rc against port $port: ${port_detail:-no output} (raw output: $raw_out)"
  fi

  if ! load_after="$(read_loadavg)"; then
    fail "$label: could not read /proc/loadavg after h2load"
  fi
  if ! ticks_after="$(read_cpu_ticks "$server_pid")"; then
    fail "$label: could not read server CPU ticks after h2load"
  fi

  if ! time_values="$(awk 'NF >= 2 { u = $1; s = $2 } END { if (u == "" || s == "") exit 1; printf "%s %s\n", u, s }' "$time_file")"; then
    fail "$label: could not parse client CPU time from bash time output"
  fi
  read -r client_user client_sys <<<"$time_values"
  if ! is_number "$client_user" || ! is_number "$client_sys"; then
    fail "$label: client CPU time is not numeric: user='$client_user' sys='$client_sys'"
  fi
  rm -f "$time_file"
  time_file=""

  wall_ns=$((wall_end_ns - wall_start_ns))
  if [ "$wall_ns" -lt 0 ]; then
    fail "$label: driver wall clock moved backwards"
  fi
  wall_s="$(awk -v ns="$wall_ns" 'BEGIN { printf "%.3f", ns / 1000000000 }')"
  delta_ticks=$((ticks_after - ticks_before))
  if [ "$delta_ticks" -lt 0 ]; then
    fail "$label: server CPU ticks moved backwards"
  fi
  server_cpu_s="$(awk -v d="$delta_ticks" -v hz="$clk_tck" 'BEGIN { printf "%.3f", d / hz }')"
  client_cpu_s="$(awk -v u="$client_user" -v s="$client_sys" 'BEGIN { printf "%.3f", u + s }')"

  if ! parse_result="$(parse_h2load_summary "$raw_out")"; then
    fail "$label: could not parse h2load summary (raw output: $raw_out)"
  fi
  read -r req_s p50 p99 succeeded failed errored timed_out finished_s <<<"$parse_result"

  if ! is_number "$req_s"; then
    fail "$label: parsed req_s '$req_s' is not numeric (raw output: $raw_out)"
  fi
  if ! is_number "$finished_s"; then
    fail "$label: parsed h2load finished_s '$finished_s' is not numeric (raw output: $raw_out)"
  fi
  if ! is_latency "$p50" || ! is_latency "$p99"; then
    fail "$label: parsed latency p50='$p50' p99='$p99' is not numeric with a unit (raw output: $raw_out)"
  fi
  for value in "$succeeded" "$failed" "$errored" "$timed_out"; do
    if ! is_integer "$value"; then
      fail "$label: parsed request count '$value' is not an integer (raw output: $raw_out)"
    fi
  done
  if [ "$failed" -ne 0 ] || [ "$errored" -ne 0 ] || [ "$timed_out" -ne 0 ]; then
    fail "$label: h2load was not clean (succeeded=$succeeded failed=$failed errored=$errored timeout=$timed_out; raw output: $raw_out)"
  fi
  if [ "$succeeded" -le 0 ]; then
    fail "$label: h2load completed zero requests (raw output: $raw_out)"
  fi

  exec 3>&-
  server_fd_open=0
  if ! wait_for_exit "$server_pid"; then
    fail "$label: $mode did not exit within ${exit_wait_seconds}s after stdin EOF (port $port)"
  fi
  wait "$server_pid" 2>/dev/null
  local server_rc=$?
  server_pid=""
  if [ "$server_rc" -ne 0 ]; then
    fail "$label: $mode exited $server_rc after stdin EOF (port $port)"
  fi

  while IFS= read -r carrier_row; do
    carrier_rows+=("$carrier_row")
  done < <(grep '^serve-carrier ' "$capture" 2>/dev/null || true)
  carrier_re="^serve-carrier mode=${mode} carrier=([0-9]+) worker_index=([0-9]+) park_count=[0-9]+ unpark_count=[0-9]+ queue_depth=[0-9]+ pinned_depth=[0-9]+ metered=false cadence=after-route-return-before-executor-stop\$"
  if [ "${#carrier_rows[@]}" -ne 0 ]; then
    for carrier_row in "${carrier_rows[@]}"; do
      if ! [[ $carrier_row =~ $carrier_re ]]; then
        fail "$label: malformed serve-carrier row: $carrier_row"
      fi
      if [ "${BASH_REMATCH[1]}" -ne "$carrier_seq" ] || [ "${BASH_REMATCH[2]}" -ne "$carrier_seq" ]; then
        fail "$label: serve-carrier row $carrier_seq has carrier=${BASH_REMATCH[1]} worker_index=${BASH_REMATCH[2]}"
      fi
      carrier_seq=$((carrier_seq + 1))
    done
  fi
  if [ "$carrier_seq" -ne "$workers" ]; then
    fail "$label: found $carrier_seq serve-carrier rows, expected $workers for workers=$workers"
  fi

  conn_re="^serve-connection mode=${mode} accepted_loop=([0-9]+|none) connections=([0-9]+) cadence=after-route-return-before-executor-stop\$"
  conn_total_re="^serve-connection-total mode=${mode} connections=([0-9]+) cadence=after-route-return-before-executor-stop\$"
  while IFS= read -r conn_line; do
    [ -n "$conn_line" ] || continue
    if ! [[ $conn_line =~ $conn_re ]]; then
      fail "$label: malformed or unexpected serve-connection row: $conn_line"
    fi
    loop="${BASH_REMATCH[1]}"
    conn="${BASH_REMATCH[2]}"
    sortkey=-1
    if [ "$loop" != none ]; then
      sortkey="$loop"
    fi
    dist_entries+=("$sortkey $loop $conn")
    server_connections=$((server_connections + conn))
  done < <(grep '^serve-connection ' "$capture" 2>/dev/null || true)
  while IFS= read -r conn_line; do
    [ -n "$conn_line" ] || continue
    if ! [[ $conn_line =~ $conn_total_re ]]; then
      fail "$label: malformed or unexpected serve-connection-total row: $conn_line"
    fi
    conn_total_value="${BASH_REMATCH[1]}"
    conn_total_count=$((conn_total_count + 1))
  done < <(grep '^serve-connection-total ' "$capture" 2>/dev/null || true)
  if [ "${#dist_entries[@]}" -eq 0 ]; then
    fail "$label: no serve-connection rows in server capture"
  fi
  if [ "$conn_total_count" -ne 1 ]; then
    fail "$label: found $conn_total_count serve-connection-total rows, expected 1"
  fi
  if [ "$server_connections" -ne "$conn_total_value" ]; then
    fail "$label: serve-connection rows sum to $server_connections but serve-connection-total is $conn_total_value"
  fi

  cleanup_current

  printf 'scaling round=%s arm=%s route=%s mode=%s topology=%s placement=%s handler_contract=%s protocol=%s workers=%s acceptors=%s url_port=%s req_s=%s p50=%s p99=%s completed=%s failed=%s errored=%s timeout=%s wall_s=%s h2load_finished_s=%s warmup_s=%s measure_s=%s server_cpu_s=%s client_cpu_s=%s load_before=%s load_after=%s server_connections=%s client_connections=%s\n' \
    "$round" "$arm" "$route" "$mode" "$topology" "$placement" "$handler_contract" "$protocol" \
    "$workers" "$acceptors" "$port" "$req_s" "$p50" "$p99" "$succeeded" "$failed" "$errored" \
    "$timed_out" "$wall_s" "$finished_s" "$warmup_seconds" "$measure_seconds" "$server_cpu_s" \
    "$client_cpu_s" "$load_before" "$load_after" "$server_connections" "$clients"

  sorted_entries="$(printf '%s\n' "${dist_entries[@]}" | sort -k1,1n)" ||
    fail "$label: could not sort connection distribution"
  while IFS=' ' read -r sortkey loop conn; do
    [ -n "${loop:-}" ] || continue
    printf 'scaling-connection round=%s arm=%s accepted_loop=%s connections=%s\n' \
      "$round" "$arm" "$loop" "$conn"
  done <<<"$sorted_entries"
}

for ((round = 1; round <= rounds; round++)); do
  round_arms=()
  if [ $((round % 2)) -eq 1 ]; then
    round_arms=("${declared_arms[@]}")
  else
    for ((i = ${#declared_arms[@]} - 1; i >= 0; i--)); do
      round_arms+=("${declared_arms[$i]}")
    done
  fi
  for arm in "${round_arms[@]}"; do
    run_measurement "$round" "$arm"
  done
done

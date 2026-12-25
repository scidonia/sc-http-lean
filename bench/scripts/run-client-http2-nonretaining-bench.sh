#!/usr/bin/env bash
# shellcheck disable=SC2329
# HTTP/2 client streaming benchmark harness for the opt-in non-retaining `.streaming` mode
# (`StreamOptions.retainBody := false`) beside the default retaining mode (`options := {}`).
#
# Actor: a caller running this script from the repository root through the dev shell. It builds
# `TransportLeanin` once, compiles the loopback HTTP/2 peer `bench/scripts/http2-streaming-peer.c`
# into a temporary directory outside the repository, copies the driver template
# `bench/scripts/client-http2-streaming-driver.lean` into the package build tree, starts one
# fresh loopback peer per pass (every warmup pass and the measured pass), runs `--warmup`
# discard passes then one measured pass per row, and keeps each measured row's raw driver
# stdout/stderr and peer output under `--out`.
#
# Boundary: each peer's announced `PORT`/`LISTENING`, stderr accept lines and exit status;
# each driver's one raw keyed `h2driver` row, stderr and exit status; the raw files written
# under `--out`; this script's stdout and exit status; process-level `/proc/loadavg`. No client,
# pool or connection private state is named and no measured value is asserted.
#
# Routes and construction:
#   * h2c: one worker, one public `TransportLeanin.Client` with `protocol := .http2` and
#     `maxConnections := 1`; `N` pinned tasks open one `.streaming` request each and all share
#     the worker's single HTTP/2 connection (one peer accept on the measured pass). Workloads:
#     `sse` (one `/sse/<index>` long-lived stream per task, `--sse-frames` non-empty SSE-style
#     DATA frames of `--sse-frame-bytes` with optional `--sse-interval-ms` pacing and final
#     `usage`/`done` trailers), `large` (one `/large/<index>` body of `--sizes` MiB in
#     `--chunk-bytes` DATA frames with `x-checksum`/`x-tail` trailers) and `paused` (one paused
#     `/paused-a` stream reading `.head` then waiting on a deterministic Join signal while the
#     active sibling `/paused-b` completes, with `rss_paused_kib` sampled before A resumes).
#   * tls-h2: optional verified TLS route; this peer is cleartext h2c only and selecting
#     `--routes tls-h2` is refused before building or running, so TLS H2 benchmark rows are
#     not produced by this script.
#   Modes: `retain` uses `options := {}`; `no-retain` uses `options := { retainBody := false }`.
#   Additive `retain-coalesce` uses `{ coalesceChunkSize := some 65536 }` and
#   `no-retain-coalesce` uses `{ retainBody := false, coalesceChunkSize := some 65536 }`.
#   The retaining HTTP/2 response path caps each response at 1024 frames including the response
#   HEADERS and trailers, so a requested retain or retain-coalesce row whose DATA frames plus two
#   header frames exceed 1024 fails early with a message naming that budget (for example
#   `--sizes 16` with `--chunk-bytes 16384` in retain mode); non-retaining DATA frames are exempt
#   from that cap.
#
# Scheduling: rounds, then workloads, then modes, then routes, then size/streams. Each pass has
# a fresh peer; `connections` is parsed from the measured pass peer's final `peer accepts` line
# and must equal one connection.
#
# Stdout schema: only the following lines are printed on stdout:
#   1. `h2bmeta <key>=<value>` lines first, in the fixed key order:
#        timestamp host kernel arch nproc cpu_model lean_version lean_commit git_head
#        leanin_pin sc_tls_pin pinning load_before load_after workloads modes routes
#        sse_streams sse_frames sse_frame_bytes sse_interval_ms sizes paused_bytes chunk_bytes
#        rounds warmup execution certs out_dir script_sha256 driver_sha256 peer_sha256 cadence
#        caveat
#      The same header lines and raw topology/sha256/load notes are written to
#      `<out>/metadata.txt`.
#   2. per round and row, one `h2bench` row in the fixed key order:
#        workload mode route connections streams active_streams paused_streams
#        frames_per_stream total_frames body_bytes_per_stream total_bytes wall_s mib_per_s
#        frames_per_s client_cpu_s cpu_s_per_mib rss_before_kib rss_paused_kib rss_after_kib
#        rss_peak_kib execution chunk_bytes interval_ms
#      Raw per-run files are kept under `--out` as
#        `<out>/round<r>-<workload>-<mode>-<route>-<selector>.{driver.out,driver.err,peer.out,peer.err,driver.row}`.
#
# CPU and memory are process-level observations from the driver process: `client_cpu_s` from
# `/proc/self/stat` utime+stime over the measured stream window, `rss_before_kib`/`rss_after_kib`
# from `/proc/self/status` `VmRSS`, `rss_paused_kib` (0 except the `paused` workload) from a
# `VmRSS` sample while the paused stream is held after the active sibling completes, and
# `rss_peak_kib` from `VmHWM`. Execution is the interpreted Lean driver
# (`execution=interpreted`).
#
# Pinning: `--server-cpus`/`--client-cpus` prefix the peer/driver commands with
# `taskset -c <list>`; metadata `pinning` is `none` when both are unset, otherwise
# `server=<taskset -c LIST|none>; client=<taskset -c LIST|none>`.
#
# Driver template: `bench/scripts/client-http2-streaming-driver.lean` is copied to
# `packages/transport-leanin/.lake/build/client-http2-nonretaining-bench/Driver.lean` and that
# dedicated directory is removed on EXIT/INT/TERM. The compiled peer and warmup capture files
# live under one temporary directory removed by the same trap. Raw run files under `--out` are
# kept (the default `bench/results/client-http2-nonretaining` is gitignored by
# `bench/.gitignore`).
#
# Options:
#   --workloads LIST        comma-separated subset of sse,large,paused (default all)
#   --modes LIST            comma-separated subset of retain,no-retain,retain-coalesce,no-retain-coalesce (default retain,no-retain)
#   --routes LIST           comma-separated subset of h2c,tls-h2 (default h2c; tls-h2 refused)
#   --sse-streams LIST      comma-separated stream counts per worker (default 8)
#   --sse-frames N          SSE DATA frames per stream (default 256)
#   --sse-frame-bytes N     SSE DATA payload bytes per frame (default 128)
#   --sse-interval-ms N     non-negative frame pacing in ms (default 1)
#   --sizes LIST            comma-separated large-body sizes in MiB (default 1,4,16)
#   --paused-bytes N        body bytes per paused/active stream (default 4194304)
#   --chunk-bytes N         DATA frame payload bytes, 1..16384 (default 16384)
#   --rounds N              measured rounds (positive integer, default 1)
#   --warmup N              discard warmup passes per row (non-negative integer, default 1)
#   --out DIR               raw output directory (default bench/results/client-http2-nonretaining)
#   --server-cpus LIST      pin the peer with `taskset -c LIST`
#   --client-cpus LIST      pin the driver with `taskset -c LIST`
#   -h, --help              print this usage and exit
set -u

declared_workloads=(sse large paused)
declared_modes=(retain no-retain retain-coalesce no-retain-coalesce)
declared_routes=(h2c tls-h2)
driver_timeout_seconds=300

workloads_arg="sse,large,paused"
modes_arg="retain,no-retain"
routes_arg="h2c"
sse_streams_arg="8"
sse_frames=256
sse_frame_bytes=128
sse_interval_ms=1
sizes_arg="1,4,16"
paused_bytes=4194304
chunk_bytes=16384
rounds=1
warmup=1
out_dir="bench/results/client-http2-nonretaining"
server_cpus=""
client_cpus=""

work_dir=""
driver_dir=""
peer_pid=""
peer_bin=""
out_dir_abs=""
rows_file=""
run_timestamp=""
run_load_before=""
run_load_after=""

usage() {
  printf '%s\n' \
    'usage: bash bench/scripts/run-client-http2-nonretaining-bench.sh [options]' \
    '  --workloads LIST        sse,large,paused subset (default all)' \
    '  --modes LIST            retain,no-retain,retain-coalesce,no-retain-coalesce subset (default retain,no-retain)' \
    '  --routes LIST           h2c subset (default h2c; tls-h2 is optional and refused by this cleartext peer)' \
    '  --sse-streams LIST      comma-separated SSE stream counts per row (default 8)' \
    '  --sse-frames N          SSE DATA frames per stream (default 256)' \
    '  --sse-frame-bytes N     SSE DATA payload bytes per frame (default 128)' \
    '  --sse-interval-ms N     non-negative SSE frame pacing in ms (default 1)' \
    '  --sizes LIST            comma-separated large-body sizes in MiB (default 1,4,16)' \
    '  --paused-bytes N        body bytes per paused/active stream (default 4194304)' \
    '  --chunk-bytes N         DATA frame payload bytes, 1..16384 (default 16384)' \
    '  --rounds N              measured rounds (positive integer, default 1)' \
    '  --warmup N              discard warmup passes per row (default 1)' \
    '  --out DIR               raw output directory (default bench/results/client-http2-nonretaining)' \
    '  --server-cpus LIST      pin the peer with taskset -c LIST' \
    '  --client-cpus LIST      pin the driver with taskset -c LIST' \
    '  -h, --help              print this usage and exit'
}

fail() {
  printf 'run-client-http2-nonretaining-bench: %s\n' "$*" >&2
  exit 1
}

in_list() {
  local needle="$1"
  shift
  local item
  for item in "$@"; do
    if [ "$item" = "$needle" ]; then return 0; fi
  done
  return 1
}

csv_has() {
  local csv="$1" needle="$2"
  case ",$csv," in
  *",$needle,"*) return 0 ;;
  *) return 1 ;;
  esac
}

validate_name_list() {
  local kind="$1" value="$2"
  shift 2
  [ -n "$value" ] || fail "--$kind must not be empty"
  local -a parts=()
  local IFS=','
  read -r -a parts <<<"$value"
  local part
  for part in "${parts[@]}"; do
    [ -n "$part" ] || fail "--$kind has an empty entry: $value"
    in_list "$part" "$@" || fail "unknown $kind entry: $part"
  done
}

validate_positive_int() {
  local flag="$1" value="$2"
  [[ $value =~ ^[1-9][0-9]*$ ]] || fail "$flag expects a positive integer, got: $value"
}

validate_nonnegative_int() {
  local flag="$1" value="$2"
  [[ $value =~ ^(0|[1-9][0-9]*)$ ]] || fail "$flag expects a non-negative integer, got: $value"
}

validate_cpu_list() {
  local flag="$1" value="$2"
  [[ $value =~ ^[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*$ ]] ||
    fail "$flag expects a CPU list such as 0 or 2-3, got: $value"
}

clean_meta() {
  local value="$1"
  value="${value//$'\n'/ }"
  value="${value//$'\r'/ }"
  value="$(printf '%s' "$value" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')"
  if [ -z "$value" ]; then value="unknown"; fi
  printf '%s' "$value"
}

loadavg_one() {
  local value
  value="$(awk '{print $1}' /proc/loadavg 2>/dev/null)"
  [[ $value =~ ^[0-9]+([.][0-9]+)?$ ]] || return 1
  printf '%s' "$value"
}

while [ "$#" -gt 0 ]; do
  case "$1" in
  -h | --help)
    usage
    exit 0
    ;;
  --workloads)
    [ "$#" -ge 2 ] || fail "--workloads requires a value"
    workloads_arg="$2"
    shift 2
    ;;
  --modes)
    [ "$#" -ge 2 ] || fail "--modes requires a value"
    modes_arg="$2"
    shift 2
    ;;
  --routes)
    [ "$#" -ge 2 ] || fail "--routes requires a value"
    routes_arg="$2"
    shift 2
    ;;
  --sse-streams)
    [ "$#" -ge 2 ] || fail "--sse-streams requires a value"
    sse_streams_arg="$2"
    shift 2
    ;;
  --sse-frames)
    [ "$#" -ge 2 ] || fail "--sse-frames requires a value"
    validate_positive_int "--sse-frames" "$2"
    sse_frames="$2"
    shift 2
    ;;
  --sse-frame-bytes)
    [ "$#" -ge 2 ] || fail "--sse-frame-bytes requires a value"
    validate_positive_int "--sse-frame-bytes" "$2"
    sse_frame_bytes="$2"
    shift 2
    ;;
  --sse-interval-ms)
    [ "$#" -ge 2 ] || fail "--sse-interval-ms requires a value"
    validate_nonnegative_int "--sse-interval-ms" "$2"
    sse_interval_ms="$2"
    shift 2
    ;;
  --sizes)
    [ "$#" -ge 2 ] || fail "--sizes requires a value"
    sizes_arg="$2"
    shift 2
    ;;
  --paused-bytes)
    [ "$#" -ge 2 ] || fail "--paused-bytes requires a value"
    validate_positive_int "--paused-bytes" "$2"
    paused_bytes="$2"
    shift 2
    ;;
  --chunk-bytes)
    [ "$#" -ge 2 ] || fail "--chunk-bytes requires a value"
    validate_positive_int "--chunk-bytes" "$2"
    chunk_bytes="$2"
    shift 2
    ;;
  --rounds)
    [ "$#" -ge 2 ] || fail "--rounds requires a value"
    validate_positive_int "--rounds" "$2"
    rounds="$2"
    shift 2
    ;;
  --warmup)
    [ "$#" -ge 2 ] || fail "--warmup requires a value"
    validate_nonnegative_int "--warmup" "$2"
    warmup="$2"
    shift 2
    ;;
  --out)
    [ "$#" -ge 2 ] || fail "--out requires a value"
    [ -n "$2" ] || fail "--out must not be empty"
    out_dir="$2"
    shift 2
    ;;
  --server-cpus)
    [ "$#" -ge 2 ] || fail "--server-cpus requires a value"
    validate_cpu_list "--server-cpus" "$2"
    server_cpus="$2"
    shift 2
    ;;
  --client-cpus)
    [ "$#" -ge 2 ] || fail "--client-cpus requires a value"
    validate_cpu_list "--client-cpus" "$2"
    client_cpus="$2"
    shift 2
    ;;
  *)
    fail "unexpected argument: $1"
    ;;
  esac
done

[ "$chunk_bytes" -le 16384 ] || fail "--chunk-bytes must be at most 16384, got: $chunk_bytes"
[ $((paused_bytes % chunk_bytes)) -eq 0 ] ||
  fail "--paused-bytes ${paused_bytes} is not divisible by --chunk-bytes ${chunk_bytes}"

selected_sizes=()
[ -n "$sizes_arg" ] || fail "--sizes must not be empty"
IFS=',' read -r -a size_parts <<<"$sizes_arg"
for part in "${size_parts[@]}"; do
  [ -n "$part" ] || fail "--sizes has an empty entry: $sizes_arg"
  validate_positive_int "--sizes" "$part"
  if in_list "$part" "${selected_sizes[@]}"; then
    fail "--sizes lists a duplicate size: $part"
  fi
  body_bytes=$((part * 1048576))
  if [ $((body_bytes % chunk_bytes)) -ne 0 ]; then
    fail "size ${part} MiB (${body_bytes} bytes) is not divisible by --chunk-bytes ${chunk_bytes}"
  fi
  selected_sizes+=("$part")
done

selected_sse_streams=()
[ -n "$sse_streams_arg" ] || fail "--sse-streams must not be empty"
IFS=',' read -r -a stream_parts <<<"$sse_streams_arg"
for part in "${stream_parts[@]}"; do
  [ -n "$part" ] || fail "--sse-streams has an empty entry: $sse_streams_arg"
  validate_positive_int "--sse-streams" "$part"
  if in_list "$part" "${selected_sse_streams[@]}"; then
    fail "--sse-streams lists a duplicate stream count: $part"
  fi
  selected_sse_streams+=("$part")
done

validate_name_list "workloads" "$workloads_arg" "${declared_workloads[@]}"
validate_name_list "modes" "$modes_arg" "${declared_modes[@]}"
validate_name_list "routes" "$routes_arg" "${declared_routes[@]}"

selected_workloads=()
for candidate in "${declared_workloads[@]}"; do
  if csv_has "$workloads_arg" "$candidate"; then selected_workloads+=("$candidate"); fi
done
selected_modes=()
for candidate in "${declared_modes[@]}"; do
  if csv_has "$modes_arg" "$candidate"; then selected_modes+=("$candidate"); fi
done
selected_routes=()
for candidate in "${declared_routes[@]}"; do
  if csv_has "$routes_arg" "$candidate"; then selected_routes+=("$candidate"); fi
done

if csv_has "$routes_arg" "tls-h2"; then
  fail "--routes tls-h2 requires a TLS-enabled peer; this cleartext h2c peer does not implement TLS, so TLS H2 benchmark rows are not produced by this script"
fi

# The retaining HTTP/2 response path bounds every response at 1024 frames including the response
# HEADERS and trailers; a requested retain row over that budget fails before building or running.
if csv_has "$modes_arg" "retain" || csv_has "$modes_arg" "retain-coalesce"; then
  if csv_has "$workloads_arg" "sse"; then
    if [ $((sse_frames + 2)) -gt 1024 ]; then
      fail "retain/retain-coalesce SSE row needs $((sse_frames + 2)) response frames (${sse_frames} DATA + head + trailers), exceeding the retaining 1024-frame response budget; pass --modes no-retain or lower --sse-frames"
    fi
  fi
  if csv_has "$workloads_arg" "large"; then
    for size_mib in "${selected_sizes[@]}"; do
      body_bytes=$((size_mib * 1048576))
      chunks=$((body_bytes / chunk_bytes))
      if [ $((chunks + 2)) -gt 1024 ]; then
        fail "retain/retain-coalesce large row ${size_mib} MiB needs $((chunks + 2)) response frames (${chunks} DATA + head + trailers), exceeding the retaining 1024-frame response budget; pass --modes no-retain or --sizes 1,4"
      fi
    done
  fi
  if csv_has "$workloads_arg" "paused"; then
    chunks=$((paused_bytes / chunk_bytes))
    if [ $((chunks + 2)) -gt 1024 ]; then
      fail "retain/retain-coalesce paused row needs $((chunks + 2)) response frames (${chunks} DATA + head + trailers per stream), exceeding the retaining 1024-frame response budget; pass --modes no-retain or lower --paused-bytes"
    fi
  fi
fi

workloads_csv="$(
  IFS=,
  printf '%s' "${selected_workloads[*]}"
)"
modes_csv="$(
  IFS=,
  printf '%s' "${selected_modes[*]}"
)"
routes_csv="$(
  IFS=,
  printf '%s' "${selected_routes[*]}"
)"
sse_streams_csv="$(
  IFS=,
  printf '%s' "${selected_sse_streams[*]}"
)"
sizes_csv="$(
  IFS=,
  printf '%s' "${selected_sizes[*]}"
)"

if [ -n "$server_cpus" ] || [ -n "$client_cpus" ]; then
  command -v taskset >/dev/null 2>&1 || fail "taskset is required when --server-cpus or --client-cpus is set"
fi

[ -f packages/transport-leanin/lakefile.lean ] ||
  fail "run from the repository root (packages/transport-leanin/lakefile.lean not found)"
[ -f bench/scripts/http2-streaming-peer.c ] || fail "missing bench/scripts/http2-streaming-peer.c"
[ -f bench/scripts/client-http2-streaming-driver.lean ] ||
  fail "missing bench/scripts/client-http2-streaming-driver.lean"
for tool in lake lean git cc timeout sed awk getconf nproc hostname date uname mkdir cp rm mktemp sha256sum; do
  command -v "$tool" >/dev/null 2>&1 || fail "required tool not found: $tool"
done

cleanup() {
  if [ -n "$peer_pid" ]; then
    kill "$peer_pid" 2>/dev/null
    wait "$peer_pid" 2>/dev/null
    peer_pid=""
  fi
  if [ -n "$driver_dir" ]; then
    rm -rf "$driver_dir"
    driver_dir=""
  fi
  if [ -n "$work_dir" ]; then
    rm -rf "$work_dir"
    work_dir=""
  fi
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/run-client-http2-nonretaining.XXXXXX")" ||
  fail "could not create a temporary directory"
work_dir="$(cd "$work_dir" && pwd)" || fail "could not resolve the temporary directory"
rows_file="$work_dir/rows.out"
: >"$rows_file" || fail "could not create temporary row buffer"
peer_bin="$work_dir/http2-streaming-peer"

cc -O2 -std=c11 -Wall -Wextra -pthread -o "$peer_bin" \
  bench/scripts/http2-streaming-peer.c >&2 ||
  fail "could not compile http2-streaming-peer.c"

(cd packages/transport-leanin && lake build TransportLeanin) >&2 ||
  fail "failed to build TransportLeanin"

driver_dir="packages/transport-leanin/.lake/build/client-http2-nonretaining-bench"
mkdir -p "$driver_dir" || fail "could not create $driver_dir"
cp bench/scripts/client-http2-streaming-driver.lean "$driver_dir/Driver.lean" ||
  fail "could not copy the driver template"

out_dir_abs="$(mkdir -p "$out_dir" && cd "$out_dir" && pwd)" ||
  fail "failed to create --out directory: $out_dir"

clk_tck="$(getconf CLK_TCK)" || fail "getconf CLK_TCK failed"
[[ $clk_tck =~ ^[1-9][0-9]*$ ]] || fail "CLK_TCK is not a positive integer: $clk_tck"

run_driver() {
  local port="$1" workload="$2" mode="$3" route="$4" streams="$5" body_bytes="$6"
  local out_path="$7" err_path="$8"
  local -a prefix=()
  local -a dynlibs=(
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so
    --load-dynlib=.lake/packages/sc_tls/.lake/build/lib/libopenssl.so
    --load-dynlib=.lake/packages/sc_tls/.lake/build/lib/libtls_Tls.so
  )
  if [ -n "$client_cpus" ]; then
    prefix+=(taskset -c "$client_cpus")
  fi
  (
    cd packages/transport-leanin || exit 1
    exec timeout --kill-after=5s "${driver_timeout_seconds}s" "${prefix[@]}" \
      lake env lean "${dynlibs[@]}" --run .lake/build/client-http2-nonretaining-bench/Driver.lean \
      --port "$port" --host 127.0.0.1 --scheme http --ca "" \
      --workload "$workload" --mode "$mode" --route "$route" \
      --streams "$streams" --frames "$sse_frames" --frame-bytes "$sse_frame_bytes" \
      --body-bytes "$body_bytes" --chunk-bytes "$chunk_bytes" \
      --interval-ms "$sse_interval_ms" --clkTck "$clk_tck"
  ) >"$out_path" 2>"$err_path"
}

start_peer() {
  local workload="$1" streams="$2" body_bytes="$3" out_path="$4" err_path="$5"
  local -a prefix=()
  if [ -n "$server_cpus" ]; then
    prefix=(taskset -c "$server_cpus")
  fi
  rm -f -- "$out_path" "$err_path"
  "${prefix[@]}" "$peer_bin" --workload "$workload" --streams "$streams" \
    --frames "$sse_frames" --frame-bytes "$sse_frame_bytes" --interval-ms "$sse_interval_ms" \
    --body-bytes "$body_bytes" --chunk-bytes "$chunk_bytes" \
    >"$out_path" 2>"$err_path" &
  peer_pid=$!
  peer_port=""
  local listening=0
  local attempt snapshot
  for ((attempt = 0; attempt < 200; attempt++)); do
    snapshot="$(cat -- "$out_path" 2>/dev/null || true)"
    if [[ $snapshot == *"PORT "* && $snapshot == *"LISTENING"* ]]; then
      peer_port="$(printf '%s\n' "$snapshot" | awk '$1 == "PORT" {print $2; exit}')"
      if [ -n "$peer_port" ]; then
        listening=1
        break
      fi
    fi
    if ! kill -0 "$peer_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ -z "$peer_port" ] || [ "$listening" -ne 1 ]; then
    kill "$peer_pid" 2>/dev/null
    wait "$peer_pid" 2>/dev/null
    peer_pid=""
    fail "peer did not announce a port and LISTENING ($(cat "$err_path" 2>/dev/null))"
  fi
  [[ $peer_port =~ ^[1-9][0-9]*$ ]] || {
    kill "$peer_pid" 2>/dev/null
    wait "$peer_pid" 2>/dev/null
    peer_pid=""
    fail "peer announced an invalid port: $peer_port"
  }
}

stop_peer() {
  if [ -n "$peer_pid" ]; then
    kill "$peer_pid" 2>/dev/null
    wait "$peer_pid" 2>/dev/null
    peer_pid=""
  fi
}

count_accepts() {
  awk '/^peer accept [0-9]+$/ {n++} END {print n+0}' "$1"
}

final_accepts() {
  awk '/^peer accepts [0-9]+$/ {v=$3} END {if (v != "") print v}' "$1"
}

row_value() {
  local line="$1" key="$2"
  printf '%s\n' "$line" | awk -v k="$key" '{
    for (i = 1; i <= NF; i++) {
      if (index($i, k "=") == 1) {
        print substr($i, length(k) + 2)
        exit
      }
    }
  }'
}

run_timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)" || fail "date -u failed"
run_loadavg_before="$(cat /proc/loadavg 2>/dev/null || true)"
run_load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before the run"

for ((round = 1; round <= rounds; round++)); do
  for workload in "${selected_workloads[@]}"; do
    for mode in "${selected_modes[@]}"; do
      for route in "${selected_routes[@]}"; do
        if [ "$route" = "h2c" ]; then driver_route="client-1w-h2c"; else driver_route="client-1w-tls-h2"; fi
        selectors=()
        if [ "$workload" = "sse" ]; then
          for streams in "${selected_sse_streams[@]}"; do
            selectors+=("sse${streams}")
          done
        elif [ "$workload" = "large" ]; then
          for size_mib in "${selected_sizes[@]}"; do
            selectors+=("${size_mib}mib")
          done
        else
          selectors+=("paused")
        fi
        for selector in "${selectors[@]}"; do
          streams=1
          body_bytes=0
          if [ "$workload" = "sse" ]; then
            streams="${selector#sse}"
            body_bytes=0
          elif [ "$workload" = "large" ]; then
            size_mib="${selector%mib}"
            streams=1
            body_bytes=$((size_mib * 1048576))
          else
            streams=2
            body_bytes="$paused_bytes"
          fi

          for ((warm = 0; warm < warmup; warm++)); do
            start_peer "$workload" "$streams" "$body_bytes" \
              "$work_dir/warmup.peer.out" "$work_dir/warmup.peer.err"
            run_driver "$peer_port" "$workload" "$mode" "$driver_route" "$streams" "$body_bytes" \
              "$work_dir/warmup.driver.out" "$work_dir/warmup.driver.err"
            warm_rc=$?
            stop_peer
            if [ "$warm_rc" -ne 0 ]; then
              printf '%s\n' "run-client-http2-nonretaining-bench: warmup driver failed (rc=$warm_rc) for round=$round workload=$workload mode=$mode route=$route selector=$selector" >&2
              cat "$work_dir/warmup.driver.err" >&2 || true
              fail "warmup failed for round=$round workload=$workload mode=$mode route=$route selector=$selector"
            fi
          done

          base="$out_dir_abs/round${round}-${workload}-${mode}-${route}-${selector}"
          peer_out="${base}.peer.out"
          peer_err="${base}.peer.err"
          driver_out="${base}.driver.out"
          driver_err="${base}.driver.err"
          driver_row="${base}.driver.row"
          rm -f -- "$peer_out" "$peer_err" "$driver_out" "$driver_err" "$driver_row"

          start_peer "$workload" "$streams" "$body_bytes" "$peer_out" "$peer_err"
          run_driver "$peer_port" "$workload" "$mode" "$driver_route" "$streams" "$body_bytes" \
            "$driver_out" "$driver_err"
          row_rc=$?
          stop_peer
          if [ "$row_rc" -ne 0 ]; then
            printf '%s\n' "run-client-http2-nonretaining-bench: driver failed (rc=$row_rc) for round=$round workload=$workload mode=$mode route=$route selector=$selector" >&2
            cat "$driver_err" >&2 || true
            fail "driver failed for $base"
          fi
          connections="$(final_accepts "$peer_err")"
          if [ -z "$connections" ]; then
            fail "peer final accept line missing for $base"
          fi
          [[ $connections =~ ^[0-9]+$ ]] ||
            fail "peer final accept line for $base is not an integer: $connections"
          if [ "$connections" -ne 1 ]; then
            fail "peer observed $connections connections on measured pass for $base, expected 1"
          fi
          row_line="$(grep -v '^[[:space:]]*$' "$driver_out" || true)"
          if [ -z "$row_line" ]; then
            fail "driver produced no h2driver row for $base"
          fi
          if [ "$(printf '%s\n' "$row_line" | wc -l)" -ne 1 ]; then
            fail "driver produced more than one h2driver row for $base"
          fi
          case "$row_line" in
          "h2driver workload=$workload mode=$mode route=$driver_route "*) ;;
          *) fail "driver row for $base does not match the expected prefix: $row_line" ;;
          esac
          if [ "$(row_value "$row_line" failed)" != "0" ]; then
            fail "driver row for $base reports failed not zero: $row_line"
          fi
          printf '%s\n' "$row_line" >"$driver_row" ||
            fail "could not write $driver_row"
          rest="${row_line#h2driver }"
          bench_rest=""
          for token in $rest; do
            case "$token" in
            route=*) bench_rest+=" $token connections=$connections" ;;
            completed=* | failed=*) ;;
            *) bench_rest+=" $token" ;;
            esac
          done
          bench_line="h2bench${bench_rest}"
          for field in workload mode route connections streams active_streams paused_streams \
            frames_per_stream total_frames body_bytes_per_stream total_bytes wall_s mib_per_s \
            frames_per_s client_cpu_s cpu_s_per_mib rss_before_kib rss_paused_kib rss_after_kib \
            rss_peak_kib execution chunk_bytes interval_ms; do
            if [ -z "$(row_value "$bench_line" "$field")" ] && [ "$field" != "connections" ]; then
              fail "bench row for $base is missing field $field: $bench_line"
            fi
            case " $bench_rest " in
            *" $field="*) ;;
            *) fail "bench row for $base is missing field $field: $bench_line" ;;
            esac
          done
          case " $bench_rest " in
          *" execution=interpreted "*) ;;
          *) fail "bench row for $base does not report execution=interpreted: $bench_line" ;;
          esac
          printf '%s\n' "$bench_line" >>"$rows_file" ||
            fail "could not append row for $base"
        done
      done
    done
  done
done

run_loadavg_after="$(cat /proc/loadavg 2>/dev/null || true)"
run_load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after the run"

lscpu >"$work_dir/lscpu.txt" 2>/dev/null || true
host_val="$(clean_meta "$(hostname 2>/dev/null || uname -n)")"
kernel_val="$(clean_meta "$(uname -r)")"
arch_val="$(clean_meta "$(uname -m)")"
nproc_val="$(nproc 2>/dev/null)"
[[ $nproc_val =~ ^[1-9][0-9]*$ ]] || fail "nproc is not a positive integer: '$nproc_val'"
cpu_model_val="$(clean_meta "$(lscpu 2>/dev/null | awk -F: '/^Model name:/ {sub(/^[ \t]+/, "", $2); print $2; exit}')")"
lean_version_val="$(clean_meta "$(lean --version 2>&1 | head -n 1)")"
lean_commit_val="$(lean --version 2>&1 | sed -n 's/.*commit \([0-9a-f]\{7,40\}\).*/\1/p' | head -n 1)"
if ! [[ $lean_commit_val =~ ^[0-9a-f]{7,40}$ ]]; then lean_commit_val="unknown"; fi
git_head_val="$(git rev-parse HEAD 2>/dev/null)" || fail "git rev-parse HEAD failed"
[[ $git_head_val =~ ^[0-9a-f]{40}$ ]] || fail "git HEAD is not 40 lowercase hex digits: '$git_head_val'"
leanin_pin_val="$(sed -n 's/.*require leanin from git ".*"@"\([^"]*\)".*/\1/p' \
  packages/transport-leanin/lakefile.lean | head -n 1)"
sc_tls_pin_val="$(sed -n 's/.*require sc_tls from git ".*"@"\([^"]*\)".*/\1/p' \
  packages/transport-leanin/lakefile.lean | head -n 1)"
if [ -z "$leanin_pin_val" ]; then
  fail "could not read the LeanIn pin from packages/transport-leanin/lakefile.lean"
fi
if [ -z "$sc_tls_pin_val" ]; then sc_tls_pin_val="none"; fi
leanin_pin_val="$(clean_meta "$leanin_pin_val")"
sc_tls_pin_val="$(clean_meta "$sc_tls_pin_val")"
script_sha256="$(sha256sum bench/scripts/run-client-http2-nonretaining-bench.sh | awk '{print $1}')" ||
  fail "could not hash the harness script"
driver_sha256="$(sha256sum bench/scripts/client-http2-streaming-driver.lean | awk '{print $1}')" ||
  fail "could not hash the driver template"
peer_sha256="$(sha256sum bench/scripts/http2-streaming-peer.c | awk '{print $1}')" ||
  fail "could not hash the peer source"
if [ -z "$server_cpus" ] && [ -z "$client_cpus" ]; then
  pinning_val="none"
else
  pinning_val="server=${server_cpus:-none}; client=${client_cpus:-none}"
fi
cert_val="none"
cadence_val="re-measure when the HTTP/2 client streaming path, flow-control/transport code, LeanIn pin, or the benchmark driver/peer/script changes"
caveat_val="same-host loopback workstation diagnostic; interpreted Lean driver; process-level RSS/CPU with no allocation or copy counter; bounded SSE frame count and pacing, not a provider-duration session; measured values are recorded, never asserted"

declare -A meta_vals=()
meta_vals[timestamp]="$run_timestamp"
meta_vals[host]="$host_val"
meta_vals[kernel]="$kernel_val"
meta_vals[arch]="$arch_val"
meta_vals[nproc]="$nproc_val"
meta_vals[cpu_model]="$cpu_model_val"
meta_vals[lean_version]="$lean_version_val"
meta_vals[lean_commit]="$lean_commit_val"
meta_vals[git_head]="$git_head_val"
meta_vals[leanin_pin]="$leanin_pin_val"
meta_vals[sc_tls_pin]="$sc_tls_pin_val"
meta_vals[pinning]="$pinning_val"
meta_vals[load_before]="$run_load_before"
meta_vals[load_after]="$run_load_after"
meta_vals[workloads]="$workloads_csv"
meta_vals[modes]="$modes_csv"
meta_vals[routes]="$routes_csv"
meta_vals[sse_streams]="$sse_streams_csv"
meta_vals[sse_frames]="$sse_frames"
meta_vals[sse_frame_bytes]="$sse_frame_bytes"
meta_vals[sse_interval_ms]="$sse_interval_ms"
meta_vals[sizes]="$sizes_csv"
meta_vals[paused_bytes]="$paused_bytes"
meta_vals[chunk_bytes]="$chunk_bytes"
meta_vals[rounds]="$rounds"
meta_vals[warmup]="$warmup"
meta_vals[execution]="interpreted"
meta_vals[certs]="$cert_val"
meta_vals[out_dir]="$out_dir_abs"
meta_vals[script_sha256]="$script_sha256"
meta_vals[driver_sha256]="$driver_sha256"
meta_vals[peer_sha256]="$peer_sha256"
meta_vals[cadence]="$cadence_val"
meta_vals[caveat]="$caveat_val"

meta_keys=(
  timestamp host kernel arch nproc cpu_model lean_version lean_commit git_head
  leanin_pin sc_tls_pin pinning load_before load_after workloads modes routes
  sse_streams sse_frames sse_frame_bytes sse_interval_ms sizes paused_bytes chunk_bytes
  rounds warmup execution certs out_dir script_sha256 driver_sha256 peer_sha256 cadence
  caveat
)
meta_lines=()
for key in "${meta_keys[@]}"; do
  value="${meta_vals[$key]:-}"
  [ -n "$value" ] || fail "metadata value for $key is empty"
  meta_lines+=("h2bmeta $key=$value")
done

metadata_file="$out_dir_abs/metadata.txt"
{
  for meta_line in "${meta_lines[@]}"; do
    printf '%s\n' "$meta_line"
  done
  printf '# raw topology\n'
  printf '# lscpu\n'
  cat "$work_dir/lscpu.txt"
  printf '# loadavg_before %s\n' "$run_loadavg_before"
  printf '# loadavg_after %s\n' "$run_loadavg_after"
  printf '# sha256 script %s\n' "$script_sha256"
  printf '# sha256 driver %s\n' "$driver_sha256"
  printf '# sha256 peer %s\n' "$peer_sha256"
} >"$metadata_file" || fail "could not write $metadata_file"

for meta_line in "${meta_lines[@]}"; do
  printf '%s\n' "$meta_line"
done
cat "$rows_file" || fail "could not read temporary row buffer"

exit 0

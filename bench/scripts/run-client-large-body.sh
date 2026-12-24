#!/usr/bin/env bash
# shellcheck disable=SC2329
# Large-body/blob range benchmark harness for the opt-in non-retaining HTTP/1.1 client
# streaming mode.
#
# Actor: a caller running this script from the repository root through the dev shell. It builds
# `TransportLeanin` once, compiles the loopback peer `bench/scripts/large-body-peer.c` into a
# temporary directory, copies the driver template `bench/scripts/client-large-body-driver.lean`
# into the package build tree, starts one fresh loopback peer per `(mode, route, size)` row,
# runs `--warmup` discard passes and one measured pass per row, and keeps each measured row's
# raw driver stdout/stderr and peer output under `--out`.
#
# Boundary: each peer's announced `PORT`, stdout/stderr and exit status; each driver's one raw
# keyed `clarge` row, stderr and exit status; the raw files written under `--out`; this script's
# stdout and exit status; process-level `/proc/loadavg`. No client, pool or connection private
# state is named and no measured value is asserted.
#
# Routes and construction:
#   * standalone: one worker, one `Standalone`, one HTTP/1.1 `.streaming` stream (1 connection).
#   * client-n2: a two-worker `Client` with `maxConnections := 1`; one stream is pinned on each
#     worker and driven concurrently, so each worker lazily opens its own connection (2
#     connections, 2 streams).
#   * originpool: one worker, one `OriginPool` shared by two `Client`s with
#     `maxConnections := 1`; each client opens one stream on the shared worker entry, run
#     sequentially on that entry (1 connection, 2 streams).
#   Modes: `retain` uses `options := {}` (the default retaining `.streaming` body); `no-retain`
#   uses `options := { retainBody := false }` (empty `await` body with metadata/trailers).
#   Sizes are MiB of response body per stream; the peer serves the body in `--chunk-bytes`
#   sized chunks with a deterministic repeated byte pattern and a chunked trailer block
#   carrying the body bytes, chunk count and additive checksum. The driver performs structural
#   validation without a per-byte scan: exact status/headers, non-empty data pieces whose sizes
#   sum to the requested body size with first/middle/last byte samples against the deterministic
#   pattern, exact trailers (body bytes, protocol chunk count and formula checksum), `.end`, a
#   following `.ok none`, and the terminal `await` body size/endpoints (full body for retain,
#   empty body for no-retain). Byte-exact delivery is pinned by the behavior contract.
#
# Scheduling: one fresh peer per row; `--warmup N` discard passes then one measured pass per
# row. Rows run rounds, then modes, routes and sizes in the declared order.
#
# Stdout schema: only the following lines are printed on stdout:
#   1. `clarge-meta <key>=<value>` lines first, in the fixed key order:
#        timestamp host kernel arch nproc cpu_model lean_version lean_commit git_head
#        leanin_pin pinning load_before load_after sizes routes modes chunk_bytes warmup
#        execution out_dir cadence caveat
#      The same header lines and raw topology/sha256/load notes are written to
#      `<out>/metadata.txt`.
#   2. per round and row, one `clarge` row printed by the driver, with keys in order:
#        mode route body_bytes chunks completed failed wall_s mib_per_s client_cpu_s
#        cpu_s_per_mib rss_before_kib rss_after_kib rss_peak_kib execution chunk_bytes
#        streams per_stream_bytes
#      `body_bytes` and `chunks` are totals across the route's `streams` streams;
#      `per_stream_bytes` is the requested body size per stream.
#   Raw per-run files are kept under `--out` as
#     `<out>/round<r>-<mode>-<route>-<sizemib>mib.{row,err,peer.out,peer.err}`.
#
# CPU and memory are process-level observations from the driver process: `client_cpu_s` from
# `/proc/self/stat` utime+stime over the measured stream window, `rss_before_kib`/`rss_after_kib`
# from `/proc/self/status` `VmRSS`, and `rss_peak_kib` from `VmHWM`. Execution is the interpreted
# Lean driver (`execution=interpreted`).
#
# Pinning: `--server-cpus`/`--client-cpus` prefix the peer/driver commands with
# `taskset -c <list>`; metadata `pinning` is `none` when both are unset, otherwise
# `server=<taskset -c LIST|none>; client=<taskset -c LIST|none>`.
#
# Driver template: `bench/scripts/client-large-body-driver.lean` is copied to
# `packages/transport-leanin/.lake/build/client-large-body/Driver.lean` and that dedicated
# directory is removed on EXIT/INT/TERM. The compiled peer and temporary capture files live
# under one temporary directory removed by the same trap. Raw run files under `--out` are kept
# (the default `bench/results/client-large-body` is gitignored by `bench/.gitignore`).
#
# Options:
#   --sizes LIST            comma-separated body sizes in MiB (default 1,4,16)
#   --routes LIST           comma-separated route subset of standalone,client-n2,originpool
#   --modes LIST            comma-separated mode subset of retain,no-retain
#   --chunk-bytes N         chunk size in bytes (default 32768; must divide every size)
#   --rounds N              rounds to run (positive integer, default 1)
#   --warmup N              discard warmup passes per row (non-negative integer, default 1)
#   --out DIR               raw output directory (default bench/results/client-large-body)
#   --server-cpus LIST      pin the peer with `taskset -c LIST`
#   --client-cpus LIST      pin the driver with `taskset -c LIST`
#   -h, --help              print this usage and exit
set -u

declared_sizes=(1 4 16)
declared_routes=(standalone client-n2 originpool)
declared_modes=(retain no-retain)
driver_timeout_seconds=600

sizes_arg="1,4,16"
routes_arg="standalone,client-n2,originpool"
modes_arg="retain,no-retain"
chunk_bytes=32768
rounds=1
warmup=1
out_dir="bench/results/client-large-body"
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
    'usage: bash bench/scripts/run-client-large-body.sh [options]' \
    '  --sizes LIST            body sizes in MiB, comma-separated (default 1,4,16)' \
    '  --routes LIST           standalone,client-n2,originpool subset (default all)' \
    '  --modes LIST            retain,no-retain subset (default both)' \
    '  --chunk-bytes N         chunk size in bytes (default 32768)' \
    '  --rounds N              rounds to run (positive integer, default 1)' \
    '  --warmup N              discard warmup passes per row (default 1)' \
    '  --out DIR               raw output directory (default bench/results/client-large-body)' \
    '  --server-cpus LIST      pin the peer with taskset -c LIST' \
    '  --client-cpus LIST      pin the driver with taskset -c LIST' \
    '  -h, --help              print this usage and exit'
}

fail() {
  printf 'run-client-large-body: %s\n' "$*" >&2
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
  --sizes)
    [ "$#" -ge 2 ] || fail "--sizes requires a value"
    sizes_arg="$2"
    shift 2
    ;;
  --routes)
    [ "$#" -ge 2 ] || fail "--routes requires a value"
    routes_arg="$2"
    shift 2
    ;;
  --modes)
    [ "$#" -ge 2 ] || fail "--modes requires a value"
    modes_arg="$2"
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

# Validate sizes: comma-separated positive integers (MiB).
[ -n "$sizes_arg" ] || fail "--sizes must not be empty"
selected_sizes=()
IFS=',' read -r -a size_parts <<<"$sizes_arg"
for part in "${size_parts[@]}"; do
  [ -n "$part" ] || fail "--sizes has an empty entry: $sizes_arg"
  validate_positive_int "--sizes" "$part"
  if in_list "$part" "${selected_sizes[@]}"; then
    fail "--sizes lists a duplicate size: $part"
  fi
  selected_sizes+=("$part")
done

validate_name_list "routes" "$routes_arg" "${declared_routes[@]}"
validate_name_list "modes" "$modes_arg" "${declared_modes[@]}"

selected_routes=()
for candidate in "${declared_routes[@]}"; do
  if csv_has "$routes_arg" "$candidate"; then selected_routes+=("$candidate"); fi
done
selected_modes=()
for candidate in "${declared_modes[@]}"; do
  if csv_has "$modes_arg" "$candidate"; then selected_modes+=("$candidate"); fi
done
sizes_csv="$(
  IFS=,
  printf '%s' "${selected_sizes[*]}"
)"
routes_csv="$(
  IFS=,
  printf '%s' "${selected_routes[*]}"
)"
modes_csv="$(
  IFS=,
  printf '%s' "${selected_modes[*]}"
)"

for size_mib in "${selected_sizes[@]}"; do
  body_bytes=$((size_mib * 1048576))
  if [ $((body_bytes % chunk_bytes)) -ne 0 ]; then
    fail "size ${size_mib} MiB (${body_bytes} bytes) is not divisible by --chunk-bytes ${chunk_bytes}"
  fi
done

if [ -n "$server_cpus" ] || [ -n "$client_cpus" ]; then
  command -v taskset >/dev/null 2>&1 || fail "taskset is required when --server-cpus or --client-cpus is set"
fi

[ -f packages/transport-leanin/lakefile.lean ] ||
  fail "run from the repository root (packages/transport-leanin/lakefile.lean not found)"
[ -f bench/scripts/large-body-peer.c ] || fail "missing bench/scripts/large-body-peer.c"
[ -f bench/scripts/client-large-body-driver.lean ] ||
  fail "missing bench/scripts/client-large-body-driver.lean"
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

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/run-client-large-body.XXXXXX")" ||
  fail "could not create a temporary directory"
work_dir="$(cd "$work_dir" && pwd)" || fail "could not resolve the temporary directory"
rows_file="$work_dir/rows.out"
: >"$rows_file" || fail "could not create temporary row buffer"
peer_bin="$work_dir/large-body-peer"

cc -O2 -std=c11 -Wall -Wextra -pthread -o "$peer_bin" \
  bench/scripts/large-body-peer.c >&2 ||
  fail "could not compile large-body-peer.c"

(cd packages/transport-leanin && lake build TransportLeanin) >&2 ||
  fail "failed to build TransportLeanin"

driver_dir="packages/transport-leanin/.lake/build/client-large-body"
mkdir -p "$driver_dir" || fail "could not create $driver_dir"
cp bench/scripts/client-large-body-driver.lean "$driver_dir/Driver.lean" ||
  fail "could not copy the driver template"

out_dir_abs="$(mkdir -p "$out_dir" && cd "$out_dir" && pwd)" ||
  fail "failed to create --out directory: $out_dir"

clk_tck="$(getconf CLK_TCK)" || fail "getconf CLK_TCK failed"
[[ $clk_tck =~ ^[1-9][0-9]*$ ]] || fail "CLK_TCK is not a positive integer: $clk_tck"

run_driver() {
  local port="$1" mode="$2" route="$3" body_bytes="$4" out_path="$5" err_path="$6"
  local -a prefix=()
  local -a dynlibs=(
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so
  )
  if [ -n "$client_cpus" ]; then
    prefix+=(taskset -c "$client_cpus")
  fi
  (
    cd packages/transport-leanin || exit 1
    exec timeout --kill-after=5s "${driver_timeout_seconds}s" "${prefix[@]}" \
      lake env lean "${dynlibs[@]}" --run .lake/build/client-large-body/Driver.lean \
      --port "$port" --mode "$mode" --route "$route" --body-bytes "$body_bytes" \
      --chunk-bytes "$chunk_bytes" --clk-tck "$clk_tck"
  ) >"$out_path" 2>"$err_path"
}

run_timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)" || fail "date -u failed"
run_loadavg_before="$(cat /proc/loadavg 2>/dev/null || true)"
run_load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before the run"

server_prefix=()
if [ -n "$server_cpus" ]; then
  server_prefix=(taskset -c "$server_cpus")
fi

for ((round = 1; round <= rounds; round++)); do
  for mode in "${selected_modes[@]}"; do
    for route in "${selected_routes[@]}"; do
      for size_mib in "${selected_sizes[@]}"; do
        body_bytes=$((size_mib * 1048576))
        base="$out_dir_abs/round${round}-${mode}-${route}-${size_mib}mib"
        peer_out="${base}.peer.out"
        peer_err="${base}.peer.err"
        row_out="${base}.row"
        row_err="${base}.err"
        "${server_prefix[@]}" "$peer_bin" "$body_bytes" "$chunk_bytes" \
          >"$peer_out" 2>"$peer_err" &
        peer_pid=$!
        port=""
        for ((attempt = 0; attempt < 200; attempt++)); do
          if [ -s "$peer_out" ]; then
            port="$(awk '/^PORT / {print $2; exit}' "$peer_out")"
            if [ -n "$port" ]; then break; fi
          fi
          if ! kill -0 "$peer_pid" 2>/dev/null; then break; fi
          sleep 0.05
        done
        if [ -z "$port" ]; then
          kill "$peer_pid" 2>/dev/null
          wait "$peer_pid" 2>/dev/null
          peer_pid=""
          fail "peer did not announce a port for $base ($(cat "$peer_err" 2>/dev/null))"
        fi
        [[ $port =~ ^[1-9][0-9]*$ ]] || {
          kill "$peer_pid" 2>/dev/null
          wait "$peer_pid" 2>/dev/null
          peer_pid=""
          fail "peer announced an invalid port for $base: $port"
        }

        for ((warm = 0; warm < warmup; warm++)); do
          run_driver "$port" "$mode" "$route" "$body_bytes" \
            "$work_dir/warmup.out" "$work_dir/warmup.err"
          warm_rc=$?
          if [ "$warm_rc" -ne 0 ]; then
            kill "$peer_pid" 2>/dev/null
            wait "$peer_pid" 2>/dev/null
            peer_pid=""
            printf '%s\n' "run-client-large-body: warmup driver failed (rc=$warm_rc) for round=$round mode=$mode route=$route size_mib=$size_mib" >&2
            cat "$work_dir/warmup.err" >&2 || true
            fail "warmup failed for $base"
          fi
        done

        run_driver "$port" "$mode" "$route" "$body_bytes" "$row_out" "$row_err"
        row_rc=$?
        kill "$peer_pid" 2>/dev/null
        wait "$peer_pid" 2>/dev/null
        peer_pid=""
        if [ "$row_rc" -ne 0 ]; then
          printf '%s\n' "run-client-large-body: driver failed (rc=$row_rc) for round=$round mode=$mode route=$route size_mib=$size_mib" >&2
          cat "$row_err" >&2 || true
          fail "driver failed for $base"
        fi
        row_line="$(grep -v '^[[:space:]]*$' "$row_out" || true)"
        if [ -z "$row_line" ]; then
          fail "driver produced no clarge row for $base"
        fi
        if [ "$(printf '%s\n' "$row_line" | wc -l)" -ne 1 ]; then
          fail "driver produced more than one clarge row for $base"
        fi
        case "$row_line" in
        "clarge mode=$mode route=$route "*) ;;
        *) fail "driver row for $base does not start with 'clarge mode=$mode route=$route': $row_line" ;;
        esac
        printf '%s\n' "$row_line" >>"$rows_file" || fail "could not append row for $base"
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
if [ -z "$leanin_pin_val" ]; then
  fail "could not read the LeanIn pin from packages/transport-leanin/lakefile.lean"
fi
leanin_pin_val="$(clean_meta "$leanin_pin_val")"
if [ -z "$server_cpus" ] && [ -z "$client_cpus" ]; then
  pinning_val="none"
else
  pinning_val="server=${server_cpus:-none};client=${client_cpus:-none}"
fi
cadence_val="re-measure when the client streaming path, LeanIn pin or benchmark driver/peer changes"
caveat_val="same-host loopback client and peer; interpreted Lean driver; process-level RSS/CPU with no allocation counter; local measurements are not canonical reference-instance figures"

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
meta_vals[pinning]="$pinning_val"
meta_vals[load_before]="$run_load_before"
meta_vals[load_after]="$run_load_after"
meta_vals[sizes]="$sizes_csv"
meta_vals[routes]="$routes_csv"
meta_vals[modes]="$modes_csv"
meta_vals[chunk_bytes]="$chunk_bytes"
meta_vals[warmup]="$warmup"
meta_vals[execution]="interpreted"
meta_vals[out_dir]="$out_dir_abs"
meta_vals[cadence]="$cadence_val"
meta_vals[caveat]="$caveat_val"

meta_keys=(
  timestamp host kernel arch nproc cpu_model lean_version lean_commit git_head
  leanin_pin pinning load_before load_after sizes routes modes chunk_bytes warmup
  execution out_dir cadence caveat
)
meta_lines=()
for key in "${meta_keys[@]}"; do
  value="${meta_vals[$key]:-}"
  [ -n "$value" ] || fail "metadata value for $key is empty"
  meta_lines+=("clarge-meta $key=$value")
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
  printf '# sha256 script %s\n' "$(sha256sum bench/scripts/run-client-large-body.sh | awk '{print $1}')"
  printf '# sha256 driver %s\n' "$(sha256sum bench/scripts/client-large-body-driver.lean | awk '{print $1}')"
  printf '# sha256 peer %s\n' "$(sha256sum bench/scripts/large-body-peer.c | awk '{print $1}')"
} >"$metadata_file" || fail "could not write $metadata_file"

for meta_line in "${meta_lines[@]}"; do
  printf '%s\n' "$meta_line"
done
cat "$rows_file" || fail "could not read temporary row buffer"

exit 0

#!/usr/bin/env bash
# shellcheck disable=SC2329
# Focused client-performance harness.
#
# Actor: a caller running this script from the repository root through the dev shell. It
# builds `anchor-hyper`, `TransportLeanin` and `TransportStd` once, copies the owned Lean
# driver templates into the package build directories, starts one fresh `anchor-hyper`
# server peer per job on loopback with FIFO-held stdin, and drives one client invocation per
# job with FIFO-held stdin while sampling process CPU.
#
# Boundary: each peer's announced `PORT`, stdout/stderr and exit status, each client's one
# raw keyed `cperf-client` row and exit status, the raw files written under `--out`, and this
# script's stdout and exit status. No client or server internals are named.
#
# Declared arm order (all 13 by default):
#   lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
#   lean-standalone lean-originpool std-standalone
#   node-h1 node-h2 hyper-h1-single hyper-h1-multi hyper-h2-single hyper-h2-multi
#
# Workloads and construction:
#   * H1 configurable arms (Lean non-std, node-h1, hyper-h1-single/multi): bodyless with the
#     maxConnections default/1/2/4 sweep at offered concurrency 8; small, upload and
#     streaming at concurrency 8; handshake cold/reuse at concurrency == workers; backpressure
#     at maxConnections=1 and concurrency 8.
#   * H1 std-standalone: bodyless (maxConnections=1), small, upload, handshake cold/reuse
#     and backpressure; streaming/duplex/subscription are not applicable to this surface.
#   * H2 arms (Lean non-std, node-h2, hyper-h2-single/multi): m=8; bodyless concurrency sweep
#     1/8/32/64; small and upload at concurrency 8; streaming at 1; duplex and subscription at
#     2; handshake cold/reuse at concurrency == workers; backpressure at 1. The peer is
#     started with `--max-streams 8` for H2 rows. LeanIn H2 backpressure validates a 96 KiB
#     response prefix (past the 64 KiB HTTP/2 window, below the production 1024-frame response
#     cap) and cancels; its raw row and cperf row carry the two suffix keys
#     `backpressure_prefix_bytes=98304 backpressure_cancel=true` last after the
#     LeanIn raw tail keys and the inline cperf tail keys respectively.
#   * Lean arms use pending_limit 64 (>= every offered concurrency) so smoke has `busy=0`.
#     Node and hyper anchors report pending_limit equal to offered concurrency.
#   * `lean-client-nK` has workers=K (H1 connections = K * effective maxConnections, H2
#     connections = K); `lean-standalone` and `lean-originpool` have workers=1 and clients=2
#     for originpool; `std-standalone` has connections=1, max_connections=1, m=1; `node-h1`
#     and `node-h2` are single process (runtime=single, workers=1, declared_workers=1);
#     `hyper-*-single` uses runtime=single, workers=1; `hyper-*-multi` uses runtime=multi
#     with `--tokio-workers 4` (workers=4, declared_workers=4).
#
# Scheduling: jobs are built in declared arm order and per-arm workload order; odd rounds
# run jobs forward and even rounds run the exact reverse. Each raw job writes `$base.row`
# (the raw `cperf-client` row: 22 tokens for std/node/hyper, 31 for LeanIn, 33 with the
# H2-backpressure suffix last for LeanIn H2 backpressure), `$base.peer.out`,
# `$base.peer.err` and `$base.err` under `--out`, where `$base` is
# `$out/round<r>-<arm>-<proto>-<workload>-mc<maxconn>-m<m>-c<concurrency>-<handshake>`.
# Node and hyper clients receive `ANCHOR_METRICS_DIR` pointing at a per-job directory
# under the temporary work directory and write `<pid>.metrics` there before printing the
# row; the harness reads the single metrics file to obtain window/pre-window/total CPU
# and total wall seconds and requires `measure_wall_s` to equal the raw row's `wall_s`.
#
# Stdout schema: only the following lines are printed on stdout:
#   1. `cperf-meta <key>=<value>` lines first, in the fixed key order:
#        timestamp host kernel arch nproc nproc_all cpu_model cpu_governor
#        lscpu_architecture lscpu_cpu_online lscpu_threads_per_core
#        lscpu_cores_per_socket lscpu_sockets lscpu_numa_nodes cpu_online
#        cpus_allowed_list OMP_NUM_THREADS LEAN_NUM_THREADS node_version
#        cargo_version rustc_version hyper_version tokio_version lean_version
#        lean_commit git_head leanin_pin pinning server_cpus client_cpus
#        load_before load_after warmup_seconds measure_seconds rounds arms
#        workloads out_dir headroom_construction caveat
#      The same header lines and the raw lscpu/affinity/loadavg/toolchain output are written
#      to `<out>/metadata.txt`.
#   2. per round and job, one `cperf` row with the 28 legacy core keys then the 12 inline
#      standardized tail keys in this exact order:
#        round arm client runtime protocol workload workers clients connections
#        max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s
#        completed failed busy req_s p50_ns p99_ns client_cpu_s server_cpu_s load_before
#        load_after peer_port total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s
#        client_process_model client_role server_construction server_cpu_construction
#        match_class matched_against diagnostic_reason cpu_construction
#      plus `backpressure_prefix_bytes=98304 backpressure_cancel=true` last after
#      `cpu_construction` on LeanIn H2 backpressure rows.
#   3. immediately after each `cperf` row for `hyper-h1-multi`/`hyper-h2-multi`, one
#      `cperf-headroom` row with the same 40 keys plus `source_arm=hyper-<proto>-multi`
#      last.
#   Raw `cperf-client` rows are never printed on stdout.
#
# CPU and load: `wall_s` is the measured-window wall seconds on every row, and
# `client_cpu_s` equals `window_cpu_s` (CPU consumed inside the measured window) on every
# row; the standardized construction fields are emitted inline on the `cperf` row.
# LeanIn rows report the driver's `window_cpu_s`/`pre_window_cpu_s`/`total_cpu_s`/
# `total_wall_s` with `cpu_construction=client-window-self`; node and hyper rows read the
# same fields from their per-job `ANCHOR_METRICS_DIR` sidecar with
# `cpu_construction=client-window-self`; std-standalone keeps the legacy 21-key raw row and
# reports external process-tree invocation CPU as `window_cpu_s`/`total_cpu_s` with
# `pre_window_cpu_s=0.000`, external spawn-to-row wall as `total_wall_s`, and
# `cpu_construction=std-invocation-proc-tree`. Server CPU is the peer process-tree CPU
# sampled before client start and after the row, recorded with
# `server_cpu_construction=peer-proc-tree-invocation`. `server_construction` is built from
# the peer's `serve-server` line. Per-job `load_before`/`load_after` and the run metadata
# `load_before`/`load_after` record the first field of `/proc/loadavg`.
#
# Pinning: `--server-cpus`/`--client-cpus` prefix the peer/client commands with
# `taskset -c <list>`; metadata `pinning` is `none` when both are unset, otherwise
# `server=<taskset -c LIST|none>; client=<taskset -c LIST|none>`.
#
# Driver templates live at `bench/scripts/client-perf-leanin-driver.lean` and
# `bench/scripts/client-perf-std-driver.lean`; they are copied into
# `packages/transport-leanin/.lake/build/client-perf/Driver.lean` and
# `packages/transport-std/.lake/build/client-perf/Driver.lean` and removed on EXIT/INT/TERM.
# Temporary FIFOs and capture files live under one temporary directory removed by the same
# trap. Raw row, client error and peer output files are kept under `--out`.
#
# Options:
#   --rounds N              rounds to run (positive integer, default 3)
#   --warmup-seconds S      same-process discard warmup seconds (default 2)
#   --measure-seconds S     measured window seconds (default 5)
#   --out DIR               raw output directory (default bench/results/client-perf)
#   --arms LIST             comma-separated arm subset (default all 13 arms)
#   --workloads LIST        comma-separated workload subset (default all 8)
#   --server-cpus LIST      pin the peer with `taskset -c LIST`
#   --client-cpus LIST      pin the client with `taskset -c LIST`
#   -h, --help              print this usage and exit
set -u

declared_arms=(lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  lean-standalone lean-originpool std-standalone
  node-h1 node-h2 hyper-h1-single hyper-h1-multi hyper-h2-single hyper-h2-multi)
all_workloads=(bodyless small upload streaming duplex subscription handshake backpressure)

rounds=3
warmup_seconds=2
measure_seconds=5
out_dir="bench/results/client-perf"
arms_arg="lean-client-n1,lean-client-n2,lean-client-n4,lean-client-n8,lean-standalone,lean-originpool,std-standalone,node-h1,node-h2,hyper-h1-single,hyper-h1-multi,hyper-h2-single,hyper-h2-multi"
workloads_arg="bodyless,small,upload,streaming,duplex,subscription,handshake,backpressure"
server_cpus=""
client_cpus=""

work_dir=""
server_pid=""
client_pid=""
server_fd_open=0
client_fd_open=0
anchor_bin="bench/anchor-hyper/target/release/anchor-hyper"
out_dir_abs=""
rows_file=""
clk_tck=100
arms_effective_csv=""
workloads_effective_csv=""
expected_warmup3=""
expected_measure3=""
run_timestamp=""
run_load_before=""
run_load_after=""

usage() {
  cat <<'EOF'
usage: bash bench/scripts/run-client-perf.sh [OPTIONS]

Focused client-performance harness. Run from the repository root through the dev shell.
Emits a leading `cperf-meta` block, then one 40-key `cperf` row per scheduled job in
alternating round order, plus a 41-key `cperf-headroom` row after each
`hyper-h1-multi`/`hyper-h2-multi` row. Raw `cperf-client` rows and peer/client logs
are written under `--out`.

Arms:
  lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  lean-standalone lean-originpool std-standalone
  node-h1 node-h2 hyper-h1-single hyper-h1-multi hyper-h2-single hyper-h2-multi

Workloads:
  bodyless small upload streaming duplex subscription handshake backpressure

Options:
  --rounds N            rounds to run (positive integer, default 3)
  --warmup-seconds S    same-process discard warmup seconds (default 2)
  --measure-seconds S   measured window seconds (default 5)
  --out DIR             raw output directory (default bench/results/client-perf)
  --arms LIST           comma-separated arm subset (default all 13 arms)
  --workloads LIST      comma-separated workload subset (default all 8)
  --server-cpus LIST    pin the peer with taskset -c LIST
  --client-cpus LIST    pin the client with taskset -c LIST
  -h, --help            print this usage and exit
EOF
}

fail() {
  printf 'run-client-perf: %s\n' "$*" >&2
  exit 1
}

in_list() {
  local needle="$1" list="$2"
  [[ ",$list," == *",$needle,"* ]]
}

validate_name_list() {
  local label="$1" list="$2"
  shift 2
  local allowed=("$@")
  [ -n "$list" ] || fail "$label must not be empty"
  local -a parts
  IFS=',' read -r -a parts <<<"$list"
  local item ok
  for item in "${parts[@]}"; do
    [ -n "$item" ] || fail "$label contains an empty entry"
    ok=0
    for candidate in "${allowed[@]}"; do
      if [ "$item" = "$candidate" ]; then ok=1; fi
    done
    [ "$ok" -eq 1 ] || fail "unknown $label entry: $item"
  done
}

validate_seconds() {
  local flag="$1" value="$2" positive="$3"
  if ! [[ $value =~ ^[0-9]+([.][0-9]{1,3})?$ ]]; then
    fail "$flag expects seconds, got: $value"
  fi
  if [ "$positive" = yes ]; then
    if ! awk -v v="$value" 'BEGIN { exit !(v + 0 > 0) }'; then
      fail "$flag must be positive, got: $value"
    fi
  fi
}

validate_cpu_list() {
  local flag="$1" value="$2"
  if ! [[ $value =~ ^[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*$ ]]; then
    fail "$flag expects a CPU list such as 0-3 or 0,2, got: $value"
  fi
}

three_decimal() {
  awk -v v="$1" 'BEGIN { printf "%.3f", v + 0 }'
}

now_uptime_seconds() {
  local value
  value="$(awk '{print $1}' /proc/uptime 2>/dev/null)"
  [[ $value =~ ^[0-9]+([.][0-9]+)?$ ]] || return 1
  printf '%s' "$value"
}

loadavg_one() {
  local value
  value="$(awk '{print $1}' /proc/loadavg 2>/dev/null)"
  [[ $value =~ ^[0-9]+([.][0-9]+)?$ ]] || return 1
  printf '%s' "$value"
}

proc_tree_ticks() {
  local root="$1"
  # `/proc/<pid>/stat` entries vanish as short-lived processes exit; feeding them through
  # `cat` lets a vanished entry be skipped instead of aborting the whole scan.
  # shellcheck disable=SC2002
  cat /proc/[0-9]*/stat 2>/dev/null | awk -v root="$root" '
    {
      line = $0
      pid = $1
      sub(/^.*\) /, "", line)
      n = split(line, f, " ")
      if (n < 13) next
      ppid[pid] = f[2] + 0
      ticks[pid] = (f[12] + f[13]) + 0
      seen[pid] = 1
    }
    END {
      total = 0
      roots = root + 0
      for (p in seen) {
        cur = p + 0
        hops = 0
        while (cur > 0 && hops < 64) {
          if (cur == roots) {
            total += ticks[p]
            break
          }
          if (!(cur in ppid)) break
          cur = ppid[cur]
          hops++
        }
      }
      printf "%d\n", total
    }
  '
}

clean_meta() {
  local value="$1"
  value="${value//$'\n'/ }"
  value="${value//$'\r'/ }"
  value="$(printf '%s' "$value" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')"
  if [ -z "$value" ]; then value="unknown"; fi
  printf '%s' "$value"
}

pending_for() {
  local arm="$1" conc="$2"
  case "$arm" in
  node-* | hyper-*) printf '%s' "$conc" ;;
  *) printf '64' ;;
  esac
}

arm_expected_connections() {
  local arm="$1" proto="$2" maxconn="$3" workers="$4"
  local eff=1
  if [ "$maxconn" != default ]; then eff="$maxconn"; fi
  case "$arm" in
  std-standalone) printf '1' ;;
  lean-client-n1 | lean-client-n2 | lean-client-n4 | lean-client-n8)
    if [ "$proto" = h1 ]; then printf '%s' "$((workers * eff))"; else printf '%s' "$workers"; fi
    ;;
  lean-standalone | lean-originpool)
    if [ "$proto" = h1 ]; then printf '%s' "$eff"; else printf '1'; fi
    ;;
  node-h1 | hyper-h1-single | hyper-h1-multi) printf '%s' "$eff" ;;
  node-h2 | hyper-h2-single | hyper-h2-multi) printf '1' ;;
  esac
}

while [ "$#" -gt 0 ]; do
  case "$1" in
  -h | --help)
    usage
    exit 0
    ;;
  --rounds)
    [ "$#" -ge 2 ] || fail "--rounds requires a value"
    [[ $2 =~ ^[1-9][0-9]*$ ]] || fail "--rounds expects a positive integer, got: $2"
    rounds="$2"
    shift 2
    ;;
  --warmup-seconds)
    [ "$#" -ge 2 ] || fail "--warmup-seconds requires a value"
    validate_seconds "--warmup-seconds" "$2" no
    warmup_seconds="$2"
    shift 2
    ;;
  --measure-seconds)
    [ "$#" -ge 2 ] || fail "--measure-seconds requires a value"
    validate_seconds "--measure-seconds" "$2" yes
    measure_seconds="$2"
    shift 2
    ;;
  --out)
    [ "$#" -ge 2 ] || fail "--out requires a value"
    [ -n "$2" ] || fail "--out must not be empty"
    out_dir="$2"
    shift 2
    ;;
  --arms)
    [ "$#" -ge 2 ] || fail "--arms requires a value"
    arms_arg="$2"
    shift 2
    ;;
  --workloads)
    [ "$#" -ge 2 ] || fail "--workloads requires a value"
    workloads_arg="$2"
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

validate_name_list "arm" "$arms_arg" "${declared_arms[@]}"
validate_name_list "workload" "$workloads_arg" "${all_workloads[@]}"

selected_arms=()
for candidate in "${declared_arms[@]}"; do
  if in_list "$candidate" "$arms_arg"; then selected_arms+=("$candidate"); fi
done
selected_workloads=()
for candidate in "${all_workloads[@]}"; do
  if in_list "$candidate" "$workloads_arg"; then selected_workloads+=("$candidate"); fi
done
arms_effective_csv="$(
  IFS=,
  printf '%s' "${selected_arms[*]}"
)"
workloads_effective_csv="$(
  IFS=,
  printf '%s' "${selected_workloads[*]}"
)"
expected_warmup3="$(three_decimal "$warmup_seconds")"
expected_measure3="$(three_decimal "$measure_seconds")"

jobs=()

add_job() {
  # arm|protocol|workload|server_workload|workers|max_connections|m|concurrency|handshake|pending_limit|clients
  jobs+=("$1|$2|$3|$4|$5|$6|$7|$8|$9|${10}|${11}")
}

is_workload_selected() {
  in_list "$1" "$workloads_arg"
}

add_protocol_jobs() {
  local arm="$1" proto="$2" workers="$3" clients="$4"
  local wl pending hs
  if [ "$proto" = h1 ]; then
    if is_workload_selected bodyless; then
      for wl in default 1 2 4; do
        pending="$(pending_for "$arm" 8)"
        add_job "$arm" h1 bodyless bodyless "$workers" "$wl" 1 8 none "$pending" "$clients"
      done
    fi
    if is_workload_selected small; then
      pending="$(pending_for "$arm" 8)"
      add_job "$arm" h1 small small "$workers" default 1 8 none "$pending" "$clients"
    fi
    if is_workload_selected upload; then
      pending="$(pending_for "$arm" 8)"
      add_job "$arm" h1 upload upload "$workers" default 1 8 none "$pending" "$clients"
    fi
    if is_workload_selected streaming; then
      pending="$(pending_for "$arm" 8)"
      add_job "$arm" h1 streaming streaming "$workers" default 1 8 none "$pending" "$clients"
    fi
    if is_workload_selected handshake; then
      for hs in cold reuse; do
        pending="$(pending_for "$arm" "$workers")"
        add_job "$arm" h1 handshake bodyless "$workers" default 1 "$workers" "$hs" "$pending" "$clients"
      done
    fi
    if is_workload_selected backpressure; then
      pending="$(pending_for "$arm" 8)"
      add_job "$arm" h1 backpressure backpressure "$workers" 1 1 8 none "$pending" "$clients"
    fi
    return 0
  fi

  if is_workload_selected bodyless; then
    for wl in 1 8 32 64; do
      pending="$(pending_for "$arm" "$wl")"
      add_job "$arm" h2 bodyless bodyless "$workers" default 8 "$wl" none "$pending" "$clients"
    done
  fi
  if is_workload_selected small; then
    pending="$(pending_for "$arm" 8)"
    add_job "$arm" h2 small small "$workers" default 8 8 none "$pending" "$clients"
  fi
  if is_workload_selected upload; then
    pending="$(pending_for "$arm" 8)"
    add_job "$arm" h2 upload upload "$workers" default 8 8 none "$pending" "$clients"
  fi
  if is_workload_selected streaming; then
    pending="$(pending_for "$arm" 1)"
    add_job "$arm" h2 streaming streaming "$workers" default 8 1 none "$pending" "$clients"
  fi
  if is_workload_selected duplex; then
    pending="$(pending_for "$arm" 2)"
    add_job "$arm" h2 duplex duplex "$workers" default 8 2 none "$pending" "$clients"
  fi
  if is_workload_selected subscription; then
    pending="$(pending_for "$arm" 2)"
    add_job "$arm" h2 subscription subscription "$workers" default 8 2 none "$pending" "$clients"
  fi
  if is_workload_selected handshake; then
    for hs in cold reuse; do
      pending="$(pending_for "$arm" "$workers")"
      add_job "$arm" h2 handshake bodyless "$workers" default 8 "$workers" "$hs" "$pending" "$clients"
    done
  fi
  if is_workload_selected backpressure; then
    pending="$(pending_for "$arm" 1)"
    add_job "$arm" h2 backpressure backpressure "$workers" default 8 1 none "$pending" "$clients"
  fi
}

build_jobs() {
  local arm workers clients
  for arm in "${declared_arms[@]}"; do
    in_list "$arm" "$arms_arg" || continue
    if [ "$arm" = "std-standalone" ]; then
      if is_workload_selected bodyless; then
        add_job "$arm" h1 bodyless bodyless 1 1 1 8 none 64 1
      fi
      if is_workload_selected small; then
        add_job "$arm" h1 small small 1 1 1 8 none 64 1
      fi
      if is_workload_selected upload; then
        add_job "$arm" h1 upload upload 1 1 1 8 none 64 1
      fi
      if is_workload_selected handshake; then
        add_job "$arm" h1 handshake bodyless 1 1 1 1 cold 64 1
        add_job "$arm" h1 handshake bodyless 1 1 1 1 reuse 64 1
      fi
      if is_workload_selected backpressure; then
        add_job "$arm" h1 backpressure backpressure 1 1 1 8 none 64 1
      fi
      continue
    fi
    case "$arm" in
    lean-client-n1) workers=1 ;;
    lean-client-n2) workers=2 ;;
    lean-client-n4) workers=4 ;;
    lean-client-n8) workers=8 ;;
    lean-standalone | lean-originpool | node-h1 | node-h2 | hyper-h1-single | hyper-h2-single)
      workers=1
      ;;
    hyper-h1-multi | hyper-h2-multi) workers=4 ;;
    *) continue ;;
    esac
    clients=1
    if [ "$arm" = "lean-originpool" ]; then clients=2; fi
    case "$arm" in
    node-h1 | hyper-h1-single | hyper-h1-multi)
      add_protocol_jobs "$arm" h1 "$workers" "$clients"
      ;;
    node-h2 | hyper-h2-single | hyper-h2-multi)
      add_protocol_jobs "$arm" h2 "$workers" "$clients"
      ;;
    *)
      add_protocol_jobs "$arm" h1 "$workers" "$clients"
      add_protocol_jobs "$arm" h2 "$workers" "$clients"
      ;;
    esac
  done
}

build_jobs
if [ "${#jobs[@]}" -eq 0 ]; then
  fail "no applicable arm/workload rows resolved from the requested selection"
fi

if [ -n "$server_cpus" ] || [ -n "$client_cpus" ]; then
  command -v taskset >/dev/null 2>&1 || fail "taskset is required when --server-cpus or --client-cpus is set"
fi

[ -f bench/lakefile.lean ] && [ -f packages/transport-leanin/lakefile.lean ] &&
  [ -f packages/transport-std/lakefile.lean ] ||
  fail "run from the repository root (bench or package lakefiles not found)"
[ -f bench/scripts/client-perf-leanin-driver.lean ] ||
  fail "missing bench/scripts/client-perf-leanin-driver.lean"
[ -f bench/scripts/client-perf-std-driver.lean ] ||
  fail "missing bench/scripts/client-perf-std-driver.lean"
[ -f bench/anchor-node/client.mjs ] || fail "missing bench/anchor-node/client.mjs"
for tool in lake lean git timeout mkfifo sed awk cargo rustc node getconf nproc hostname date uname; do
  command -v "$tool" >/dev/null 2>&1 || fail "required tool not found: $tool"
done

cleanup() {
  set +e
  if [ -n "$client_pid" ]; then
    kill "$client_pid" 2>/dev/null
    wait "$client_pid" 2>/dev/null
    client_pid=""
  fi
  if [ -n "$server_pid" ]; then
    kill "$server_pid" 2>/dev/null
    wait "$server_pid" 2>/dev/null
    server_pid=""
  fi
  if [ "$client_fd_open" -eq 1 ]; then
    exec 4>&-
    client_fd_open=0
  fi
  if [ "$server_fd_open" -eq 1 ]; then
    exec 3>&-
    server_fd_open=0
  fi
  if [ -n "$work_dir" ]; then
    rm -rf "$work_dir"
  fi
  rm -rf packages/transport-leanin/.lake/build/client-perf \
    packages/transport-std/.lake/build/client-perf
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

cargo build --release --manifest-path bench/anchor-hyper/Cargo.toml >&2 ||
  fail "failed to build bench/anchor-hyper release binary"
[ -x "$anchor_bin" ] || fail "anchor-hyper binary missing at $anchor_bin"

(cd packages/transport-leanin && lake build TransportLeanin) >&2 ||
  fail "failed to build TransportLeanin"
(cd packages/transport-std && lake build TransportStd) >&2 ||
  fail "failed to build TransportStd"

mkdir -p packages/transport-leanin/.lake/build/client-perf \
  packages/transport-std/.lake/build/client-perf ||
  fail "failed to create driver build directories"
cp bench/scripts/client-perf-leanin-driver.lean \
  packages/transport-leanin/.lake/build/client-perf/Driver.lean ||
  fail "failed to copy Leanin driver template"
cp bench/scripts/client-perf-std-driver.lean \
  packages/transport-std/.lake/build/client-perf/Driver.lean ||
  fail "failed to copy TransportStd driver template"

mkdir -p "$out_dir" || fail "failed to create --out directory: $out_dir"
out_dir_abs="$(cd "$out_dir" && pwd)"
work_dir="$(mktemp -d)" || fail "failed to create temporary directory"
rows_file="$work_dir/rows.out"
: >"$rows_file" || fail "failed to create temporary row buffer"

clk_tck="$(getconf CLK_TCK)" || fail "getconf CLK_TCK failed"
[[ $clk_tck =~ ^[1-9][0-9]*$ ]] || fail "CLK_TCK is not a positive integer: $clk_tck"

leanin_dynlibs=(
  --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so
)

wait_for_exit() {
  local pid="$1" ticks="$2" i=0
  while [ "$i" -lt "$ticks" ]; do
    kill -0 "$pid" 2>/dev/null || return 0
    sleep 0.05
    i=$((i + 1))
  done
  return 1
}

row_fail() {
  local base_path="$1"
  shift
  printf 'run-client-perf: %s: raw row invalid: %s\n' "$base_path" "$*" >&2
}

read_anchor_metrics() {
  local metrics_dir="$1" label="$2"
  local -a files=()
  local file
  if [ -n "$metrics_dir" ] && [ -d "$metrics_dir" ]; then
    while IFS= read -r file; do files+=("$file"); done < <(
      find "$metrics_dir" -maxdepth 1 -type f -name '*.metrics' 2>/dev/null | LC_ALL=C sort
    )
  fi
  if [ "${#files[@]}" -ne 1 ]; then
    row_fail "$label" "expected one anchor metrics file in ${metrics_dir:-<unset>}, got ${#files[@]}"
    return 1
  fi
  declare -A metrics=()
  local line key value
  while IFS= read -r line || [ -n "$line" ]; do
    if ! [[ $line =~ ^([a-z_]+)=([0-9]+\.[0-9]{3})$ ]]; then
      row_fail "$label" "malformed anchor metrics line: '$line'"
      return 1
    fi
    key="${BASH_REMATCH[1]}"
    value="${BASH_REMATCH[2]}"
    if [ -n "${metrics[$key]+x}" ]; then
      row_fail "$label" "duplicate anchor metrics key: $key"
      return 1
    fi
    metrics[$key]="$value"
  done <"${files[0]}"
  for key in window_cpu_s pre_window_cpu_s total_cpu_s total_wall_s measure_wall_s; do
    if [ -z "${metrics[$key]:-}" ]; then
      row_fail "$label" "anchor metrics missing $key"
      return 1
    fi
  done
  if [ "${#metrics[@]}" -ne 5 ]; then
    row_fail "$label" "anchor metrics contains unexpected keys"
    return 1
  fi
  MC_WINDOW_CPU_S="${metrics[window_cpu_s]}"
  MC_PRE_WINDOW_CPU_S="${metrics[pre_window_cpu_s]}"
  MC_TOTAL_CPU_S="${metrics[total_cpu_s]}"
  MC_TOTAL_WALL_S="${metrics[total_wall_s]}"
  MC_MEASURE_WALL_S="${metrics[measure_wall_s]}"
}

validate_and_append_row() {
  local round="$1" spec="$2" base="$3" port="$4"
  local client_cpu_s="$5" server_cpu_s="$6" load_before="$7" load_after="$8"
  local server_construction="$9" ext_total_wall_s="${10}" metrics_dir="${11}"
  local arm proto workload server_wl workers maxconn m concurrency handshake pending clients
  IFS='|' read -r arm proto workload server_wl workers maxconn m concurrency handshake pending clients <<<"$spec"
  local row_file="$base.row"

  local -a raw_lines=()
  if ! mapfile -t raw_lines <"$row_file" 2>/dev/null; then
    row_fail "$base" "could not read $row_file"
    return 1
  fi
  if [ "${#raw_lines[@]}" -ne 1 ]; then
    row_fail "$base" "expected exactly one cperf-client row line, got ${#raw_lines[@]}"
    return 1
  fi
  local row="${raw_lines[0]}"
  if [[ $row != cperf-client\ * ]]; then
    row_fail "$base" "line does not start with 'cperf-client ': '$row'"
    return 1
  fi
  local -a tokens=()
  read -r -a tokens <<<"$row"
  local joined="${tokens[*]}"
  if [ "$row" != "$joined" ]; then
    row_fail "$base" "leading, trailing or repeated whitespace"
    return 1
  fi

  local -i is_h2bp=0
  if [ "$proto" = h2 ] && [ "$workload" = backpressure ]; then
    case "$arm" in
    lean-client-n1 | lean-client-n2 | lean-client-n4 | lean-client-n8 | lean-standalone | lean-originpool)
      is_h2bp=1
      ;;
    esac
  fi
  local row_client=""
  if [ "${#tokens[@]}" -ge 2 ] && [[ ${tokens[1]} == client=* ]]; then
    row_client="${tokens[1]#client=}"
  fi
  local -i is_leanin=0
  if [ "$row_client" = "leanin" ]; then is_leanin=1; fi
  local -a raw_keys=(client protocol workload runtime workers declared_workers
    connections max_connections m concurrency pending_limit handshake warmup_s
    measure_s wall_s completed failed busy req_s p50_ns p99_ns)
  if [ "$is_leanin" -eq 1 ]; then
    raw_keys+=(window_cpu_s pre_window_cpu_s total_cpu_s total_wall_s max_ns
      sampler_kind sampler_buckets task_count lane_loops)
  fi
  local expected_tokens=$((1 + ${#raw_keys[@]} + 2 * is_h2bp))
  if [ "${#tokens[@]}" -ne "$expected_tokens" ]; then
    row_fail "$base" "expected $expected_tokens tokens, got ${#tokens[@]}"
    return 1
  fi
  local key_idx token expected_key
  for ((key_idx = 0; key_idx < ${#raw_keys[@]}; key_idx++)); do
    token="${tokens[$((key_idx + 1))]}"
    expected_key="${raw_keys[$key_idx]}"
    if [[ $token != "$expected_key="* ]]; then
      row_fail "$base" "position $((key_idx + 2)) expected $expected_key=<value>, got '$token'"
      return 1
    fi
    if [ -z "${token#*=}" ]; then
      row_fail "$base" "empty value for $expected_key"
      return 1
    fi
  done
  local suffix_idx=$((1 + ${#raw_keys[@]}))
  if [ "$is_h2bp" -eq 1 ]; then
    if [ "${tokens[$suffix_idx]}" != "backpressure_prefix_bytes=98304" ] ||
      [ "${tokens[$((suffix_idx + 1))]}" != "backpressure_cancel=true" ]; then
      row_fail "$base" "LeanIn H2 backpressure suffix keys missing or malformed"
      return 1
    fi
  fi

  local r_client="${tokens[1]#*=}" r_protocol="${tokens[2]#*=}"
  local r_workload="${tokens[3]#*=}" r_runtime="${tokens[4]#*=}"
  local r_workers="${tokens[5]#*=}" r_declared="${tokens[6]#*=}"
  local r_connections="${tokens[7]#*=}" r_maxconn="${tokens[8]#*=}"
  local r_m="${tokens[9]#*=}" r_concurrency="${tokens[10]#*=}"
  local r_pending="${tokens[11]#*=}" r_handshake="${tokens[12]#*=}"
  local r_warmup_s="${tokens[13]#*=}" r_measure_s="${tokens[14]#*=}"
  local r_wall_s="${tokens[15]#*=}" r_completed="${tokens[16]#*=}"
  local r_failed="${tokens[17]#*=}" r_busy="${tokens[18]#*=}"
  local r_req_s="${tokens[19]#*=}" r_p50_ns="${tokens[20]#*=}" r_p99_ns="${tokens[21]#*=}"
  local r_window_cpu_s="" r_pre_cpu_s="" r_total_cpu_s="" r_total_wall_s=""
  local r_max_ns="" r_sampler_kind="" r_sampler_buckets="" r_task_count="" r_lane_loops=""
  if [ "$is_leanin" -eq 1 ]; then
    r_window_cpu_s="${tokens[22]#*=}"
    r_pre_cpu_s="${tokens[23]#*=}"
    r_total_cpu_s="${tokens[24]#*=}"
    r_total_wall_s="${tokens[25]#*=}"
    r_max_ns="${tokens[26]#*=}"
    r_sampler_kind="${tokens[27]#*=}"
    r_sampler_buckets="${tokens[28]#*=}"
    r_task_count="${tokens[29]#*=}"
    r_lane_loops="${tokens[30]#*=}"
  fi

  local field
  for field in r_workers r_declared r_connections r_m r_concurrency r_pending \
    r_completed r_failed r_busy r_p50_ns r_p99_ns; do
    if ! [[ ${!field} =~ ^[0-9]+$ ]]; then
      row_fail "$base" "$field is not an unsigned integer: '${!field}'"
      return 1
    fi
  done
  for field in r_warmup_s r_measure_s r_wall_s r_req_s; do
    if ! [[ ${!field} =~ ^[0-9]+\.[0-9]{3}$ ]]; then
      row_fail "$base" "$field is not a three-decimal number: '${!field}'"
      return 1
    fi
  done
  if [ "$is_leanin" -eq 1 ]; then
    for field in r_window_cpu_s r_pre_cpu_s r_total_cpu_s r_total_wall_s; do
      if ! [[ ${!field} =~ ^[0-9]+\.[0-9]{3}$ ]]; then
        row_fail "$base" "$field is not a three-decimal number: '${!field}'"
        return 1
      fi
    done
    if ! [[ $r_max_ns =~ ^[0-9]+$ ]]; then
      row_fail "$base" "max_ns is not an unsigned integer: '$r_max_ns'"
      return 1
    fi
    for field in r_sampler_buckets r_task_count; do
      if ! [[ ${!field} =~ ^[1-9][0-9]*$ ]]; then
        row_fail "$base" "$field is not a positive integer: '${!field}'"
        return 1
      fi
    done
    if [ "$r_sampler_kind" != "bounded-log-histogram" ]; then
      row_fail "$base" "sampler_kind=$r_sampler_kind expected bounded-log-histogram"
      return 1
    fi
    if ! [[ $r_lane_loops =~ ^[0-9]+:[0-9]+(,[0-9]+:[0-9]+)*$ ]]; then
      row_fail "$base" "lane_loops is malformed: '$r_lane_loops'"
      return 1
    fi
  fi
  if ! [[ $r_maxconn == default || $r_maxconn =~ ^[1-9][0-9]*$ ]]; then
    row_fail "$base" "max_connections is not default or a positive integer: '$r_maxconn'"
    return 1
  fi
  if ! [[ $r_handshake == cold || $r_handshake == reuse || $r_handshake == none ]]; then
    row_fail "$base" "handshake is not cold|reuse|none: '$r_handshake'"
    return 1
  fi
  if [ "$r_completed" -le 0 ]; then
    row_fail "$base" "completed must be > 0: $r_completed"
    return 1
  fi
  if [ "$r_failed" -ne 0 ]; then
    row_fail "$base" "failed must be 0: $r_failed"
    return 1
  fi
  if [ "$r_busy" -ne 0 ]; then
    row_fail "$base" "busy must be 0: $r_busy"
    return 1
  fi
  if [ "$r_p50_ns" -gt "$r_p99_ns" ]; then
    row_fail "$base" "p50_ns > p99_ns: $r_p50_ns > $r_p99_ns"
    return 1
  fi

  local exp_client exp_runtime
  case "$arm" in
  std-standalone)
    exp_client=std
    exp_runtime=std
    ;;
  lean-client-n1 | lean-client-n2 | lean-client-n4 | lean-client-n8 | lean-standalone | lean-originpool)
    exp_client=leanin
    exp_runtime=leanin
    ;;
  node-h1 | node-h2)
    exp_client=node
    exp_runtime=single
    ;;
  hyper-h1-single | hyper-h2-single)
    exp_client=hyper
    exp_runtime=single
    ;;
  hyper-h1-multi | hyper-h2-multi)
    exp_client=hyper
    exp_runtime=multi
    ;;
  *)
    row_fail "$base" "unknown arm $arm"
    return 1
    ;;
  esac
  local exp_connections
  exp_connections="$(arm_expected_connections "$arm" "$proto" "$maxconn" "$workers")"
  local exp_handshake="$handshake"
  if [ "$is_h2bp" -eq 1 ]; then exp_handshake=cold; fi

  if [ "$r_client" != "$exp_client" ]; then
    row_fail "$base" "client=$r_client, expected $exp_client"
    return 1
  fi
  if [ "$r_runtime" != "$exp_runtime" ]; then
    row_fail "$base" "runtime=$r_runtime, expected $exp_runtime"
    return 1
  fi
  if [ "$r_protocol" != "$proto" ]; then
    row_fail "$base" "protocol=$r_protocol, expected $proto"
    return 1
  fi
  if [ "$r_workload" != "$workload" ]; then
    row_fail "$base" "workload=$r_workload, expected $workload"
    return 1
  fi
  if [ "$r_workers" != "$workers" ]; then
    row_fail "$base" "workers=$r_workers, expected $workers"
    return 1
  fi
  if [ "$r_declared" != "$workers" ]; then
    row_fail "$base" "declared_workers=$r_declared, expected $workers"
    return 1
  fi
  if [ "$r_connections" != "$exp_connections" ]; then
    row_fail "$base" "connections=$r_connections, expected $exp_connections"
    return 1
  fi
  if [ "$r_maxconn" != "$maxconn" ]; then
    row_fail "$base" "max_connections=$r_maxconn, expected $maxconn"
    return 1
  fi
  if [ "$r_m" != "$m" ]; then
    row_fail "$base" "m=$r_m, expected $m"
    return 1
  fi
  if [ "$r_concurrency" != "$concurrency" ]; then
    row_fail "$base" "concurrency=$r_concurrency, expected $concurrency"
    return 1
  fi
  if [ "$r_pending" != "$pending" ]; then
    row_fail "$base" "pending_limit=$r_pending, expected $pending"
    return 1
  fi
  if [ "$r_handshake" != "$exp_handshake" ]; then
    row_fail "$base" "handshake=$r_handshake, expected $exp_handshake"
    return 1
  fi
  if [ "$r_warmup_s" != "$expected_warmup3" ]; then
    row_fail "$base" "warmup_s=$r_warmup_s, expected $expected_warmup3"
    return 1
  fi
  if [ "$r_measure_s" != "$expected_measure3" ]; then
    row_fail "$base" "measure_s=$r_measure_s, expected $expected_measure3"
    return 1
  fi

  local window_cpu_s="" pre_window_cpu_s="" total_cpu_s="" total_wall_s=""
  local cpu_construction=""
  case "$exp_client" in
  leanin)
    window_cpu_s="$r_window_cpu_s"
    pre_window_cpu_s="$r_pre_cpu_s"
    total_cpu_s="$r_total_cpu_s"
    total_wall_s="$r_total_wall_s"
    cpu_construction="client-window-self"
    ;;
  std)
    window_cpu_s="$client_cpu_s"
    pre_window_cpu_s="0.000"
    total_cpu_s="$client_cpu_s"
    total_wall_s="$ext_total_wall_s"
    cpu_construction="std-invocation-proc-tree"
    ;;
  node | hyper)
    if ! read_anchor_metrics "$metrics_dir" "$base"; then
      return 1
    fi
    if [ "$MC_MEASURE_WALL_S" != "$r_wall_s" ]; then
      row_fail "$base" "metrics measure_wall_s=$MC_MEASURE_WALL_S != raw wall_s=$r_wall_s"
      return 1
    fi
    window_cpu_s="$MC_WINDOW_CPU_S"
    pre_window_cpu_s="$MC_PRE_WINDOW_CPU_S"
    total_cpu_s="$MC_TOTAL_CPU_S"
    total_wall_s="$MC_TOTAL_WALL_S"
    cpu_construction="client-window-self"
    ;;
  esac
  local client_process_model
  case "$exp_client:$exp_runtime" in
  leanin:*) client_process_model="single-process-carrier-threads" ;;
  std:*) client_process_model="single-process-client-facade" ;;
  node:*) client_process_model="single-process-event-loop" ;;
  hyper:single) client_process_model="single-process-current-thread-runtime" ;;
  hyper:multi) client_process_model="single-process-multi-thread-tokio-runtime" ;;
  *) row_fail "$base" "internal: no client_process_model for $exp_client/$exp_runtime"; return 1 ;;
  esac

  local cperf_base_line
  cperf_base_line="cperf round=$round arm=$arm client=$r_client runtime=$r_runtime protocol=$r_protocol workload=$r_workload workers=$r_workers clients=$clients connections=$r_connections max_connections=$r_maxconn m=$r_m concurrency=$r_concurrency pending_limit=$r_pending handshake=$r_handshake warmup_s=$r_warmup_s measure_s=$r_measure_s wall_s=$r_wall_s completed=$r_completed failed=$r_failed busy=$r_busy req_s=$r_req_s p50_ns=$r_p50_ns p99_ns=$r_p99_ns client_cpu_s=$window_cpu_s server_cpu_s=$server_cpu_s load_before=$load_before load_after=$load_after peer_port=$port total_wall_s=$total_wall_s window_cpu_s=$window_cpu_s pre_window_cpu_s=$pre_window_cpu_s total_cpu_s=$total_cpu_s client_process_model=$client_process_model client_role=client-vs-anchor server_construction=$server_construction server_cpu_construction=peer-proc-tree-invocation match_class=diagnostic-only matched_against=none diagnostic_reason=focused-client-harness cpu_construction=$cpu_construction"
  local cperf_line="$cperf_base_line"
  if [ "$is_h2bp" -eq 1 ]; then
    cperf_line+=" backpressure_prefix_bytes=98304 backpressure_cancel=true"
  fi
  printf '%s\n' "$cperf_line" >>"$rows_file" ||
    {
      row_fail "$base" "could not append cperf row"
      return 1
    }
  if [ "$arm" = hyper-h1-multi ] || [ "$arm" = hyper-h2-multi ]; then
    printf 'cperf-headroom %s source_arm=%s\n' "${cperf_base_line#cperf }" "$arm" >>"$rows_file" ||
      {
        row_fail "$base" "could not append cperf-headroom row"
        return 1
      }
  fi
  return 0
}

run_job() {
  local round="$1" spec="$2"
  local arm proto workload server_wl workers maxconn m concurrency handshake pending clients
  IFS='|' read -r arm proto workload server_wl workers maxconn m concurrency handshake pending clients <<<"$spec"
  local base="$out_dir_abs/round${round}-${arm}-${proto}-${workload}-mc${maxconn}-m${m}-c${concurrency}-${handshake}"
  local server_out="$base.peer.out" server_err="$base.peer.err"
  local row_file="$base.row" err_file="$base.err"
  local server_fifo="$work_dir/server.fifo" client_fifo="$work_dir/client.fifo"
  rm -f "$server_fifo" "$client_fifo"
  mkfifo "$server_fifo" "$client_fifo" ||
    fail "mkfifo failed for $base"

  local -a server_cmd=()
  if [ -n "$server_cpus" ]; then server_cmd+=(taskset -c "$server_cpus"); fi
  server_cmd+=("$anchor_bin" --role server --proto "$proto" --workload "$server_wl")
  if [ "$proto" = h2 ]; then server_cmd+=(--max-streams "$m"); fi
  "${server_cmd[@]}" <"$server_fifo" >"$server_out" 2>"$server_err" &
  server_pid=$!
  exec 3>"$server_fifo"
  server_fd_open=1

  local port="" i
  for i in $(seq 1 600); do
    port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$server_out" 2>/dev/null | head -n1)"
    if [ -n "$port" ]; then break; fi
    if ! kill -0 "$server_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ -z "$port" ]; then
    printf 'run-client-perf: %s: peer announced no PORT (stderr: %s)\n' \
      "$base" "$(tail -n 3 "$server_err" 2>/dev/null | tr '\n' ' ')" >&2
    exec 3>&-
    server_fd_open=0
    if kill -0 "$server_pid" 2>/dev/null; then kill "$server_pid" 2>/dev/null; fi
    wait "$server_pid" 2>/dev/null
    server_pid=""
    return 1
  fi

  local server_meta_line="" i
  for i in $(seq 1 200); do
    server_meta_line="$(sed -n '/^serve-server /{p;q;}' "$server_out" 2>/dev/null)"
    if [ -n "$server_meta_line" ]; then break; fi
    if ! kill -0 "$server_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ -z "$server_meta_line" ]; then
    printf 'run-client-perf: %s: peer serve-server line missing (stderr: %s)\n' \
      "$base" "$(tail -n 3 "$server_err" 2>/dev/null | tr '\n' ' ')" >&2
    exec 3>&-
    server_fd_open=0
    if kill -0 "$server_pid" 2>/dev/null; then kill "$server_pid" 2>/dev/null; fi
    wait "$server_pid" 2>/dev/null
    server_pid=""
    return 1
  fi
  local -a server_meta_tokens=()
  read -r -a server_meta_tokens <<<"$server_meta_line"
  local server_construction="" server_runtime="" server_workers="" server_declared=""
  if [ "${#server_meta_tokens[@]}" -eq 4 ] &&
    [[ ${server_meta_tokens[0]} == serve-server ]] &&
    [[ ${server_meta_tokens[1]} == runtime=* ]] &&
    [[ ${server_meta_tokens[2]} == workers=* ]] &&
    [[ ${server_meta_tokens[3]} == declared_workers=* ]]; then
    server_runtime="${server_meta_tokens[1]#runtime=}"
    server_workers="${server_meta_tokens[2]#workers=}"
    server_declared="${server_meta_tokens[3]#declared_workers=}"
  fi
  if ! [[ $server_runtime == single || $server_runtime == multi ]] ||
    ! [[ $server_workers =~ ^[1-9][0-9]*$ ]] ||
    ! [[ $server_declared =~ ^([1-9][0-9]*|auto)$ ]]; then
    printf 'run-client-perf: %s: malformed peer serve-server line: %s\n' "$base" "$server_meta_line" >&2
    exec 3>&-
    server_fd_open=0
    if kill -0 "$server_pid" 2>/dev/null; then kill "$server_pid" 2>/dev/null; fi
    wait "$server_pid" 2>/dev/null
    server_pid=""
    return 1
  fi
  local server_max_streams=0
  if [ "$proto" = h2 ]; then server_max_streams="$m"; fi
  server_construction="anchor-hyper;runtime=$server_runtime;workers=$server_workers;declared_workers=$server_declared;workload=$server_wl;max_streams=$server_max_streams"

  local load_before load_after
  load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before $base"
  local server_ticks_before server_ticks_after client_ticks_before client_ticks_after
  server_ticks_before="$(proc_tree_ticks "$server_pid")"
  server_ticks_before="${server_ticks_before:-0}"

  local -a driver_cmd=()
  if [ -n "$client_cpus" ]; then driver_cmd+=(taskset -c "$client_cpus"); fi
  local client_kind
  case "$arm" in
  lean-client-n1 | lean-client-n2 | lean-client-n4 | lean-client-n8 | lean-standalone | lean-originpool | std-standalone)
    client_kind=lean
    ;;
  node-h1 | node-h2) client_kind=node ;;
  hyper-h1-single | hyper-h1-multi | hyper-h2-single | hyper-h2-multi) client_kind=hyper ;;
  *) fail "unexpected arm: $arm" ;;
  esac

  local connections
  connections="$(arm_expected_connections "$arm" "$proto" "$maxconn" "$workers")"
  local metrics_dir=""
  if [ "$client_kind" = node ] || [ "$client_kind" = hyper ]; then
    metrics_dir="$(mktemp -d "$work_dir/metrics.XXXXXX")" ||
      fail "failed to create per-job metrics directory for $base"
  fi
  local spawn_uptime row_uptime ext_total_wall_s
  spawn_uptime="$(now_uptime_seconds)" || fail "could not read /proc/uptime before $base"
  if [ "$client_kind" = lean ]; then
    local pkg dynlib_args=()
    if [ "$arm" = "std-standalone" ]; then
      pkg="packages/transport-std"
    else
      pkg="packages/transport-leanin"
      dynlib_args=("${leanin_dynlibs[@]}")
    fi
    local -a driver_args=(
      --arm "$arm" --port "$port" --protocol "$proto" --workload "$workload"
      --workers "$workers" --max-connections "$maxconn" --m "$m"
      --concurrency "$concurrency" --handshake "$handshake"
      --warmup-seconds "$warmup_seconds" --measure-seconds "$measure_seconds"
      --clients "$clients" --pending-limit "$pending"
    )
    (cd "$pkg" && exec timeout --kill-after=5s 120s "${driver_cmd[@]}" \
      lake env lean "${dynlib_args[@]}" --run .lake/build/client-perf/Driver.lean \
      "${driver_args[@]}") <"$client_fifo" >"$row_file" 2>"$err_file" &
  elif [ "$client_kind" = node ]; then
    local -a client_cmd=(
      node bench/anchor-node/client.mjs --proto "$proto" --host 127.0.0.1 --port "$port"
      --workload "$workload" --warmup-seconds "$warmup_seconds"
      --measure-seconds "$measure_seconds" --connections "$connections"
      --max-connections "$maxconn" --m "$m" --concurrency "$concurrency"
      --handshake "$handshake"
    )
    ANCHOR_METRICS_DIR="$metrics_dir" timeout --kill-after=5s 120s "${driver_cmd[@]}" "${client_cmd[@]}" \
      <"$client_fifo" >"$row_file" 2>"$err_file" &
  else
    local runtime tokio_args=()
    case "$arm" in
    hyper-h1-single | hyper-h2-single) runtime=single ;;
    *)
      runtime=multi
      tokio_args=(--tokio-workers 4)
      ;;
    esac
    local -a client_cmd=(
      "$anchor_bin" --role client --proto "$proto" --host 127.0.0.1 --port "$port"
      --runtime "$runtime" "${tokio_args[@]}" --workload "$workload"
      --warmup-seconds "$warmup_seconds" --measure-seconds "$measure_seconds"
      --connections "$connections" --max-connections "$maxconn" --m "$m"
      --concurrency "$concurrency" --handshake "$handshake"
    )
    ANCHOR_METRICS_DIR="$metrics_dir" timeout --kill-after=5s 120s "${driver_cmd[@]}" "${client_cmd[@]}" \
      <"$client_fifo" >"$row_file" 2>"$err_file" &
  fi
  client_pid=$!
  exec 4>"$client_fifo"
  client_fd_open=1
  client_ticks_before="$(proc_tree_ticks "$client_pid")"
  client_ticks_before="${client_ticks_before:-0}"

  local waited=0
  while [ "$waited" -lt 2400 ]; do
    if grep -q '^cperf-client ' "$row_file" 2>/dev/null; then break; fi
    if ! kill -0 "$client_pid" 2>/dev/null; then break; fi
    sleep 0.05
    waited=$((waited + 1))
  done
  row_uptime="$(now_uptime_seconds)" || fail "could not read /proc/uptime after $base"
  ext_total_wall_s="$(awk -v a="$spawn_uptime" -v b="$row_uptime" 'BEGIN { d = b - a; if (d < 0) d = 0; printf "%.3f", d }')"
  client_ticks_after="$(proc_tree_ticks "$client_pid")"
  client_ticks_after="${client_ticks_after:-0}"
  server_ticks_after="$(proc_tree_ticks "$server_pid")"
  server_ticks_after="${server_ticks_after:-0}"
  exec 4>&-
  client_fd_open=0

  local client_rc=0 server_rc=0
  if wait_for_exit "$client_pid" 600; then
    wait "$client_pid"
    client_rc=$?
  else
    kill "$client_pid" 2>/dev/null
    wait "$client_pid" 2>/dev/null
    client_rc=124
  fi
  client_pid=""

  exec 3>&-
  server_fd_open=0
  if wait_for_exit "$server_pid" 600; then
    wait "$server_pid"
    server_rc=$?
  else
    kill "$server_pid" 2>/dev/null
    wait "$server_pid" 2>/dev/null
    server_rc=124
  fi
  server_pid=""

  load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after $base"

  if [ "$client_rc" -ne 0 ]; then
    printf 'run-client-perf: %s: client exited %s: %s\n' "$base" "$client_rc" \
      "$(tail -n 5 "$err_file" 2>/dev/null | tr '\n' ' ')" >&2
    return 1
  fi
  if [ "$server_rc" -ne 0 ]; then
    printf 'run-client-perf: %s: peer exited %s: %s\n' "$base" "$server_rc" \
      "$(tail -n 5 "$server_err" 2>/dev/null | tr '\n' ' ')" >&2
    return 1
  fi

  if [ "$client_ticks_after" -lt "$client_ticks_before" ]; then
    client_ticks_after="$client_ticks_before"
  fi
  if [ "$server_ticks_after" -lt "$server_ticks_before" ]; then
    server_ticks_after="$server_ticks_before"
  fi
  local client_ticks_delta=$((client_ticks_after - client_ticks_before))
  local server_ticks_delta=$((server_ticks_after - server_ticks_before))
  local client_cpu_s server_cpu_s
  client_cpu_s="$(awk -v t="$client_ticks_delta" -v c="$clk_tck" 'BEGIN { printf "%.3f", t / c }')"
  server_cpu_s="$(awk -v t="$server_ticks_delta" -v c="$clk_tck" 'BEGIN { printf "%.3f", t / c }')"

  validate_and_append_row "$round" "$spec" "$base" "$port" "$client_cpu_s" \
    "$server_cpu_s" "$load_before" "$load_after" "$server_construction" \
    "$ext_total_wall_s" "$metrics_dir" || return 1
  return 0
}

run_timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)" || fail "date -u failed"
run_load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before the run"

for ((round = 1; round <= rounds; round++)); do
  if [ $((round % 2)) -eq 1 ]; then
    for spec in "${jobs[@]}"; do
      run_job "$round" "$spec" || exit 1
    done
  else
    for ((index = ${#jobs[@]} - 1; index >= 0; index--)); do
      run_job "$round" "${jobs[$index]}" || exit 1
    done
  fi
done

run_load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after the run"

lscpu >"$work_dir/lscpu.txt" 2>/dev/null || true
lscpu_field() {
  local label="$1"
  sed -n "s/^[[:space:]]*$label:[[:space:]]*//p" "$work_dir/lscpu.txt" | head -n 1
}

host_val="$(clean_meta "$(hostname 2>/dev/null || uname -n)")"
kernel_val="$(clean_meta "$(uname -r)")"
arch_val="$(clean_meta "$(uname -m)")"
nproc_val="$(nproc 2>/dev/null)"
[[ $nproc_val =~ ^[1-9][0-9]*$ ]] || fail "nproc is not a positive integer: '$nproc_val'"
nproc_all_val="$(nproc --all 2>/dev/null)"
[[ $nproc_all_val =~ ^[1-9][0-9]*$ ]] || fail "nproc --all is not a positive integer: '$nproc_all_val'"
cpu_model_val="$(clean_meta "$(lscpu_field 'Model name')")"
governor_raw="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || true)"
cpu_governor_val="$(clean_meta "$governor_raw")"
lscpu_arch_val="$(clean_meta "$(lscpu_field 'Architecture')")"
lscpu_online_val="$(clean_meta "$(lscpu_field 'On-line CPU(s) list')")"
lscpu_threads_val="$(clean_meta "$(lscpu_field 'Thread(s) per core')")"
lscpu_cores_val="$(clean_meta "$(lscpu_field 'Core(s) per socket')")"
lscpu_sockets_val="$(clean_meta "$(lscpu_field 'Socket(s)')")"
lscpu_numa_val="$(clean_meta "$(lscpu_field 'NUMA node(s)')")"
online_raw="$(cat /sys/devices/system/cpu/online 2>/dev/null || true)"
if [ -z "$online_raw" ]; then online_raw="$lscpu_online_val"; fi
cpu_online_val="$(clean_meta "$online_raw")"
allowed_raw="$(awk '/^Cpus_allowed_list:/ {print $2}' /proc/self/status 2>/dev/null | head -n 1)"
cpus_allowed_val="$(clean_meta "$allowed_raw")"
if [ -n "${OMP_NUM_THREADS:-}" ]; then
  omp_threads_val="$(clean_meta "$OMP_NUM_THREADS")"
else
  omp_threads_val="unset"
fi
if [ -n "${LEAN_NUM_THREADS:-}" ]; then
  lean_threads_val="$(clean_meta "$LEAN_NUM_THREADS")"
else
  lean_threads_val="unset"
fi
node_version_val="$(clean_meta "$(node --version 2>/dev/null | head -n 1)")"
cargo_version_val="$(clean_meta "$(cargo --version 2>/dev/null | head -n 1)")"
rustc_version_val="$(clean_meta "$(rustc --version 2>/dev/null | head -n 1)")"
lock_version() {
  local pkg="$1"
  awk -v pkg="$pkg" '
    $0 == "name = \"" pkg "\"" {
      getline
      if ($0 ~ /^version = "/) {
        gsub(/^version = "|"$/, "", $0)
        print
        exit
      }
    }
  ' bench/anchor-hyper/Cargo.lock 2>/dev/null
}
hyper_version_val="$(clean_meta "$(lock_version hyper)")"
tokio_version_val="$(clean_meta "$(lock_version tokio)")"
lean_version_val="$(clean_meta "$(lean --version 2>&1 | head -n 1)")"
lean_commit_val="$(lean --version 2>&1 | sed -n 's/.*commit \([0-9a-f]\{7,40\}\).*/\1/p' | head -n 1)"
if ! [[ $lean_commit_val =~ ^[0-9a-f]{7,40}$ ]]; then lean_commit_val="unknown"; fi
git_head_val="$(git rev-parse HEAD 2>/dev/null)" || fail "git rev-parse HEAD failed"
[[ $git_head_val =~ ^[0-9a-f]{40}$ ]] || fail "git HEAD is not 40 lowercase hex digits: '$git_head_val'"
leanin_pin_val="$(sed -n 's/.*require leanin from git ".*"@"\([^"]*\)".*/\1/p' \
  packages/transport-leanin/lakefile.lean | head -n 1)"
if [ -z "$leanin_pin_val" ]; then
  leanin_pin_val="$(awk '
    /"name": "leanin"/ { in_leanin = 1 }
    in_leanin && /"inputRev":/ {
      if (match($0, /"inputRev": "[^"]*"/)) {
        value = substr($0, RSTART, RLENGTH)
        sub(/^"inputRev": "/, "", value)
        sub(/"$/, "", value)
        print value
        exit
      }
    }
  ' packages/transport-leanin/lake-manifest.json 2>/dev/null)"
fi
leanin_pin_val="$(clean_meta "$leanin_pin_val")"
if [ -z "$server_cpus" ] && [ -z "$client_cpus" ]; then
  pinning_val="none"
else
  local_server_part="none"
  if [ -n "$server_cpus" ]; then local_server_part="taskset -c $server_cpus"; fi
  local_client_part="none"
  if [ -n "$client_cpus" ]; then local_client_part="taskset -c $client_cpus"; fi
  pinning_val="server=$local_server_part; client=$local_client_part"
fi
server_cpus_val="${server_cpus:-none}"
client_cpus_val="${client_cpus:-none}"
headroom_construction_val="derived from hyper-h1-multi and hyper-h2-multi cperf rows; no separate headroom process"
caveat_val="same-host loopback client and peer; local measurements are not canonical reference-instance figures"

declare -A meta_vals=()
meta_vals[timestamp]="$run_timestamp"
meta_vals[host]="$host_val"
meta_vals[kernel]="$kernel_val"
meta_vals[arch]="$arch_val"
meta_vals[nproc]="$nproc_val"
meta_vals[nproc_all]="$nproc_all_val"
meta_vals[cpu_model]="$cpu_model_val"
meta_vals[cpu_governor]="$cpu_governor_val"
meta_vals[lscpu_architecture]="$lscpu_arch_val"
meta_vals[lscpu_cpu_online]="$lscpu_online_val"
meta_vals[lscpu_threads_per_core]="$lscpu_threads_val"
meta_vals[lscpu_cores_per_socket]="$lscpu_cores_val"
meta_vals[lscpu_sockets]="$lscpu_sockets_val"
meta_vals[lscpu_numa_nodes]="$lscpu_numa_val"
meta_vals[cpu_online]="$cpu_online_val"
meta_vals[cpus_allowed_list]="$cpus_allowed_val"
meta_vals[OMP_NUM_THREADS]="$omp_threads_val"
meta_vals[LEAN_NUM_THREADS]="$lean_threads_val"
meta_vals[node_version]="$node_version_val"
meta_vals[cargo_version]="$cargo_version_val"
meta_vals[rustc_version]="$rustc_version_val"
meta_vals[hyper_version]="$hyper_version_val"
meta_vals[tokio_version]="$tokio_version_val"
meta_vals[lean_version]="$lean_version_val"
meta_vals[lean_commit]="$lean_commit_val"
meta_vals[git_head]="$git_head_val"
meta_vals[leanin_pin]="$leanin_pin_val"
meta_vals[pinning]="$pinning_val"
meta_vals[server_cpus]="$server_cpus_val"
meta_vals[client_cpus]="$client_cpus_val"
meta_vals[load_before]="$run_load_before"
meta_vals[load_after]="$run_load_after"
meta_vals[warmup_seconds]="$warmup_seconds"
meta_vals[measure_seconds]="$measure_seconds"
meta_vals[rounds]="$rounds"
meta_vals[arms]="$arms_effective_csv"
meta_vals[workloads]="$workloads_effective_csv"
meta_vals[out_dir]="$out_dir_abs"
meta_vals[headroom_construction]="$headroom_construction_val"
meta_vals[caveat]="$caveat_val"

meta_keys=(
  timestamp host kernel arch nproc nproc_all cpu_model cpu_governor
  lscpu_architecture lscpu_cpu_online lscpu_threads_per_core
  lscpu_cores_per_socket lscpu_sockets lscpu_numa_nodes cpu_online
  cpus_allowed_list OMP_NUM_THREADS LEAN_NUM_THREADS node_version
  cargo_version rustc_version hyper_version tokio_version lean_version
  lean_commit git_head leanin_pin pinning server_cpus client_cpus
  load_before load_after warmup_seconds measure_seconds rounds arms
  workloads out_dir headroom_construction caveat
)
meta_lines=()
for key in "${meta_keys[@]}"; do
  value="${meta_vals[$key]:-}"
  [ -n "$value" ] || fail "metadata value for $key is empty"
  meta_lines+=("cperf-meta $key=$value")
done

metadata_file="$out_dir_abs/metadata.txt"
{
  for meta_line in "${meta_lines[@]}"; do
    printf '%s\n' "$meta_line"
  done
  printf '# raw topology\n'
  printf '# lscpu\n'
  cat "$work_dir/lscpu.txt"
  printf '# cpu_online\n'
  cat /sys/devices/system/cpu/online 2>/dev/null || true
  printf '# affinity\n'
  grep -E '^(Cpus_allowed_list|Mems_allowed_list):' /proc/self/status 2>/dev/null || true
  printf '# loadavg\n'
  cat /proc/loadavg 2>/dev/null || true
  printf '# uname\n'
  uname -a
  printf '# toolchain\n'
  printf 'node_version=%s\n' "$node_version_val"
  printf 'cargo_version=%s\n' "$cargo_version_val"
  printf 'rustc_version=%s\n' "$rustc_version_val"
  printf 'hyper_version=%s\n' "$hyper_version_val"
  printf 'tokio_version=%s\n' "$tokio_version_val"
  printf 'lean_version=%s\n' "$lean_version_val"
  printf 'lean_commit=%s\n' "$lean_commit_val"
  printf 'git_head=%s\n' "$git_head_val"
  printf 'leanin_pin=%s\n' "$leanin_pin_val"
  printf 'pinning=%s\n' "$pinning_val"
  printf 'OMP_NUM_THREADS=%s\n' "$omp_threads_val"
  printf 'LEAN_NUM_THREADS=%s\n' "$lean_threads_val"
} >"$metadata_file" || fail "could not write $metadata_file"

for meta_line in "${meta_lines[@]}"; do
  printf '%s\n' "$meta_line"
done
cat "$rows_file" || fail "could not read temporary row buffer"

exit 0

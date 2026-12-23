#!/usr/bin/env bash
# shellcheck disable=SC2329
# Contract: the focused client-performance harness exposes its 13-arm client
# matrix through `bench/scripts/run-client-perf.sh`, emitting a leading 40-key
# `cperf-meta` block, per-job 40-key `cperf` rows (42-key for LeanIn H2
# backpressure with the suffix last after cpu_construction), and one 41-key
# `cperf-headroom` row (source_arm last) immediately after every
# `hyper-h1-multi`/`hyper-h2-multi` `cperf` row, with raw per-job `cperf-client`
# rows, opt-in ANCHOR_METRICS_DIR anchor sidecars, peer/client logs under
# `--out`, process-tree CPU/load metadata, pinning, and temporary
# driver-directory cleanup.
#
# Actor: a caller running from the repository root inside the dev shell,
# invoking `bench/scripts/run-client-perf.sh` with bounded short-window options
# and selected arms/workloads, explicit CPU pinning options, or its help and
# invalid-CLI paths.
# Boundary: the process boundary — script CLI arguments, stdout/stderr, exit
# status, leading metadata and per-job rows, peer announced `PORT`, raw `.row`
# / `.peer.out` / `.peer.err` / `.err` files and `metadata.txt` under `--out`,
# and temporary build/temporary-directory/process cleanup. No Lean, Node,
# hyper, or framework private state is reached. Loopback 127.0.0.1 only;
# deterministic payloads; no external network or model.
# Outcome: `--help`/`-h` exits 0 with the declared 13 arms, 8 workloads,
# options/defaults and starts nothing; invalid arguments, malformed CPU lists,
# unknown names, and selections resolving to no applicable jobs exit nonzero
# with a validation message and no row or peer; bounded selected runs emit
# exactly 40 `cperf-meta` lines first in the pinned key order, then per round
# one `cperf` row per scheduled job in declared job order on odd rounds and
# exact reverse on even rounds, followed immediately by one matching
# `cperf-headroom` row after each hyper-multi row, with construction-bound
# fields, client/server CPU and load fields, `completed > 0`, `failed = 0`,
# `busy = 0`, `p50_ns <= p99_ns`, numeric/topology formats, raw `.row` files
# carrying one 21-key legacy raw row for std/node/hyper arms, a 30-key LeanIn
# raw row that appends window_cpu_s, pre_window_cpu_s, total_cpu_s,
# total_wall_s, max_ns, sampler_kind=bounded-log-histogram, sampler_buckets=514,
# task_count, and lane_loops (lane:id pairs whose loop counts sum to task_count)
# after p99_ns, and a 32-key LeanIn H2 backpressure raw row with `cold` and the
# 98304 prefix/cancel suffix keys last after lane_loops, peer PORT lines,
# metadata.txt header/sections, pinning
# metadata, and no leftover generated driver directories or processes.
# The bounded duplex selection exercises the stable Lean arms lean-client-n1,
# lean-client-n2, lean-standalone, and lean-originpool and exempts exactly the
# two rows lean-client-n4 h2 duplex and lean-client-n8 h2 duplex from bounded
# coverage under issue #211's production receive-cancellation race; the full
# 13-arm/8-workload harness matrix remains selectable. Synthetic parser and
# coverage controls accept valid samples, reject malformed ones, and prove only
# those two missing rows are exempt. Measured values are never asserted.
# Run from the repository root inside one dev-shell invocation:
#   nix develop "path:$PWD" -c bash bench/contracts/client-perf-shape.sh
set -u

fail=0
WORKDIR=""
ROOT_ABS=""
BIN="bench/anchor-hyper/target/release/anchor-hyper"
declared_arms=(lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  lean-standalone lean-originpool std-standalone
  node-h1 node-h2 hyper-h1-single hyper-h1-multi hyper-h2-single hyper-h2-multi)
all_workloads=(bodyless small upload streaming duplex subscription handshake backpressure)
META_KEYS=(timestamp host kernel arch nproc nproc_all cpu_model cpu_governor
  lscpu_architecture lscpu_cpu_online lscpu_threads_per_core
  lscpu_cores_per_socket lscpu_sockets lscpu_numa_nodes cpu_online
  cpus_allowed_list OMP_NUM_THREADS LEAN_NUM_THREADS node_version
  cargo_version rustc_version hyper_version tokio_version lean_version
  lean_commit git_head leanin_pin pinning server_cpus client_cpus
  load_before load_after warmup_seconds measure_seconds rounds arms
  workloads out_dir headroom_construction caveat)
CPERF_KEYS=(round arm client runtime protocol workload workers clients
  connections max_connections m concurrency pending_limit handshake warmup_s
  measure_s wall_s completed failed busy req_s p50_ns p99_ns client_cpu_s
  server_cpu_s load_before load_after peer_port total_wall_s window_cpu_s
  pre_window_cpu_s total_cpu_s client_process_model client_role server_construction
  server_cpu_construction match_class matched_against diagnostic_reason
  cpu_construction)
BP_SUFFIX_KEYS=(backpressure_prefix_bytes backpressure_cancel)
RAW_KEYS=(client protocol workload runtime workers declared_workers connections
  max_connections m concurrency pending_limit handshake warmup_s measure_s
  wall_s completed failed busy req_s p50_ns p99_ns)
LEANIN_RAW_TAIL_KEYS=(window_cpu_s pre_window_cpu_s total_cpu_s total_wall_s
  max_ns sampler_kind sampler_buckets task_count lane_loops)
RAW_BP_SUFFIX_KEYS=(backpressure_prefix_bytes backpressure_cancel)
declare -A headroom_total=()
declare -A hyper_cperf_total=()

cleanup_all() {
  if [ -n "$WORKDIR" ] && [ -d "$WORKDIR" ]; then
    rm -rf "$WORKDIR" || true
  fi
}
trap cleanup_all EXIT
trap 'cleanup_all; exit 130' INT
trap 'cleanup_all; exit 143' TERM

if [ ! -f bench/lakefile.lean ] || [ ! -f packages/transport-leanin/lakefile.lean ] ||
  [ ! -f packages/transport-std/lakefile.lean ]; then
  printf 'FAIL run from the repository root (bench or package lakefiles not found)\n' >&2
  exit 1
fi
for file in bench/scripts/run-client-perf.sh \
  bench/scripts/client-perf-leanin-driver.lean \
  bench/scripts/client-perf-std-driver.lean \
  bench/anchor-node/client.mjs \
  bench/anchor-hyper/Cargo.toml; do
  if [ ! -f "$file" ]; then
    printf 'FAIL required file missing: %s\n' "$file" >&2
    exit 1
  fi
done
for tool in cargo lake lean timeout awk sed grep wc head tail tr find mkdir mktemp \
  cmp cat node getconf readlink; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    printf 'FAIL required tool not found: %s\n' "$tool" >&2
    exit 1
  fi
done

ROOT_ABS="$(pwd -P)"
WORKDIR="$(mktemp -d "${TMPDIR:-/tmp}/client-perf-shape.XXXXXX")" || {
  printf 'FAIL could not create temporary directory\n' >&2
  exit 1
}

# Build the common peer once before any selected run.
if timeout 180s cargo build --release --offline \
  --manifest-path bench/anchor-hyper/Cargo.toml >"$WORKDIR/cargo-build.log" 2>&1; then
  printf 'PASS build anchor-hyper release\n'
else
  printf 'FAIL build anchor-hyper release\n' >&2
  tail -n 10 "$WORKDIR/cargo-build.log" >&2
  exit 1
fi
if [ ! -x "$BIN" ]; then
  printf 'FAIL anchor-hyper binary missing at %s\n' "$BIN" >&2
  exit 1
fi

check_anchor_sidecar_control() {
  local before=$fail
  local dir="$WORKDIR/anchor-sidecar"
  mkdir -p "$dir" || {
    printf 'FAIL anchor sidecar control: could not create %s\n' "$dir" >&2
    fail=1
    return 0
  }
  local srv_fifo="$dir/server.stdin" srv_out="$dir/server.out" srv_err="$dir/server.err"
  rm -f "$srv_fifo" "$srv_out" "$srv_err"
  mkfifo "$srv_fifo" || {
    printf 'FAIL anchor sidecar control: mkfifo server failed\n' >&2
    fail=1
    return 0
  }
  "$BIN" --role server --proto h1 --workload bodyless <"$srv_fifo" >"$srv_out" 2>"$srv_err" &
  local srv_pid=$!
  exec 8>"$srv_fifo"
  local port="" i
  for ((i = 0; i < 2400; i++)); do
    port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$srv_out" 2>/dev/null | head -n 1)"
    if [ -n "$port" ]; then break; fi
    if ! kill -0 "$srv_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ -z "$port" ]; then
    printf 'FAIL anchor sidecar control: server did not announce PORT\n' >&2
    fail=1
    exec 8>&-
    kill "$srv_pid" 2>/dev/null || true
    wait "$srv_pid" 2>/dev/null || true
    return 0
  fi
  local -a legacy_keys=(client protocol workload runtime workers declared_workers connections
    max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s completed
    failed busy req_s p50_ns p99_ns)
  local -a metric_keys=(window_cpu_s pre_window_cpu_s total_cpu_s total_wall_s measure_wall_s)
  local client_name client_label
  for client_name in node hyper; do
    local label="anchor sidecar $client_name"
    local metrics_dir="$dir/metrics-$client_name"
    rm -rf "$metrics_dir"
    mkdir -p "$metrics_dir"
    local fifo="$dir/$client_name.stdin" cout="$dir/$client_name.stdout" cerr="$dir/$client_name.stderr"
    rm -f "$fifo" "$cout" "$cerr"
    mkfifo "$fifo"
    local -a cmd=()
    if [ "$client_name" = node ]; then
      cmd=(node bench/anchor-node/client.mjs --proto h1 --host 127.0.0.1 --port "$port" \
        --workload bodyless --warmup-seconds 0.1 --measure-seconds 0.3 --connections 1 --concurrency 1)
    else
      cmd=("$BIN" --role client --proto h1 --host 127.0.0.1 --port "$port" --runtime single \
        --workload bodyless --warmup-seconds 0.1 --measure-seconds 0.3 --connections 1 --concurrency 1)
    fi
    env ANCHOR_METRICS_DIR="$metrics_dir" "${cmd[@]}" <"$fifo" >"$cout" 2>"$cerr" &
    local cpid=$!
    exec 9>"$fifo"
    local row=""
    for ((i = 0; i < 2400; i++)); do
      row="$(sed -n '1p' "$cout" 2>/dev/null)"
      if [ -n "$row" ]; then break; fi
      if ! kill -0 "$cpid" 2>/dev/null; then break; fi
      sleep 0.05
    done
    exec 9>&-
    local crc=0
    wait "$cpid" || crc=$?
    if [ "$crc" -ne 0 ]; then
      printf 'FAIL %s: client exited %s: %s\n' "$label" "$crc" "$(head -n 1 "$cerr" 2>/dev/null)" >&2
      fail=1
      continue
    fi
    if [ -z "$row" ]; then
      printf 'FAIL %s: no cperf-client row emitted\n' "$label" >&2
      fail=1
      continue
    fi
    local -a rtoks=()
    read -r -a rtoks <<<"$row"
    if [ "${#rtoks[@]}" -ne 22 ] || [ "${rtoks[0]}" != cperf-client ]; then
      printf 'FAIL %s: expected 22-token legacy cperf-client row, got %s tokens starting %s\n' \
        "$label" "${#rtoks[@]}" "${rtoks[0]:-<empty>}" >&2
      fail=1
    else
      local -A RV=()
      local idx key token val ok=1
      for ((idx = 0; idx < ${#legacy_keys[@]}; idx++)); do
        key="${legacy_keys[$idx]}"
        token="${rtoks[$((idx + 1))]}"
        if [[ $token != "$key="* ]]; then
          printf 'FAIL %s: token %s expected %s=<value>, got %s\n' "$label" "$((idx + 2))" "$key" "$token" >&2
          fail=1
          ok=0
          break
        fi
        val="${token#"$key="}"
        RV[$key]="$val"
      done
      if [ "$ok" -eq 1 ]; then
        local exp_client="$client_name"
        if [ "$client_name" = node ]; then exp_client=node; fi
        if [ "${RV[client]}" != "$exp_client" ] || [ "${RV[runtime]}" != single ]; then
          printf 'FAIL %s: client/runtime=%s/%s expected %s/single\n' "$label" "${RV[client]}" "${RV[runtime]}" "$exp_client" >&2
          fail=1
        fi
        if ! [[ ${RV[completed]} =~ ^[1-9][0-9]*$ ]] || [ "${RV[failed]}" != 0 ] || [ "${RV[busy]}" != 0 ]; then
          printf 'FAIL %s: completed/failed/busy=%s/%s/%s invalid\n' "$label" "${RV[completed]}" "${RV[failed]}" "${RV[busy]}" >&2
          fail=1
        fi
        if [ "${RV[p50_ns]}" -gt "${RV[p99_ns]}" ]; then
          printf 'FAIL %s: p50_ns > p99_ns\n' "$label" >&2
          fail=1
        fi
        local -a mfiles=()
        while IFS= read -r file; do mfiles+=("$file"); done < <(
          find "$metrics_dir" -maxdepth 1 -type f -name '*.metrics' 2>/dev/null | LC_ALL=C sort
        )
        if [ "${#mfiles[@]}" -ne 1 ]; then
          printf 'FAIL %s: expected one .metrics file, got %s\n' "$label" "${#mfiles[@]}" >&2
          fail=1
        else
          local mbase="${mfiles[0]##*/}"
          if [ "$mbase" != "$cpid.metrics" ]; then
            printf 'FAIL %s: metrics file %s expected %s.metrics\n' "$label" "$mbase" "$cpid" >&2
            fail=1
          fi
          local -a mlines=()
          mapfile -t mlines <"${mfiles[0]}"
          if [ "${#mlines[@]}" -ne 5 ]; then
            printf 'FAIL %s: expected 5 metrics lines, got %s\n' "$label" "${#mlines[@]}" >&2
            fail=1
          else
            local mi mkey mval measure_wall="" mm
            for ((mi = 0; mi < ${#metric_keys[@]}; mi++)); do
              mkey="${metric_keys[$mi]}"
              if [[ ${mlines[$mi]} != "$mkey="* ]]; then
                printf 'FAIL %s: metrics line %s expected %s=<value>, got %s\n' "$label" "$((mi + 1))" "$mkey" "${mlines[$mi]}" >&2
                fail=1
                continue
              fi
              mval="${mlines[$mi]#"$mkey="}"
              if [[ ! $mval =~ ^[0-9]+\.[0-9]{3}$ ]]; then
                printf 'FAIL %s: metrics %s not three decimals: %s\n' "$label" "$mkey" "$mval" >&2
                fail=1
              fi
              if [ "$mkey" = measure_wall_s ]; then measure_wall="$mval"; fi
            done
            if [ "$measure_wall" != "${RV[wall_s]}" ]; then
              printf 'FAIL %s: measure_wall_s=%s != row wall_s=%s\n' "$label" "$measure_wall" "${RV[wall_s]}" >&2
              fail=1
            fi
          fi
        fi
        # Negative control: env unset writes no metrics file; the set run above is the detector positive.
        local unset_dir="$dir/metrics-unset-$client_name"
        rm -rf "$unset_dir"
        mkdir -p "$unset_dir"
        local ufifo="$dir/$client_name-unset.stdin" ucout="$dir/$client_name-unset.stdout" ucerr="$dir/$client_name-unset.stderr"
        rm -f "$ufifo" "$ucout" "$ucerr"
        mkfifo "$ufifo"
        env -u ANCHOR_METRICS_DIR "${cmd[@]}" <"$ufifo" >"$ucout" 2>"$ucerr" &
        local upid=$!
        exec 9>"$ufifo"
        local urow=""
        for ((i = 0; i < 2400; i++)); do
          urow="$(sed -n '1p' "$ucout" 2>/dev/null)"
          if [ -n "$urow" ]; then break; fi
          if ! kill -0 "$upid" 2>/dev/null; then break; fi
          sleep 0.05
        done
        exec 9>&-
        local urc=0
        wait "$upid" || urc=$?
        if [ "$urc" -ne 0 ] || [ -z "$urow" ]; then
          printf 'FAIL %s unset-sidecar control: exit %s row=%s\n' "$label" "$urc" "${urow:+present}" >&2
          fail=1
        fi
        if find "$unset_dir" -mindepth 1 -print -quit 2>/dev/null | grep -q .; then
          printf 'FAIL %s unset-sidecar control: metrics file written with env unset\n' "$label" >&2
          fail=1
        fi
      fi
    fi
  done
  exec 8>&-
  local srv_rc=0
  wait "$srv_pid" || srv_rc=$?
  if [ "$srv_rc" -ne 0 ]; then
    printf 'FAIL anchor sidecar control: server exited %s\n' "$srv_rc" >&2
    fail=1
  fi
  if [ "$fail" -eq "$before" ]; then
    printf 'PASS anchor sidecar control: node/hyper legacy 22-token rows, one ordered 5-line three-decimal sidecar with measure_wall_s==wall_s, no sidecar when env unset\n'
  fi
  return 0
}

check_anchor_sidecar_control

in_array() {
  local needle="$1"
  shift
  local candidate
  for candidate in "$@"; do
    if [ "$candidate" = "$needle" ]; then return 0; fi
  done
  return 1
}

in_csv() {
  local needle="$1" list="$2"
  [[ ",$list," == *",$needle,"* ]]
}

cpu_list_ok() {
  [[ $1 =~ ^[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*$ ]]
}

meta_error() {
  printf 'metadata invalid: %s\n' "$*" >&2
  return 1
}

row_error() {
  printf 'row invalid: %s\n' "$*" >&2
  return 1
}

raw_error() {
  printf 'raw row invalid: %s\n' "$*" >&2
  return 1
}

arm_client() {
  case "$1" in
  std-standalone) printf 'std' ;;
  lean-client-n1 | lean-client-n2 | lean-client-n4 | lean-client-n8 | lean-standalone | lean-originpool)
    printf 'leanin'
    ;;
  node-h1 | node-h2) printf 'node' ;;
  hyper-h1-single | hyper-h1-multi | hyper-h2-single | hyper-h2-multi) printf 'hyper' ;;
  esac
}

is_leanin_arm() {
  case "$1" in
  lean-client-n1 | lean-client-n2 | lean-client-n4 | lean-client-n8 | lean-standalone | lean-originpool)
    return 0
    ;;
  esac
  return 1
}

arm_runtime() {
  case "$1" in
  std-standalone) printf 'std' ;;
  lean-client-n1 | lean-client-n2 | lean-client-n4 | lean-client-n8 | lean-standalone | lean-originpool)
    printf 'leanin'
    ;;
  node-h1 | node-h2 | hyper-h1-single | hyper-h2-single) printf 'single' ;;
  hyper-h1-multi | hyper-h2-multi) printf 'multi' ;;
  esac
}

arm_workers() {
  case "$1" in
  lean-client-n1) printf '1' ;;
  lean-client-n2) printf '2' ;;
  lean-client-n4) printf '4' ;;
  lean-client-n8) printf '8' ;;
  hyper-h1-multi | hyper-h2-multi) printf '4' ;;
  *) printf '1' ;;
  esac
}

arm_clients() {
  if [ "$1" = lean-originpool ]; then printf '2'; else printf '1'; fi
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

pending_for() {
  local arm="$1" conc="$2"
  case "$arm" in
  node-* | hyper-*) printf '%s' "$conc" ;;
  *) printf '64' ;;
  esac
}

is_leanin_h2bp() {
  local arm="$1" proto="$2" workload="$3"
  if [ "$proto" != h2 ] || [ "$workload" != backpressure ]; then return 1; fi
  case "$arm" in
  lean-client-n1 | lean-client-n2 | lean-client-n4 | lean-client-n8 | lean-standalone | lean-originpool)
    return 0
    ;;
  esac
  return 1
}

expected_handshake() {
  local arm="$1" proto="$2" workload="$3" handshake="$4"
  if is_leanin_h2bp "$arm" "$proto" "$workload"; then
    printf 'cold'
  else
    printf '%s' "$handshake"
  fi
}

validate_arm_protocol_workload() {
  local label="$1" arm="$2" proto="$3" workload="$4"
  if ! in_array "$arm" "${declared_arms[@]}"; then
    printf '%s: unknown arm %s\n' "$label" "$arm" >&2
    return 1
  fi
  case "$proto" in
  h1 | h2) ;;
  *)
    printf '%s: unknown protocol %s\n' "$label" "$proto" >&2
    return 1
    ;;
  esac
  if ! in_array "$workload" "${all_workloads[@]}"; then
    printf '%s: unknown workload %s\n' "$label" "$workload" >&2
    return 1
  fi
  case "$proto:$workload" in
  h1:duplex | h1:subscription)
    printf '%s: workload %s requires h2 (got h1)\n' "$label" "$workload" >&2
    return 1
    ;;
  esac
  case "$arm" in
  std-standalone)
    if [ "$proto" != h1 ]; then
      printf '%s: std-standalone is h1-only (got %s)\n' "$label" "$proto" >&2
      return 1
    fi
    case "$workload" in
    streaming | duplex | subscription)
      printf '%s: workload %s not applicable to std-standalone\n' "$label" "$workload" >&2
      return 1
      ;;
    esac
    ;;
  node-h1 | hyper-h1-single | hyper-h1-multi)
    if [ "$proto" != h1 ]; then
      printf '%s: %s is h1-only (got %s)\n' "$label" "$arm" "$proto" >&2
      return 1
    fi
    ;;
  node-h2 | hyper-h2-single | hyper-h2-multi)
    if [ "$proto" != h2 ]; then
      printf '%s: %s is h2-only (got %s)\n' "$label" "$arm" "$proto" >&2
      return 1
    fi
    ;;
  esac
  return 0
}

# Validate a 40-line cperf-meta block's pinned key order, nonempty values,
# numeric/topology/toolchain formats, pinning form, and expected construction.
# $1 label, $2 file containing exactly 40 meta lines, $3 expected rounds,
# $4 expected warmup_seconds string, $5 expected measure_seconds string,
# $6 expected effective arms CSV, $7 expected effective workloads CSV,
# $8 expected absolute out_dir, $9 expected pinning string,
# ${10} expected server_cpus, ${11} expected client_cpus.
check_meta_file() {
  local label="$1" file="$2" exp_rounds="$3" exp_warmup="$4" exp_measure="$5"
  local exp_arms="$6" exp_workloads="$7" exp_outdir="$8" exp_pinning="$9"
  local exp_server="${10}" exp_client="${11}"
  local -a lines=()
  if ! mapfile -t lines <"$file" 2>/dev/null; then
    meta_error "$label: cannot read $file"
    return 1
  fi
  if [ "${#lines[@]}" -ne 40 ]; then
    meta_error "$label: expected 40 cperf-meta lines, got ${#lines[@]}"
    return 1
  fi
  local -A v=()
  local i key line prefix val
  for ((i = 0; i < 40; i++)); do
    key="${META_KEYS[$i]}"
    line="${lines[$i]}"
    prefix="cperf-meta ${key}="
    if [[ $line != "$prefix"* ]]; then
      meta_error "$label: line $((i + 1)) expected ${prefix}<value>, got: $line"
      return 1
    fi
    val="${line:${#prefix}}"
    if [ -z "$val" ]; then
      meta_error "$label: empty value for $key"
      return 1
    fi
    v["$key"]="$val"
  done

  local ts_re='^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$'
  local pos_re='^[1-9][0-9]*$'
  local node_re='^v[0-9]+\.[0-9]+\.[0-9]+([-.+].*)?$'
  local cargo_re='^cargo [0-9]+\.[0-9]+\.[0-9]+'
  local rustc_re='^rustc [0-9]+\.[0-9]+\.[0-9]+'
  local ver_re='^[0-9]+\.[0-9]+(\.[0-9]+)?([-.+].*)?$'
  local sha_re='^[0-9a-f]{7,40}$'
  local git_re='^[0-9a-f]{40}$'
  local pin_re='^[^[:space:]]+$'
  local load_re='^[0-9]+(\.[0-9]+)?$'
  local sec_re='^[0-9]+(\.[0-9]{1,3})?$'

  if ! [[ ${v[timestamp]} =~ $ts_re ]]; then
    meta_error "$label: timestamp is not an RFC3339 UTC stamp: ${v[timestamp]}"
    return 1
  fi
  local k
  for k in nproc nproc_all lscpu_threads_per_core lscpu_cores_per_socket \
    lscpu_sockets lscpu_numa_nodes; do
    if ! [[ ${v[$k]} =~ $pos_re ]]; then
      meta_error "$label: $k is not a positive integer: ${v[$k]}"
      return 1
    fi
  done
  for k in lscpu_cpu_online cpu_online cpus_allowed_list; do
    if ! cpu_list_ok "${v[$k]}"; then
      meta_error "$label: $k is not a CPU list: ${v[$k]}"
      return 1
    fi
  done
  if ! [[ ${v[node_version]} =~ $node_re ]]; then
    meta_error "$label: node_version is not a version: ${v[node_version]}"
    return 1
  fi
  if ! [[ ${v[cargo_version]} =~ $cargo_re ]]; then
    meta_error "$label: cargo_version is not cargo version: ${v[cargo_version]}"
    return 1
  fi
  if ! [[ ${v[rustc_version]} =~ $rustc_re ]]; then
    meta_error "$label: rustc_version is not rustc version: ${v[rustc_version]}"
    return 1
  fi
  for k in hyper_version tokio_version; do
    if ! [[ ${v[$k]} =~ $ver_re ]]; then
      meta_error "$label: $k is not a version: ${v[$k]}"
      return 1
    fi
  done
  if [[ ${v[lean_version]} != *Lean* ]]; then
    meta_error "$label: lean_version does not name Lean: ${v[lean_version]}"
    return 1
  fi
  if ! [[ ${v[lean_commit]} == unknown || ${v[lean_commit]} =~ $sha_re ]]; then
    meta_error "$label: lean_commit is not a hex commit or unknown: ${v[lean_commit]}"
    return 1
  fi
  if ! [[ ${v[git_head]} =~ $git_re ]]; then
    meta_error "$label: git_head is not 40 lowercase hex digits: ${v[git_head]}"
    return 1
  fi
  if ! [[ ${v[leanin_pin]} =~ $pin_re ]]; then
    meta_error "$label: leanin_pin is empty or contains whitespace: ${v[leanin_pin]}"
    return 1
  fi

  local pv="${v[pinning]}" server_part client_part derived_server derived_client side
  if [ "$pv" = none ]; then
    server_part=none
    client_part=none
  else
    if [[ $pv != server=* ]]; then
      meta_error "$label: pinning is not none or server=...; client=...: $pv"
      return 1
    fi
    local rest="${pv#server=}"
    if [[ $rest != *"; client="* ]]; then
      meta_error "$label: pinning missing '; client=' segment: $pv"
      return 1
    fi
    server_part="${rest%%; client=*}"
    client_part="${rest#*; client=}"
    for side in "$server_part" "$client_part"; do
      if [ "$side" = none ]; then continue; fi
      case "$side" in
      "taskset -c "*)
        local cpulist="${side#taskset -c }"
        if ! cpu_list_ok "$cpulist"; then
          meta_error "$label: pinning side has malformed CPU list: $side"
          return 1
        fi
        ;;
      *)
        meta_error "$label: pinning side is not none or taskset -c LIST: $side"
        return 1
        ;;
      esac
    done
  fi
  local sv="${v[server_cpus]}" cv="${v[client_cpus]}"
  if [ "$sv" != none ] && ! cpu_list_ok "$sv"; then
    meta_error "$label: server_cpus is not none or CPU list: $sv"
    return 1
  fi
  if [ "$cv" != none ] && ! cpu_list_ok "$cv"; then
    meta_error "$label: client_cpus is not none or CPU list: $cv"
    return 1
  fi
  if [ "$server_part" = none ]; then derived_server=none; else derived_server="${server_part#taskset -c }"; fi
  if [ "$client_part" = none ]; then derived_client=none; else derived_client="${client_part#taskset -c }"; fi
  if [ "$sv" != "$derived_server" ] || [ "$cv" != "$derived_client" ]; then
    meta_error "$label: pinning/server_cpus/client_cpus disagree: pinning=$pv server=$sv client=$cv"
    return 1
  fi
  if [ "$pv" != "$exp_pinning" ] || [ "$sv" != "$exp_server" ] || [ "$cv" != "$exp_client" ]; then
    meta_error "$label: pinning expected $exp_pinning/$exp_server/$exp_client, got $pv/$sv/$cv"
    return 1
  fi

  for k in load_before load_after; do
    if ! [[ ${v[$k]} =~ $load_re ]]; then
      meta_error "$label: $k is not a nonnegative decimal: ${v[$k]}"
      return 1
    fi
  done
  for k in warmup_seconds measure_seconds; do
    if ! [[ ${v[$k]} =~ $sec_re ]]; then
      meta_error "$label: $k is not a decimal seconds value: ${v[$k]}"
      return 1
    fi
  done
  if ! awk -v v="${v[measure_seconds]}" 'BEGIN { exit !(v + 0 > 0) }'; then
    meta_error "$label: measure_seconds is not positive: ${v[measure_seconds]}"
    return 1
  fi
  if [ "${v[warmup_seconds]}" != "$exp_warmup" ]; then
    meta_error "$label: warmup_seconds ${v[warmup_seconds]} != expected $exp_warmup"
    return 1
  fi
  if [ "${v[measure_seconds]}" != "$exp_measure" ]; then
    meta_error "$label: measure_seconds ${v[measure_seconds]} != expected $exp_measure"
    return 1
  fi
  if ! [[ ${v[rounds]} =~ $pos_re ]] || [ "${v[rounds]}" != "$exp_rounds" ]; then
    meta_error "$label: rounds ${v[rounds]} != expected $exp_rounds"
    return 1
  fi
  if [ "${v[arms]}" != "$exp_arms" ]; then
    meta_error "$label: arms ${v[arms]} != expected $exp_arms"
    return 1
  fi
  if [ "${v[workloads]}" != "$exp_workloads" ]; then
    meta_error "$label: workloads ${v[workloads]} != expected $exp_workloads"
    return 1
  fi
  if [ "${v[out_dir]}" != "$exp_outdir" ]; then
    meta_error "$label: out_dir ${v[out_dir]} != expected $exp_outdir"
    return 1
  fi
  if [[ ${v[headroom_construction]} != *hyper-h1-multi* ]] ||
    [[ ${v[headroom_construction]} != *hyper-h2-multi* ]]; then
    meta_error "$label: headroom_construction does not name both hyper-multi source arms: ${v[headroom_construction]}"
    return 1
  fi
  return 0
}

# Validate the raw metadata.txt header and its raw topology/affinity/lscpu/
# load/uname/toolchain sections.
# $1 label, $2 metadata.txt path, $3 file containing the 40 expected meta lines.
check_metadata_txt() {
  local label="$1" path="$2" meta_slice="$3"
  if [ ! -f "$path" ]; then
    meta_error "$label: metadata.txt missing: $path"
    return 1
  fi
  if ! head -n 40 "$path" | cmp -s - "$meta_slice"; then
    meta_error "$label: metadata.txt first 40 lines differ from stdout metadata"
    return 1
  fi
  if ! tail -n +41 "$path" | awk '
    BEGIN { order = 0; content = 0; ok = 1 }
    /^# raw topology$/ { if (order != 0) { ok = 0; exit } order = 1; content = 0; next }
    /^# lscpu$/ { if (order != 1) { ok = 0; exit } order = 2; content = 0; next }
    /^# cpu_online$/ { if (order != 2 || content == 0) { ok = 0; exit } order = 3; content = 0; next }
    /^# affinity$/ { if (order != 3 || content == 0) { ok = 0; exit } order = 4; content = 0; next }
    /^# loadavg$/ { if (order != 4 || content == 0) { ok = 0; exit } order = 5; content = 0; next }
    /^# uname$/ { if (order != 5 || content == 0) { ok = 0; exit } order = 6; content = 0; next }
    /^# toolchain$/ { if (order != 6 || content == 0) { ok = 0; exit } order = 7; content = 0; next }
    {
      if (order == 0) { if (NF > 0) { ok = 0; exit } next }
      if (NF > 0) content++
    }
    END { if (!ok || order != 7 || content == 0) exit 1; exit 0 }
  '; then
    meta_error "$label: metadata.txt sections missing, misordered, or empty"
    return 1
  fi
  local key
  for key in node_version cargo_version rustc_version hyper_version tokio_version \
    lean_version lean_commit git_head leanin_pin pinning OMP_NUM_THREADS \
    LEAN_NUM_THREADS; do
    if ! grep -Eq "^${key}=" "$path"; then
      meta_error "$label: metadata.txt toolchain missing $key"
      return 1
    fi
  done
  if ! grep -Eq '^Cpus_allowed_list:' "$path"; then
    meta_error "$label: metadata.txt affinity missing Cpus_allowed_list"
    return 1
  fi
  if ! grep -Eq '^[0-9]+\.[0-9]+ [0-9]+\.[0-9]+ [0-9]+\.[0-9]+ [0-9]+/[0-9]+ [0-9]+$' "$path"; then
    meta_error "$label: metadata.txt loadavg line missing or malformed"
    return 1
  fi
  if ! grep -Eq '^Linux ' "$path"; then
    meta_error "$label: metadata.txt uname line missing"
    return 1
  fi
  return 0
}

# Validate one cperf or cperf-headroom row's syntax, pinned 28-key core order
# (30 for LeanIn H2 backpressure with suffix after peer_port; 29 for headroom
# with source_arm after peer_port), numeric/relation formats, and bound
# construction. $1 line, $2 kind (cperf|headroom), $3 round, $4 arm, $5 proto,
# $6 workload, $7 workers, $8 clients, $9 connections, $10 max_connections,
# $11 m, $12 concurrency, $13 pending_limit, $14 scheduled handshake,
# $15 warmup_s (3-decimal), $16 measure_s (3-decimal).
check_cperf_row() {
  local line="$1" kind="$2" exp_round="$3" arm="$4" proto="$5" workload="$6"
  local exp_workers="$7" exp_clients="$8" exp_conns="$9" exp_maxconn="${10}"
  local exp_m="${11}" exp_conc="${12}" exp_pending="${13}" handshake="${14}"
  local exp_warm="${15}" exp_measure="${16}"
  if ! validate_arm_protocol_workload "cperf expectation" "$arm" "$proto" "$workload"; then
    return 1
  fi
  local prefix
  case "$kind" in
  cperf) prefix=cperf ;;
  headroom) prefix=cperf-headroom ;;
  *)
    row_error "unknown row kind: $kind"
    return 1
    ;;
  esac
  if [ "$kind" = headroom ]; then
    case "$arm" in
    hyper-h1-multi | hyper-h2-multi) ;;
    *)
      row_error "headroom source arm is not hyper multi: $arm"
      return 1
      ;;
    esac
  fi
  if [[ $line == *$'\n'* ]]; then
    row_error "line contains a newline"
    return 1
  fi
  if [[ $line != "$prefix "* ]]; then
    row_error "missing $prefix prefix"
    return 1
  fi
  local -a toks=()
  read -r -a toks <<<"$line"
  if [ "${toks[*]}" != "$line" ]; then
    row_error "leading, trailing or repeated whitespace"
    return 1
  fi

  local -a keys=("${CPERF_KEYS[@]}")
  if is_leanin_h2bp "$arm" "$proto" "$workload"; then
    keys+=("${BP_SUFFIX_KEYS[@]}")
  fi
  if [ "$kind" = headroom ]; then
    keys+=("source_arm")
  fi
  if [ "${#toks[@]}" -ne "$((${#keys[@]} + 1))" ]; then
    row_error "expected $((${#keys[@]} + 1)) tokens for $kind, got ${#toks[@]}"
    return 1
  fi

  local -A v=()
  local i key tok val
  for ((i = 0; i < ${#keys[@]}; i++)); do
    key="${keys[$i]}"
    tok="${toks[$((i + 1))]}"
    case "$tok" in
    "$key="*) ;;
    *)
      row_error "position $((i + 1)) expected ${key}=<value>, got ${tok}"
      return 1
      ;;
    esac
    val="${tok#"$key="}"
    if [ -z "$val" ]; then
      row_error "empty value for $key"
      return 1
    fi
    v["$key"]="$val"
  done

  local pos_re='^[1-9][0-9]*$'
  local uint_re='^[0-9]+$'
  local dec3_re='^[0-9]+\.[0-9]{3}$'
  local load_re='^[0-9]+(\.[0-9]+)?$'
  local port_re='^[1-9][0-9]{0,4}$'
  local maxconn_re='^(default|[1-9][0-9]*)$'
  if ! [[ ${v[round]} =~ $pos_re ]]; then
    row_error "round is not a positive integer: ${v[round]}"
    return 1
  fi
  for key in workers clients connections m concurrency pending_limit; do
    if ! [[ ${v[$key]} =~ $pos_re ]]; then
      row_error "$key is not a positive integer: ${v[$key]}"
      return 1
    fi
  done
  if ! [[ ${v[completed]} =~ $pos_re ]]; then
    row_error "completed is not a positive integer: ${v[completed]}"
    return 1
  fi
  for key in failed busy p50_ns p99_ns; do
    if ! [[ ${v[$key]} =~ $uint_re ]]; then
      row_error "$key is not an unsigned integer: ${v[$key]}"
      return 1
    fi
  done
  if [ "${v[failed]}" != "0" ]; then
    row_error "failed must be 0: ${v[failed]}"
    return 1
  fi
  if [ "${v[busy]}" != "0" ]; then
    row_error "busy must be 0: ${v[busy]}"
    return 1
  fi
  if ! awk -v a="${v[p50_ns]}" -v b="${v[p99_ns]}" 'BEGIN { exit !(a + 0 <= b + 0) }'; then
    row_error "p50_ns > p99_ns: ${v[p50_ns]} > ${v[p99_ns]}"
    return 1
  fi
  for key in warmup_s measure_s wall_s req_s client_cpu_s server_cpu_s \
    total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s; do
    if ! [[ ${v[$key]} =~ $dec3_re ]]; then
      row_error "$key is not a nonnegative three-decimal number: ${v[$key]}"
      return 1
    fi
  done
  if [ "${v[client_cpu_s]}" != "${v[window_cpu_s]}" ]; then
    row_error "client_cpu_s=${v[client_cpu_s]} != window_cpu_s=${v[window_cpu_s]}"
    return 1
  fi
  for key in load_before load_after; do
    if ! [[ ${v[$key]} =~ $load_re ]]; then
      row_error "$key is not a nonnegative decimal: ${v[$key]}"
      return 1
    fi
  done
  if ! [[ ${v[peer_port]} =~ $port_re ]] ||
    [ "$((10#${v[peer_port]}))" -lt 1 ] || [ "$((10#${v[peer_port]}))" -gt 65535 ]; then
    row_error "peer_port is not an integer in 1..65535: ${v[peer_port]}"
    return 1
  fi
  if ! [[ ${v[max_connections]} =~ $maxconn_re ]]; then
    row_error "max_connections is not default or a positive integer: ${v[max_connections]}"
    return 1
  fi
  case "${v[protocol]}" in
  h1 | h2) ;;
  *)
    row_error "protocol is not h1|h2: ${v[protocol]}"
    return 1
    ;;
  esac
  if ! in_array "${v[workload]}" "${all_workloads[@]}"; then
    row_error "workload is not declared: ${v[workload]}"
    return 1
  fi
  if ! [[ ${v[handshake]} =~ ^(cold|reuse|none)$ ]]; then
    row_error "handshake is not cold|reuse|none: ${v[handshake]}"
    return 1
  fi
  if is_leanin_h2bp "$arm" "$proto" "$workload"; then
    if [ "${v[backpressure_prefix_bytes]}" != "98304" ]; then
      row_error "backpressure_prefix_bytes must be 98304, got ${v[backpressure_prefix_bytes]}"
      return 1
    fi
    if [ "${v[backpressure_cancel]}" != "true" ]; then
      row_error "backpressure_cancel must be true, got ${v[backpressure_cancel]}"
      return 1
    fi
  fi
  if [ "$kind" = headroom ]; then
    local exp_source="hyper-${proto}-multi"
    if [ "${v[source_arm]}" != "$exp_source" ]; then
      row_error "source_arm is ${v[source_arm]}, expected $exp_source"
      return 1
    fi
  fi

  local exp_client exp_runtime exp_handshake
  exp_client="$(arm_client "$arm")"
  exp_runtime="$(arm_runtime "$arm")"
  exp_handshake="$(expected_handshake "$arm" "$proto" "$workload" "$handshake")"
  local -a expected_pairs=(
    "round=$exp_round"
    "arm=$arm"
    "client=$exp_client"
    "runtime=$exp_runtime"
    "protocol=$proto"
    "workload=$workload"
    "workers=$exp_workers"
    "clients=$exp_clients"
    "connections=$exp_conns"
    "max_connections=$exp_maxconn"
    "m=$exp_m"
    "concurrency=$exp_conc"
    "pending_limit=$exp_pending"
    "handshake=$exp_handshake"
    "warmup_s=$exp_warm"
    "measure_s=$exp_measure"
  )
  local pair
  for pair in "${expected_pairs[@]}"; do
    key="${pair%%=*}"
    val="${pair#*=}"
    if [ "${v[$key]}" != "$val" ]; then
      row_error "$key ${v[$key]} != expected $val"
      return 1
    fi
  done
  local exp_model=""
  case "${exp_client}:${exp_runtime}" in
  leanin:leanin) exp_model=single-process-carrier-threads ;;
  std:std) exp_model=single-process-client-facade ;;
  node:single) exp_model=single-process-event-loop ;;
  hyper:single) exp_model=single-process-current-thread-runtime ;;
  hyper:multi) exp_model=single-process-multi-thread-tokio-runtime ;;
  esac
  if [ "${v[client_process_model]}" != "$exp_model" ]; then
    row_error "client_process_model=${v[client_process_model]} expected $exp_model"
    return 1
  fi
  if [ "${v[client_role]}" != "client-vs-anchor" ]; then
    row_error "client_role=${v[client_role]} expected client-vs-anchor"
    return 1
  fi
  local exp_cpu=""
  if [ "$exp_client" = std ]; then
    exp_cpu=std-invocation-proc-tree
  else
    exp_cpu=client-window-self
  fi
  if [ "${v[cpu_construction]}" != "$exp_cpu" ]; then
    row_error "cpu_construction=${v[cpu_construction]} expected $exp_cpu"
    return 1
  fi
  if [ "${v[server_cpu_construction]}" != "peer-proc-tree-invocation" ]; then
    row_error "server_cpu_construction=${v[server_cpu_construction]} expected peer-proc-tree-invocation"
    return 1
  fi
  if [[ ! ${v[server_construction]} =~ ^anchor-hyper\;runtime=(single|multi)\;workers=([1-9][0-9]*)\;declared_workers=([1-9][0-9]*|auto)\;workload=([a-z]+)\;max_streams=([0-9]+)$ ]]; then
    row_error "server_construction invalid: ${v[server_construction]}"
    return 1
  fi
  local srv_workload="${BASH_REMATCH[4]}" srv_max="${BASH_REMATCH[5]}"
  local exp_srv_workload="$workload"
  if [ "$workload" = handshake ]; then exp_srv_workload=bodyless; fi
  if [ "$srv_workload" != "$exp_srv_workload" ]; then
    row_error "server_construction workload=$srv_workload expected $exp_srv_workload"
    return 1
  fi
  local exp_max_streams=0
  if [ "$proto" = h2 ]; then exp_max_streams="$exp_m"; fi
  if [ "$srv_max" != "$exp_max_streams" ]; then
    row_error "server_construction max_streams=$srv_max expected $exp_max_streams"
    return 1
  fi
  if [ "${v[match_class]}" != "diagnostic-only" ]; then
    row_error "match_class=${v[match_class]} expected diagnostic-only"
    return 1
  fi
  if [ "${v[matched_against]}" != "none" ]; then
    row_error "matched_against=${v[matched_against]} expected none"
    return 1
  fi
  if [ "${v[diagnostic_reason]}" != "focused-client-harness" ]; then
    row_error "diagnostic_reason=${v[diagnostic_reason]} expected focused-client-harness"
    return 1
  fi
  return 0
}

# Validate one raw cperf-client row in a per-job .row file: pinned 21-key
# legacy raw schema for std/node/hyper arms; 30-key LeanIn raw rows that append
# the CPU/sampler/construction tail after p99_ns; 32-key LeanIn H2
# backpressure raw rows whose 98304 prefix/cancel suffix keys come last after
# lane_loops; plus numeric/relation formats and bound construction.
# $1 line, $2 arm, $3 proto, $4 workload, $5 workers, $6 connections,
# $7 max_connections, $8 m, $9 concurrency, ${10} pending_limit,
# ${11} scheduled handshake, ${12} warmup_s (3-decimal), ${13} measure_s.
check_raw_row() {
  local line="$1" arm="$2" proto="$3" workload="$4" exp_workers="$5"
  local exp_conns="$6" exp_maxconn="$7" exp_m="$8" exp_conc="$9"
  local exp_pending="${10}" handshake="${11}" exp_warm="${12}" exp_measure="${13}"
  if ! validate_arm_protocol_workload "raw expectation" "$arm" "$proto" "$workload"; then
    return 1
  fi
  if [[ $line == *$'\n'* ]]; then
    raw_error "line contains a newline"
    return 1
  fi
  if [[ $line != "cperf-client "* ]]; then
    raw_error "missing cperf-client prefix"
    return 1
  fi
  local -a toks=()
  read -r -a toks <<<"$line"
  if [ "${toks[*]}" != "$line" ]; then
    raw_error "leading, trailing or repeated whitespace"
    return 1
  fi
  local row_client="" tok_scan
  for tok_scan in "${toks[@]}"; do
    case "$tok_scan" in
    client=*)
      row_client="${tok_scan#client=}"
      break
      ;;
    esac
  done
  local is_leanin=0
  if is_leanin_arm "$arm" || [ "$row_client" = leanin ]; then
    is_leanin=1
  fi
  local -a keys=("${RAW_KEYS[@]}")
  if [ "$is_leanin" -eq 1 ]; then
    keys+=("${LEANIN_RAW_TAIL_KEYS[@]}")
  fi
  if is_leanin_h2bp "$arm" "$proto" "$workload"; then
    keys+=("${RAW_BP_SUFFIX_KEYS[@]}")
  fi
  if [ "${#toks[@]}" -ne "$((${#keys[@]} + 1))" ]; then
    raw_error "expected $((${#keys[@]} + 1)) tokens, got ${#toks[@]}"
    return 1
  fi
  local -A v=()
  local i key tok val
  for ((i = 0; i < ${#keys[@]}; i++)); do
    key="${keys[$i]}"
    tok="${toks[$((i + 1))]}"
    case "$tok" in
    "$key="*) ;;
    *)
      raw_error "position $((i + 1)) expected ${key}=<value>, got ${tok}"
      return 1
      ;;
    esac
    val="${tok#"$key="}"
    if [ -z "$val" ]; then
      raw_error "empty value for $key"
      return 1
    fi
    v["$key"]="$val"
  done

  local pos_re='^[1-9][0-9]*$'
  local uint_re='^[0-9]+$'
  local dec3_re='^[0-9]+\.[0-9]{3}$'
  local maxconn_re='^(default|[1-9][0-9]*)$'
  for key in workers declared_workers connections m concurrency pending_limit; do
    if ! [[ ${v[$key]} =~ $pos_re ]]; then
      raw_error "$key is not a positive integer: ${v[$key]}"
      return 1
    fi
  done
  if ! [[ ${v[completed]} =~ $pos_re ]]; then
    raw_error "completed is not a positive integer: ${v[completed]}"
    return 1
  fi
  for key in failed busy p50_ns p99_ns; do
    if ! [[ ${v[$key]} =~ $uint_re ]]; then
      raw_error "$key is not an unsigned integer: ${v[$key]}"
      return 1
    fi
  done
  if [ "${v[failed]}" != "0" ]; then
    raw_error "failed must be 0: ${v[failed]}"
    return 1
  fi
  if [ "${v[busy]}" != "0" ]; then
    raw_error "busy must be 0: ${v[busy]}"
    return 1
  fi
  if ! awk -v a="${v[p50_ns]}" -v b="${v[p99_ns]}" 'BEGIN { exit !(a + 0 <= b + 0) }'; then
    raw_error "p50_ns > p99_ns: ${v[p50_ns]} > ${v[p99_ns]}"
    return 1
  fi
  for key in warmup_s measure_s wall_s req_s; do
    if ! [[ ${v[$key]} =~ $dec3_re ]]; then
      raw_error "$key is not a nonnegative three-decimal number: ${v[$key]}"
      return 1
    fi
  done
  if [ "$is_leanin" -eq 1 ]; then
    for key in window_cpu_s pre_window_cpu_s total_cpu_s total_wall_s; do
      if ! [[ ${v[$key]} =~ $dec3_re ]]; then
        raw_error "$key is not a nonnegative three-decimal number: ${v[$key]}"
        return 1
      fi
    done
    if ! [[ ${v[max_ns]} =~ $uint_re ]]; then
      raw_error "max_ns is not an unsigned integer: ${v[max_ns]}"
      return 1
    fi
    for key in sampler_buckets task_count; do
      if ! [[ ${v[$key]} =~ $pos_re ]]; then
        raw_error "$key is not a positive integer: ${v[$key]}"
        return 1
      fi
    done
    if [ "${v[sampler_kind]}" != "bounded-log-histogram" ]; then
      raw_error "sampler_kind=${v[sampler_kind]} expected bounded-log-histogram"
      return 1
    fi
    if [ "${v[sampler_buckets]}" != "514" ]; then
      raw_error "sampler_buckets=${v[sampler_buckets]} expected 514"
      return 1
    fi
    if ! [[ ${v[lane_loops]} =~ ^[0-9]+:[0-9]+(,[0-9]+:[0-9]+)*$ ]]; then
      raw_error "lane_loops is malformed: ${v[lane_loops]}"
      return 1
    fi
    local lane_sum
    lane_sum="$(awk -v s="${v[lane_loops]}" 'BEGIN { n=split(s, parts, ","); sum=0; for (i=1; i<=n; i++) { split(parts[i], lp, ":"); sum += lp[2] + 0 } print sum }')"
    if [ "$lane_sum" -ne "${v[task_count]}" ]; then
      raw_error "lane_loops loop sum $lane_sum != task_count ${v[task_count]}"
      return 1
    fi
    if ! awk -v a="${v[max_ns]}" -v b="${v[p99_ns]}" 'BEGIN { exit !(a + 0 >= b + 0) }'; then
      raw_error "max_ns < p99_ns: ${v[max_ns]} < ${v[p99_ns]}"
      return 1
    fi
  fi
  if ! [[ ${v[max_connections]} =~ $maxconn_re ]]; then
    raw_error "max_connections is not default or a positive integer: ${v[max_connections]}"
    return 1
  fi
  case "${v[protocol]}" in
  h1 | h2) ;;
  *)
    raw_error "protocol is not h1|h2: ${v[protocol]}"
    return 1
    ;;
  esac
  if ! in_array "${v[workload]}" "${all_workloads[@]}"; then
    raw_error "workload is not declared: ${v[workload]}"
    return 1
  fi
  if ! [[ ${v[handshake]} =~ ^(cold|reuse|none)$ ]]; then
    raw_error "handshake is not cold|reuse|none: ${v[handshake]}"
    return 1
  fi
  if is_leanin_h2bp "$arm" "$proto" "$workload"; then
    if [ "${v[backpressure_prefix_bytes]}" != "98304" ]; then
      raw_error "backpressure_prefix_bytes must be 98304, got ${v[backpressure_prefix_bytes]}"
      return 1
    fi
    if [ "${v[backpressure_cancel]}" != "true" ]; then
      raw_error "backpressure_cancel must be true, got ${v[backpressure_cancel]}"
      return 1
    fi
  fi

  local exp_client exp_runtime exp_handshake
  exp_client="$(arm_client "$arm")"
  exp_runtime="$(arm_runtime "$arm")"
  exp_handshake="$(expected_handshake "$arm" "$proto" "$workload" "$handshake")"
  local -a expected_pairs=(
    "client=$exp_client"
    "protocol=$proto"
    "workload=$workload"
    "runtime=$exp_runtime"
    "workers=$exp_workers"
    "declared_workers=$exp_workers"
    "connections=$exp_conns"
    "max_connections=$exp_maxconn"
    "m=$exp_m"
    "concurrency=$exp_conc"
    "pending_limit=$exp_pending"
    "handshake=$exp_handshake"
    "warmup_s=$exp_warm"
    "measure_s=$exp_measure"
  )
  local pair
  for pair in "${expected_pairs[@]}"; do
    key="${pair%%=*}"
    val="${pair#*=}"
    if [ "${v[$key]}" != "$val" ]; then
      raw_error "$key ${v[$key]} != expected $val"
      return 1
    fi
  done
  return 0
}

# Validate that a cperf-headroom line is the exact derived row of a hyper-multi
# cperf line: same 28 core fields plus source_arm=<source arm> after peer_port.
check_headroom_pair() {
  local label="$1" source_line="$2" headroom_line="$3"
  if [[ $source_line == *$'\n'* ]] || [[ $headroom_line == *$'\n'* ]]; then
    row_error "$label: newline in headroom pair"
    return 1
  fi
  if [[ $source_line != "cperf "* ]]; then
    row_error "$label: source row is not cperf"
    return 1
  fi
  if [[ $headroom_line != "cperf-headroom "* ]]; then
    row_error "$label: headroom row is not cperf-headroom"
    return 1
  fi
  local -a stoks=() htoks=()
  read -r -a stoks <<<"$source_line"
  read -r -a htoks <<<"$headroom_line"
  if [ "${stoks[*]}" != "$source_line" ] || [ "${htoks[*]}" != "$headroom_line" ]; then
    row_error "$label: leading, trailing or repeated whitespace in headroom pair"
    return 1
  fi
  if [ "${#stoks[@]}" -ne 41 ]; then
    row_error "$label: source row has ${#stoks[@]} tokens, expected 41"
    return 1
  fi
  if [ "${#htoks[@]}" -ne 42 ]; then
    row_error "$label: headroom row has ${#htoks[@]} tokens, expected 42"
    return 1
  fi
  local arm_tok="${stoks[2]}" source_arm
  case "$arm_tok" in
  arm=*) source_arm="${arm_tok#arm=}" ;;
  *)
    row_error "$label: source row arm token missing: ${arm_tok}"
    return 1
    ;;
  esac
  case "$source_arm" in
  hyper-h1-multi | hyper-h2-multi) ;;
  *)
    row_error "$label: headroom source arm is not hyper multi: $source_arm"
    return 1
    ;;
  esac
  local expected="cperf-headroom ${source_line#cperf } source_arm=$source_arm"
  if [ "$headroom_line" != "$expected" ]; then
    row_error "$label: headroom row does not match its source hyper-multi row"
    return 1
  fi
  return 0
}

# Same-invocation synthetic detector controls.
synthetic_control() {
  local label="$1" expect="$2"
  shift 2
  if "$@" >/dev/null 2>&1; then
    if [ "$expect" = accept ]; then
      printf 'PASS control %s: detector accepts valid synthetic sample\n' "$label"
    else
      printf 'FAIL control %s: detector accepted malformed synthetic sample\n' "$label" >&2
      fail=1
    fi
  else
    if [ "$expect" = reject ]; then
      printf 'PASS control %s: detector rejects malformed synthetic sample\n' "$label"
    else
      printf 'FAIL control %s: detector rejected valid synthetic sample\n' "$label" >&2
      fail=1
    fi
  fi
  return 0
}

# Issue #211 coverage exemption: only the two Lean H2 duplex rows that are not
# part of the stable bounded duplex arms may be absent from bounded coverage.
coverage_job_satisfied() {
  local file="$1" arm="$2" proto="$3" workload="$4" cov_line="$5"
  if grep -Fxq -- "$cov_line" "$file"; then
    return 0
  fi
  if [ "$arm" = lean-client-n4 ] && [ "$proto" = h2 ] && [ "$workload" = duplex ]; then
    return 0
  fi
  if [ "$arm" = lean-client-n8 ] && [ "$proto" = h2 ] && [ "$workload" = duplex ]; then
    return 0
  fi
  return 1
}

controls_dir="$WORKDIR/controls"
mkdir -p "$controls_dir" || {
  printf 'FAIL could not create controls directory\n' >&2
  exit 1
}

synthetic_coverage_empty="$controls_dir/coverage-empty.tsv"
: >"$synthetic_coverage_empty" || {
  printf 'FAIL could not create synthetic coverage file\n' >&2
  exit 1
}
synthetic_coverage_observed="$controls_dir/coverage-observed.tsv"
printf '%s\n' \
  'lean-client-n1|h2|bodyless|default|8|1|none|leanin|1|1|64' \
  >"$synthetic_coverage_observed" || {
  printf 'FAIL could not create observed synthetic coverage file\n' >&2
  exit 1
}
synthetic_control coverage-exempt-n4-h2-duplex accept \
  coverage_job_satisfied "$synthetic_coverage_empty" \
  lean-client-n4 h2 duplex 'lean-client-n4|h2|duplex|default|8|2|none|leanin|4|1|64'
synthetic_control coverage-exempt-n8-h2-duplex accept \
  coverage_job_satisfied "$synthetic_coverage_empty" \
  lean-client-n8 h2 duplex 'lean-client-n8|h2|duplex|default|8|2|none|leanin|8|1|64'
synthetic_control coverage-reject-n4-h2-small reject \
  coverage_job_satisfied "$synthetic_coverage_empty" \
  lean-client-n4 h2 small 'lean-client-n4|h2|small|default|8|8|none|leanin|4|1|64'
synthetic_control coverage-reject-n4-h1-duplex reject \
  coverage_job_satisfied "$synthetic_coverage_empty" \
  lean-client-n4 h1 duplex 'lean-client-n4|h1|duplex|default|1|8|none|leanin|4|1|64'
synthetic_control coverage-reject-n1-h2-duplex reject \
  coverage_job_satisfied "$synthetic_coverage_empty" \
  lean-client-n1 h2 duplex 'lean-client-n1|h2|duplex|default|8|2|none|leanin|1|1|64'
synthetic_control coverage-observed-nonexempt accept \
  coverage_job_satisfied "$synthetic_coverage_observed" \
  lean-client-n1 h2 bodyless 'lean-client-n1|h2|bodyless|default|8|1|none|leanin|1|1|64'

write_synthetic_meta() {
  local path="$1"
  cat >"$path" <<'EOF'
cperf-meta timestamp=2026-01-01T00:00:00Z
cperf-meta host=sample-host
cperf-meta kernel=6.0.0-sample
cperf-meta arch=x86_64
cperf-meta nproc=8
cperf-meta nproc_all=8
cperf-meta cpu_model=Sample CPU Model
cperf-meta cpu_governor=performance
cperf-meta lscpu_architecture=x86_64
cperf-meta lscpu_cpu_online=0-7
cperf-meta lscpu_threads_per_core=1
cperf-meta lscpu_cores_per_socket=8
cperf-meta lscpu_sockets=1
cperf-meta lscpu_numa_nodes=1
cperf-meta cpu_online=0-7
cperf-meta cpus_allowed_list=0-7
cperf-meta OMP_NUM_THREADS=unset
cperf-meta LEAN_NUM_THREADS=unset
cperf-meta node_version=v22.11.0
cperf-meta cargo_version=cargo 1.80.0 (sample)
cperf-meta rustc_version=rustc 1.80.0 (sample)
cperf-meta hyper_version=1.13.1
cperf-meta tokio_version=1.54.2
cperf-meta lean_version=Lean (version 4.35.0, sample)
cperf-meta lean_commit=0123456789abcdef0123456789abcdef01234567
cperf-meta git_head=0123456789abcdef0123456789abcdef01234567
cperf-meta leanin_pin=v0.26.0
cperf-meta pinning=none
cperf-meta server_cpus=none
cperf-meta client_cpus=none
cperf-meta load_before=0.10
cperf-meta load_after=0.15
cperf-meta warmup_seconds=0.05
cperf-meta measure_seconds=0.05
cperf-meta rounds=2
cperf-meta arms=lean-client-n1,hyper-h1-multi
cperf-meta workloads=bodyless,backpressure
cperf-meta out_dir=/tmp/synthetic-out
cperf-meta headroom_construction=derived from hyper-h1-multi and hyper-h2-multi cperf rows; no separate headroom process
cperf-meta caveat=sample caveat
EOF
}

meta_good="$controls_dir/meta-good"
write_synthetic_meta "$meta_good"
meta_expect=(2 0.05 0.05 'lean-client-n1,hyper-h1-multi' 'bodyless,backpressure' '/tmp/synthetic-out' none none none)
synthetic_control meta-valid accept check_meta_file meta-valid "$meta_good" "${meta_expect[@]}"

grep -v '^cperf-meta host=' "$meta_good" >"$controls_dir/meta-missing"
synthetic_control meta-missing-key reject check_meta_file meta-missing "$controls_dir/meta-missing" "${meta_expect[@]}"
{
  cat "$meta_good"
  printf 'cperf-meta host=sample-host\n'
} >"$controls_dir/meta-duplicate"
synthetic_control meta-duplicate-key reject check_meta_file meta-duplicate "$controls_dir/meta-duplicate" "${meta_expect[@]}"
awk 'NR==2 { saved=$0; next } NR==3 { print; print saved; next } { print }' \
  "$meta_good" >"$controls_dir/meta-order"
synthetic_control meta-wrong-order reject check_meta_file meta-order "$controls_dir/meta-order" "${meta_expect[@]}"
sed 's/^cperf-meta caveat=.*/cperf-meta caveat=/' "$meta_good" >"$controls_dir/meta-empty"
synthetic_control meta-empty-value reject check_meta_file meta-empty "$controls_dir/meta-empty" "${meta_expect[@]}"
sed 's/^cperf-meta nproc=8$/cperf-meta nproc=abc/' "$meta_good" >"$controls_dir/meta-numeric"
synthetic_control meta-bad-numeric reject check_meta_file meta-numeric "$controls_dir/meta-numeric" "${meta_expect[@]}"
sed 's/^cperf-meta timestamp=.*/cperf-meta timestamp=not-a-time/' "$meta_good" >"$controls_dir/meta-ts"
synthetic_control meta-bad-timestamp reject check_meta_file meta-ts "$controls_dir/meta-ts" "${meta_expect[@]}"
sed 's/^cperf-meta git_head=.*/cperf-meta git_head=xyz/' "$meta_good" >"$controls_dir/meta-git"
synthetic_control meta-bad-git-head reject check_meta_file meta-git "$controls_dir/meta-git" "${meta_expect[@]}"
sed 's/^cperf-meta pinning=none$/cperf-meta pinning=server=taskset -c 0; client=bogus/' \
  "$meta_good" >"$controls_dir/meta-pinning-bad"
synthetic_control meta-bad-pinning reject check_meta_file meta-pinning-bad "$controls_dir/meta-pinning-bad" "${meta_expect[@]}"
sed 's/^cperf-meta load_before=.*/cperf-meta load_before=-1/' "$meta_good" >"$controls_dir/meta-load"
synthetic_control meta-bad-load reject check_meta_file meta-load "$controls_dir/meta-load" "${meta_expect[@]}"
sed 's/^cperf-meta rounds=2$/cperf-meta rounds=3/' "$meta_good" >"$controls_dir/meta-rounds"
synthetic_control meta-mismatched-rounds reject check_meta_file meta-rounds "$controls_dir/meta-rounds" "${meta_expect[@]}"
sed -e 's/^cperf-meta server_cpus=none$/cperf-meta server_cpus=0/' \
  "$meta_good" >"$controls_dir/meta-inconsistent"
synthetic_control meta-inconsistent-pinning reject check_meta_file meta-inconsistent "$controls_dir/meta-inconsistent" "${meta_expect[@]}"
sed -e 's/^cperf-meta pinning=none$/cperf-meta pinning=server=taskset -c 0; client=taskset -c 2/' \
  -e 's/^cperf-meta server_cpus=none$/cperf-meta server_cpus=0/' \
  -e 's/^cperf-meta client_cpus=none$/cperf-meta client_cpus=2/' \
  "$meta_good" >"$controls_dir/meta-pinned-both"
synthetic_control meta-pinned-both accept check_meta_file meta-pinned-both "$controls_dir/meta-pinned-both" \
  2 0.05 0.05 'lean-client-n1,hyper-h1-multi' 'bodyless,backpressure' '/tmp/synthetic-out' \
  'server=taskset -c 0; client=taskset -c 2' 0 2
sed -e 's/^cperf-meta pinning=none$/cperf-meta pinning=server=taskset -c 0; client=none/' \
  -e 's/^cperf-meta server_cpus=none$/cperf-meta server_cpus=0/' \
  "$meta_good" >"$controls_dir/meta-pinned-one"
synthetic_control meta-pinned-one-side accept check_meta_file meta-pinned-one "$controls_dir/meta-pinned-one" \
  2 0.05 0.05 'lean-client-n1,hyper-h1-multi' 'bodyless,backpressure' '/tmp/synthetic-out' \
  'server=taskset -c 0; client=none' 0 none

synthetic_cperf_h1='cperf round=1 arm=lean-client-n1 client=leanin runtime=leanin protocol=h1 workload=bodyless workers=1 clients=1 connections=1 max_connections=default m=1 concurrency=8 pending_limit=64 handshake=none warmup_s=0.050 measure_s=0.050 wall_s=0.150 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000 client_cpu_s=0.010 server_cpu_s=0.020 load_before=0.10 load_after=0.12 peer_port=40000 total_wall_s=0.250 window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 client_process_model=single-process-carrier-threads client_role=client-vs-anchor server_construction=anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=bodyless;max_streams=0 server_cpu_construction=peer-proc-tree-invocation match_class=diagnostic-only matched_against=none diagnostic_reason=focused-client-harness cpu_construction=client-window-self'
synthetic_cperf_h1bp='cperf round=1 arm=lean-standalone client=leanin runtime=leanin protocol=h1 workload=backpressure workers=1 clients=1 connections=1 max_connections=1 m=1 concurrency=8 pending_limit=64 handshake=none warmup_s=0.050 measure_s=0.050 wall_s=0.300 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000 client_cpu_s=0.010 server_cpu_s=0.020 load_before=0.10 load_after=0.12 peer_port=40002 total_wall_s=0.400 window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 client_process_model=single-process-carrier-threads client_role=client-vs-anchor server_construction=anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=backpressure;max_streams=0 server_cpu_construction=peer-proc-tree-invocation match_class=diagnostic-only matched_against=none diagnostic_reason=focused-client-harness cpu_construction=client-window-self'
synthetic_cperf_std='cperf round=1 arm=std-standalone client=std runtime=std protocol=h1 workload=small workers=1 clients=1 connections=1 max_connections=1 m=1 concurrency=8 pending_limit=64 handshake=none warmup_s=0.050 measure_s=0.050 wall_s=0.200 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000 client_cpu_s=0.010 server_cpu_s=0.020 load_before=0.10 load_after=0.12 peer_port=40003 total_wall_s=0.300 window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 client_process_model=single-process-client-facade client_role=client-vs-anchor server_construction=anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=small;max_streams=0 server_cpu_construction=peer-proc-tree-invocation match_class=diagnostic-only matched_against=none diagnostic_reason=focused-client-harness cpu_construction=std-invocation-proc-tree'
synthetic_cperf_node_h1='cperf round=1 arm=node-h1 client=node runtime=single protocol=h1 workload=small workers=1 clients=1 connections=1 max_connections=default m=1 concurrency=8 pending_limit=8 handshake=none warmup_s=0.050 measure_s=0.050 wall_s=0.200 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000 client_cpu_s=0.010 server_cpu_s=0.020 load_before=0.10 load_after=0.12 peer_port=40004 total_wall_s=0.300 window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 client_process_model=single-process-event-loop client_role=client-vs-anchor server_construction=anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=small;max_streams=0 server_cpu_construction=peer-proc-tree-invocation match_class=diagnostic-only matched_against=none diagnostic_reason=focused-client-harness cpu_construction=client-window-self'
synthetic_cperf_hyper_h1='cperf round=1 arm=hyper-h1-multi client=hyper runtime=multi protocol=h1 workload=bodyless workers=4 clients=1 connections=1 max_connections=default m=1 concurrency=8 pending_limit=8 handshake=none warmup_s=0.050 measure_s=0.050 wall_s=0.150 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000 client_cpu_s=0.010 server_cpu_s=0.020 load_before=0.10 load_after=0.12 peer_port=40005 total_wall_s=0.250 window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 client_process_model=single-process-multi-thread-tokio-runtime client_role=client-vs-anchor server_construction=anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=bodyless;max_streams=0 server_cpu_construction=peer-proc-tree-invocation match_class=diagnostic-only matched_against=none diagnostic_reason=focused-client-harness cpu_construction=client-window-self'
synthetic_cperf_hyper_h2='cperf round=1 arm=hyper-h2-multi client=hyper runtime=multi protocol=h2 workload=bodyless workers=4 clients=1 connections=1 max_connections=default m=8 concurrency=1 pending_limit=1 handshake=none warmup_s=0.050 measure_s=0.050 wall_s=0.150 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000 client_cpu_s=0.010 server_cpu_s=0.020 load_before=0.10 load_after=0.12 peer_port=40006 total_wall_s=0.250 window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 client_process_model=single-process-multi-thread-tokio-runtime client_role=client-vs-anchor server_construction=anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=bodyless;max_streams=8 server_cpu_construction=peer-proc-tree-invocation match_class=diagnostic-only matched_against=none diagnostic_reason=focused-client-harness cpu_construction=client-window-self'
synthetic_cperf_hyper_h2bp='cperf round=1 arm=hyper-h2-multi client=hyper runtime=multi protocol=h2 workload=backpressure workers=4 clients=1 connections=1 max_connections=default m=8 concurrency=1 pending_limit=1 handshake=none warmup_s=0.050 measure_s=0.050 wall_s=0.300 completed=4 failed=0 busy=0 req_s=40.000 p50_ns=1000 p99_ns=2000 client_cpu_s=0.010 server_cpu_s=0.020 load_before=0.10 load_after=0.12 peer_port=40007 total_wall_s=0.400 window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 client_process_model=single-process-multi-thread-tokio-runtime client_role=client-vs-anchor server_construction=anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=backpressure;max_streams=8 server_cpu_construction=peer-proc-tree-invocation match_class=diagnostic-only matched_against=none diagnostic_reason=focused-client-harness cpu_construction=client-window-self'
synthetic_cperf_h2bp='cperf round=1 arm=lean-standalone client=leanin runtime=leanin protocol=h2 workload=backpressure workers=1 clients=1 connections=1 max_connections=default m=8 concurrency=1 pending_limit=64 handshake=cold warmup_s=0.050 measure_s=0.050 wall_s=0.300 completed=2 failed=0 busy=0 req_s=20.000 p50_ns=1000 p99_ns=2000 client_cpu_s=0.010 server_cpu_s=0.020 load_before=0.10 load_after=0.12 peer_port=40008 total_wall_s=0.400 window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 client_process_model=single-process-carrier-threads client_role=client-vs-anchor server_construction=anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=backpressure;max_streams=8 server_cpu_construction=peer-proc-tree-invocation match_class=diagnostic-only matched_against=none diagnostic_reason=focused-client-harness cpu_construction=client-window-self backpressure_prefix_bytes=98304 backpressure_cancel=true'

synthetic_hyper_h1_body="${synthetic_cperf_hyper_h1#cperf }"
synthetic_hyper_h2_body="${synthetic_cperf_hyper_h2#cperf }"
synthetic_headroom_h1="cperf-headroom ${synthetic_hyper_h1_body} source_arm=hyper-h1-multi"
synthetic_headroom_h2="cperf-headroom ${synthetic_hyper_h2_body} source_arm=hyper-h2-multi"

synthetic_control cperf-valid-h1 accept check_cperf_row "$synthetic_cperf_h1" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-valid-h1-backpressure accept check_cperf_row "$synthetic_cperf_h1bp" \
  cperf 1 lean-standalone h1 backpressure 1 1 1 1 1 8 64 none 0.050 0.050
synthetic_control cperf-valid-std accept check_cperf_row "$synthetic_cperf_std" \
  cperf 1 std-standalone h1 small 1 1 1 1 1 8 64 none 0.050 0.050
synthetic_control cperf-valid-node-h1 accept check_cperf_row "$synthetic_cperf_node_h1" \
  cperf 1 node-h1 h1 small 1 1 1 default 1 8 8 none 0.050 0.050
synthetic_control cperf-valid-hyper-h1 accept check_cperf_row "$synthetic_cperf_hyper_h1" \
  cperf 1 hyper-h1-multi h1 bodyless 4 1 1 default 1 8 8 none 0.050 0.050
synthetic_control cperf-valid-hyper-h2 accept check_cperf_row "$synthetic_cperf_hyper_h2" \
  cperf 1 hyper-h2-multi h2 bodyless 4 1 1 default 8 1 1 none 0.050 0.050
synthetic_control cperf-valid-hyper-h2bp accept check_cperf_row "$synthetic_cperf_hyper_h2bp" \
  cperf 1 hyper-h2-multi h2 backpressure 4 1 1 default 8 1 1 none 0.050 0.050
synthetic_control cperf-valid-h2bp accept check_cperf_row "$synthetic_cperf_h2bp" \
  cperf 1 lean-standalone h2 backpressure 1 1 1 default 8 1 64 none 0.050 0.050
synthetic_control headroom-valid-h1 accept check_cperf_row "$synthetic_headroom_h1" \
  headroom 1 hyper-h1-multi h1 bodyless 4 1 1 default 1 8 8 none 0.050 0.050
synthetic_control headroom-valid-h2 accept check_cperf_row "$synthetic_headroom_h2" \
  headroom 1 hyper-h2-multi h2 bodyless 4 1 1 default 8 1 1 none 0.050 0.050

synthetic_control cperf-missing-key reject check_cperf_row \
  "${synthetic_cperf_h1/ max_connections=default/}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-duplicate-key reject check_cperf_row "$synthetic_cperf_h1 m=1" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-wrong-key-order reject check_cperf_row \
  "${synthetic_cperf_h1/completed=10 failed=0/failed=0 completed=10}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-mismatched-concurrency reject check_cperf_row \
  "${synthetic_cperf_h1/concurrency=8 pending_limit=64/concurrency=4 pending_limit=4}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-mismatched-connections reject check_cperf_row \
  "${synthetic_cperf_h1/connections=1 max_connections=default/connections=2 max_connections=default}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-mismatched-workload reject check_cperf_row \
  "${synthetic_cperf_h1/workload=bodyless/workload=small}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-mismatched-clients reject check_cperf_row \
  "${synthetic_cperf_h1/clients=1/clients=2}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-mismatched-arm reject check_cperf_row \
  "${synthetic_cperf_h1/arm=lean-client-n1/arm=lean-client-n2}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-mismatched-round reject check_cperf_row \
  "${synthetic_cperf_h1/round=1/round=2}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-mismatched-handshake reject check_cperf_row \
  "${synthetic_cperf_h1/handshake=none/handshake=cold}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-mismatched-warmup reject check_cperf_row \
  "${synthetic_cperf_h1/warmup_s=0.050/warmup_s=0.100}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-expected-connections reject check_cperf_row "$synthetic_cperf_h1" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 2 default 1 8 64 none 0.050 0.050
synthetic_control cperf-p50-gt-p99 reject check_cperf_row \
  "${synthetic_cperf_h1/p50_ns=1000 p99_ns=2000/p50_ns=9000 p99_ns=2000}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-nonzero-failed reject check_cperf_row \
  "${synthetic_cperf_h1/failed=0/failed=1}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-nonzero-busy reject check_cperf_row \
  "${synthetic_cperf_h1/busy=0/busy=1}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-zero-completed reject check_cperf_row \
  "${synthetic_cperf_h1/completed=10/completed=0}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-bad-decimal reject check_cperf_row \
  "${synthetic_cperf_h1/warmup_s=0.050/warmup_s=0.05}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-bad-cpu-decimal reject check_cperf_row \
  "${synthetic_cperf_h1/client_cpu_s=0.010/client_cpu_s=0.01}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-bad-integer reject check_cperf_row \
  "${synthetic_cperf_h1/completed=10/completed=ten}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-negative-value reject check_cperf_row \
  "${synthetic_cperf_h1/p50_ns=1000/p50_ns=-1}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-bad-load reject check_cperf_row \
  "${synthetic_cperf_h1/load_before=0.10/load_before=-0.1}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-port-zero reject check_cperf_row \
  "${synthetic_cperf_h1/peer_port=40000/peer_port=0}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-port-too-large reject check_cperf_row \
  "${synthetic_cperf_h1/peer_port=40000/peer_port=65536}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-port-nonnumeric reject check_cperf_row \
  "${synthetic_cperf_h1/peer_port=40000/peer_port=abc}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-empty-value reject check_cperf_row \
  "${synthetic_cperf_h1/handshake=none/handshake=}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-extra-token reject check_cperf_row "$synthetic_cperf_h1 extra=1" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-h2bp-missing-suffix reject check_cperf_row \
  "${synthetic_cperf_h2bp/ backpressure_prefix_bytes=98304 backpressure_cancel=true/}" \
  cperf 1 lean-standalone h2 backpressure 1 1 1 default 8 1 64 none 0.050 0.050
synthetic_control cperf-h2bp-wrong-handshake reject check_cperf_row \
  "${synthetic_cperf_h2bp/handshake=cold/handshake=none}" \
  cperf 1 lean-standalone h2 backpressure 1 1 1 default 8 1 64 none 0.050 0.050
synthetic_control cperf-h2bp-wrong-prefix reject check_cperf_row \
  "${synthetic_cperf_h2bp/backpressure_prefix_bytes=98304/backpressure_prefix_bytes=65536}" \
  cperf 1 lean-standalone h2 backpressure 1 1 1 default 8 1 64 none 0.050 0.050
synthetic_control cperf-h2bp-cancel-false reject check_cperf_row \
  "${synthetic_cperf_h2bp/backpressure_cancel=true/backpressure_cancel=false}" \
  cperf 1 lean-standalone h2 backpressure 1 1 1 default 8 1 64 none 0.050 0.050
synthetic_control cperf-h2bp-suffix-order reject check_cperf_row \
  "${synthetic_cperf_h2bp/backpressure_prefix_bytes=98304 backpressure_cancel=true/backpressure_cancel=true backpressure_prefix_bytes=98304}" \
  cperf 1 lean-standalone h2 backpressure 1 1 1 default 8 1 64 none 0.050 0.050
synthetic_h2bp_no_suffix="${synthetic_cperf_h2bp/ backpressure_prefix_bytes=98304 backpressure_cancel=true/}"
synthetic_h2bp_suffix_before_tail="${synthetic_h2bp_no_suffix/ total_wall_s=0.400/ backpressure_prefix_bytes=98304 backpressure_cancel=true total_wall_s=0.400}"
synthetic_control cperf-h2bp-suffix-before-tail reject check_cperf_row \
  "$synthetic_h2bp_suffix_before_tail" \
  cperf 1 lean-standalone h2 backpressure 1 1 1 default 8 1 64 none 0.050 0.050
synthetic_control cperf-h1bp-with-suffix reject check_cperf_row \
  "$synthetic_cperf_h1bp backpressure_prefix_bytes=98304 backpressure_cancel=true" \
  cperf 1 lean-standalone h1 backpressure 1 1 1 1 1 8 64 none 0.050 0.050
synthetic_control cperf-h1bp-cold reject check_cperf_row \
  "${synthetic_cperf_h1bp/handshake=none/handshake=cold}" \
  cperf 1 lean-standalone h1 backpressure 1 1 1 1 1 8 64 none 0.050 0.050
synthetic_control cperf-hyper-h2bp-with-suffix reject check_cperf_row \
  "$synthetic_cperf_hyper_h2bp backpressure_prefix_bytes=98304 backpressure_cancel=true" \
  cperf 1 hyper-h2-multi h2 backpressure 4 1 1 default 8 1 1 none 0.050 0.050
synthetic_control cperf-std-streaming-unsupported reject check_cperf_row "$synthetic_cperf_std" \
  cperf 1 std-standalone h1 streaming 1 1 1 1 1 8 64 none 0.050 0.050
synthetic_control cperf-std-h2-unsupported reject check_cperf_row "$synthetic_cperf_std" \
  cperf 1 std-standalone h2 small 1 1 1 1 1 8 64 none 0.050 0.050
synthetic_control cperf-h1-duplex-unsupported reject check_cperf_row "$synthetic_cperf_h1" \
  cperf 1 lean-client-n1 h1 duplex 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-node-h1-h2-unsupported reject check_cperf_row "$synthetic_cperf_node_h1" \
  cperf 1 node-h1 h2 bodyless 1 1 1 default 1 8 8 none 0.050 0.050

synthetic_control headroom-missing-source reject check_headroom_pair \
  headroom-missing-source "$synthetic_cperf_hyper_h1" "cperf-headroom ${synthetic_hyper_h1_body}"
synthetic_control headroom-wrong-source-arm reject check_headroom_pair \
  headroom-wrong-source-arm "$synthetic_cperf_hyper_h1" \
  "cperf-headroom ${synthetic_hyper_h1_body} source_arm=hyper-h2-multi"
synthetic_headroom_no_source="${synthetic_headroom_h1/ source_arm=hyper-h1-multi/}"
synthetic_headroom_source_before_tail="${synthetic_headroom_no_source/ total_wall_s=0.250/ source_arm=hyper-h1-multi total_wall_s=0.250}"
synthetic_control headroom-source-before-tail reject check_headroom_pair \
  headroom-source-before-tail "$synthetic_cperf_hyper_h1" \
  "$synthetic_headroom_source_before_tail"
synthetic_control headroom-mismatched-value reject check_headroom_pair \
  headroom-mismatched-value "$synthetic_cperf_hyper_h1" \
  "${synthetic_headroom_h1/completed=10/completed=11}"
synthetic_control headroom-non-multi-source reject check_headroom_pair \
  headroom-non-multi-source "$synthetic_cperf_h1" \
  "cperf-headroom ${synthetic_cperf_h1#cperf } source_arm=lean-client-n1"
synthetic_control headroom-missing-key reject check_cperf_row \
  "${synthetic_headroom_h1/ load_before=0.10/}" \
  headroom 1 hyper-h1-multi h1 bodyless 4 1 1 default 1 8 8 none 0.050 0.050
synthetic_control headroom-duplicate-key reject check_cperf_row "$synthetic_headroom_h1 load_before=0.10" \
  headroom 1 hyper-h1-multi h1 bodyless 4 1 1 default 1 8 8 none 0.050 0.050
synthetic_control headroom-wrong-order reject check_cperf_row \
  "${synthetic_headroom_h1/completed=10 failed=0/failed=0 completed=10}" \
  headroom 1 hyper-h1-multi h1 bodyless 4 1 1 default 1 8 8 none 0.050 0.050
synthetic_control headroom-mismatched-construction reject check_cperf_row \
  "${synthetic_headroom_h1/concurrency=8 pending_limit=8/concurrency=4 pending_limit=4}" \
  headroom 1 hyper-h1-multi h1 bodyless 4 1 1 default 1 8 8 none 0.050 0.050
synthetic_control headroom-extra-token reject check_cperf_row "$synthetic_headroom_h1 extra=1" \
  headroom 1 hyper-h1-multi h1 bodyless 4 1 1 default 1 8 8 none 0.050 0.050
synthetic_control headroom-wrong-source-parser reject check_cperf_row \
  "${synthetic_headroom_h1/source_arm=hyper-h1-multi/source_arm=hyper-h2-multi}" \
  headroom 1 hyper-h1-multi h1 bodyless 4 1 1 default 1 8 8 none 0.050 0.050
synthetic_control headroom-source-before-tail-parser reject check_cperf_row \
  "$synthetic_headroom_source_before_tail" \
  headroom 1 hyper-h1-multi h1 bodyless 4 1 1 default 1 8 8 none 0.050 0.050
synthetic_control headroom-on-cperf-rejected reject check_cperf_row \
  "$synthetic_cperf_hyper_h1 source_arm=hyper-h1-multi" \
  cperf 1 hyper-h1-multi h1 bodyless 4 1 1 default 1 8 8 none 0.050 0.050
synthetic_control cperf-source-arm-on-lean-rejected reject check_cperf_row \
  "$synthetic_cperf_h1 source_arm=lean-client-n1" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050

# Standardized tail, label, construction and suffix negatives.
synthetic_control cperf-tail-missing-total-wall reject check_cperf_row \
  "${synthetic_cperf_h1/ total_wall_s=0.250/}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-tail-reordered reject check_cperf_row \
  "${synthetic_cperf_h1/ total_wall_s=0.250 window_cpu_s=0.010/ window_cpu_s=0.010 total_wall_s=0.250}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-tail-unknown-key reject check_cperf_row \
  "${synthetic_cperf_h1/ total_wall_s=0.250/ total_wall=0.250}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-tail-extra-token reject check_cperf_row \
  "$synthetic_cperf_h1 extra=1" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-tail-bad-total-wall reject check_cperf_row \
  "${synthetic_cperf_h1/ total_wall_s=0.250/ total_wall_s=0.25}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-tail-bad-window-cpu reject check_cperf_row \
  "${synthetic_cperf_h1/ window_cpu_s=0.010/ window_cpu_s=0.01}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-tail-bad-pre-window-cpu reject check_cperf_row \
  "${synthetic_cperf_h1/ pre_window_cpu_s=0.000/ pre_window_cpu_s=0.0}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-tail-bad-total-cpu reject check_cperf_row \
  "${synthetic_cperf_h1/ total_cpu_s=0.010/ total_cpu_s=0.01}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-client-cpu-window-mismatch reject check_cperf_row \
  "${synthetic_cperf_h1/ window_cpu_s=0.010/ window_cpu_s=0.020}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-wrong-process-model reject check_cperf_row \
  "${synthetic_cperf_h1/ client_process_model=single-process-carrier-threads/ client_process_model=bogus}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-wrong-role reject check_cperf_row \
  "${synthetic_cperf_h1/ client_role=client-vs-anchor/ client_role=loadgen-anchor-server-ceiling}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-bad-server-construction reject check_cperf_row \
  "${synthetic_cperf_h1/ server_construction=anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=bodyless;max_streams=0/ server_construction=bad}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-server-workload-mismatch reject check_cperf_row \
  "${synthetic_cperf_h1/;workload=bodyless;max_streams=0/;workload=small;max_streams=0}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-server-max-streams-mismatch reject check_cperf_row \
  "${synthetic_cperf_hyper_h2/;max_streams=8/;max_streams=4}" \
  cperf 1 hyper-h2-multi h2 bodyless 4 1 1 default 8 1 1 none 0.050 0.050
synthetic_control cperf-wrong-server-cpu-construction reject check_cperf_row \
  "${synthetic_cperf_h1/ server_cpu_construction=peer-proc-tree-invocation/ server_cpu_construction=bogus}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-wrong-match-class reject check_cperf_row \
  "${synthetic_cperf_h1/ match_class=diagnostic-only/ match_class=matched-reference}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-wrong-matched-against reject check_cperf_row \
  "${synthetic_cperf_h1/ matched_against=none/ matched_against=bogus}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-wrong-diagnostic-reason reject check_cperf_row \
  "${synthetic_cperf_h1/ diagnostic_reason=focused-client-harness/ diagnostic_reason=concurrency-not-matched}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-wrong-cpu-construction reject check_cperf_row \
  "${synthetic_cperf_h1/ cpu_construction=client-window-self/ cpu_construction=std-invocation-proc-tree}" \
  cperf 1 lean-client-n1 h1 bodyless 1 1 1 default 1 8 64 none 0.050 0.050
synthetic_control cperf-std-wrong-cpu-construction reject check_cperf_row \
  "${synthetic_cperf_std/ cpu_construction=std-invocation-proc-tree/ cpu_construction=client-window-self}" \
  cperf 1 std-standalone h1 small 1 1 1 1 1 8 64 none 0.050 0.050
synthetic_control cperf-h2bp-suffix-before-cpu-construction reject check_cperf_row \
  "${synthetic_h2bp_no_suffix/ cpu_construction=client-window-self/ backpressure_prefix_bytes=98304 backpressure_cancel=true cpu_construction=client-window-self}" \
  cperf 1 lean-standalone h2 backpressure 1 1 1 default 8 1 64 none 0.050 0.050
synthetic_control cperf-h2bp-suffix-wrong-key reject check_cperf_row \
  "${synthetic_cperf_h2bp/ backpressure_prefix_bytes=/ backpressure_prefix=}" \
  cperf 1 lean-standalone h2 backpressure 1 1 1 default 8 1 64 none 0.050 0.050
synthetic_control headroom-source-before-tail-check reject check_cperf_row \
  "$synthetic_headroom_source_before_tail" \
  headroom 1 hyper-h1-multi h1 bodyless 4 1 1 default 1 8 8 none 0.050 0.050
synthetic_control headroom-tail-mismatch reject check_headroom_pair \
  headroom-tail-mismatch "$synthetic_cperf_hyper_h1" \
  "${synthetic_headroom_h1/ total_wall_s=0.250/ total_wall_s=0.251}"
synthetic_control headroom-tail-reordered reject check_cperf_row \
  "${synthetic_headroom_h1/ total_wall_s=0.250 window_cpu_s=0.010/ window_cpu_s=0.010 total_wall_s=0.250}" \
  headroom 1 hyper-h1-multi h1 bodyless 4 1 1 default 1 8 8 none 0.050 0.050

synthetic_raw_h1='cperf-client client=leanin protocol=h1 workload=bodyless runtime=leanin workers=1 declared_workers=1 connections=1 max_connections=default m=1 concurrency=8 pending_limit=64 handshake=none warmup_s=0.050 measure_s=0.050 wall_s=0.150 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000 window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 total_wall_s=0.150 max_ns=3000 sampler_kind=bounded-log-histogram sampler_buckets=514 task_count=8 lane_loops=0:8'
synthetic_raw_h1bp='cperf-client client=leanin protocol=h1 workload=backpressure runtime=leanin workers=1 declared_workers=1 connections=1 max_connections=1 m=1 concurrency=8 pending_limit=64 handshake=none warmup_s=0.050 measure_s=0.050 wall_s=0.300 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000 window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 total_wall_s=0.300 max_ns=3000 sampler_kind=bounded-log-histogram sampler_buckets=514 task_count=8 lane_loops=0:8'
synthetic_raw_h2bp='cperf-client client=leanin protocol=h2 workload=backpressure runtime=leanin workers=1 declared_workers=1 connections=1 max_connections=default m=8 concurrency=1 pending_limit=64 handshake=cold warmup_s=0.050 measure_s=0.050 wall_s=0.300 completed=2 failed=0 busy=0 req_s=20.000 p50_ns=1000 p99_ns=2000 window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 total_wall_s=0.300 max_ns=3000 sampler_kind=bounded-log-histogram sampler_buckets=514 task_count=1 lane_loops=0:1 backpressure_prefix_bytes=98304 backpressure_cancel=true'
synthetic_raw_std='cperf-client client=std protocol=h1 workload=small runtime=std workers=1 declared_workers=1 connections=1 max_connections=1 m=1 concurrency=8 pending_limit=64 handshake=none warmup_s=0.050 measure_s=0.050 wall_s=0.200 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000'
synthetic_raw_node='cperf-client client=node protocol=h1 workload=small runtime=single workers=1 declared_workers=1 connections=1 max_connections=default m=1 concurrency=8 pending_limit=8 handshake=none warmup_s=0.050 measure_s=0.050 wall_s=0.200 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000'
synthetic_raw_hyper='cperf-client client=hyper protocol=h1 workload=bodyless runtime=multi workers=4 declared_workers=4 connections=1 max_connections=default m=1 concurrency=8 pending_limit=8 handshake=none warmup_s=0.050 measure_s=0.050 wall_s=0.150 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000'

synthetic_control raw-valid-h1 accept check_raw_row "$synthetic_raw_h1" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-valid-h1bp accept check_raw_row "$synthetic_raw_h1bp" \
  lean-standalone h1 backpressure 1 1 1 1 8 64 none 0.050 0.050
synthetic_control raw-valid-h2bp accept check_raw_row "$synthetic_raw_h2bp" \
  lean-standalone h2 backpressure 1 1 default 8 1 64 none 0.050 0.050
synthetic_control raw-valid-std accept check_raw_row "$synthetic_raw_std" \
  std-standalone h1 small 1 1 1 1 8 64 none 0.050 0.050
synthetic_control raw-valid-node accept check_raw_row "$synthetic_raw_node" \
  node-h1 h1 small 1 1 default 1 8 8 none 0.050 0.050
synthetic_control raw-valid-hyper accept check_raw_row "$synthetic_raw_hyper" \
  hyper-h1-multi h1 bodyless 4 1 default 1 8 8 none 0.050 0.050
synthetic_control raw-missing-key reject check_raw_row \
  "${synthetic_raw_h1/ max_connections=default/}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-duplicate-key reject check_raw_row "$synthetic_raw_h1 m=1" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-wrong-key-order reject check_raw_row \
  "${synthetic_raw_h1/completed=10 failed=0/failed=0 completed=10}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-mismatched-declared reject check_raw_row \
  "${synthetic_raw_h1/declared_workers=1/declared_workers=2}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-mismatched-connections reject check_raw_row \
  "${synthetic_raw_h1/connections=1 max_connections=default/connections=2 max_connections=default}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-mismatched-concurrency reject check_raw_row \
  "${synthetic_raw_h1/concurrency=8 pending_limit=64/concurrency=4 pending_limit=4}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-mismatched-workload reject check_raw_row \
  "${synthetic_raw_h1/workload=bodyless/workload=small}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-mismatched-handshake reject check_raw_row \
  "${synthetic_raw_h1/handshake=none/handshake=cold}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-p50-gt-p99 reject check_raw_row \
  "${synthetic_raw_h1/p50_ns=1000 p99_ns=2000/p50_ns=9000 p99_ns=2000}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-nonzero-failed reject check_raw_row \
  "${synthetic_raw_h1/failed=0/failed=1}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-nonzero-busy reject check_raw_row \
  "${synthetic_raw_h1/busy=0/busy=1}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-zero-completed reject check_raw_row \
  "${synthetic_raw_h1/completed=10/completed=0}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-bad-decimal reject check_raw_row \
  "${synthetic_raw_h1/warmup_s=0.050/warmup_s=0.05}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-bad-integer reject check_raw_row \
  "${synthetic_raw_h1/completed=10/completed=ten}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-negative-value reject check_raw_row \
  "${synthetic_raw_h1/p50_ns=1000/p50_ns=-1}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-empty-value reject check_raw_row \
  "${synthetic_raw_h1/handshake=none/handshake=}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-extra-token reject check_raw_row "$synthetic_raw_h1 extra=1" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-h2bp-missing-suffix reject check_raw_row \
  "${synthetic_raw_h2bp/ backpressure_prefix_bytes=98304 backpressure_cancel=true/}" \
  lean-standalone h2 backpressure 1 1 default 8 1 64 none 0.050 0.050
synthetic_control raw-h2bp-wrong-handshake reject check_raw_row \
  "${synthetic_raw_h2bp/handshake=cold/handshake=none}" \
  lean-standalone h2 backpressure 1 1 default 8 1 64 none 0.050 0.050
synthetic_control raw-h2bp-wrong-prefix reject check_raw_row \
  "${synthetic_raw_h2bp/backpressure_prefix_bytes=98304/backpressure_prefix_bytes=65536}" \
  lean-standalone h2 backpressure 1 1 default 8 1 64 none 0.050 0.050
synthetic_control raw-h2bp-cancel-false reject check_raw_row \
  "${synthetic_raw_h2bp/backpressure_cancel=true/backpressure_cancel=false}" \
  lean-standalone h2 backpressure 1 1 default 8 1 64 none 0.050 0.050
synthetic_control raw-h2bp-suffix-order reject check_raw_row \
  "${synthetic_raw_h2bp/backpressure_prefix_bytes=98304 backpressure_cancel=true/backpressure_cancel=true backpressure_prefix_bytes=98304}" \
  lean-standalone h2 backpressure 1 1 default 8 1 64 none 0.050 0.050
synthetic_raw_h2bp_no_suffix="${synthetic_raw_h2bp/ backpressure_prefix_bytes=98304 backpressure_cancel=true/}"
synthetic_raw_h2bp_suffix_before_p99="${synthetic_raw_h2bp_no_suffix/ p99_ns=2000 / backpressure_prefix_bytes=98304 backpressure_cancel=true p99_ns=2000 }"
synthetic_raw_h2bp_suffix_before_tail="${synthetic_raw_h2bp_no_suffix/ p99_ns=2000 / p99_ns=2000 backpressure_prefix_bytes=98304 backpressure_cancel=true }"
synthetic_control raw-h2bp-suffix-before-p99 reject check_raw_row \
  "$synthetic_raw_h2bp_suffix_before_p99" \
  lean-standalone h2 backpressure 1 1 default 8 1 64 none 0.050 0.050
synthetic_control raw-h2bp-suffix-before-tail reject check_raw_row \
  "$synthetic_raw_h2bp_suffix_before_tail" \
  lean-standalone h2 backpressure 1 1 default 8 1 64 none 0.050 0.050
synthetic_control raw-h1bp-with-suffix reject check_raw_row \
  "$synthetic_raw_h1bp backpressure_prefix_bytes=98304 backpressure_cancel=true" \
  lean-standalone h1 backpressure 1 1 1 1 8 64 none 0.050 0.050
synthetic_control raw-std-streaming-unsupported reject check_raw_row "$synthetic_raw_std" \
  std-standalone h1 streaming 1 1 1 1 8 64 none 0.050 0.050
synthetic_control raw-h1-duplex-unsupported reject check_raw_row "$synthetic_raw_h1" \
  lean-client-n1 h1 duplex 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-node-h1-h2-unsupported reject check_raw_row "$synthetic_raw_node" \
  node-h1 h2 bodyless 1 1 default 1 8 8 none 0.050 0.050

# Appended LeanIn sampler/construction fields on h1/h1bp/h2bp and their
# legacy-row separation.
synthetic_control raw-missing-total-wall reject check_raw_row \
  "${synthetic_raw_h1/ total_wall_s=0.150/}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-missing-sampler-buckets reject check_raw_row \
  "${synthetic_raw_h1/ sampler_buckets=514/}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-missing-task-count reject check_raw_row \
  "${synthetic_raw_h1/ task_count=8/}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-missing-lane-loops reject check_raw_row \
  "${synthetic_raw_h1/ lane_loops=0:8/}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-h1-missing-tail reject check_raw_row \
  "${synthetic_raw_h1/ window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 total_wall_s=0.150 max_ns=3000 sampler_kind=bounded-log-histogram sampler_buckets=514 task_count=8 lane_loops=0:8/}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-wrong-sampler-kind reject check_raw_row \
  "${synthetic_raw_h1/sampler_kind=bounded-log-histogram/sampler_kind=array}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-sampler-buckets-513 reject check_raw_row \
  "${synthetic_raw_h1/sampler_buckets=514/sampler_buckets=513}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-sampler-buckets-zero reject check_raw_row \
  "${synthetic_raw_h1/sampler_buckets=514/sampler_buckets=0}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-bad-total-wall-short reject check_raw_row \
  "${synthetic_raw_h1/total_wall_s=0.150/total_wall_s=0.15}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-bad-total-wall-text reject check_raw_row \
  "${synthetic_raw_h1/total_wall_s=0.150/total_wall_s=abc}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-bad-max-ns-negative reject check_raw_row \
  "${synthetic_raw_h1/max_ns=3000/max_ns=-1}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-bad-max-ns-text reject check_raw_row \
  "${synthetic_raw_h1/max_ns=3000/max_ns=abc}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-max-ns-lt-p99 reject check_raw_row \
  "${synthetic_raw_h1/max_ns=3000/max_ns=1000}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-task-count-zero reject check_raw_row \
  "${synthetic_raw_h1/task_count=8/task_count=0}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-task-count-text reject check_raw_row \
  "${synthetic_raw_h1/task_count=8/task_count=abc}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-lane-loops-malformed reject check_raw_row \
  "${synthetic_raw_h1/lane_loops=0:8/lane_loops=0-8}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-lane-loops-colon reject check_raw_row \
  "${synthetic_raw_h1/lane_loops=0:8/lane_loops=0:}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-lane-loops-sum-mismatch reject check_raw_row \
  "${synthetic_raw_h1/lane_loops=0:8/lane_loops=0:7}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-tail-key-order reject check_raw_row \
  "${synthetic_raw_h1/sampler_kind=bounded-log-histogram sampler_buckets=514/sampler_buckets=514 sampler_kind=bounded-log-histogram}" \
  lean-client-n1 h1 bodyless 1 1 default 1 8 64 none 0.050 0.050
synthetic_control raw-std-with-tail reject check_raw_row \
  "$synthetic_raw_std window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 total_wall_s=0.200 max_ns=3000 sampler_kind=bounded-log-histogram sampler_buckets=514 task_count=8 lane_loops=0:8" \
  std-standalone h1 small 1 1 1 1 8 64 none 0.050 0.050
synthetic_control raw-node-with-tail reject check_raw_row \
  "$synthetic_raw_node window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 total_wall_s=0.200 max_ns=3000 sampler_kind=bounded-log-histogram sampler_buckets=514 task_count=8 lane_loops=0:8" \
  node-h1 h1 small 1 1 default 1 8 8 none 0.050 0.050
synthetic_control raw-hyper-with-tail reject check_raw_row \
  "$synthetic_raw_hyper window_cpu_s=0.010 pre_window_cpu_s=0.000 total_cpu_s=0.010 total_wall_s=0.150 max_ns=3000 sampler_kind=bounded-log-histogram sampler_buckets=514 task_count=8 lane_loops=0:8" \
  hyper-h1-multi h1 bodyless 4 1 default 1 8 8 none 0.050 0.050
synthetic_control raw-h2bp-wrong-sampler-kind reject check_raw_row \
  "${synthetic_raw_h2bp/sampler_kind=bounded-log-histogram/sampler_kind=array}" \
  lean-standalone h2 backpressure 1 1 default 8 1 64 none 0.050 0.050
synthetic_control raw-h2bp-task-count-zero reject check_raw_row \
  "${synthetic_raw_h2bp/task_count=1/task_count=0}" \
  lean-standalone h2 backpressure 1 1 default 8 1 64 none 0.050 0.050
synthetic_control raw-h2bp-bad-total-wall reject check_raw_row \
  "${synthetic_raw_h2bp/total_wall_s=0.300/total_wall_s=0.3}" \
  lean-standalone h2 backpressure 1 1 default 8 1 64 none 0.050 0.050

run_help_case() {
  local label="$1" flag="$2"
  local out="$WORKDIR/help-$label.out" err="$WORKDIR/help-$label.err"
  timeout 15s bash bench/scripts/run-client-perf.sh "$flag" </dev/null >"$out" 2>"$err"
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    printf 'FAIL help %s: exit status %d\n' "$label" "$rc" >&2
    sed -n '1,5p' "$out" >&2
    sed -n '1,5p' "$err" >&2
    fail=1
    return 1
  fi
  if grep -Eq '^(cperf-meta|cperf|cperf-headroom|cperf-client) |^PORT ' "$out"; then
    printf 'FAIL help %s: started work or emitted a row\n' "$label" >&2
    fail=1
    return 1
  fi
  if ! grep -Fq 'usage: bash bench/scripts/run-client-perf.sh' "$out"; then
    printf 'FAIL help %s: usage text missing from stdout\n' "$label" >&2
    fail=1
    return 1
  fi
  local token
  for token in lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8 \
    lean-standalone lean-originpool std-standalone node-h1 node-h2 \
    hyper-h1-single hyper-h1-multi hyper-h2-single hyper-h2-multi \
    bodyless small upload streaming duplex subscription handshake backpressure \
    --rounds --warmup-seconds --measure-seconds --out --arms --workloads \
    --server-cpus --client-cpus 'default 3' 'default 2' 'default 5' \
    'default bench/results/client-perf'; do
    if ! grep -Fq -- "$token" "$out"; then
      printf 'FAIL help %s: declared token missing from usage: %s\n' "$label" "$token" >&2
      fail=1
      return 1
    fi
  done
  printf 'PASS help %s: exit 0 with declared arms/workloads/options/defaults and no row\n' "$label"
}

expect_cli_reject() {
  local label="$1" pattern="$2"
  shift 2
  local out="$WORKDIR/reject-$label.out" err="$WORKDIR/reject-$label.err"
  timeout 120s bash bench/scripts/run-client-perf.sh "$@" </dev/null >"$out" 2>"$err"
  local rc=$?
  if [ "$rc" -eq 0 ]; then
    printf 'FAIL refusal %s: exited 0, expected nonzero\n' "$label" >&2
    fail=1
    return 1
  fi
  if [ "$rc" -eq 124 ]; then
    printf 'FAIL refusal %s: timed out instead of rejecting\n' "$label" >&2
    fail=1
    return 1
  fi
  if grep -Eq '^(cperf-meta|cperf|cperf-headroom|cperf-client) |^PORT ' "$out"; then
    printf 'FAIL refusal %s: emitted a row, metadata or started a peer\n' "$label" >&2
    fail=1
    return 1
  fi
  local combined
  combined="$(cat "$out" "$err")"
  if [ -z "$combined" ]; then
    printf 'FAIL refusal %s: no validation message\n' "$label" >&2
    fail=1
    return 1
  fi
  if ! printf '%s\n' "$combined" | grep -Eiq -- "$pattern"; then
    printf 'FAIL refusal %s: message did not match %s\n' "$label" "$pattern" >&2
    printf '%s\n' "$combined" >&2
    fail=1
    return 1
  fi
  printf 'PASS refusal %s: exit %d with validation message and no row\n' "$label" "$rc"
}

expect_empty_selection_reject() {
  local label="$1"
  shift
  local outdir="$WORKDIR/empty-out-$label"
  mkdir -p "$outdir" || {
    printf 'FAIL empty-selection %s: could not create output directory\n' "$label" >&2
    fail=1
    return 1
  }
  if expect_cli_reject "$label" 'no applicable|no .*rows' --out "$outdir" "$@"; then
    if find "$outdir" -maxdepth 1 -name '*.row' -type f -print -quit | grep -q .; then
      printf 'FAIL empty-selection %s: raw row files were written\n' "$label" >&2
      fail=1
    fi
  fi
}

run_help_case long --help
run_help_case short -h

expect_cli_reject unknown-arm 'unknown arm' --arms bogus
expect_cli_reject unknown-workload 'unknown workload' --workloads bogus
expect_cli_reject empty-arm-list 'arm|empty' --arms ''
expect_cli_reject rounds-zero 'rounds|positive' --rounds 0
expect_cli_reject rounds-noninteger 'rounds|positive' --rounds abc
expect_cli_reject measure-zero 'measure|positive' --measure-seconds 0
expect_cli_reject measure-malformed 'measure|seconds' --measure-seconds abc
expect_cli_reject warmup-negative 'warmup|seconds' --warmup-seconds -1
expect_cli_reject cpu-malformed-client 'cpu' --client-cpus nope
expect_cli_reject cpu-malformed-server 'cpu' --server-cpus 0,,1
expect_cli_reject cpu-malformed-range 'cpu' --client-cpus 0-
expect_cli_reject cpu-empty 'cpu' --server-cpus ''
expect_cli_reject unexpected-arg 'unexpected' --bogus

expect_empty_selection_reject std-streaming --arms std-standalone --workloads streaming
expect_empty_selection_reject std-duplex --arms std-standalone --workloads duplex
expect_empty_selection_reject std-subscription --arms std-standalone --workloads subscription
expect_empty_selection_reject node-h1-duplex --arms node-h1 --workloads duplex
expect_empty_selection_reject hyper-h1-multi-subscription \
  --arms hyper-h1-multi --workloads subscription

# ---------------------------------------------------------------------------
# Selected short-window runs against the loopback peer.
# ---------------------------------------------------------------------------
jobs=()
coverage_file="$WORKDIR/coverage.tsv"
: >"$coverage_file" || {
  printf 'FAIL could not create coverage record\n' >&2
  exit 1
}

effective_csv() {
  local list="$1"
  shift
  local -a out=()
  local candidate
  for candidate in "$@"; do
    if in_csv "$candidate" "$list"; then out+=("$candidate"); fi
  done
  if [ "${#out[@]}" -eq 0 ]; then
    printf ''
  else
    local IFS=,
    printf '%s' "${out[*]}"
  fi
}

build_schedule() {
  local arms_csv="$1" workloads_csv="$2"
  jobs=()
  local arm proto workers clients
  local wl pending hs
  for arm in "${declared_arms[@]}"; do
    in_csv "$arm" "$arms_csv" || continue
    if [ "$arm" = std-standalone ]; then
      if in_csv bodyless "$workloads_csv"; then
        jobs+=("$arm|h1|bodyless|1|1|1|8|none|64|1")
      fi
      if in_csv small "$workloads_csv"; then
        jobs+=("$arm|h1|small|1|1|1|8|none|64|1")
      fi
      if in_csv upload "$workloads_csv"; then
        jobs+=("$arm|h1|upload|1|1|1|8|none|64|1")
      fi
      if in_csv handshake "$workloads_csv"; then
        jobs+=("$arm|h1|handshake|1|1|1|1|cold|64|1")
        jobs+=("$arm|h1|handshake|1|1|1|1|reuse|64|1")
      fi
      if in_csv backpressure "$workloads_csv"; then
        jobs+=("$arm|h1|backpressure|1|1|1|8|none|64|1")
      fi
      continue
    fi
    workers="$(arm_workers "$arm")"
    clients="$(arm_clients "$arm")"
    local protocols=()
    case "$arm" in
    node-h1 | hyper-h1-single | hyper-h1-multi) protocols=(h1) ;;
    node-h2 | hyper-h2-single | hyper-h2-multi) protocols=(h2) ;;
    *) protocols=(h1 h2) ;;
    esac
    for proto in "${protocols[@]}"; do
      if [ "$proto" = h1 ]; then
        if in_csv bodyless "$workloads_csv"; then
          for wl in default 1 2 4; do
            pending="$(pending_for "$arm" 8)"
            jobs+=("$arm|h1|bodyless|$workers|$wl|1|8|none|$pending|$clients")
          done
        fi
        if in_csv small "$workloads_csv"; then
          pending="$(pending_for "$arm" 8)"
          jobs+=("$arm|h1|small|$workers|default|1|8|none|$pending|$clients")
        fi
        if in_csv upload "$workloads_csv"; then
          pending="$(pending_for "$arm" 8)"
          jobs+=("$arm|h1|upload|$workers|default|1|8|none|$pending|$clients")
        fi
        if in_csv streaming "$workloads_csv"; then
          pending="$(pending_for "$arm" 8)"
          jobs+=("$arm|h1|streaming|$workers|default|1|8|none|$pending|$clients")
        fi
        if in_csv handshake "$workloads_csv"; then
          for hs in cold reuse; do
            pending="$(pending_for "$arm" "$workers")"
            jobs+=("$arm|h1|handshake|$workers|default|1|$workers|$hs|$pending|$clients")
          done
        fi
        if in_csv backpressure "$workloads_csv"; then
          pending="$(pending_for "$arm" 8)"
          jobs+=("$arm|h1|backpressure|$workers|1|1|8|none|$pending|$clients")
        fi
      else
        if in_csv bodyless "$workloads_csv"; then
          for wl in 1 8 32 64; do
            pending="$(pending_for "$arm" "$wl")"
            jobs+=("$arm|h2|bodyless|$workers|default|8|$wl|none|$pending|$clients")
          done
        fi
        if in_csv small "$workloads_csv"; then
          pending="$(pending_for "$arm" 8)"
          jobs+=("$arm|h2|small|$workers|default|8|8|none|$pending|$clients")
        fi
        if in_csv upload "$workloads_csv"; then
          pending="$(pending_for "$arm" 8)"
          jobs+=("$arm|h2|upload|$workers|default|8|8|none|$pending|$clients")
        fi
        if in_csv streaming "$workloads_csv"; then
          pending="$(pending_for "$arm" 1)"
          jobs+=("$arm|h2|streaming|$workers|default|8|1|none|$pending|$clients")
        fi
        if in_csv duplex "$workloads_csv"; then
          pending="$(pending_for "$arm" 2)"
          jobs+=("$arm|h2|duplex|$workers|default|8|2|none|$pending|$clients")
        fi
        if in_csv subscription "$workloads_csv"; then
          pending="$(pending_for "$arm" 2)"
          jobs+=("$arm|h2|subscription|$workers|default|8|2|none|$pending|$clients")
        fi
        if in_csv handshake "$workloads_csv"; then
          for hs in cold reuse; do
            pending="$(pending_for "$arm" "$workers")"
            jobs+=("$arm|h2|handshake|$workers|default|8|$workers|$hs|$pending|$clients")
          done
        fi
        if in_csv backpressure "$workloads_csv"; then
          pending="$(pending_for "$arm" 1)"
          jobs+=("$arm|h2|backpressure|$workers|default|8|1|none|$pending|$clients")
        fi
      fi
    done
  done
}

three_decimal() {
  local value="$1" whole frac
  case "$value" in
  *.*)
    whole="${value%%.*}"
    frac="${value#*.}"
    while [ "${#frac}" -lt 3 ]; do
      frac="${frac}0"
    done
    printf '%s.%s' "$whole" "$frac"
    ;;
  *)
    printf '%s.000' "$value"
    ;;
  esac
}

residual_processes() {
  local p pid cmd cwd root_abs="$ROOT_ABS"
  for p in /proc/[0-9]*; do
    pid="${p#/proc/}"
    [ "$pid" = "$$" ] && continue
    [ -r "$p/cmdline" ] || continue
    cmd="$(tr '\0' ' ' <"$p/cmdline" 2>/dev/null)" || continue
    [ -n "$cmd" ] || continue
    case "$cmd" in
    *anchor-hyper* | *client-perf/Driver.lean* | *bench/anchor-node/client.mjs*) ;;
    *) continue ;;
    esac
    cwd="$(readlink "$p/cwd" 2>/dev/null || true)"
    case "$cwd" in
    "$root_abs" | "$root_abs/packages/transport-leanin" | "$root_abs/packages/transport-std")
      printf '%s %s\n' "$pid" "$cmd"
      ;;
    esac
  done
}

check_cleanup() {
  local label="$1"
  local ok=0
  if [ -e packages/transport-leanin/.lake/build/client-perf ] ||
    [ -e packages/transport-std/.lake/build/client-perf ]; then
    printf 'FAIL selection %s: generated driver build directory was not cleaned up\n' \
      "$label" >&2
    fail=1
    ok=1
  fi
  local residual
  residual="$(residual_processes)"
  if [ -n "$residual" ]; then
    printf 'FAIL selection %s: residual peer/client process(es):\n%s\n' "$label" "$residual" >&2
    fail=1
    ok=1
  fi
  return "$ok"
}

run_selection() {
  local label="$1" rounds="$2" warmup="$3" measure="$4" timeout_s="$5"
  local arms_csv="$6" workloads_csv="$7"
  local srv_cpus="${8:-}" cli_cpus="${9:-}"
  local outdir="$WORKDIR/out-$label"
  printf '\n--- %s: rounds=%s warmup=%s measure=%s arms=%s workloads=%s pinning=%s/%s ---\n' \
    "$label" "$rounds" "$warmup" "$measure" "$arms_csv" "$workloads_csv" \
    "${srv_cpus:-none}" "${cli_cpus:-none}"
  mkdir -p "$outdir" || {
    printf 'FAIL selection %s: could not create output directory\n' "$label" >&2
    fail=1
    return 1
  }
  local eff_arms eff_workloads outdir_abs exp_pin exp_srv_meta exp_cli_meta
  eff_arms="$(effective_csv "$arms_csv" "${declared_arms[@]}")"
  eff_workloads="$(effective_csv "$workloads_csv" "${all_workloads[@]}")"
  build_schedule "$eff_arms" "$eff_workloads"
  local n="${#jobs[@]}"
  if [ "$n" -eq 0 ]; then
    printf 'FAIL selection %s resolved zero jobs\n' "$label" >&2
    fail=1
    return 1
  fi
  outdir_abs="$(cd "$outdir" && pwd)" || {
    printf 'FAIL selection %s: could not resolve output directory\n' "$label" >&2
    fail=1
    return 1
  }
  if [ -z "$srv_cpus" ] && [ -z "$cli_cpus" ]; then
    exp_pin=none
    exp_srv_meta=none
    exp_cli_meta=none
  else
    local sp=none cp=none
    if [ -n "$srv_cpus" ]; then sp="taskset -c $srv_cpus"; fi
    if [ -n "$cli_cpus" ]; then cp="taskset -c $cli_cpus"; fi
    exp_pin="server=$sp; client=$cp"
    exp_srv_meta="${srv_cpus:-none}"
    exp_cli_meta="${cli_cpus:-none}"
  fi
  local hyper_jobs=0 job arm proto workload workers maxconn m conc handshake pending clients
  for job in "${jobs[@]}"; do
    IFS='|' read -r arm proto workload workers maxconn m conc handshake pending clients <<<"$job"
    if [ "$arm" = hyper-h1-multi ] || [ "$arm" = hyper-h2-multi ]; then
      hyper_jobs=$((hyper_jobs + 1))
    fi
  done
  local expected_cperf=$((n * rounds))
  local expected_headroom=$((hyper_jobs * rounds))
  local expected_lines=$((40 + expected_cperf + expected_headroom))
  local stdout="$WORKDIR/$label.stdout" stderr="$WORKDIR/$label.stderr"
  local -a run_cmd=(timeout "${timeout_s}s" bash bench/scripts/run-client-perf.sh
    --rounds "$rounds" --warmup-seconds "$warmup" --measure-seconds "$measure"
    --out "$outdir" --arms "$arms_csv" --workloads "$workloads_csv")
  if [ -n "$srv_cpus" ]; then run_cmd+=(--server-cpus "$srv_cpus"); fi
  if [ -n "$cli_cpus" ]; then run_cmd+=(--client-cpus "$cli_cpus"); fi
  "${run_cmd[@]}" </dev/null >"$stdout" 2>"$stderr"
  local rc=$?
  if [ "$rc" -eq 124 ]; then
    printf 'FAIL selection %s: timed out after %ss\n' "$label" "$timeout_s" >&2
    fail=1
    return 1
  fi
  if [ "$rc" -ne 0 ]; then
    printf 'FAIL selection %s: exit status %d\n' "$label" "$rc" >&2
    tail -n 10 "$stderr" >&2
    fail=1
    return 1
  fi
  printf 'PASS selection %s: exit 0\n' "$label"

  local -a lines=()
  mapfile -t lines <"$stdout"
  local run_ok=1 li
  if [ "${#lines[@]}" -ne "$expected_lines" ]; then
    printf 'FAIL selection %s: expected %s stdout lines (40 meta + %s cperf + %s headroom), got %s\n' \
      "$label" "$expected_lines" "$expected_cperf" "$expected_headroom" "${#lines[@]}" >&2
    fail=1
    run_ok=0
  fi
  for li in "${!lines[@]}"; do
    if [[ ${lines[$li]} == cperf-client* ]]; then
      printf 'FAIL selection %s: stdout line %s is a raw cperf-client row\n' \
        "$label" "$((li + 1))" >&2
      fail=1
      run_ok=0
    fi
  done
  if [ "${#lines[@]}" -lt 40 ]; then
    printf 'FAIL selection %s: stdout has fewer than 40 metadata lines\n' "$label" >&2
    fail=1
    return 1
  fi
  local meta_slice="$WORKDIR/$label.meta-slice"
  printf '%s\n' "${lines[@]:0:40}" >"$meta_slice" || {
    printf 'FAIL selection %s: could not write metadata slice\n' "$label" >&2
    fail=1
    return 1
  }
  if ! check_meta_file "selection $label metadata" "$meta_slice" "$rounds" \
    "$warmup" "$measure" "$eff_arms" "$eff_workloads" "$outdir_abs" \
    "$exp_pin" "$exp_srv_meta" "$exp_cli_meta"; then
    printf 'FAIL selection %s: stdout metadata block invalid\n' "$label" >&2
    fail=1
    run_ok=0
  fi
  if ! check_metadata_txt "selection $label metadata.txt" "$outdir/metadata.txt" "$meta_slice"; then
    printf 'FAIL selection %s: metadata.txt invalid\n' "$label" >&2
    fail=1
    run_ok=0
  fi

  local warm3 measure3
  warm3="$(three_decimal "$warmup")"
  measure3="$(three_decimal "$measure")"
  local pos=40 round k idx row hrow base ec econns
  local expected_rows=$expected_cperf
  for ((round = 1; round <= rounds; round++)); do
    for ((k = 0; k < n; k++)); do
      if [ $((round % 2)) -eq 1 ]; then
        idx=$k
      else
        idx=$((n - 1 - k))
      fi
      job="${jobs[$idx]}"
      IFS='|' read -r arm proto workload workers maxconn m conc handshake pending clients <<<"$job"
      ec="$(arm_client "$arm")"
      econns="$(arm_expected_connections "$arm" "$proto" "$maxconn" "$workers")"
      base="$outdir/round${round}-${arm}-${proto}-${workload}-mc${maxconn}-m${m}-c${conc}-${handshake}"
      local job_ok=0
      if [ "$pos" -ge "${#lines[@]}" ]; then
        printf 'FAIL selection %s: missing stdout row at round %s position %s\n' \
          "$label" "$round" "$((k + 1))" >&2
        fail=1
        run_ok=0
        pos=$((pos + 1))
        continue
      fi
      row="${lines[$pos]}"
      if check_cperf_row "$row" cperf "$round" "$arm" "$proto" "$workload" \
        "$workers" "$clients" "$econns" "$maxconn" "$m" "$conc" "$pending" \
        "$handshake" "$warm3" "$measure3"; then
        job_ok=1
      else
        printf 'FAIL selection %s: cperf row invalid round %s job %s/%s/%s/mc%s/m%s/c%s/%s\n  row: %s\n' \
          "$label" "$round" "$arm" "$proto" "$workload" "$maxconn" "$m" "$conc" \
          "$handshake" "$row" >&2
        fail=1
        run_ok=0
      fi
      if [ "$arm" = hyper-h1-multi ] || [ "$arm" = hyper-h2-multi ]; then
        hyper_cperf_total["$arm"]=$((${hyper_cperf_total["$arm"]:-0} + 1))
      fi

      if [ ! -f "$base.row" ]; then
        printf 'FAIL selection %s: missing raw row file %s.row\n' "$label" "$base" >&2
        fail=1
        run_ok=0
      else
        local -a raw_lines=()
        mapfile -t raw_lines <"$base.row"
        if [ "${#raw_lines[@]}" -ne 1 ]; then
          printf 'FAIL selection %s: raw row file %s.row has %s lines, expected 1\n' \
            "$label" "$base" "${#raw_lines[@]}" >&2
          fail=1
          run_ok=0
        elif ! check_raw_row "${raw_lines[0]}" "$arm" "$proto" "$workload" \
          "$workers" "$econns" "$maxconn" "$m" "$conc" "$pending" "$handshake" \
          "$warm3" "$measure3"; then
          printf 'FAIL selection %s: raw row invalid in %s.row\n  row: %s\n' \
            "$label" "$base" "${raw_lines[0]}" >&2
          fail=1
          run_ok=0
        fi
      fi

      if [ ! -f "$base.peer.out" ]; then
        printf 'FAIL selection %s: missing peer output %s.peer.out\n' "$label" "$base" >&2
        fail=1
        run_ok=0
      else
        local port_count port_val row_port
        port_count="$(grep -Ec '^PORT [0-9]{1,5}$' "$base.peer.out" 2>/dev/null || true)"
        if [ "${port_count:-0}" -ne 1 ]; then
          printf 'FAIL selection %s: %s.peer.out has %s PORT lines, expected 1\n' \
            "$label" "$base" "${port_count:-0}" >&2
          fail=1
          run_ok=0
        else
          port_val="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$base.peer.out" | head -n 1)"
          if [ -z "$port_val" ] || [ "$port_val" -lt 1 ] || [ "$port_val" -gt 65535 ]; then
            printf 'FAIL selection %s: %s.peer.out PORT out of range: %s\n' \
              "$label" "$base" "$port_val" >&2
            fail=1
            run_ok=0
          else
            row_port="$(sed -n 's/.* peer_port=\([0-9][0-9]*\).*/\1/p' <<<"$row")"
            if [ "$row_port" != "$port_val" ]; then
              printf 'FAIL selection %s: cperf peer_port %s does not match peer.out PORT %s for %s\n' \
                "$label" "$row_port" "$port_val" "$base" >&2
              fail=1
              run_ok=0
            fi
          fi
        fi
      fi
      if [ ! -f "$base.peer.err" ] || [ ! -f "$base.err" ]; then
        printf 'FAIL selection %s: raw peer/client log files missing for %s\n' "$label" "$base" >&2
        fail=1
        run_ok=0
      fi

      if [ "$arm" = hyper-h1-multi ] || [ "$arm" = hyper-h2-multi ]; then
        if [ $((pos + 1)) -ge "${#lines[@]}" ]; then
          printf 'FAIL selection %s: missing headroom row after round %s job %s\n' \
            "$label" "$round" "$arm" >&2
          fail=1
          run_ok=0
          pos=$((pos + 2))
        else
          hrow="${lines[$((pos + 1))]}"
          if ! check_cperf_row "$hrow" headroom "$round" "$arm" "$proto" \
            "$workload" "$workers" "$clients" "$econns" "$maxconn" "$m" "$conc" \
            "$pending" "$handshake" "$warm3" "$measure3"; then
            printf 'FAIL selection %s: headroom row invalid round %s job %s/%s/%s\n  row: %s\n' \
              "$label" "$round" "$arm" "$proto" "$workload" "$hrow" >&2
            fail=1
            run_ok=0
          fi
          if ! check_headroom_pair "selection $label round $round $arm" "$row" "$hrow"; then
            printf 'FAIL selection %s: headroom row does not bind to source cperf row round %s job %s\n' \
              "$label" "$round" "$arm" >&2
            fail=1
            run_ok=0
          elif [ "$job_ok" -eq 1 ]; then
            headroom_total["$arm"]=$((${headroom_total["$arm"]:-0} + 1))
          fi
          pos=$((pos + 2))
        fi
      else
        pos=$((pos + 1))
      fi

      if [ "$job_ok" -eq 1 ]; then
        printf '%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s\n' \
          "$arm" "$proto" "$workload" "$maxconn" "$m" "$conc" "$handshake" \
          "$ec" "$workers" "$clients" "$pending" >>"$coverage_file"
      fi
    done
  done
  if [ "$pos" -ne "${#lines[@]}" ]; then
    printf 'FAIL selection %s: stdout position %s after loop, expected %s lines\n' \
      "$label" "$pos" "${#lines[@]}" >&2
    fail=1
    run_ok=0
  fi
  local raw_count peer_out_count peer_err_count err_count
  raw_count="$(find "$outdir" -maxdepth 1 -name 'round*.row' -type f | wc -l | tr -d '[:space:]')"
  peer_out_count="$(find "$outdir" -maxdepth 1 -name 'round*.peer.out' -type f | wc -l | tr -d '[:space:]')"
  peer_err_count="$(find "$outdir" -maxdepth 1 -name 'round*.peer.err' -type f | wc -l | tr -d '[:space:]')"
  err_count="$(find "$outdir" -maxdepth 1 -name '*.err' ! -name '*.peer.err' -type f | wc -l | tr -d '[:space:]')"
  if [ "$raw_count" -ne "$expected_rows" ] ||
    [ "$peer_out_count" -ne "$expected_rows" ] ||
    [ "$peer_err_count" -ne "$expected_rows" ] ||
    [ "$err_count" -ne "$expected_rows" ]; then
    printf 'FAIL selection %s: file counts raw=%s peer.out=%s peer.err=%s err=%s, expected %s each\n' \
      "$label" "$raw_count" "$peer_out_count" "$peer_err_count" "$err_count" "$expected_rows" >&2
    fail=1
    run_ok=0
  fi
  if ! check_cleanup "$label"; then
    run_ok=0
  fi
  if [ "$run_ok" -eq 1 ]; then
    printf 'PASS selection %s: %s cperf + %s headroom rows in %s round(s), raw files, metadata/pinning, cleanup\n' \
      "$label" "$expected_cperf" "$expected_headroom" "$rounds"
  fi
  return 0
}

# Two-round alternation on both hyper-multi arms covers every H1/H2 workload,
# both sweeps, handshake concurrency=4, and headroom pairing for non-backpressure rows.
run_selection hyper-multi-2round 2 0.1 0.3 600 \
  'hyper-h1-multi,hyper-h2-multi' 'bodyless,small,upload,streaming,duplex,subscription,handshake'

# Lean non-std arms: non-backpressure workloads excluding duplex on both
# H1/H2, sweeps, and handshakes.
run_selection lean-a 1 0.1 0.3 600 \
  'lean-client-n1,lean-client-n2,lean-client-n4' \
  'bodyless,small,upload,streaming,subscription,handshake'
run_selection lean-n8 1 0.1 0.3 600 \
  'lean-client-n8' \
  'bodyless,small,upload,streaming,subscription,handshake'
run_selection lean-b 1 0.1 0.3 600 \
  'lean-standalone,lean-originpool' \
  'bodyless,small,upload,streaming,subscription,handshake'
# Lean H2 duplex rows on the stable arms (issue #211); n4/n8 duplex remain
# selectable in the full harness but are exempt from bounded coverage.
run_selection lean-duplex 1 0.1 0.3 120 \
  'lean-client-n1,lean-client-n2,lean-standalone,lean-originpool' \
  'duplex'

# TransportStd and Node/hyper single-runtime anchors: std H1-only subset plus
# Node H1/H2, hyper single H1/H2 with protocol applicability.
run_selection anchors 1 0.1 0.3 600 \
  'std-standalone,node-h1,node-h2,hyper-h1-single,hyper-h2-single' \
  'bodyless,small,upload,streaming,duplex,subscription,handshake'

# Backpressure needs a wider measured window (H1 full 256 KiB body, H2
# 96 KiB prefix+cancel) for every arm's applicable H1/H2 shape.
run_selection backpressure 1 0.1 0.3 600 \
  'lean-client-n1,lean-client-n2,lean-client-n4,lean-client-n8,lean-standalone,lean-originpool,std-standalone,node-h1,node-h2,hyper-h1-single,hyper-h1-multi,hyper-h2-single,hyper-h2-multi' \
  'backpressure'

# Explicit CPU pinning on allowed host CPUs: both sides and one-sided unset.
allowed_list="$(awk '/^Cpus_allowed_list:/ {print $2}' /proc/self/status 2>/dev/null | head -n 1)"
if [ -z "$allowed_list" ]; then
  allowed_list="$(taskset -pc $$ 2>/dev/null | sed -n 's/.*: *//p' | head -n 1)"
fi
if ! cpu_list_ok "$allowed_list"; then
  printf 'FAIL could not derive allowed CPU list from process affinity: %s\n' "$allowed_list" >&2
  exit 1
fi
allowed_cpus=()
IFS=',' read -r -a allowed_parts <<<"$allowed_list"
for part in "${allowed_parts[@]}"; do
  if [[ $part == *-* ]]; then
    lo="${part%-*}"
    hi="${part#*-}"
    for ((c = 10#$lo; c <= 10#$hi && ${#allowed_cpus[@]} < 2; c++)); do
      allowed_cpus+=("$c")
    done
  else
    allowed_cpus+=("$((10#$part))")
  fi
  if [ "${#allowed_cpus[@]}" -ge 2 ]; then break; fi
done
if [ "${#allowed_cpus[@]}" -lt 1 ]; then
  printf 'FAIL allowed CPU list yielded no CPUs: %s\n' "$allowed_list" >&2
  exit 1
fi
pin_server_cpu="${allowed_cpus[0]}"
pin_client_cpu="${allowed_cpus[1]:-${allowed_cpus[0]}}"
printf '\nDeclared allowed CPUs %s -> pinning server=%s client=%s\n' \
  "$allowed_list" "$pin_server_cpu" "$pin_client_cpu"
run_selection pinning-both 1 0.1 0.3 120 \
  'std-standalone' 'bodyless' "$pin_server_cpu" "$pin_client_cpu"
run_selection pinning-server-only 1 0.1 0.3 120 \
  'std-standalone' 'bodyless' "$pin_server_cpu" ''

# ---------------------------------------------------------------------------
# Coverage relations across the bounded runs.
# ---------------------------------------------------------------------------
coverage_ok=1
if [ ! -f "$coverage_file" ] || [ ! -s "$coverage_file" ]; then
  printf 'FAIL coverage: no validated rows were recorded\n' >&2
  fail=1
  coverage_ok=0
fi
if [ "$coverage_ok" -eq 1 ]; then
  full_arms_csv="$(
    IFS=,
    printf '%s' "${declared_arms[*]}"
  )"
  full_workloads_csv="$(
    IFS=,
    printf '%s' "${all_workloads[*]}"
  )"
  printf '\nCoverage exemption record (issue #211): bounded duplex coverage exercises stable Lean arms lean-client-n1, lean-client-n2, lean-standalone, and lean-originpool; exactly lean-client-n4 h2 duplex and lean-client-n8 h2 duplex are exempt from bounded coverage because of the production H2 receive-cancellation race. The full 13-arm/8-workload harness remains selectable.\n'
  build_schedule "$full_arms_csv" "$full_workloads_csv"
  exempt_n4_in_matrix=0
  exempt_n8_in_matrix=0
  for local_job in "${jobs[@]}"; do
    IFS='|' read -r matrix_arm matrix_proto matrix_workload _rest <<<"$local_job"
    if [ "$matrix_arm" = lean-client-n4 ] && [ "$matrix_proto" = h2 ] &&
      [ "$matrix_workload" = duplex ]; then
      exempt_n4_in_matrix=1
    fi
    if [ "$matrix_arm" = lean-client-n8 ] && [ "$matrix_proto" = h2 ] &&
      [ "$matrix_workload" = duplex ]; then
      exempt_n8_in_matrix=1
    fi
  done
  if [ "$exempt_n4_in_matrix" -ne 1 ] || [ "$exempt_n8_in_matrix" -ne 1 ]; then
    printf 'FAIL coverage: full matrix does not include both documented exempt Lean H2 duplex jobs (n4=%s n8=%s)\n' \
      "$exempt_n4_in_matrix" "$exempt_n8_in_matrix" >&2
    fail=1
    coverage_ok=0
  fi
  local_job=""
  for local_job in "${jobs[@]}"; do
    IFS='|' read -r arm proto workload workers maxconn m conc handshake pending clients <<<"$local_job"
    ec="$(arm_client "$arm")"
    cov_line="$arm|$proto|$workload|$maxconn|$m|$conc|$handshake|$ec|$workers|$clients|$pending"
    if ! coverage_job_satisfied "$coverage_file" "$arm" "$proto" "$workload" "$cov_line"; then
      printf 'FAIL coverage: full-matrix job not observed: %s\n' "$cov_line" >&2
      fail=1
      coverage_ok=0
      break
    fi
  done
  if awk -F'|' \
    '$1=="std-standalone" && ($3=="streaming" || $3=="duplex" || $3=="subscription") { found=1 } END { exit !found }' \
    "$coverage_file"; then
    printf 'FAIL coverage: std-standalone emitted a streaming/duplex/subscription row\n' >&2
    fail=1
    coverage_ok=0
  fi
  if ! awk -F'|' \
    '$1=="lean-standalone" && $2=="h2" && $3=="backpressure" && $8=="leanin" { found=1 } END { exit !found }' \
    "$coverage_file"; then
    printf 'FAIL coverage: no LeanIn H2 backpressure row\n' >&2
    fail=1
    coverage_ok=0
  fi
  if ! awk -F'|' \
    '$2=="h1" && $3=="backpressure" && $7=="none" { found=1 } END { exit !found }' \
    "$coverage_file"; then
    printf 'FAIL coverage: no H1 backpressure row with handshake=none\n' >&2
    fail=1
    coverage_ok=0
  fi
  for local_arm in hyper-h1-multi hyper-h2-multi; do
    hc="${hyper_cperf_total[$local_arm]:-0}"
    hr="${headroom_total[$local_arm]:-0}"
    if [ "$hc" -le 0 ] || [ "$hr" -ne "$hc" ]; then
      printf 'FAIL coverage: %s emitted %s cperf rows and %s headroom rows\n' \
        "$local_arm" "$hc" "$hr" >&2
      fail=1
      coverage_ok=0
    fi
  done
  if [ "$coverage_ok" -eq 1 ]; then
    printf '\nPASS coverage: all full-matrix jobs except the two documented issue #211 Lean H2 duplex exemptions observed; sweeps, handshakes, backpressure shapes, headroom pairs, pinning, and exclusions observed\n'
  fi
fi

if [ "$fail" -eq 0 ]; then
  printf '\nPASS client-perf-shape: shape contract passed\n'
else
  printf '\nFAIL client-perf-shape: one or more checks failed\n' >&2
fi
exit "$fail"

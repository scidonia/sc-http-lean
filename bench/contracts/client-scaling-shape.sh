#!/usr/bin/env bash
# shellcheck disable=SC2016
# shellcheck disable=SC2329
# Contract: the client scaling harness and Node cluster anchor expose a bounded
# external CLI with fixed-order row grammar, pre-work refusals, construction and
# aggregate/child relations, raw output artifacts, and clean process/directory
# teardown.
#
# Actor: a caller running the contract from the repository root inside one
# dev-shell invocation, invoking bench/scripts/run-client-scaling.sh and
# bench/scripts/node-cluster-client.mjs as external CLIs with bounded options,
# refusal options, synthetic fixtures, and loopback anchor-hyper peer/children.
# Boundary: process CLI args/stdout/stderr/exit, cscale-meta/cscale/cscale-child
# lines, raw files under --out and metadata.txt, wrapper stdout rows/pidfile,
# loopback 127.0.0.1 peer and child process exits, synthetic fixture files, and
# temporary directory/process cleanup. No client, server, or runtime private
# state is reached and no data-path relay is inserted.
# Outcome: --help exits 0 without building or spawning peers/children; harness
# and wrapper refusals exit nonzero before any build, output directory, peer,
# child, or row; fixed-order 53-key cscale-meta, 46-key cscale (optional
# LeanIn H2 delegated backpressure suffix after source_row), and 24-key
# cscale-child grammar; metadata.txt headings and raw per-backend file sets;
# construction, vocabulary, declared vs observed, source_row, pinning, sweep,
# alternating round order, and Node cluster aggregate/child arithmetic
# relations; bounded loopback dry-runs for Node/hyper anchors, delegated C2
# timing, handshake cold/reuse, sweeps, delegated C1 backpressure, and a
# standalone Node cluster wrapper accept and failure-propagation control;
# synthetic positive/negative parser and relation controls. Live LeanIn H2
# duplex execution is not required because the known receive-cancellation race
# (#211) makes it nondeterministic; the contract asserts the n4/n8 refusal
# wording with stable-arm names and delegated C2 interpreted timing provenance.
# No leftover temp directories or run-scoped processes remain. Measured
# throughput, percentile, CPU, and observed connection counts are never
# asserted. LeanIn H2 backpressure rows preserve handshake=cold and the
# 96 KiB prefix/cancel suffix from the pinned C1 source row while their raw
# file base ends in -none. Run from the repository root inside the dev shell:
#   nix develop "path:$PWD" -c bash bench/contracts/client-scaling-shape.sh
set -u

fail=0
pass_count=0
tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/client-scaling-shape.XXXXXX")" || {
  printf 'FAIL setup: could not create a temporary directory\n' >&2
  exit 1
}
tmp_dir="$(cd "$tmp_dir" && pwd -P)"
cleanup_tmp() {
  if [ -n "${tmp_dir:-}" ] && [ -d "$tmp_dir" ]; then
    rm -rf -- "$tmp_dir" 2>/dev/null || true
  fi
}
trap cleanup_tmp EXIT
trap 'cleanup_tmp; exit 130' INT
trap 'cleanup_tmp; exit 143' TERM

pass() { printf 'PASS %s\n' "$*"; pass_count=$((pass_count + 1)); }
log_fail() { printf 'FAIL %s\n' "$*" >&2; fail=$((fail + 1)); }
phase_done() {
  local before="$1" label="$2"
  if [ "$fail" -eq "$before" ]; then
    pass "$label"
  fi
}

declare -a declared_arms=(lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  lean-standalone lean-originpool std-standalone
  node-h1 node-h2
  node-h1-cluster-c1 node-h1-cluster-c2 node-h1-cluster-c4 node-h1-cluster-c8
  node-h2-cluster-c1 node-h2-cluster-c2 node-h2-cluster-c4 node-h2-cluster-c8
  hyper-h1-single hyper-h1-single-c2 hyper-h1-single-c4 hyper-h1-single-c8
  hyper-h1-multi-t1 hyper-h1-multi-t2 hyper-h1-multi-t4 hyper-h1-multi-t8
  hyper-h2-single hyper-h2-single-c2 hyper-h2-single-c4 hyper-h2-single-c8
  hyper-h2-multi-t1 hyper-h2-multi-t2 hyper-h2-multi-t4 hyper-h2-multi-t8)
declare -a declared_workloads=(bodyless small upload streaming duplex subscription handshake backpressure)
declare -a META_KEYS=(timestamp host kernel arch nproc nproc_all nproc_usable cpu_model cpu_governor
  lscpu_architecture lscpu_cpu_online lscpu_threads_per_core lscpu_cores_per_socket
  lscpu_sockets lscpu_numa_nodes cpu_online cpus_allowed_list OMP_NUM_THREADS
  LEAN_NUM_THREADS RAYON_NUM_THREADS TOKIO_WORKER_THREADS cpu_quota
  usable_cpu_disclosure ram_total_mb ram_available_mb node_version cargo_version
  rustc_version hyper_version tokio_version lean_version lean_commit git_head
  leanin_pin sc_tls_pin pinning server_cpus client_cpus load_before load_after
  warmup_seconds measure_seconds rounds arms workloads protocols execution
  observation_interval_ms out_dir connection_observation duplex_211
  backpressure_construction caveat)
declare -a CSCALE_KEYS=(round arm client execution protocol workload runtime workers
  declared_workers processes clients connections max_connections m concurrency
  pending_limit handshake warmup_s measure_s wall_s completed failed busy req_s
  p50_ns p99_ns p50_agg p99_agg client_cpu_s server_cpu_s cpu_construction
  load_before load_after peer_port pinning declared_construction
  observed_connections_samples observed_connections_min
  observed_connections_median observed_connections_max observation_source
  observation_window duplex_211 backpressure_construction source_harness
  source_row)
declare -a CHILD_KEYS=(round arm slot pid status connections max_connections m
  concurrency handshake warmup_s measure_s wall_s completed failed busy req_s
  p50_ns p99_ns observed_connections_samples observed_connections_min
  observed_connections_median observed_connections_max start_offset_ms)

in_array() {
  local needle="$1" candidate
  shift
  for candidate in "$@"; do
    if [ "$candidate" = "$needle" ]; then return 0; fi
  done
  return 1
}
is_uint() { [[ ${1:-} =~ ^[0-9]+$ ]]; }
is_pos_uint() { [[ ${1:-} =~ ^[1-9][0-9]*$ ]]; }
is_num() { [[ ${1:-} =~ ^[0-9]+(\.[0-9]+)?$ ]]; }
is_num3() { [[ ${1:-} =~ ^[0-9]+\.[0-9]{3}$ ]]; }
num_gt() { awk -v a="$1" -v b="$2" 'BEGIN { exit !(a + 0 > b + 0) }'; }

if [ ! -f bench/lakefile.lean ] || [ ! -f packages/transport-leanin/lakefile.lean ] ||
  [ ! -f packages/transport-std/lakefile.lean ]; then
  printf 'FAIL run from the repository root (bench or package lakefiles not found)\n' >&2
  exit 1
fi
for file in bench/scripts/run-client-scaling.sh \
  bench/scripts/node-cluster-client.mjs \
  bench/scripts/run-client-perf.sh \
  bench/scripts/run-client-investigation.sh \
  bench/anchor-node/client.mjs \
  bench/anchor-node/server.mjs \
  bench/anchor-hyper/Cargo.toml; do
  if [ ! -f "$file" ]; then
    printf 'FAIL required file missing: %s\n' "$file" >&2
    exit 1
  fi
done
for tool in bash node timeout awk sed grep sort head tail tr cut paste getconf nproc \
  hostname date uname sleep mkdir rm cp mv touch seq wc cat mktemp find taskset cargo \
  lake lean git cmp; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    printf 'FAIL required tool not found: %s\n' "$tool" >&2
    exit 1
  fi
done
ROOT_ABS="$(pwd -P)"
ANCHOR_BIN="bench/anchor-hyper/target/release/anchor-hyper"
cpu_max="$(cat /sys/fs/cgroup/cpu.max 2>/dev/null || true)"
printf 'INFO contract context: root=%s nproc=%s nproc_all=%s cpu.max=%s\n' \
  "$ROOT_ABS" "$(nproc)" "$(nproc --all)" "${cpu_max:-unknown}"

allowed_list="$(awk '/^Cpus_allowed_list:/ {print $2}' /proc/self/status 2>/dev/null | head -n 1)"
if [ -z "$allowed_list" ]; then
  allowed_list="$(taskset -pc $$ 2>/dev/null | sed -n 's/.*: *//p' | head -n 1)"
fi
pin_cpu=""
if [[ $allowed_list =~ ^([0-9]+)(-|,|$) ]]; then
  pin_cpu="${BASH_REMATCH[1]}"
fi
if ! is_uint "$pin_cpu"; then
  log_fail "setup: could not derive an allowed CPU from affinity: '$allowed_list'"
fi

# ---------------------------------------------------------------------------
# Parsing and validation helpers
# ---------------------------------------------------------------------------

ERR=""
declare -A KV=()
declare -A MKV=()
CLUSTER_CHILDREN=()
HAS_BP_SUFFIX=0

parse_keyed_line() {
  # $1 line, $2 prefix, $3 expected token count, rest keys in position order
  local line="$1" prefix="$2" expected="$3"
  shift 3
  local -a keys=("$@")
  KV=()
  ERR=""
  local -a toks=()
  read -r -a toks <<<"$line"
  if [ "${#toks[@]}" -gt 0 ]; then
    local joined="${toks[*]}"
    if [ "$line" != "$joined" ]; then ERR="irregular whitespace"; return 1; fi
  fi
  if [ "${#toks[@]}" -ne "$expected" ]; then
    ERR="expected $expected tokens, got ${#toks[@]}"
    return 1
  fi
  if [ "${toks[0]:-}" != "$prefix" ]; then
    ERR="expected prefix $prefix, got ${toks[0]:-<empty>}"
    return 1
  fi
  local idx key token value
  for ((idx = 0; idx < ${#keys[@]}; idx++)); do
    key="${keys[$idx]}"
    token="${toks[$((idx + 1))]:-}"
    if [[ $token != "$key="* ]]; then
      ERR="position $((idx + 2)) expected $key=<value>, got $token"
      return 1
    fi
    value="${token#"$key="}"
    if [ -z "$value" ]; then ERR="empty value for $key"; return 1; fi
    KV[$key]="$value"
  done
  return 0
}

parse_cscale_line() {
  # $1 line; populates KV, HAS_BP_SUFFIX
  HAS_BP_SUFFIX=0
  local line="$1"
  local -a toks=()
  read -r -a toks <<<"$line"
  local n="${#toks[@]}"
  if [ "$n" -eq 47 ]; then
    parse_keyed_line "$line" cscale 47 "${CSCALE_KEYS[@]}"
    return $?
  elif [ "$n" -eq 49 ]; then
    local -a ext=("${CSCALE_KEYS[@]}" backpressure_prefix_bytes backpressure_cancel)
    parse_keyed_line "$line" cscale 49 "${ext[@]}" || return 1
    HAS_BP_SUFFIX=1
    return 0
  else
    ERR="expected 47 or 49 tokens for cscale, got $n"
    return 1
  fi
}

parse_child_line() {
  local line="$1"
  parse_keyed_line "$line" cscale-child 25 "${CHILD_KEYS[@]}"
}

load_meta_file() {
  # $1 file of 53 cscale-meta lines; populates MKV
  local file="$1" count idx line rest key value
  MKV=()
  ERR=""
  [ -f "$file" ] || {
    ERR="meta file missing: $file"
    return 1
  }
  count="$(wc -l <"$file" | tr -d ' ')"
  if [ "$count" -ne 53 ]; then
    ERR="expected 53 cscale-meta lines, got $count"
    return 1
  fi
  for ((idx = 0; idx < 53; idx++)); do
    line="$(sed -n "$((idx + 1))p" "$file")"
    if [[ $line != "cscale-meta "* ]]; then
      ERR="meta line $((idx + 1)) lacks cscale-meta prefix"
      return 1
    fi
    if [[ $line == " "* || $line == *" " || $line == *$'\t'* ]]; then
      ERR="meta line $((idx + 1)) has leading, trailing, or tab whitespace"
      return 1
    fi
    rest="${line#cscale-meta }"
    if [[ $rest != *=* ]]; then
      ERR="meta line $((idx + 1)) lacks key=value"
      return 1
    fi
    key="${rest%%=*}"
    value="${rest#*=}"
    if [[ ! $key =~ ^[A-Za-z0-9_]+$ ]]; then
      ERR="meta line $((idx + 1)) malformed key: $key"
      return 1
    fi
    if [ -z "$value" ]; then ERR="meta line $((idx + 1)) empty value for $key"; return 1; fi
    if [ "${META_KEYS[$idx]}" != "$key" ]; then
      ERR="meta line $((idx + 1)) expected key ${META_KEYS[$idx]}, got $key"
      return 1
    fi
    if [ -n "${MKV[$key]+x}" ]; then ERR="meta duplicate key $key"; return 1; fi
    MKV[$key]="$value"
  done
  return 0
}

CPU_PART_RE='none|[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*'
PINNING_RE="^none\$|^server=(${CPU_PART_RE});client=(${CPU_PART_RE})\$"

validate_meta_semantics() {
  local key val tok
  ERR=""
  if [[ ! ${MKV[timestamp]:-} =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]]; then
    ERR="meta timestamp invalid: ${MKV[timestamp]:-}"
    return 1
  fi
  for key in nproc nproc_all nproc_usable; do
    if ! is_pos_uint "${MKV[$key]:-}"; then
      ERR="meta $key is not a positive integer: ${MKV[$key]:-}"
      return 1
    fi
  done
  if [ "$((10#${MKV[nproc_usable]}))" -gt "$((10#${MKV[nproc]}))" ] ||
    [ "$((10#${MKV[nproc_usable]}))" -gt "$((10#${MKV[nproc_all]}))" ]; then
    ERR="meta nproc_usable exceeds nproc/nproc_all"
    return 1
  fi
  if ! is_pos_uint "${MKV[ram_total_mb]:-}"; then
    ERR="meta ram_total_mb invalid"
    return 1
  fi
  if ! is_uint "${MKV[ram_available_mb]:-}"; then
    ERR="meta ram_available_mb invalid"
    return 1
  fi
  if [[ ! ${MKV[git_head]:-} =~ ^[0-9a-f]{40}$ ]]; then
    ERR="meta git_head is not 40 lowercase hex digits"
    return 1
  fi
  if [[ ! ${MKV[lean_commit]:-} =~ ^([0-9a-f]{7,40}|unknown)$ ]]; then
    ERR="meta lean_commit invalid: ${MKV[lean_commit]:-}"
    return 1
  fi
  for key in leanin_pin sc_tls_pin; do
    if [ -z "${MKV[$key]:-}" ]; then ERR="meta $key empty"; return 1; fi
  done
  if [[ ! ${MKV[pinning]:-} =~ $PINNING_RE ]]; then
    ERR="meta pinning malformed: ${MKV[pinning]:-}"
    return 1
  fi
  local server_exp client_exp
  if [ "${MKV[pinning]}" = none ]; then
    server_exp=none
    client_exp=none
  else
    server_exp="${MKV[pinning]#server=}"
    server_exp="${server_exp%%;client=*}"
    client_exp="${MKV[pinning]#*;client=}"
  fi
  if [ "${MKV[server_cpus]:-}" != "$server_exp" ] || [ "${MKV[client_cpus]:-}" != "$client_exp" ]; then
    ERR="meta pinning does not match server_cpus/client_cpus"
    return 1
  fi
  for key in server_cpus client_cpus; do
    if [[ ! ${MKV[$key]:-} =~ ^(${CPU_PART_RE})$ ]]; then
      ERR="meta $key malformed: ${MKV[$key]:-}"
      return 1
    fi
  done
  for key in load_before load_after; do
    if ! is_num "${MKV[$key]:-}"; then ERR="meta $key not numeric: ${MKV[$key]:-}"; return 1; fi
  done
  if ! is_num "${MKV[warmup_seconds]:-}"; then ERR="meta warmup_seconds invalid"; return 1; fi
  if ! is_num "${MKV[measure_seconds]:-}" || ! num_gt "${MKV[measure_seconds]}" 0; then
    ERR="meta measure_seconds invalid"
    return 1
  fi
  if ! is_pos_uint "${MKV[rounds]:-}"; then ERR="meta rounds invalid"; return 1; fi
  if ! is_pos_uint "${MKV[observation_interval_ms]:-}"; then
    ERR="meta observation_interval_ms invalid"
    return 1
  fi
  case "${MKV[execution]:-}" in native | interpreted) ;; *)
    ERR="meta execution invalid: ${MKV[execution]:-}"
    return 1
    ;;
  esac
  if [[ ${MKV[out_dir]:-} != /* ]]; then ERR="meta out_dir is not absolute"; return 1; fi
  local list
  for list in arms workloads protocols; do
    val="${MKV[$list]:-}"
    if [ -z "$val" ]; then ERR="meta $list empty"; return 1; fi
    IFS=',' read -r -a toks <<<"$val"
    for tok in "${toks[@]}"; do
      if [ -z "$tok" ]; then ERR="meta $list has empty entry"; return 1; fi
      case "$list" in
      arms)
        if ! in_array "$tok" "${declared_arms[@]}"; then ERR="meta arms unknown entry $tok"; return 1; fi
        ;;
      workloads)
        if ! in_array "$tok" "${declared_workloads[@]}"; then ERR="meta workloads unknown entry $tok"; return 1; fi
        ;;
      protocols)
        if [ "$tok" != h1 ] && [ "$tok" != h2 ]; then ERR="meta protocols unknown entry $tok"; return 1; fi
        ;;
      esac
    done
  done
  for key in kernel arch host cpu_model cpu_governor lscpu_architecture \
    lscpu_cpu_online lscpu_threads_per_core lscpu_cores_per_socket lscpu_sockets \
    lscpu_numa_nodes cpu_online cpus_allowed_list OMP_NUM_THREADS LEAN_NUM_THREADS \
    RAYON_NUM_THREADS TOKIO_WORKER_THREADS cpu_quota node_version cargo_version \
    rustc_version hyper_version tokio_version lean_version; do
    if [ -z "${MKV[$key]:-}" ]; then ERR="meta $key empty"; return 1; fi
  done
  for key in OMP_NUM_THREADS LEAN_NUM_THREADS RAYON_NUM_THREADS TOKIO_WORKER_THREADS; do
    if [[ ! ${MKV[$key]} =~ ^(unset|[0-9]+)$ ]]; then
      ERR="meta $key invalid: ${MKV[$key]}"
      return 1
    fi
  done
  if [[ ! ${MKV[cpu_quota]:-} =~ ^(max(/[0-9]+)?|[0-9]+(/[0-9]+)?)$ ]]; then
    ERR="meta cpu_quota malformed: ${MKV[cpu_quota]:-}"
    return 1
  fi
  val="${MKV[usable_cpu_disclosure]:-}"
  for tok in 'nproc=' 'nproc_all=' 'affinity_count=' 'cpu_quota=' 'usable_cpus='; do
    if [[ $val != *"$tok"* ]]; then ERR="meta usable_cpu_disclosure missing $tok"; return 1; fi
  done
  val="${MKV[connection_observation]:-}"
  for tok in '/proc/net/tcp' 'loopback' 'declared' 'observed' 'upper median' 'no data-path relay'; do
    if [[ $val != *"$tok"* ]]; then ERR="meta connection_observation missing $tok"; return 1; fi
  done
  val="${MKV[duplex_211]:-}"
  for tok in 'stable' 'refused' 'lean-client-n4' 'lean-client-n8' 'lean-standalone' 'anchor'; do
    if [[ $val != *"$tok"* ]]; then ERR="meta duplex_211 missing $tok"; return 1; fi
  done
  val="${MKV[backpressure_construction]:-}"
  for tok in 'delegated' 'run-client-perf' '98304' '1024-frame' '256KiB'; do
    if [[ $val != *"$tok"* ]]; then ERR="meta backpressure_construction missing $tok"; return 1; fi
  done
  val="${MKV[caveat]:-}"
  for tok in 'development-loop' 'usable_cpus=' 'not canonical' 're-measure'; do
    if [[ $val != *"$tok"* ]]; then ERR="meta caveat missing $tok"; return 1; fi
  done
  return 0
}

arm_meta_fields() {
  # $1 arm; sets A_CLIENT A_RUNTIME A_WORKERS A_PROCESSES A_CLIENTS A_DECLARED
  local arm="$1"
  A_CLIENT="" A_RUNTIME="" A_WORKERS="" A_PROCESSES="" A_CLIENTS=1 A_DECLARED=""
  case "$arm" in
  lean-client-n1) A_CLIENT=leanin A_RUNTIME=leanin A_WORKERS=1 A_PROCESSES=1 ;;
  lean-client-n2) A_CLIENT=leanin A_RUNTIME=leanin A_WORKERS=2 A_PROCESSES=1 ;;
  lean-client-n4) A_CLIENT=leanin A_RUNTIME=leanin A_WORKERS=4 A_PROCESSES=1 ;;
  lean-client-n8) A_CLIENT=leanin A_RUNTIME=leanin A_WORKERS=8 A_PROCESSES=1 ;;
  lean-standalone) A_CLIENT=leanin A_RUNTIME=leanin A_WORKERS=1 A_PROCESSES=1 ;;
  lean-originpool) A_CLIENT=leanin A_RUNTIME=leanin A_WORKERS=1 A_PROCESSES=1 A_CLIENTS=2 ;;
  std-standalone) A_CLIENT=std A_RUNTIME=std A_WORKERS=1 A_PROCESSES=1 ;;
  node-h1 | node-h2) A_CLIENT=node A_RUNTIME=single A_WORKERS=1 A_PROCESSES=1 ;;
  node-h1-cluster-c1 | node-h2-cluster-c1) A_CLIENT=node A_RUNTIME=multi-process A_WORKERS=1 A_PROCESSES=1 ;;
  node-h1-cluster-c2 | node-h2-cluster-c2) A_CLIENT=node A_RUNTIME=multi-process A_WORKERS=2 A_PROCESSES=2 ;;
  node-h1-cluster-c4 | node-h2-cluster-c4) A_CLIENT=node A_RUNTIME=multi-process A_WORKERS=4 A_PROCESSES=4 ;;
  node-h1-cluster-c8 | node-h2-cluster-c8) A_CLIENT=node A_RUNTIME=multi-process A_WORKERS=8 A_PROCESSES=8 ;;
  hyper-h1-single | hyper-h1-single-c2 | hyper-h1-single-c4 | hyper-h1-single-c8 | \
    hyper-h2-single | hyper-h2-single-c2 | hyper-h2-single-c4 | hyper-h2-single-c8)
    A_CLIENT=hyper A_RUNTIME=single A_WORKERS=1 A_PROCESSES=1
    ;;
  hyper-h1-multi-t1 | hyper-h1-multi-t2 | hyper-h1-multi-t4 | hyper-h1-multi-t8 | \
    hyper-h2-multi-t1 | hyper-h2-multi-t2 | hyper-h2-multi-t4 | hyper-h2-multi-t8)
    A_CLIENT=hyper A_RUNTIME=multi A_PROCESSES=1
    A_WORKERS="${arm##*-t}"
    ;;
  *) return 1 ;;
  esac
  return 0
}

expected_declared_construction() {
  # $1 arm, $2 client, $3 proto
  local arm="$1" client="$2" proto="$3"
  case "$client" in
  std) printf 'std-standalone-single-h1' ;;
  leanin)
    case "$arm" in
    lean-client-*) if [ "$proto" = h1 ]; then printf 'leanin-h1-workers-x-effective-max-connections'; else printf 'leanin-h2-one-connection-per-worker'; fi ;;
    lean-standalone) if [ "$proto" = h1 ]; then printf 'leanin-standalone-h1-pool'; else printf 'leanin-standalone-h2-single'; fi ;;
    lean-originpool) if [ "$proto" = h1 ]; then printf 'leanin-originpool-h1-two-clients-shared-pool'; else printf 'leanin-originpool-h2-two-clients-shared-single'; fi ;;
    esac
    ;;
  node)
    case "$arm" in
    node-h1) printf 'node-single-h1-effective-max-connections' ;;
    node-h2) printf 'node-single-h2-connections' ;;
    node-h1-cluster-*) printf 'node-cluster-h1-sum-of-child-connections' ;;
    node-h2-cluster-*) printf 'node-cluster-h2-sum-of-child-connections' ;;
    esac
    ;;
  hyper)
    if [ "$proto" = h1 ]; then printf 'hyper-h1-explicit-connection-pool'; else printf 'hyper-h2-explicit-connection-pool'; fi
    ;;
  esac
}

is_leanin_h2bp_row() {
  # uses KV or named values; helper for client/proto/workload/source/construction
  case "$1" in
  lean-client-n1 | lean-client-n2 | lean-client-n4 | lean-client-n8 | lean-standalone | lean-originpool) ;;
  *) return 1 ;;
  esac
  if [ "$2" = h2 ] && [ "$3" = backpressure ] && [ "$4" = run-client-perf ] &&
    [ "$5" = delegated-c1 ]; then return 0; fi
  return 1
}

validate_cscale_semantics() {
  # $1 allow_none_server_cpu, $2 allow_failure (uses KV/HAS_BP_SUFFIX)
  local allow_none="$1" allow_fail="$2" key
  ERR=""
  for key in "${CSCALE_KEYS[@]}"; do
    [ -n "${KV[$key]:-}" ] || { ERR="missing key $key"; return 1; }
  done
  if ! is_pos_uint "${KV[round]}"; then ERR="round invalid: ${KV[round]}"; return 1; fi
  if ! in_array "${KV[arm]}" "${declared_arms[@]}"; then ERR="unknown arm ${KV[arm]}"; return 1; fi
  case "${KV[client]}" in leanin | std | node | hyper) ;; *) ERR="client invalid: ${KV[client]}"; return 1 ;; esac
  case "${KV[execution]}" in native | interpreted | anchor) ;; *) ERR="execution invalid: ${KV[execution]}"; return 1 ;; esac
  case "${KV[protocol]}" in h1 | h2) ;; *) ERR="protocol invalid: ${KV[protocol]}"; return 1 ;; esac
  if ! in_array "${KV[workload]}" "${declared_workloads[@]}"; then ERR="unknown workload ${KV[workload]}"; return 1; fi
  case "${KV[runtime]}" in leanin | std | single | multi | multi-process) ;; *) ERR="runtime invalid: ${KV[runtime]}"; return 1 ;; esac
  for key in workers declared_workers processes clients connections m concurrency pending_limit; do
    if ! is_pos_uint "${KV[$key]}"; then ERR="$key not positive integer: ${KV[$key]}"; return 1; fi
  done
  if [ "${KV[workers]}" != "${KV[declared_workers]}" ]; then ERR="workers != declared_workers"; return 1; fi
  if [[ ${KV[max_connections]} != default ]] && ! is_pos_uint "${KV[max_connections]}"; then
    ERR="max_connections invalid: ${KV[max_connections]}"
    return 1
  fi
  if [ "${KV[max_connections]}" != default ] && [ "$((10#${KV[connections]}))" -gt "$((10#${KV[processes]} * 10#${KV[max_connections]}))" ] &&
    [ "${KV[client]}" = node ] && [ "${KV[runtime]}" = multi-process ]; then
    ERR="connections exceeds processes*max_connections for cluster"
    return 1
  fi
  if [ "${KV[protocol]}" = h1 ] && [ "${KV[m]}" != 1 ]; then ERR="h1 m must be 1"; return 1; fi
  for key in completed failed busy observed_connections_samples observed_connections_min \
    observed_connections_median observed_connections_max p50_ns p99_ns; do
    if ! is_uint "${KV[$key]}"; then ERR="$key not unsigned integer: ${KV[$key]}"; return 1; fi
  done
  if [ "${KV[pending_limit]}" -lt "${KV[concurrency]}" ]; then ERR="pending_limit below concurrency"; return 1; fi
  if [ "$allow_fail" -eq 0 ]; then
    if [ "${KV[completed]}" -eq 0 ] || [ "${KV[failed]}" -ne 0 ] || [ "${KV[busy]}" -ne 0 ]; then
      ERR="success row has completed=${KV[completed]} failed=${KV[failed]} busy=${KV[busy]}"
      return 1
    fi
  else
    if [ "${KV[busy]}" -ne 0 ]; then ERR="busy must be 0"; return 1; fi
    if [ "$((10#${KV[completed]} + 10#${KV[failed]}))" -eq 0 ]; then
      ERR="completed+failed must be > 0"
      return 1
    fi
  fi
  if [ "${KV[p50_ns]}" -gt "${KV[p99_ns]}" ]; then ERR="p50_ns > p99_ns"; return 1; fi
  for key in warmup_s measure_s wall_s req_s client_cpu_s; do
    if ! is_num3 "${KV[$key]}"; then ERR="$key not three decimals: ${KV[$key]}"; return 1; fi
  done
  if [ "${KV[server_cpu_s]}" = none ]; then
    if [ "$allow_none" -ne 1 ]; then ERR="server_cpu_s=none not allowed"; return 1; fi
  elif ! is_num3 "${KV[server_cpu_s]}"; then
    ERR="server_cpu_s not three decimals or none: ${KV[server_cpu_s]}"
    return 1
  fi
  case "${KV[p50_agg]}" in single | completed_weighted_mean) ;; *) ERR="p50_agg invalid"; return 1 ;; esac
  if [ "${KV[p50_agg]}" != "${KV[p99_agg]}" ]; then ERR="p50_agg/p99_agg mismatch"; return 1; fi
  case "${KV[cpu_construction]}" in driver-window | proc-tree) ;; *) ERR="cpu_construction invalid"; return 1 ;; esac
  case "${KV[observation_source]}" in proc-net-tcp | node-cluster-client-proc) ;; *) ERR="observation_source invalid"; return 1 ;; esac
  case "${KV[observation_window]}" in client-run | peer-active | child-run) ;; *) ERR="observation_window invalid"; return 1 ;; esac
  case "${KV[duplex_211]}" in not-applicable | stable-arm | anchor-unaffected) ;; *) ERR="duplex_211 invalid"; return 1 ;; esac
  case "${KV[backpressure_construction]}" in none | delegated-c1 | anchor-full-256KiB) ;; *) ERR="backpressure_construction invalid"; return 1 ;; esac
  case "${KV[source_harness]}" in run-client-investigation | run-client-perf | anchor-node-client | anchor-hyper-client | node-cluster-client) ;; *) ERR="source_harness invalid"; return 1 ;; esac
  for key in load_before load_after; do
    if ! is_num "${KV[$key]}"; then ERR="$key not numeric: ${KV[$key]}"; return 1; fi
  done
  if ! is_pos_uint "${KV[peer_port]}" || [ "$((10#${KV[peer_port]}))" -gt 65535 ]; then
    ERR="peer_port invalid: ${KV[peer_port]}"
    return 1
  fi
  if [[ ! ${KV[pinning]} =~ $PINNING_RE ]]; then ERR="pinning malformed: ${KV[pinning]}"; return 1; fi
  if [[ ! ${KV[declared_construction]} =~ ^[A-Za-z0-9-]+$ ]]; then ERR="declared_construction malformed"; return 1; fi
  if [ "${KV[observed_connections_samples]}" -lt 1 ]; then ERR="observed samples < 1"; return 1; fi
  if [ "${KV[observed_connections_min]}" -gt "${KV[observed_connections_median]}" ] ||
    [ "${KV[observed_connections_median]}" -gt "${KV[observed_connections_max]}" ]; then
    ERR="observed connections min/median/max out of order"
    return 1
  fi
  if [ -z "${KV[source_row]}" ]; then ERR="source_row empty"; return 1; fi

  local arm="${KV[arm]}"
  if ! arm_meta_fields "$arm"; then ERR="unhandled arm $arm"; return 1; fi
  if [ "${KV[client]}" != "$A_CLIENT" ]; then ERR="client=${KV[client]} expected $A_CLIENT for $arm"; return 1; fi
  if [ "${KV[runtime]}" != "$A_RUNTIME" ]; then ERR="runtime=${KV[runtime]} expected $A_RUNTIME for $arm"; return 1; fi
  if [ "${KV[workers]}" != "$A_WORKERS" ]; then ERR="workers=${KV[workers]} expected $A_WORKERS for $arm"; return 1; fi
  if [ "${KV[processes]}" != "$A_PROCESSES" ]; then ERR="processes=${KV[processes]} expected $A_PROCESSES for $arm"; return 1; fi
  if [ "${KV[clients]}" != "$A_CLIENTS" ]; then ERR="clients=${KV[clients]} expected $A_CLIENTS for $arm"; return 1; fi
  local exp_declared
  exp_declared="$(expected_declared_construction "$arm" "${KV[client]}" "${KV[protocol]}")"
  if [ "${KV[declared_construction]}" != "$exp_declared" ]; then
    ERR="declared_construction=${KV[declared_construction]} expected $exp_declared"
    return 1
  fi
  local exp_harness
  case "${KV[client]}" in
  node)
    if [ "${KV[runtime]}" = multi-process ]; then exp_harness=node-cluster-client; else exp_harness=anchor-node-client; fi
    ;;
  hyper) exp_harness=anchor-hyper-client ;;
  *)
    if [ "${KV[workload]}" = backpressure ]; then exp_harness=run-client-perf; else exp_harness=run-client-investigation; fi
    ;;
  esac
  if [ "${KV[source_harness]}" != "$exp_harness" ]; then
    ERR="source_harness=${KV[source_harness]} expected $exp_harness"
    return 1
  fi
  if [ "${KV[client]}" = node ] || [ "${KV[client]}" = hyper ]; then
    if [ "${KV[execution]}" != anchor ]; then ERR="anchor row execution must be anchor"; return 1; fi
  elif [ "${KV[workload]}" = backpressure ]; then
    if [ "${KV[execution]}" != interpreted ]; then ERR="delegated backpressure row execution must be interpreted"; return 1; fi
  else
    case "${KV[execution]}" in native | interpreted) ;; *) ERR="delegated timing execution invalid"; return 1 ;; esac
  fi
  local eff_mc=1
  if [ "${KV[max_connections]}" != default ]; then eff_mc="${KV[max_connections]}"; fi
  local exp_connections="" unit_conn=""
  case "${KV[client]}" in
  std) exp_connections=1 ;;
  leanin)
    case "$arm" in
    lean-client-*)
      if [ "${KV[protocol]}" = h1 ]; then exp_connections=$((A_WORKERS * eff_mc)); else exp_connections="$A_WORKERS"; fi
      ;;
    *)
      if [ "${KV[protocol]}" = h1 ]; then exp_connections="$eff_mc"; else exp_connections=1; fi
      ;;
    esac
    ;;
  node)
    if [ "${KV[runtime]}" = multi-process ]; then
      if [ "${KV[protocol]}" = h1 ]; then unit_conn="$eff_mc"; else unit_conn=1; fi
      if [ "${KV[max_connections]}" != default ] && [ "$unit_conn" -gt "$eff_mc" ]; then
        ERR="cluster unit connections exceeds max_connections"
        return 1
      fi
    else
      if [ "${KV[max_connections]}" != default ] && [ "${KV[connections]}" -gt "$eff_mc" ]; then
        ERR="connections=${KV[connections]} exceeds max_connections $eff_mc"
        return 1
      fi
    fi
    ;;
  hyper)
    if [ "${KV[max_connections]}" != default ] && [ "${KV[connections]}" -gt "$eff_mc" ]; then
      ERR="connections=${KV[connections]} exceeds max_connections $eff_mc"
      return 1
    fi
    ;;
  esac
  if [ -n "$exp_connections" ] && [ "${KV[connections]}" != "$exp_connections" ]; then
    ERR="connections=${KV[connections]} expected $exp_connections for $arm ${KV[protocol]}"
    return 1
  fi
  local exp_bp
  if [ "${KV[workload]}" = backpressure ]; then
    if [ "${KV[client]}" = leanin ] || [ "${KV[client]}" = std ]; then exp_bp=delegated-c1; else exp_bp=anchor-full-256KiB; fi
  else
    exp_bp=none
  fi
  if [ "${KV[backpressure_construction]}" != "$exp_bp" ]; then
    ERR="backpressure_construction=${KV[backpressure_construction]} expected $exp_bp"
    return 1
  fi
  local exp_duplex
  if [ "${KV[workload]}" = duplex ]; then
    if [ "${KV[client]}" = leanin ] || [ "${KV[client]}" = std ]; then exp_duplex=stable-arm; else exp_duplex=anchor-unaffected; fi
  else
    exp_duplex=not-applicable
  fi
  if [ "${KV[duplex_211]}" != "$exp_duplex" ]; then
    ERR="duplex_211=${KV[duplex_211]} expected $exp_duplex"
    return 1
  fi
  local exp_handshake
  if [ "${KV[workload]}" = handshake ]; then
    case "${KV[handshake]}" in cold | reuse) ;; *) ERR="handshake workload requires cold or reuse"; return 1 ;; esac
    exp_handshake="${KV[handshake]}"
  elif is_leanin_h2bp_row "$arm" "${KV[protocol]}" "${KV[workload]}" "${KV[source_harness]}" "${KV[backpressure_construction]}"; then
    if [ "${KV[handshake]}" != cold ]; then ERR="LeanIn h2 delegated backpressure handshake must be cold"; return 1; fi
    exp_handshake=cold
  else
    if [ "${KV[handshake]}" != none ]; then ERR="handshake=${KV[handshake]} must be none for workload ${KV[workload]}"; return 1; fi
    exp_handshake=none
  fi
  local exp_p50agg=single
  if [ "${KV[source_harness]}" = node-cluster-client ]; then exp_p50agg=completed_weighted_mean; fi
  if [ "${KV[p50_agg]}" != "$exp_p50agg" ]; then ERR="p50_agg=${KV[p50_agg]} expected $exp_p50agg"; return 1; fi
  local exp_cpu=proc-tree
  if [ "${KV[source_harness]}" = run-client-investigation ]; then exp_cpu=driver-window; fi
  if [ "${KV[cpu_construction]}" != "$exp_cpu" ]; then ERR="cpu_construction=${KV[cpu_construction]} expected $exp_cpu"; return 1; fi
  local exp_source exp_window exp_pending
  exp_source=proc-net-tcp
  exp_window=client-run
  case "${KV[source_harness]}" in
  node-cluster-client) exp_source=node-cluster-client-proc; exp_window=child-run ;;
  run-client-investigation | run-client-perf) exp_window=peer-active ;;
  esac
  if [ "${KV[observation_source]}" != "$exp_source" ]; then ERR="observation_source=${KV[observation_source]} expected $exp_source"; return 1; fi
  if [ "${KV[observation_window]}" != "$exp_window" ]; then ERR="observation_window=${KV[observation_window]} expected $exp_window"; return 1; fi
  case "${KV[source_harness]}" in
  anchor-node-client | anchor-hyper-client | node-cluster-client) exp_pending="${KV[concurrency]}" ;;
  run-client-perf) exp_pending=64 ;;
  *) exp_pending="" ;;
  esac
  if [ -n "$exp_pending" ] && [ "${KV[pending_limit]}" != "$exp_pending" ]; then
    ERR="pending_limit=${KV[pending_limit]} expected $exp_pending"
    return 1
  fi
  if [ "${KV[source_harness]}" = run-client-investigation ]; then
    if [ "$((10#${KV[pending_limit]}))" -lt "$((10#${KV[concurrency]}))" ]; then
      ERR="pending_limit below concurrency"
      return 1
    fi
  fi
  local exp_suffix=0
  if is_leanin_h2bp_row "$arm" "${KV[protocol]}" "${KV[workload]}" "${KV[source_harness]}" "${KV[backpressure_construction]}"; then
    exp_suffix=1
  fi
  if [ "$exp_suffix" -eq 1 ]; then
    if [ "$HAS_BP_SUFFIX" -ne 1 ]; then ERR="missing backpressure suffix for LeanIn h2 delegated backpressure"; return 1; fi
    if [ "${KV[backpressure_prefix_bytes]:-}" != 98304 ]; then ERR="backpressure_prefix_bytes must be 98304"; return 1; fi
    if [ "${KV[backpressure_cancel]:-}" != true ]; then ERR="backpressure_cancel must be true"; return 1; fi
  elif [ "$HAS_BP_SUFFIX" -ne 0 ]; then
    ERR="unexpected backpressure suffix"
    return 1
  fi
  return 0
}

validate_child_semantics() {
  # $1 allow_failure (uses KV from parse_child_line)
  local allow_fail="$1" key
  ERR=""
  for key in "${CHILD_KEYS[@]}"; do
    [ -n "${KV[$key]:-}" ] || { ERR="child missing key $key"; return 1; }
  done
  if ! is_pos_uint "${KV[round]}"; then ERR="child round invalid"; return 1; fi
  if ! in_array "${KV[arm]}" "${declared_arms[@]}"; then ERR="child arm invalid"; return 1; fi
  if ! is_pos_uint "${KV[slot]}"; then ERR="child slot invalid"; return 1; fi
  if ! is_pos_uint "${KV[pid]}"; then ERR="child pid invalid"; return 1; fi
  case "${KV[status]}" in ok | failed) ;; *) ERR="child status invalid"; return 1 ;; esac
  for key in connections m concurrency; do
    if ! is_pos_uint "${KV[$key]}"; then ERR="child $key invalid"; return 1; fi
  done
  if [[ ${KV[max_connections]} != default ]] && ! is_pos_uint "${KV[max_connections]}"; then
    ERR="child max_connections invalid"
    return 1
  fi
  case "${KV[handshake]}" in cold | reuse | none) ;; *) ERR="child handshake invalid"; return 1 ;; esac
  for key in warmup_s measure_s wall_s req_s start_offset_ms; do
    if ! is_num3 "${KV[$key]}"; then ERR="child $key not three decimals"; return 1; fi
  done
  for key in completed failed busy p50_ns p99_ns observed_connections_samples \
    observed_connections_min observed_connections_median observed_connections_max; do
    if ! is_uint "${KV[$key]}"; then ERR="child $key not unsigned integer"; return 1; fi
  done
  if [ "${KV[busy]}" -ne 0 ]; then ERR="child busy must be 0"; return 1; fi
  if [ "${KV[p50_ns]}" -gt "${KV[p99_ns]}" ]; then ERR="child p50 > p99"; return 1; fi
  if [ "${KV[observed_connections_samples]}" -lt 1 ]; then ERR="child observed samples < 1"; return 1; fi
  if [ "${KV[observed_connections_min]}" -gt "${KV[observed_connections_median]}" ] ||
    [ "${KV[observed_connections_median]}" -gt "${KV[observed_connections_max]}" ]; then
    ERR="child observed connections out of order"
    return 1
  fi
  if [ "${KV[status]}" = ok ]; then
    if [ "${KV[failed]}" -ne 0 ] || [ "${KV[completed]}" -lt 1 ]; then
      ERR="child status ok requires failed=0 completed>0"
      return 1
    fi
  else
    if [ "$allow_fail" -ne 1 ]; then ERR="child status failed on success run"; return 1; fi
    if [ "${KV[failed]}" -lt 1 ]; then ERR="child status failed requires failed>0"; return 1; fi
  fi
  return 0
}

validate_cluster_group() {
  # $1 allow_none_server_cpu, $2 allow_failure, $3 agg_line; CLUSTER_CHILDREN array
  local allow_none="$1" allow_fail="$2" agg_line="$3"
  ERR=""
  if ! parse_cscale_line "$agg_line"; then return 1; fi
  if ! validate_cscale_semantics "$allow_none" "$allow_fail"; then return 1; fi
  if [ "${KV[source_harness]}" != node-cluster-client ]; then ERR="cluster aggregate source_harness invalid"; return 1; fi
  local -A AGG=()
  local k
  for k in "${CSCALE_KEYS[@]}"; do AGG[$k]="${KV[$k]}"; done
  local n="${AGG[processes]}"
  if [ "${#CLUSTER_CHILDREN[@]}" -ne "$n" ]; then
    ERR="cluster processes=$n but ${#CLUSTER_CHILDREN[@]} child rows"
    return 1
  fi
  local i child_line exp_conc base_conc rem sum_completed=0 sum_failed=0 sum_busy=0 sum_conn=0 \
    sum_conc=0 sum_p50=0 sum_p99=0 sum_req="0.000000000000" calc_wall="" first_conn=""
  base_conc=$((10#${AGG[concurrency]} / n))
  rem=$((10#${AGG[concurrency]} % n))
  for ((i = 0; i < n; i++)); do
    child_line="${CLUSTER_CHILDREN[$i]}"
    if ! parse_child_line "$child_line"; then ERR="child $((i + 1)) parse: $ERR"; return 1; fi
    if ! validate_child_semantics "$allow_fail"; then ERR="child $((i + 1)): $ERR"; return 1; fi
    if [ "${KV[round]}" != "${AGG[round]}" ]; then ERR="child $((i + 1)) round mismatch"; return 1; fi
    if [ "${KV[arm]}" != "${AGG[arm]}" ]; then ERR="child $((i + 1)) arm mismatch"; return 1; fi
    if [ "${KV[slot]}" != "$((i + 1))" ]; then ERR="child slot order invalid at position $((i + 1)): slot=${KV[slot]}"; return 1; fi
    if [ "${AGG[workload]}" = handshake ]; then
      if [ "${KV[handshake]}" != "${AGG[handshake]}" ]; then ERR="child handshake mismatch"; return 1; fi
    else
      if [ "${KV[handshake]}" != none ]; then ERR="child handshake=${KV[handshake]} must be none"; return 1; fi
    fi
    if [ "${KV[warmup_s]}" != "${AGG[warmup_s]}" ] || [ "${KV[measure_s]}" != "${AGG[measure_s]}" ]; then
      ERR="child warmup_s/measure_s mismatch"
      return 1
    fi
    if [ "${KV[m]}" != "${AGG[m]}" ] || [ "${KV[max_connections]}" != "${AGG[max_connections]}" ]; then
      ERR="child m/max_connections mismatch"
      return 1
    fi
    if [ -z "$first_conn" ]; then
      first_conn="${KV[connections]}"
    elif [ "${KV[connections]}" != "$first_conn" ]; then
      ERR="child connections are not uniform across children"
      return 1
    fi
    exp_conc="$base_conc"
    if [ "$i" -lt "$rem" ]; then exp_conc=$((exp_conc + 1)); fi
    if [ "${KV[concurrency]}" != "$exp_conc" ]; then
      ERR="child $((i + 1)) concurrency=${KV[concurrency]} expected floor/remainder quota $exp_conc"
      return 1
    fi
    sum_completed=$((sum_completed + 10#${KV[completed]}))
    sum_failed=$((sum_failed + 10#${KV[failed]}))
    sum_busy=$((sum_busy + 10#${KV[busy]}))
    sum_conn=$((sum_conn + 10#${KV[connections]}))
    sum_conc=$((sum_conc + 10#${KV[concurrency]}))
    sum_p50=$((sum_p50 + 10#${KV[p50_ns]} * 10#${KV[completed]}))
    sum_p99=$((sum_p99 + 10#${KV[p99_ns]} * 10#${KV[completed]}))
    sum_req="$(awk -v s="$sum_req" -v v="${KV[req_s]}" 'BEGIN { printf "%.12f", s + v }')"
    if [ -z "$calc_wall" ] || num_gt "${KV[wall_s]}" "$calc_wall"; then
      calc_wall="${KV[wall_s]}"
    fi
  done
  if [ "$sum_completed" -ne "$((10#${AGG[completed]}))" ]; then ERR="aggregate completed != sum children"; return 1; fi
  if [ "$sum_failed" -ne "$((10#${AGG[failed]}))" ]; then ERR="aggregate failed != sum children"; return 1; fi
  if [ "$sum_busy" -ne "$((10#${AGG[busy]}))" ]; then ERR="aggregate busy != sum children"; return 1; fi
  if [ "$sum_conn" -ne "$((10#${AGG[connections]}))" ]; then ERR="aggregate connections != sum children"; return 1; fi
  if [ "$((10#${first_conn} * n))" -ne "$((10#${AGG[connections]}))" ]; then
    ERR="aggregate connections != child connections * processes"
    return 1
  fi
  if [ "$sum_conc" -ne "$((10#${AGG[concurrency]}))" ]; then ERR="aggregate concurrency != sum children"; return 1; fi
  if ! awk -v a="${AGG[req_s]}" -v s="$sum_req" 'BEGIN { d = a - s; if (d < 0) d = -d; exit !(d <= 0.002) }'; then
    ERR="aggregate req_s does not match sum of child req_s"
    return 1
  fi
  if [ "$calc_wall" != "${AGG[wall_s]}" ]; then ERR="aggregate wall_s != max child wall_s"; return 1; fi
  local exp_p50 exp_p99
  exp_p50="$(awk -v s="$sum_p50" -v c="$sum_completed" 'BEGIN { if (c == 0) printf "0"; else printf "%d", int(s / c + 0.5) }')"
  exp_p99="$(awk -v s="$sum_p99" -v c="$sum_completed" 'BEGIN { if (c == 0) printf "0"; else printf "%d", int(s / c + 0.5) }')"
  if [ "${AGG[p50_ns]}" != "$exp_p50" ]; then ERR="aggregate p50_ns != completed-weighted child mean"; return 1; fi
  if [ "${AGG[p99_ns]}" != "$exp_p99" ]; then ERR="aggregate p99_ns != completed-weighted child mean"; return 1; fi
  if [ "${AGG[p50_agg]}" != completed_weighted_mean ] || [ "${AGG[p99_agg]}" != completed_weighted_mean ]; then
    ERR="aggregate p50_agg/p99_agg labels invalid"
    return 1
  fi
  return 0
}

# ---------------------------------------------------------------------------
# Synthetic fixture generators and controls
# ---------------------------------------------------------------------------

meta_val_for_synthetic() {
  case "$1" in
  timestamp) printf '2026-01-01T00:00:00Z' ;;
  host) printf 'testhost' ;;
  kernel) printf '6.0.0-test' ;;
  arch) printf 'x86_64' ;;
  nproc) printf '4' ;;
  nproc_all) printf '8' ;;
  nproc_usable) printf '4' ;;
  cpu_model) printf 'Test CPU' ;;
  cpu_governor) printf 'performance' ;;
  lscpu_architecture) printf 'x86_64' ;;
  lscpu_cpu_online) printf '0-3' ;;
  lscpu_threads_per_core) printf '1' ;;
  lscpu_cores_per_socket) printf '4' ;;
  lscpu_sockets) printf '1' ;;
  lscpu_numa_nodes) printf '1' ;;
  cpu_online) printf '0-3' ;;
  cpus_allowed_list) printf '0-3' ;;
  OMP_NUM_THREADS | LEAN_NUM_THREADS | RAYON_NUM_THREADS | TOKIO_WORKER_THREADS) printf 'unset' ;;
  cpu_quota) printf '400000/100000' ;;
  usable_cpu_disclosure) printf 'nproc=4;nproc_all=8;affinity_count=4;cpu_quota=400000/100000;usable_cpus=4' ;;
  ram_total_mb) printf '8192' ;;
  ram_available_mb) printf '4096' ;;
  node_version) printf 'v24.0.0' ;;
  cargo_version) printf 'cargo1.0' ;;
  rustc_version) printf 'rustc1.0' ;;
  hyper_version) printf '1.0.0' ;;
  tokio_version) printf '1.0.0' ;;
  lean_version) printf 'Lean4.35.0' ;;
  lean_commit) printf 'abcdef0123' ;;
  git_head) printf '0123456789abcdef0123456789abcdef01234567' ;;
  leanin_pin) printf 'deadbeef0123456789abcdef0123456789abcdef' ;;
  sc_tls_pin) printf 'cafebabe0123456789abcdef0123456789abcdef' ;;
  pinning) printf 'none' ;;
  server_cpus) printf 'none' ;;
  client_cpus) printf 'none' ;;
  load_before) printf '0.10' ;;
  load_after) printf '0.20' ;;
  warmup_seconds) printf '0.1' ;;
  measure_seconds) printf '0.3' ;;
  rounds) printf '2' ;;
  arms) printf 'node-h1,lean-client-n1,hyper-h1-multi-t2' ;;
  workloads) printf 'bodyless,backpressure' ;;
  protocols) printf 'h1,h2' ;;
  execution) printf 'native' ;;
  observation_interval_ms) printf '50' ;;
  out_dir) printf '/synthetic-out' ;;
  connection_observation) printf 'declared versus observed loopback connections sampled from /proc/net/tcp with upper median; no data-path relay' ;;
  duplex_211) printf 'stable-lean-arms:lean-standalone,lean-client-n1,lean-client-n2,lean-originpool;refused:lean-client-n4,lean-client-n8;node-hyper-anchors-unaffected' ;;
  backpressure_construction) printf 'leanin-std-delegated-to-run-client-perf:leanin-h2-validates-98304-byte-prefix-and-cancels-below-production-1024-frame-response-cap;node-hyper-anchors-full-256KiB-response' ;;
  caveat) printf 'same-host loopback local development-loop measurements under observed affinity and cgroup CPU quota with usable_cpus=4; not canonical reference-instance rows; cadence: re-measure when host, topology, quota, toolchain or construction changes' ;;
  esac
}

write_synthetic_meta() {
  local key
  for key in "${META_KEYS[@]}"; do
    printf 'cscale-meta %s=%s\n' "$key" "$(meta_val_for_synthetic "$key")"
  done
}

declare -A SYN=()
SYN_BP_SUFFIX=0
emit_syn_cscale() {
  local line="cscale" key
  for key in "${CSCALE_KEYS[@]}"; do line+=" $key=${SYN[$key]}"; done
  if [ "$SYN_BP_SUFFIX" -eq 1 ]; then
    line+=" backpressure_prefix_bytes=98304 backpressure_cancel=true"
  fi
  printf '%s\n' "$line"
}
emit_syn_child() {
  local line="cscale-child" key
  for key in "${CHILD_KEYS[@]}"; do line+=" $key=${SYN[$key]}"; done
  printf '%s\n' "$line"
}

make_syn_anchor() {
  SYN=() SYN_BP_SUFFIX=0
  SYN[round]=1 SYN[arm]=node-h1 SYN[client]=node SYN[execution]=anchor SYN[protocol]=h1
  SYN[workload]=bodyless SYN[runtime]=single SYN[workers]=1 SYN[declared_workers]=1 SYN[processes]=1
  SYN[clients]=1 SYN[connections]=1 SYN[max_connections]=default SYN[m]=1 SYN[concurrency]=1 SYN[pending_limit]=1
  SYN[handshake]=none SYN[warmup_s]=0.100 SYN[measure_s]=0.300 SYN[wall_s]=0.400 SYN[completed]=100
  SYN[failed]=0 SYN[busy]=0 SYN[req_s]=100.000 SYN[p50_ns]=1000 SYN[p99_ns]=2000 SYN[p50_agg]=single
  SYN[p99_agg]=single SYN[client_cpu_s]=0.100 SYN[server_cpu_s]=0.050 SYN[cpu_construction]=proc-tree
  SYN[load_before]=0.10 SYN[load_after]=0.20 SYN[peer_port]=12345 SYN[pinning]=none
  SYN[declared_construction]=node-single-h1-effective-max-connections SYN[observed_connections_samples]=3
  SYN[observed_connections_min]=0 SYN[observed_connections_median]=1 SYN[observed_connections_max]=1
  SYN[observation_source]=proc-net-tcp SYN[observation_window]=client-run SYN[duplex_211]=not-applicable
  SYN[backpressure_construction]=none SYN[source_harness]=anchor-node-client SYN[source_row]=synthetic/anchor.row
}
make_syn_bp() {
  # $1 proto (h1|h2)
  local proto="$1"
  SYN=() SYN_BP_SUFFIX=0
  SYN[round]=1 SYN[arm]=lean-client-n1 SYN[client]=leanin SYN[execution]=interpreted SYN[protocol]="$proto"
  SYN[workload]=backpressure SYN[runtime]=leanin SYN[workers]=1 SYN[declared_workers]=1 SYN[processes]=1
  SYN[clients]=1 SYN[connections]=1 SYN[m]=1 SYN[concurrency]=8 SYN[pending_limit]=64
  if [ "$proto" = h2 ]; then
    SYN[max_connections]=default SYN[m]=8 SYN[concurrency]=1 SYN[handshake]=cold
    SYN[declared_construction]=leanin-h2-one-connection-per-worker
    SYN_BP_SUFFIX=1
  else
    SYN[max_connections]=1 SYN[m]=1 SYN[concurrency]=8 SYN[handshake]=none
    SYN[declared_construction]=leanin-h1-workers-x-effective-max-connections
  fi
  SYN[warmup_s]=0.100 SYN[measure_s]=0.300 SYN[wall_s]=0.400 SYN[completed]=100 SYN[failed]=0 SYN[busy]=0
  SYN[req_s]=100.000 SYN[p50_ns]=1000 SYN[p99_ns]=2000 SYN[p50_agg]=single SYN[p99_agg]=single
  SYN[client_cpu_s]=0.100 SYN[server_cpu_s]=0.050 SYN[cpu_construction]=proc-tree
  SYN[load_before]=0.10 SYN[load_after]=0.20 SYN[peer_port]=12345 SYN[pinning]=none
  SYN[observed_connections_samples]=3 SYN[observed_connections_min]=0 SYN[observed_connections_median]=1
  SYN[observed_connections_max]=1 SYN[observation_source]=proc-net-tcp SYN[observation_window]=peer-active
  SYN[duplex_211]=not-applicable SYN[backpressure_construction]=delegated-c1 SYN[source_harness]=run-client-perf
  SYN[source_row]="synthetic/bp-${proto}.row"
}
make_syn_cluster_agg() {
  SYN=() SYN_BP_SUFFIX=0
  SYN[round]=1 SYN[arm]=node-h1-cluster-c2 SYN[client]=node SYN[execution]=anchor SYN[protocol]=h1
  SYN[workload]=bodyless SYN[runtime]=multi-process SYN[workers]=2 SYN[declared_workers]=2 SYN[processes]=2
  SYN[clients]=1 SYN[connections]=2 SYN[max_connections]=default SYN[m]=1 SYN[concurrency]=2 SYN[pending_limit]=2
  SYN[handshake]=none SYN[warmup_s]=0.100 SYN[measure_s]=0.300 SYN[wall_s]=0.400 SYN[completed]=200
  SYN[failed]=0 SYN[busy]=0 SYN[req_s]=200.000 SYN[p50_ns]=1500 SYN[p99_ns]=3500
  SYN[p50_agg]=completed_weighted_mean SYN[p99_agg]=completed_weighted_mean
  SYN[client_cpu_s]=0.200 SYN[server_cpu_s]=0.100 SYN[cpu_construction]=proc-tree
  SYN[load_before]=0.10 SYN[load_after]=0.20 SYN[peer_port]=12345 SYN[pinning]=none
  SYN[declared_construction]=node-cluster-h1-sum-of-child-connections
  SYN[observed_connections_samples]=3 SYN[observed_connections_min]=0 SYN[observed_connections_median]=2
  SYN[observed_connections_max]=2 SYN[observation_source]=node-cluster-client-proc
  SYN[observation_window]=child-run SYN[duplex_211]=not-applicable SYN[backpressure_construction]=none
  SYN[source_harness]=node-cluster-client SYN[source_row]=synthetic/cluster.row
}
make_syn_child() {
  # $1 slot $2 pid $3 wall $4 completed $5 p50 $6 p99 $7 req_s $8 status $9 failed
  SYN=()
  SYN[round]=1 SYN[arm]=node-h1-cluster-c2 SYN[slot]="$1" SYN[pid]="$2" SYN[status]="$8"
  SYN[connections]=1 SYN[max_connections]=default SYN[m]=1 SYN[concurrency]=1 SYN[handshake]=none
  SYN[warmup_s]=0.100 SYN[measure_s]=0.300 SYN[wall_s]="$3" SYN[completed]="$4" SYN[failed]="$9"
  SYN[busy]=0 SYN[req_s]="$7" SYN[p50_ns]="$5" SYN[p99_ns]="$6" SYN[observed_connections_samples]=3
  SYN[observed_connections_min]=0 SYN[observed_connections_median]=1 SYN[observed_connections_max]=1
  SYN[start_offset_ms]=1.000
}

syn_cscale_accepted() {
  if ! parse_cscale_line "$1"; then return 1; fi
  if ! validate_cscale_semantics 0 0; then return 1; fi
  return 0
}
syn_cscale_rejected() {
  if ! parse_cscale_line "$1"; then return 0; fi
  if ! validate_cscale_semantics 0 0; then return 0; fi
  return 1
}
syn_meta_rejected() {
  if ! load_meta_file "$1"; then return 0; fi
  if ! validate_meta_semantics; then return 0; fi
  return 1
}
syn_cluster_rejected() {
  # $1 allow_none $2 allow_fail $3 agg; rest children
  local an="$1" af="$2" agg="$3"
  shift 3
  CLUSTER_CHILDREN=("$@")
  if ! validate_cluster_group "$an" "$af" "$agg"; then return 0; fi
  return 1
}

syn_dir="$tmp_dir/synthetic"
mkdir -p "$syn_dir"
meta_valid="$syn_dir/meta.valid"
write_synthetic_meta >"$meta_valid"

run_synthetic_controls() {
  local before label line mut errfrag expfile rc ok
  before=$fail
  if ! load_meta_file "$meta_valid"; then
    log_fail "synthetic meta positive: load failed: $ERR"
  elif ! validate_meta_semantics; then
    log_fail "synthetic meta positive: semantics failed: $ERR"
  fi
  phase_done "$before" "synthetic meta positive control: valid 53-key meta block accepted"

  before=$fail
  local meta_neg_names=(missing reordered badkey empty badgit)
  local meta_neg_frags=("expected 53" "expected key" "expected key" "empty value" "git_head")
  local i
  for i in 0 1 2 3 4; do
    label="${meta_neg_names[$i]}"
    expfile="$syn_dir/meta.$label"
    case "$label" in
    missing) head -n 52 "$meta_valid" >"$expfile" ;;
    reordered) awk 'NR==1{a=$0} NR==2{print; print a; next} NR>2{print}' "$meta_valid" >"$expfile" ;;
    badkey) sed '1s/^cscale-meta timestamp=/cscale-meta timestmp=/' "$meta_valid" >"$expfile" ;;
    empty) sed 's/^cscale-meta host=.*/cscale-meta host=/' "$meta_valid" >"$expfile" ;;
    badgit) sed 's/^cscale-meta git_head=.*/cscale-meta git_head=not40hex/' "$meta_valid" >"$expfile" ;;
    esac
    if syn_meta_rejected "$expfile"; then
      if [[ $ERR != *"${meta_neg_frags[$i]}"* ]]; then
        log_fail "synthetic meta negative $label: rejected with unexpected error: $ERR"
      fi
    else
      log_fail "synthetic meta negative $label: invalid meta block was accepted"
    fi
  done
  phase_done "$before" "synthetic meta negative controls: 5 malformed meta blocks rejected"

  make_syn_anchor
  local anchor_line
  anchor_line="$(emit_syn_cscale)"
  make_syn_bp h1
  local bp_h1_line
  bp_h1_line="$(emit_syn_cscale)"
  make_syn_bp h2
  local bp_h2_line
  bp_h2_line="$(emit_syn_cscale)"
  make_syn_cluster_agg
  local cluster_agg_line
  cluster_agg_line="$(emit_syn_cscale)"
  make_syn_child 1 101 0.400 100 1000 3000 100.000 ok 0
  local child1
  child1="$(emit_syn_child)"
  make_syn_child 2 102 0.350 100 2000 4000 100.000 ok 0
  local child2
  child2="$(emit_syn_child)"

  before=$fail
  if ! syn_cscale_accepted "$anchor_line"; then log_fail "synthetic anchor positive: $ERR"; fi
  if ! syn_cscale_accepted "$bp_h1_line"; then log_fail "synthetic h1 backpressure positive: $ERR"; fi
  if ! syn_cscale_accepted "$bp_h2_line"; then log_fail "synthetic h2 backpressure positive: $ERR"; fi
  if ! syn_cscale_accepted "$cluster_agg_line"; then log_fail "synthetic cluster aggregate positive: $ERR"; fi
  phase_done "$before" "synthetic cscale positive controls: anchor, delegated h1/h2 backpressure, cluster aggregate accepted"

  before=$fail
  CLUSTER_CHILDREN=("$child1" "$child2")
  if validate_cluster_group 0 0 "$cluster_agg_line"; then
    pass "synthetic cluster relation positive control: aggregate/child sums and weighted percentiles accepted"
  else
    log_fail "synthetic cluster relation positive: $ERR"
  fi

  before=$fail
  local neg_names=() neg_lines=() neg_frags=()
  # parse/semantic negatives
  neg_names+=(missing-key reordered-key unknown-key duplicate-key suffix-on-anchor missing-suffix-h2bp)
  neg_lines+=("${anchor_line/ arm=node-h1/}" "${anchor_line/ round=1 arm=node-h1/ arm=node-h1 round=1}" "${anchor_line/ round=1/ rnd=1}" "${anchor_line/ round=1/ round=1 round=1}" "${anchor_line} backpressure_prefix_bytes=98304 backpressure_cancel=true" "${bp_h2_line/ backpressure_prefix_bytes=98304 backpressure_cancel=true/}")
  neg_frags+=("expected 47 or 49 tokens" "position 2 expected round" "position 2 expected round" "expected 47 or 49 tokens" "unexpected backpressure suffix" "missing backpressure suffix")
  local derived_line="${bp_h1_line/ arm=lean-client-n1/ arm=lean-client-n2}"
  derived_line="${derived_line/ workers=1 declared_workers=1/ workers=2 declared_workers=2}"
  neg_names+=(wrong-suffix handshake-cold-anchor handshake-cold-h1bp derived-connections p50-agg-mismatch p50-gt-p99 observed-order bad-construction bad-source-harness bad-execution bad-observation bad-cpu-construction bad-runtime)
  neg_lines+=("${bp_h2_line/backpressure_prefix_bytes=98304/backpressure_prefix_bytes=4096}" "${anchor_line/ handshake=none/ handshake=cold}" "${bp_h1_line/ handshake=none/ handshake=cold}" "$derived_line" "${cluster_agg_line/ p50_agg=completed_weighted_mean/ p50_agg=single}" "${anchor_line/ p50_ns=1000/ p50_ns=3000}" "${anchor_line/ observed_connections_min=0/ observed_connections_min=2}" "${anchor_line/ declared_construction=node-single-h1-effective-max-connections/ declared_construction=node-cluster-h1-sum-of-child-connections}" "${anchor_line/ source_harness=anchor-node-client/ source_harness=anchor-hyper-client}" "${anchor_line/ execution=anchor/ execution=interpreted}" "${cluster_agg_line/ observation_source=node-cluster-client-proc/ observation_source=proc-net-tcp}" "${anchor_line/ cpu_construction=proc-tree/ cpu_construction=driver-window}" "${anchor_line/ runtime=single/ runtime=multi}")
  neg_frags+=("backpressure_prefix_bytes must be 98304" "must be none for workload bodyless" "must be none for workload backpressure" "connections=" "p50_agg" "p50_ns > p99_ns" "observed connections min/median/max out of order" "declared_construction=" "source_harness=" "execution" "observation_source=" "cpu_construction=" "runtime=")
  for i in "${!neg_names[@]}"; do
    label="${neg_names[$i]}"
    line="${neg_lines[$i]}"
    # Verify the mutation actually changed the fixture so the detector is exercised.
    if [ "$line" = "$anchor_line" ] || [ "$line" = "$bp_h1_line" ] || [ "$line" = "$bp_h2_line" ] || [ "$line" = "$cluster_agg_line" ]; then
      log_fail "synthetic cscale negative $label: fixture mutation did not apply"
      continue
    fi
    if syn_cscale_rejected "$line"; then
      if [[ $ERR != *"${neg_frags[$i]}"* ]]; then
        log_fail "synthetic cscale negative $label: rejected with unexpected error: $ERR"
      fi
    else
      log_fail "synthetic cscale negative $label: invalid cscale row was accepted"
    fi
  done
  phase_done "$before" "synthetic cscale negative controls: ${#neg_names[@]} malformed/reordered/relation rows rejected"

  before=$fail
  local cl_names=(agg-completed-sum agg-connections-sum agg-concurrency-sum agg-wall-not-max agg-req-sum agg-weighted-p50 agg-weighted-p99 child-slot-order child-handshake-cold child-status-failed child-missing-key child-observed-order)
  local cl_aggs=() cl_children=() cl_frags=()
  local c_slot_swapped child_bad_hs child_failed child_missing child_obs child_c1_alt
  make_syn_child 2 101 0.400 100 1000 3000 100.000 ok 0
  c_slot_swapped="$(emit_syn_child)"
  make_syn_child 2 102 0.350 100 2000 4000 100.000 ok 0
  SYN[handshake]=cold
  local child_cold_hs
  child_cold_hs="$(emit_syn_child)"
  make_syn_child 1 101 0.400 99 1000 3000 99.000 failed 1
  child_failed="$(emit_syn_child)"
  child_missing="${child1/ pid=101/}"
  make_syn_child 1 101 0.400 100 1000 3000 100.000 ok 0
  SYN[observed_connections_min]=2
  child_obs="$(emit_syn_child)"
  local agg_completed="${cluster_agg_line/ completed=200/ completed=201}"
  local agg_connections="${cluster_agg_line/ connections=2/ connections=3}"
  local agg_concurrency="${cluster_agg_line/ concurrency=2 pending_limit=2/ concurrency=3 pending_limit=3}"
  local agg_wall="${cluster_agg_line/ wall_s=0.400/ wall_s=0.350}"
  local agg_req="${cluster_agg_line/ req_s=200.000/ req_s=200.500}"
  local agg_p50="${cluster_agg_line/ p50_ns=1500/ p50_ns=1600}"
  local agg_p99="${cluster_agg_line/ p99_ns=3500/ p99_ns=3600}"
  cl_aggs=("$agg_completed" "$agg_connections" "$agg_concurrency" "$agg_wall" "$agg_req" "$agg_p50" "$agg_p99" "$cluster_agg_line" "$cluster_agg_line" "$cluster_agg_line" "$cluster_agg_line" "$cluster_agg_line")
  cl_children=("$child1|$child2" "$child1|$child2" "$child1|$child2" "$child1|$child2" "$child1|$child2" "$child1|$child2" "$child1|$child2" "$c_slot_swapped|$child2" "$child1|$child_cold_hs" "$child_failed|$child2" "$child_missing|$child2" "$child1|$child_obs")
  cl_frags=("completed" "connections" "concurrency" "wall_s" "req_s" "p50_ns" "p99_ns" "slot" "handshake" "status failed" "expected 25 tokens" "observed connections")
  # also reject non-LeanIn-h2 rows with handshake=cold (covered above: anchor and h1 bp, plus child)
  local j c1 c2
  for j in "${!cl_names[@]}"; do
    label="${cl_names[$j]}"
    IFS='|' read -r c1 c2 <<<"${cl_children[$j]}"
    if [ "${cl_aggs[$j]}" = "$cluster_agg_line" ] && [ "$c1" = "$child1" ] && [ "$c2" = "$child2" ]; then
      log_fail "synthetic cluster negative $label: fixture mutation did not apply"
      continue
    fi
    if syn_cluster_rejected 0 0 "${cl_aggs[$j]}" "$c1" "$c2"; then
      if [[ $ERR != *"${cl_frags[$j]}"* ]]; then
        log_fail "synthetic cluster negative $label: rejected with unexpected error: $ERR"
      fi
    else
      log_fail "synthetic cluster negative $label: invalid cluster group was accepted"
    fi
  done
  phase_done "$before" "synthetic cluster negative controls: ${#cl_names[@]} aggregate/child relation and child-row violations rejected"

  # Failure-row accept control: failed aggregate/children accepted only with allow_failure.
  before=$fail
  make_syn_child 1 101 0.400 0 0 0 0.000 failed 1
  local child_fail1
  child_fail1="$(emit_syn_child)"
  make_syn_child 2 102 0.400 0 0 0 0.000 failed 1
  local child_fail2
  child_fail2="$(emit_syn_child)"
  CLUSTER_CHILDREN=("$child_fail1" "$child_fail2")
  make_syn_cluster_agg
  SYN[completed]=0 SYN[failed]=2 SYN[req_s]=0.000 SYN[p50_ns]=0 SYN[p99_ns]=0 SYN[wall_s]=0.400
  local cluster_fail_agg
  cluster_fail_agg="$(emit_syn_cscale)"
  if ! validate_cluster_group 1 1 "$cluster_fail_agg"; then
    log_fail "synthetic cluster failure-row positive: $ERR"
  fi
  phase_done "$before" "synthetic cluster failure-row positive control: failed aggregate/children accepted with failure flag"

  # Ensure fixtures are removed by the contract trap at exit (directory is under tmp_dir).
  if [ ! -d "$syn_dir" ]; then
    log_fail "synthetic fixtures directory unexpectedly absent before exit"
  fi
}

# ---------------------------------------------------------------------------
# CLI help and refusal checks
# ---------------------------------------------------------------------------

run_light_cmd() {
  local label="$1" tmo="$2" run_tmp="$3"
  shift 3
  LAST_STDOUT="$tmp_dir/$label.stdout"
  LAST_STDERR="$tmp_dir/$label.stderr"
  LAST_RC=0
  env TMPDIR="$run_tmp" timeout --kill-after=2s "${tmo}s" "$@" >"$LAST_STDOUT" 2>"$LAST_STDERR" || LAST_RC=$?
}
LAST_RC=0
LAST_STDOUT=""
LAST_STDERR=""

check_dir_empty() {
  local label="$1" dir="$2" entry
  local -a leftover=()
  for entry in "$dir"/* "$dir"/.[!.]* "$dir"/..?*; do
    [ -e "$entry" ] || continue
    leftover+=("$entry")
  done
  if [ "${#leftover[@]}" -ne 0 ]; then
    log_fail "$label: temporary directory not empty: ${leftover[*]}"
    return 1
  fi
  return 0
}

list_env_processes() {
  local run_tmp="$1" p pid
  for p in /proc/[0-9]*; do
    pid="${p#/proc/}"
    [ -r "$p/environ" ] || continue
    if { tr '\0' '\n' 2>/dev/null <"$p/environ"; } 2>/dev/null | grep -Fxq -- "TMPDIR=$run_tmp"; then
      printf '%s ' "$pid"
    fi
  done
}

check_env_processes_gone() {
  local label="$1" run_tmp="$2" leftovers
  leftovers="$(list_env_processes "$run_tmp")"
  if [ -n "$leftovers" ]; then
    log_fail "$label cleanup: process(es) with TMPDIR=$run_tmp remain: $leftovers"
    return 1
  fi
  return 0
}

run_help_checks() {
  local before rt
  before=$fail
  rt="$tmp_dir/tmp-help-scaling"
  mkdir -p "$rt"
  run_light_cmd help-scaling 15 "$rt" bash bench/scripts/run-client-scaling.sh --help
  if [ "$LAST_RC" -ne 0 ]; then log_fail "help scaling: exit $LAST_RC expected 0"; fi
  if [ -s "$LAST_STDERR" ]; then log_fail "help scaling: stderr not empty"; fi
  if ! grep -Fq 'usage: bash bench/scripts/run-client-scaling.sh' "$LAST_STDOUT"; then
    log_fail "help scaling: usage line missing"
  fi
  local arm
  for arm in "${declared_arms[@]}"; do
    if ! grep -Fq -- "$arm" "$LAST_STDOUT"; then log_fail "help scaling: missing arm $arm"; fi
  done
  for tok in 'bodyless small upload streaming duplex subscription handshake backpressure' \
    '--arms' '--protocols' '--workloads' '--out' '--rounds' '--warmup-seconds' \
    '--measure-seconds' '--no-build' '--execution' 'cscale-meta' 'cscale' 'cscale-child'; do
    if ! grep -Fq -- "$tok" "$LAST_STDOUT"; then log_fail "help scaling: missing token $tok"; fi
  done
  if grep -Fq 'PORT ' "$LAST_STDOUT"; then log_fail "help scaling: emitted PORT (started a peer)"; fi
  check_dir_empty "help scaling" "$rt" || true
  phase_done "$before" "help scaling: exit 0 with declared arms/workloads/options/schema and no build or peer"

  before=$fail
  rt="$tmp_dir/tmp-help-wrapper"
  mkdir -p "$rt"
  run_light_cmd help-wrapper 15 "$rt" node bench/scripts/node-cluster-client.mjs --help
  if [ "$LAST_RC" -ne 0 ]; then log_fail "help wrapper: exit $LAST_RC expected 0"; fi
  if [ -s "$LAST_STDERR" ]; then log_fail "help wrapper: stderr not empty"; fi
  if ! grep -Fq 'usage: node bench/scripts/node-cluster-client.mjs' "$LAST_STDOUT"; then
    log_fail "help wrapper: usage line missing"
  fi
  for tok in '--proto' '--port' '--peer-port' '--processes' '--connections' '--max-connections' \
    '--concurrency' '--handshake' '--source-row' '--pidfile' 'cscale-child' 'completed_weighted_mean' \
    'exit' 'child'; do
    if ! grep -Fqi -- "$tok" "$LAST_STDOUT"; then log_fail "help wrapper: missing token $tok"; fi
  done
  check_dir_empty "help wrapper" "$rt" || true
  phase_done "$before" "help wrapper: exit 0 with usage/options/aggregation/exit semantics and no child spawn"
}

harness_refusal_case() {
  local label="$1" expected="$2"
  shift 2
  local rt="$tmp_dir/ref-$label"
  mkdir -p "$rt"
  local out="$rt/out"
  local stdout="$tmp_dir/ref-$label.stdout" stderr="$tmp_dir/ref-$label.stderr"
  local rc=0
  env TMPDIR="$rt" timeout --kill-after=2s 15s bash bench/scripts/run-client-scaling.sh \
    "$@" --out "$out" >"$stdout" 2>"$stderr" || rc=$?
  local full="FAIL run-client-scaling: $expected"
  if [ "$rc" -ne 1 ]; then log_fail "harness refusal $label: exit $rc expected 1"; fi
  if [ -s "$stdout" ]; then log_fail "harness refusal $label: stdout not empty"; fi
  if [ "$(sed -n '1p' "$stderr")" != "$full" ]; then
    log_fail "harness refusal $label: stderr first line: $(sed -n '1p' "$stderr") expected: $full"
  fi
  if [ -e "$out" ]; then log_fail "harness refusal $label: --out directory was created"; fi
  check_dir_empty "harness refusal $label" "$rt" || true
}

harness_refusal_out_whitespace() {
  local rt="$tmp_dir/ref-out-whitespace" marker="$ROOT_ABS/a b"
  mkdir -p "$rt"
  local before_existed=0
  if [ -e "$marker" ]; then before_existed=1; log_fail "harness refusal out-whitespace: marker path already exists: $marker"; fi
  local rc=0
  env TMPDIR="$rt" timeout --kill-after=2s 15s bash bench/scripts/run-client-scaling.sh \
    --out "a b" >"$tmp_dir/ref-out-whitespace.stdout" 2>"$tmp_dir/ref-out-whitespace.stderr" || rc=$?
  local full='FAIL run-client-scaling: --out must not contain whitespace: a b'
  if [ "$rc" -ne 1 ]; then log_fail "harness refusal out-whitespace: exit $rc expected 1"; fi
  if [ -s "$tmp_dir/ref-out-whitespace.stdout" ]; then log_fail "harness refusal out-whitespace: stdout not empty"; fi
  if [ "$(sed -n '1p' "$tmp_dir/ref-out-whitespace.stderr")" != "$full" ]; then
    log_fail "harness refusal out-whitespace: stderr first line: $(sed -n '1p' "$tmp_dir/ref-out-whitespace.stderr") expected: $full"
  fi
  if [ "$before_existed" -eq 0 ] && [ -e "$marker" ]; then
    log_fail "harness refusal out-whitespace: created path $marker"
  fi
  check_dir_empty "harness refusal out-whitespace" "$rt" || true
}

wrapper_refusal_case() {
  local label="$1" expected="$2"
  shift 2
  local rt="$tmp_dir/wref-$label"
  mkdir -p "$rt"
  local stdout="$tmp_dir/wref-$label.stdout" stderr="$tmp_dir/wref-$label.stderr"
  local rc=0
  env TMPDIR="$rt" timeout --kill-after=2s 15s node bench/scripts/node-cluster-client.mjs \
    "$@" >"$stdout" 2>"$stderr" || rc=$?
  local full="FAIL node-cluster-client: $expected"
  if [ "$rc" -ne 2 ]; then log_fail "wrapper refusal $label: exit $rc expected 2"; fi
  if [ -s "$stdout" ]; then log_fail "wrapper refusal $label: stdout not empty"; fi
  if [ "$(sed -n '1p' "$stderr")" != "$full" ]; then
    log_fail "wrapper refusal $label: stderr first line: $(sed -n '1p' "$stderr") expected: $full"
  fi
  if ! grep -Fq 'usage: node bench/scripts/node-cluster-client.mjs' "$stderr"; then
    log_fail "wrapper refusal $label: usage text missing after diagnostic"
  fi
  check_dir_empty "wrapper refusal $label" "$rt" || true
}

run_refusal_checks() {
  local before
  before=$fail
  harness_refusal_case arm-unknown 'unknown arm entry: nope' --arm nope
  harness_refusal_case workload-unknown 'unknown workload entry: nope' --workload nope
  harness_refusal_case protocol-unknown 'unknown protocol entry: nope' --protocol nope
  harness_refusal_case unknown-flag 'unknown argument: --bogus' --bogus
  phase_done "$before" "harness refusals: unknown arm/workload/protocol/flag rejected before work"

  before=$fail
  harness_refusal_case execution-bogus '--execution expects native or interpreted, got: bogus' --execution bogus
  harness_refusal_case handshake-hot '--handshake expects cold or reuse, got: hot' --handshake hot
  harness_refusal_case measure-zero '--measure-seconds must be positive, got: 0' --measure-seconds 0
  harness_refusal_case observe-zero '--observe-interval-ms must be at least 1, got: 0' --observe-interval-ms 0
  harness_refusal_case maxconn-zero '--max-connections must be at least 1, got: 0' --max-connections 0
  harness_refusal_case concurrency-zero '--concurrency must be at least 1, got: 0' --concurrency 0
  harness_refusal_case m-zero '--m must be at least 1, got: 0' --m 0
  harness_refusal_case workers-zero '--workers must be at least 1, got: 0' --workers 0
  harness_refusal_case rounds-zero '--rounds must be at least 1, got: 0' --rounds 0
  harness_refusal_out_whitespace
  phase_done "$before" "harness refusals: invalid values, ranges and whitespace out denied without --out creation"

  before=$fail
  harness_refusal_case duplex-h1 '--workload duplex requires --protocol h2, got h1' --workload duplex --protocol h1
  harness_refusal_case subscription-h1 '--workload subscription requires --protocol h2, got h1' --workload subscription --protocol h1
  harness_refusal_case std-h2 'arm std-standalone requires protocol h1, got --protocols h2' --arm std-standalone --protocol h2
  harness_refusal_case std-streaming 'std-standalone does not support --workload streaming (no streaming or source-body route)' --arm std-standalone --workload streaming
  harness_refusal_case handshake-nonhandshake '--handshake reuse applies only to --workload handshake' --handshake reuse
  phase_done "$before" "harness refusals: protocol/workload applicability and handshake mode refusals"

  before=$fail
  harness_refusal_case duplex-n4 '--workload duplex on arm lean-client-n4 is excluded by the known HTTP/2 duplex receive-cancellation race (#211); stable arms are lean-standalone, lean-client-n1, lean-client-n2 and lean-originpool' --arm lean-client-n4 --protocol h2 --workload duplex
  harness_refusal_case duplex-n8 '--workload duplex on arm lean-client-n8 is excluded by the known HTTP/2 duplex receive-cancellation race (#211); stable arms are lean-standalone, lean-client-n1, lean-client-n2 and lean-originpool' --arm lean-client-n8 --protocol h2 --workload duplex
  phase_done "$before" "harness refusals: LeanIn n4/n8 H2 duplex refused with #211 stable-arm wording"

  before=$fail
  harness_refusal_case bp-h1-maxconn 'delegated C1 backpressure construction requires --max-connections 1 for protocol h1, got 2' --arm lean-client-n1 --protocol h1 --workload backpressure --max-connections 2
  harness_refusal_case bp-h1-conc 'delegated C1 backpressure construction fixes --concurrency 8 for protocol h1, got 2' --arm lean-client-n1 --protocol h1 --workload backpressure --concurrency 2
  harness_refusal_case bp-h2-maxconn 'delegated C1 backpressure construction requires --max-connections default for protocol h2, got 1' --arm lean-client-n1 --protocol h2 --workload backpressure --max-connections 1
  harness_refusal_case bp-h2-m 'delegated C1 backpressure construction fixes --m 8 for protocol h2, got 1' --arm lean-client-n1 --protocol h2 --workload backpressure --m 1
  harness_refusal_case bp-pending 'delegated C1 backpressure construction fixes --pending-limit 64 for LeanIn/Std arms, got 63' --arm lean-client-n1 --protocol h1 --workload backpressure --pending-limit 63
  harness_refusal_case bp-no-build '--no-build is not supported for delegated LeanIn/Std backpressure rows because run-client-perf.sh builds anchor-hyper and packages; omit --no-build or exclude those rows' --arm lean-client-n1 --protocol h1 --workload backpressure --no-build
  phase_done "$before" "harness refusals: delegated C1 backpressure fixed construction and --no-build refused"

  before=$fail
  harness_refusal_case workers-mismatch '--workers 4 does not match arm lean-client-n2 (declared workers 2)' --arm lean-client-n2 --workers 4
  harness_refusal_case processes-mismatch '--processes 1 does not match arm node-h1-cluster-c2 (declared processes 2)' --arm node-h1-cluster-c2 --processes 1
  harness_refusal_case tokio-nonhyper '--tokio-workers applies only to hyper multi arms; arm lean-client-n1 does not accept it' --arm lean-client-n1 --tokio-workers 2
  harness_refusal_case tokio-mismatch '--tokio-workers 4 does not match arm hyper-h1-multi-t2 (declared tokio workers 2)' --arm hyper-h1-multi-t2 --tokio-workers 4
  harness_refusal_case clients-mismatch '--clients 1 does not match arm lean-originpool (declared clients 2)' --arm lean-originpool --clients 1
  harness_refusal_case connections-derived '--connections is derived for arm lean-client-n2 protocol h1 (expected 2, got 3)' --arm lean-client-n2 --connections 3
  harness_refusal_case connections-exceeds '--connections 3 exceeds --max-connections 2 for arm node-h1' --arm node-h1 --connections 3 --max-connections 2
  harness_refusal_case arm-protocol 'arm node-h1 requires protocol h1, got --protocols h2' --arm node-h1 --protocol h2
  harness_refusal_case cluster-conc '--concurrency 1 is below processes 2 for arm node-h1-cluster-c2' --arm node-h1-cluster-c2 --concurrency 1
  harness_refusal_case h1-m '--m for h1 must be 1, got 2' --arm lean-client-n1 --protocol h1 --m 2
  harness_refusal_case std-maxconn 'std-standalone is fixed at --max-connections 1, got 2' --arm std-standalone --max-connections 2
  harness_refusal_case pending-below '--pending-limit 4 is below offered concurrency 8' --arm lean-client-n1 --concurrency 8 --pending-limit 4
  harness_refusal_case anchor-pending 'anchor rows report pending_limit equal to concurrency; --pending-limit 3 must equal --concurrency 2 for arm node-h1' --arm node-h1 --concurrency 2 --pending-limit 3
  harness_refusal_case hyper-connections '--connections 3 exceeds --max-connections 2 for arm hyper-h1-single' --arm hyper-h1-single --connections 3 --max-connections 2
  harness_refusal_case clients-not-applicable '--clients is not applicable to arm node-h1 (anchors declare clients 1)' --arm node-h1 --clients 2
  phase_done "$before" "harness refusals: declared-arm workers/processes/tokio/clients/connections and option mismatches"

  before=$fail
  wrapper_refusal_case missing-proto '--proto is required'
  wrapper_refusal_case missing-port '--port or --peer-port is required' --proto h1
  wrapper_refusal_case h1-duplex '--workload duplex requires --proto h2' --proto h1 --port 1 --workload duplex
  wrapper_refusal_case h1-subscription '--workload subscription requires --proto h2' --proto h1 --port 1 --workload subscription
  wrapper_refusal_case bad-proto 'unknown protocol "h3" (expected h1 or h2)' --proto h3 --port 1
  wrapper_refusal_case bad-workload 'unknown workload "nope"' --proto h1 --port 1 --workload nope
  wrapper_refusal_case bad-arm 'invalid --arm "node-h1-bogus" (expected node-<h1|h2>[-cluster-cN])' --proto h1 --port 1 --arm node-h1-bogus
  wrapper_refusal_case conc-below '--concurrency 1 is below processes 2; each child needs at least one offered concurrency' --proto h1 --port 1 --processes 2 --concurrency 1 --pidfile "$tmp_dir/wrap-refusal.pidfile"
  if [ -e "$tmp_dir/wrap-refusal.pidfile" ]; then
    log_fail "wrapper refusal conc-below: pidfile created (child may have spawned)"
  fi
  wrapper_refusal_case h1-m '--m for h1 must be 1, got 2' --proto h1 --port 1 --m 2
  wrapper_refusal_case handshake-only '--handshake reuse applies only to --workload handshake' --proto h1 --port 1 --workload bodyless --handshake reuse
  wrapper_refusal_case connections-exceeds '--connections 3 exceeds --max-connections 2' --proto h1 --port 1 --connections 3 --max-connections 2
  wrapper_refusal_case arm-processes '--arm node-h1-cluster-c2 requires --processes 2, got 1' --proto h1 --port 1 --arm node-h1-cluster-c2 --processes 1
  wrapper_refusal_case port-conflict 'conflicting port values: 1 and 2' --proto h1 --port 1 --port 2
  wrapper_refusal_case source-row-space '--source-row must be non-empty without whitespace' --proto h1 --port 1 --source-row "a b"
  wrapper_refusal_case plain-arm-processes '--arm node-h1 requires --processes 1, got 2' --proto h1 --port 1 --processes 2 --arm node-h1
  phase_done "$before" "wrapper refusals: 15 usage/validation cases exit 2 with usage, empty stdout and no child/pidfile"
}

# ---------------------------------------------------------------------------
# Expected schedule builder for bounded dry-runs
# ---------------------------------------------------------------------------

make_expected_spec() {
  # $1 arm $2 proto $3 workload $4 mc $5 conc (unset|n) $6 hs mode $7 exec option
  local arm="$1" proto="$2" workload="$3" mc="$4" conc="$5" hs="$6" execopt="$7"
  arm_meta_fields "$arm" || return 1
  local eff_mc=1
  if [ "$mc" != default ]; then eff_mc="$mc"; fi
  local is_bp_lean=0
  if [ "$workload" = backpressure ] && { [ "$A_CLIENT" = leanin ] || [ "$A_CLIENT" = std ]; }; then
    is_bp_lean=1
  fi
  local h2bp=0
  if [ "$A_CLIENT" = leanin ] && [ "$proto" = h2 ] && [ "$workload" = backpressure ]; then h2bp=1; fi
  local maxc="$mc"
  if [ "$is_bp_lean" -eq 1 ]; then
    if [ "$proto" = h1 ]; then maxc=1; else maxc=default; fi
  fi
  if [ "$A_CLIENT" = std ]; then maxc=1; fi
  local m=1
  if [ "$proto" = h2 ]; then m=8; fi
  local conc_val="$conc"
  if [ "$is_bp_lean" -eq 1 ]; then
    if [ "$proto" = h1 ]; then conc_val=8; else conc_val=1; fi
  elif [ "$A_CLIENT" = node ] && [ "$A_RUNTIME" = multi-process ]; then
    if [ "$conc" = unset ]; then conc_val="$A_PROCESSES"; fi
  elif [ "$conc" = unset ]; then
    conc_val=1
  fi
  local pending
  if [ "$is_bp_lean" -eq 1 ]; then
    pending=64
  elif [ "$A_CLIENT" = leanin ] || [ "$A_CLIENT" = std ]; then
    pending=64
    if [ "$((10#${conc_val}))" -gt "$pending" ]; then pending="$conc_val"; fi
  else
    pending="$conc_val"
  fi
  local row_hs=none sched_hs=none
  if [ "$workload" = handshake ]; then
    row_hs="$hs"
    sched_hs="$hs"
  elif [ "$h2bp" -eq 1 ]; then
    row_hs=cold
    sched_hs=none
  else
    row_hs=none
    sched_hs=none
  fi
  local exec_label=anchor
  if [ "$A_CLIENT" != node ] && [ "$A_CLIENT" != hyper ]; then
    if [ "$is_bp_lean" -eq 1 ]; then exec_label=interpreted; else exec_label="$execopt"; fi
  fi
  local connections=1
  case "$A_CLIENT" in
  std) connections=1 ;;
  leanin)
    case "$arm" in
    lean-client-*) if [ "$proto" = h1 ]; then connections=$((A_WORKERS * eff_mc)); else connections="$A_WORKERS"; fi ;;
    *) if [ "$proto" = h1 ]; then connections="$eff_mc"; else connections=1; fi ;;
    esac
    ;;
  node)
    local unit=1
    if [ "$proto" = h1 ]; then unit="$eff_mc"; else unit=1; fi
    if [ "$A_RUNTIME" = multi-process ]; then connections=$((unit * A_PROCESSES)); else connections="$unit"; fi
    ;;
  hyper)
    case "$arm" in
    hyper-*-single-c*) connections="${arm##*-c}" ;;
    hyper-*-multi-t*) connections="${arm##*-t}" ;;
    *) connections=1 ;;
    esac
    ;;
  esac
  local harness
  case "$A_CLIENT" in
  node) if [ "$A_RUNTIME" = multi-process ]; then harness=node-cluster-client; else harness=anchor-node-client; fi ;;
  hyper) harness=anchor-hyper-client ;;
  *) if [ "$workload" = backpressure ]; then harness=run-client-perf; else harness=run-client-investigation; fi ;;
  esac
  local p50agg=single
  if [ "$harness" = node-cluster-client ]; then p50agg=completed_weighted_mean; fi
  local cpu_construct=proc-tree
  if [ "$harness" = run-client-investigation ]; then cpu_construct=driver-window; fi
  local obs_source=proc-net-tcp obs_window=client-run
  case "$harness" in
  node-cluster-client) obs_source=node-cluster-client-proc; obs_window=child-run ;;
  run-client-investigation | run-client-perf) obs_window=peer-active ;;
  esac
  local duplex=not-applicable
  if [ "$workload" = duplex ]; then
    if [ "$A_CLIENT" = leanin ] || [ "$A_CLIENT" = std ]; then duplex=stable-arm; else duplex=anchor-unaffected; fi
  fi
  local bp=none
  if [ "$workload" = backpressure ]; then
    if [ "$A_CLIENT" = leanin ] || [ "$A_CLIENT" = std ]; then bp=delegated-c1; else bp=anchor-full-256KiB; fi
  fi
  local decl
  decl="$(expected_declared_construction "$arm" "$A_CLIENT" "$proto")"
  printf '%s\n' "$arm|$proto|$workload|$A_CLIENT|$A_RUNTIME|$A_WORKERS|$A_WORKERS|$A_PROCESSES|$A_CLIENTS|$connections|$maxc|$m|$conc_val|$pending|$row_hs|$sched_hs|$exec_label|$p50agg|$cpu_construct|$decl|$obs_source|$obs_window|$duplex|$bp|$harness|$mc|$conc"
}

# ---------------------------------------------------------------------------
# Heavy command runner and verifier
# ---------------------------------------------------------------------------

run_harness_cmd() {
  # $1 label, $2 timeout, $3 run_tmp, rest args
  local label="$1" tmo="$2" run_tmp="$3"
  shift 3
  LAST_STDOUT="$tmp_dir/$label.stdout"
  LAST_STDERR="$tmp_dir/$label.stderr"
  LAST_RC=0
  env TMPDIR="$run_tmp" timeout --kill-after=10s "${tmo}s" bash bench/scripts/run-client-scaling.sh \
    "$@" >"$LAST_STDOUT" 2>"$LAST_STDERR" </dev/null || LAST_RC=$?
}

meta_expect() {
  local label="$1" key="$2" exp="$3"
  if [ "${MKV[$key]:-}" != "$exp" ]; then
    log_fail "$label meta: $key=${MKV[$key]:-<missing>} expected $exp"
  fi
}

verify_meta_block() {
  # $1 label, $2 stdout, $3 expected out_abs, $4 rounds, $5 warmup, $6 measure,
  # $7 arms_csv, $8 workloads_csv, $9 protocols_csv, ${10} execution,
  # ${11} server_cpus, ${12} client_cpus, ${13} pinning, ${14} observation_interval_ms
  local label="$1" stdout="$2" out_abs="$3" rounds="$4" warmup="$5" measure="$6"
  local arms_csv="$7" workloads_csv="$8" protocols_csv="$9" execution="${10}"
  local server_cpus_exp="${11}" client_cpus_exp="${12}" pinning_exp="${13}" obs_ms="${14}"
  local before=$fail
  local meta_file="$tmp_dir/$label.meta"
  local bad_lines bad_order
  bad_lines="$(awk '!/^cscale-meta / && !/^cscale / && !/^cscale-child / { n++ } END { print n + 0 }' "$stdout")"
  if [ "$bad_lines" -ne 0 ]; then log_fail "$label stdout: $bad_lines line(s) outside cscale-meta/cscale/cscale-child schema"; fi
  bad_order="$(awk '/^cscale-meta /{ if (rows) n++ } /^cscale(-child)? /{ rows = 1 } END { print n + 0 }' "$stdout")"
  if [ "$bad_order" -ne 0 ]; then log_fail "$label stdout: cscale-meta line(s) appeared after rows"; fi
  grep '^cscale-meta ' "$stdout" >"$meta_file" || true
  if ! load_meta_file "$meta_file"; then
    log_fail "$label meta: $ERR"
  elif ! validate_meta_semantics; then
    log_fail "$label meta: $ERR"
  else
    meta_expect "$label" out_dir "$out_abs"
    meta_expect "$label" rounds "$rounds"
    meta_expect "$label" warmup_seconds "$warmup"
    meta_expect "$label" measure_seconds "$measure"
    meta_expect "$label" arms "$arms_csv"
    meta_expect "$label" workloads "$workloads_csv"
    meta_expect "$label" protocols "$protocols_csv"
    meta_expect "$label" execution "$execution"
    meta_expect "$label" server_cpus "$server_cpus_exp"
    meta_expect "$label" client_cpus "$client_cpus_exp"
    meta_expect "$label" pinning "$pinning_exp"
    meta_expect "$label" observation_interval_ms "$obs_ms"
    # metadata.txt checks
    local mf="$out_abs/metadata.txt"
    if [ ! -s "$mf" ]; then
      log_fail "$label metadata: $mf missing or empty"
    else
      local head53="$tmp_dir/$label.metadata.head"
      head -n 53 "$mf" >"$head53"
      if ! cmp -s "$head53" "$meta_file"; then
        log_fail "$label metadata: first 53 lines do not equal stdout cscale-meta lines"
      fi
      local headings=('# raw topology' '# lscpu' '# affinity' '# cgroup' '# cpu.max' '# meminfo' '# loadavg' '# uname' '# toolchain')
      local prev=0 ln h
      for h in "${headings[@]}"; do
        ln="$(grep -n -F -x -- "$h" "$mf" | head -n 1 | cut -d: -f1)"
        if [ -z "$ln" ]; then
          log_fail "$label metadata: missing section heading $h"
        elif [ "$ln" -le "$prev" ]; then
          log_fail "$label metadata: heading $h out of order"
        else
          prev="$ln"
        fi
      done
    fi
  fi
  phase_done "$before" "$label meta+metadata: 53-key fixed order, values, and metadata.txt sections"
}

check_raw_files() {
  # $1 label, $2 base path (without suffix), $3 source_harness, $4 aggregate row line (cluster only or empty),
  # $5 peer_port, $6 child lines file path (cluster only or empty)
  local label="$1" base="$2" harness="$3" agg_line="$4" peer_port="$5" child_file="$6"
  local ok=0
  for ext in row peer.out peer.err; do
    if [ ! -f "$base.$ext" ]; then log_fail "$label raw: missing $base.$ext"; ok=1; fi
  done
  if [ ! -s "$base.row" ]; then log_fail "$label raw: $base.row empty"; ok=1; fi
  if [ -f "$base.peer.out" ]; then
    if ! grep -Eq "^PORT [0-9]{1,5}$" "$base.peer.out"; then
      log_fail "$label raw: $base.peer.out lacks PORT line"
      ok=1
    elif ! grep -Fq "PORT $peer_port" "$base.peer.out"; then
      log_fail "$label raw: $base.peer.out PORT does not match peer_port $peer_port"
      ok=1
    fi
  fi
  local first_tok
  first_tok="$(awk 'NR==1{print $1}' "$base.row" 2>/dev/null)"
  case "$harness" in
  anchor-node-client | anchor-hyper-client)
    if [ "$first_tok" != cperf-client ]; then log_fail "$label raw: anchor .row first token $first_tok expected cperf-client"; ok=1; fi
    if [ ! -s "$base.client.out" ]; then log_fail "$label raw: $base.client.out missing or empty"; ok=1; fi
    if [ ! -f "$base.client.err" ]; then log_fail "$label raw: missing $base.client.err"; ok=1; fi
    if [ ! -s "$base.connections.samples" ]; then log_fail "$label raw: $base.connections.samples missing or empty"; ok=1; fi
    ;;
  run-client-investigation | run-client-perf)
    if [ "$harness" = run-client-investigation ] && [ "$first_tok" != cinv-timing ]; then
      log_fail "$label raw: delegated timing .row first token $first_tok expected cinv-timing"
      ok=1
    fi
    if [ "$harness" = run-client-perf ] && [ "$first_tok" != cperf ]; then
      log_fail "$label raw: delegated backpressure .row first token $first_tok expected cperf"
      ok=1
    fi
    if [ ! -s "$base.source.out" ]; then log_fail "$label raw: $base.source.out missing or empty"; ok=1; fi
    if [ ! -f "$base.source.err" ]; then log_fail "$label raw: missing $base.source.err"; ok=1; fi
    if [ ! -s "$base.connections.samples" ]; then log_fail "$label raw: $base.connections.samples missing or empty"; ok=1; fi
    local row_base="${base##*/}"
    local srcdir
    srcdir="$(dirname "$base")/source/$row_base"
    if [ ! -d "$srcdir" ]; then
      log_fail "$label raw: missing delegated source directory $srcdir"
      ok=1
    else
      local nfiles
      nfiles="$(find "$srcdir" -type f 2>/dev/null | wc -l | tr -d ' ')"
      if [ "$nfiles" -lt 1 ]; then log_fail "$label raw: delegated source directory empty: $srcdir"; ok=1; fi
    fi
    ;;
  node-cluster-client)
    if [ "$first_tok" != cscale ]; then log_fail "$label raw: cluster .row first token $first_tok expected cscale"; ok=1; fi
    if [ ! -s "$base.children.row" ]; then log_fail "$label raw: $base.children.row missing or empty"; ok=1; fi
    if [ ! -s "$base.source.out" ]; then log_fail "$label raw: $base.source.out missing or empty"; ok=1; fi
    if [ ! -f "$base.source.err" ]; then log_fail "$label raw: missing $base.source.err"; ok=1; fi
    if [ ! -s "$base.pidfile" ]; then log_fail "$label raw: $base.pidfile missing or empty"; ok=1; fi
    if [ -s "$base.source.out" ] && [ -s "$base.row" ]; then
      local row_first src_first
      row_first="$(sed -n '1p' "$base.row")"
      src_first="$(sed -n '1p' "$base.source.out")"
      if [ "$row_first" != "$src_first" ]; then
        log_fail "$label raw: $base.row does not match first line of $base.source.out"
        ok=1
      fi
      if [ -n "$child_file" ] && [ -f "$child_file" ]; then
        if [ "$(tail -n +2 "$base.source.out")" != "$(cat "$child_file")" ]; then
          log_fail "$label raw: $base.source.out tail does not match child rows"
          ok=1
        fi
      fi
    fi
    if [ -n "$child_file" ] && [ -f "$child_file" ] && [ -f "$base.children.row" ]; then
      if ! cmp -s "$child_file" "$base.children.row"; then
        log_fail "$label raw: $base.children.row does not equal emitted child rows"
        ok=1
      fi
    fi
    ;;
  esac
  if [ -f "$base.connections.samples" ] && [ -s "$base.connections.samples" ]; then
    if awk '!/^[0-9]+$/ { bad = 1 } END { exit !bad }' "$base.connections.samples"; then
      log_fail "$label raw: $base.connections.samples contains non-integer entries"
      ok=1
    fi
  fi
  return "$ok"
}

verify_run_rows() {
  # $1 label, $2 stdout, $3 out_abs, $4 rounds, $5 warmup3, $6 measure3,
  # $7 execution option, $8 pinning, $9.. expected base specs (arm|proto|workload|mc|conc|scheduled_hs)
  local label="$1" stdout="$2" out_abs="$3" rounds="$4" warmup3="$5" measure3="$6"
  local exec_opt="$7" pinning_exp="$8"
  shift 8
  local before=$fail
  local -a lines=()
  mapfile -t lines <"$stdout" || log_fail "$label: could not read stdout"
  local -a row_lines=()
  local line
  for line in "${lines[@]}"; do
    case "$line" in
    cscale-meta\ *) continue ;;
    *) row_lines+=("$line") ;;
    esac
  done
  local n_specs=$#
  local -a specs=("$@")
  local pos=0 round seq idx spec
  local -a spec_fields=()
  for ((round = 1; round <= rounds; round++)); do
    local -a order=()
    if [ $((round % 2)) -eq 1 ]; then
      for ((idx = 0; idx < n_specs; idx++)); do order+=("$((idx + 1))"); done
    else
      for ((idx = n_specs - 1; idx >= 0; idx--)); do order+=("$((idx + 1))"); done
    fi
    for seq in "${order[@]}"; do
      spec="${specs[$((seq - 1))]}"
      local arm="$spec" proto workload mc conc sched_hs
      IFS='|' read -r arm proto workload mc conc sched_hs <<<"$spec"
      local actual_line="${row_lines[$pos]:-}"
      if [ -z "$actual_line" ]; then
        log_fail "$label row: stdout ended before round $round seq $seq $arm"
        return 1
      fi
      if [[ $actual_line != cscale\ * ]]; then
        log_fail "$label row: round $round seq $seq expected cscale line, got: ${actual_line:0:60}"
        pos=$((pos + 1))
        continue
      fi
      if ! parse_cscale_line "$actual_line"; then
        log_fail "$label row round $round seq $seq: $ERR"
        pos=$((pos + 1))
        continue
      fi
      local row_errs=0
      if ! validate_cscale_semantics 0 0; then log_fail "$label row round $round seq $seq $arm: $ERR"; row_errs=1; fi
      local -A RV=()
      local k
      for k in "${CSCALE_KEYS[@]}"; do RV[$k]="${KV[$k]}"; done
      local row_line="$actual_line"
      local exp_spec exp_fields=()
      exp_spec="$(make_expected_spec "$arm" "$proto" "$workload" "$mc" "$conc" "$sched_hs" "$exec_opt")"
      IFS='|' read -r -a exp_fields <<<"$exp_spec"
      # exp fields: 0 arm 1 proto 2 workload 3 client 4 runtime 5 workers 6 declared_workers
      # 7 processes 8 clients 9 connections 10 max_connections 11 m 12 concurrency 13 pending_limit
      # 14 row_hs 15 sched_hs 16 exec 17 p50agg 18 cpu_construct 19 declared 20 obs_source
      # 21 obs_window 22 duplex 23 bp 24 harness 25 mc 26 conc
      local field_pairs=(
        "arm:${exp_fields[0]}" "protocol:${exp_fields[1]}" "workload:${exp_fields[2]}"
        "client:${exp_fields[3]}" "runtime:${exp_fields[4]}" "workers:${exp_fields[5]}"
        "declared_workers:${exp_fields[6]}" "processes:${exp_fields[7]}" "clients:${exp_fields[8]}"
        "connections:${exp_fields[9]}" "max_connections:${exp_fields[10]}" "m:${exp_fields[11]}"
        "concurrency:${exp_fields[12]}" "pending_limit:${exp_fields[13]}" "handshake:${exp_fields[14]}"
        "execution:${exp_fields[16]}" "p50_agg:${exp_fields[17]}" "p99_agg:${exp_fields[17]}"
        "cpu_construction:${exp_fields[18]}" "declared_construction:${exp_fields[19]}"
        "observation_source:${exp_fields[20]}" "observation_window:${exp_fields[21]}"
        "duplex_211:${exp_fields[22]}" "backpressure_construction:${exp_fields[23]}"
        "source_harness:${exp_fields[24]}"
      )
      local pair key expv
      for pair in "${field_pairs[@]}"; do
        key="${pair%%:*}"
        expv="${pair#*:}"
        if [ "${RV[$key]:-}" != "$expv" ]; then
          log_fail "$label row round $round seq $seq $arm: $key=${RV[$key]:-<missing>} expected $expv"
          row_errs=1
        fi
      done
      if [ "${RV[round]}" != "$round" ]; then log_fail "$label row round $round seq $seq: round field ${RV[round]}"; row_errs=1; fi
      if [ "${RV[pinning]}" != "$pinning_exp" ]; then
        log_fail "$label row round $round seq $seq: pinning=${RV[pinning]} expected $pinning_exp"
        row_errs=1
      fi
      if [ "${RV[warmup_s]}" != "$warmup3" ]; then log_fail "$label row round $round seq $seq: warmup_s=${RV[warmup_s]} expected $warmup3"; row_errs=1; fi
      if [ "${RV[measure_s]}" != "$measure3" ]; then log_fail "$label row round $round seq $seq: measure_s=${RV[measure_s]} expected $measure3"; row_errs=1; fi
      local exp_base="round${round}-s${seq}-${exp_fields[0]}-${exp_fields[1]}-${exp_fields[2]}-mc${exp_fields[10]}-m${exp_fields[11]}-c${exp_fields[12]}-${exp_fields[15]}"
      local exp_path="$out_abs/$exp_base.row"
      if [ "${RV[source_row]}" != "$exp_path" ]; then
        log_fail "$label row round $round seq $seq: source_row=${RV[source_row]} expected $exp_path"
        row_errs=1
      fi
      local base_path="$out_abs/$exp_base"
      local child_file=""
      local child_lines=()
      local n_children=0
      if [ "${exp_fields[24]}" = node-cluster-client ]; then
        n_children="${RV[processes]}"
        local ci c_line
        for ((ci = 0; ci < n_children; ci++)); do
          c_line="${row_lines[$((pos + 1 + ci))]:-}"
          if [[ $c_line != cscale-child\ * ]]; then
            log_fail "$label row round $round seq $seq: expected cscale-child at index $((ci + 1)), got: ${c_line:0:50}"
            row_errs=1
            break
          fi
          child_lines+=("$c_line")
        done
        child_file="$tmp_dir/$label-$round-$seq.children"
        : >"$child_file"
        for c_line in "${child_lines[@]}"; do printf '%s\n' "$c_line" >>"$child_file"; done
        CLUSTER_CHILDREN=("${child_lines[@]}")
        if [ "${#child_lines[@]}" -ne "$n_children" ]; then
          log_fail "$label row round $round seq $seq: expected $n_children child rows, got ${#child_lines[@]}"
          row_errs=1
        elif ! validate_cluster_group 0 0 "$row_line"; then
          log_fail "$label cluster relations round $round seq $seq: $ERR"
          row_errs=1
        fi
        # pidfile relation
        if [ -s "$base_path.pidfile" ]; then
          local -a pid_lines=()
          mapfile -t pid_lines <"$base_path.pidfile"
          if [ "${#pid_lines[@]}" -ne "$n_children" ]; then
            log_fail "$label row round $round seq $seq: pidfile has ${#pid_lines[@]} lines expected $n_children"
            row_errs=1
          else
            local pi pslot ppid cidx cslot cpid
            for ((pi = 0; pi < n_children; pi++)); do
              read -r pslot ppid <<<"${pid_lines[$pi]}"
              if ! parse_child_line "${child_lines[$pi]}"; then
                row_errs=1
                continue
              fi
              cslot="${KV[slot]}"
              cpid="${KV[pid]}"
              if [ "$pslot" != "$cslot" ] || [ "$ppid" != "$cpid" ]; then
                log_fail "$label row round $round seq $seq: pidfile line $((pi + 1)) ($pslot $ppid) does not match child slot=$cslot pid=$cpid"
                row_errs=1
              fi
            done
          fi
        else
          log_fail "$label row round $round seq $seq: pidfile missing/empty: $base_path.pidfile"
          row_errs=1
        fi
      fi
      if ! check_raw_files "$label round $round seq $seq $arm" "$base_path" "${exp_fields[24]}" "$row_line" "${RV[peer_port]}" "$child_file"; then
        row_errs=1
      fi
      if [ "$row_errs" -eq 0 ]; then
        pass "$label row round $round seq $seq $arm: schema, relations, raw files"
      fi
      if [ "${exp_fields[24]}" = node-cluster-client ]; then
        pos=$((pos + 1 + n_children))
      else
        pos=$((pos + 1))
      fi
    done
  done
  if [ "$pos" -ne "${#row_lines[@]}" ]; then
    log_fail "$label rows: consumed $pos lines, expected ${#row_lines[@]}"
  fi
  if [ "$fail" -eq "$before" ]; then
    # Individual per-row PASS lines were printed; record group summary only via existing count.
    :
  fi
}

# ---------------------------------------------------------------------------
# Main flow
# ---------------------------------------------------------------------------

run_synthetic_controls
run_help_checks
run_refusal_checks

# Heavy dry-run 1: Node single/cluster and hyper single/multi parity, two rounds.
out_main="$tmp_dir/out-main"
run_main="$tmp_dir/tmp-main"
mkdir -p "$run_main"
before=$fail
run_harness_cmd main 300 "$run_main" \
  --arms node-h1,node-h2,node-h1-cluster-c2,hyper-h1-single,hyper-h1-multi-t2,hyper-h2-single,hyper-h2-multi-t2 \
  --protocols h1,h2 --workloads bodyless --warmup-seconds 0.1 --measure-seconds 0.3 --rounds 2 \
  --out "$out_main"
if [ "$LAST_RC" -ne 0 ]; then
  log_fail "main dry-run: exit $LAST_RC"
  tail -n 10 "$LAST_STDERR" >&2 || true
else
  verify_meta_block main "$LAST_STDOUT" "$out_main" 2 0.1 0.3 \
    'node-h1,node-h2,node-h1-cluster-c2,hyper-h1-single,hyper-h1-multi-t2,hyper-h2-single,hyper-h2-multi-t2' \
    bodyless h1,h2 native none none none 50
fi
# Build expected specs for main dry-run outside the conditional above.
main_specs=(
  "node-h1|h1|bodyless|default|unset|none"
  "node-h2|h2|bodyless|default|unset|none"
  "node-h1-cluster-c2|h1|bodyless|default|unset|none"
  "hyper-h1-single|h1|bodyless|default|unset|none"
  "hyper-h1-multi-t2|h1|bodyless|default|unset|none"
  "hyper-h2-single|h2|bodyless|default|unset|none"
  "hyper-h2-multi-t2|h2|bodyless|default|unset|none"
)
if [ "$LAST_RC" -eq 0 ]; then
  verify_run_rows main "$LAST_STDOUT" "$out_main" 2 0.100 0.300 native none "${main_specs[@]}"
fi
check_dir_empty "main dry-run" "$run_main" || true
check_env_processes_gone "main dry-run" "$run_main" || true
phase_done "$before" "main dry-run: node single/cluster + hyper single/multi h1+h2, two alternating rounds, raw files and cleanup"

# Heavy dry-run 2: delegated C2 interpreted timing with CPU pinning.
out_cinv="$tmp_dir/out-cinv"
run_cinv="$tmp_dir/tmp-cinv"
mkdir -p "$run_cinv"
before=$fail
pin_arg="$pin_cpu"
if [ -z "$pin_arg" ]; then pin_arg=0; fi
run_harness_cmd cinv 600 "$run_cinv" \
  --arms lean-client-n1,lean-standalone,std-standalone --protocol h1 --workloads bodyless \
  --warmup-seconds 0.1 --measure-seconds 0.3 --execution interpreted --rounds 1 \
  --server-cpus "$pin_arg" --client-cpus "$pin_arg" --out "$out_cinv"
if [ "$LAST_RC" -ne 0 ]; then
  log_fail "delegated timing dry-run: exit $LAST_RC"
  tail -n 10 "$LAST_STDERR" >&2 || true
else
  verify_meta_block cinv "$LAST_STDOUT" "$out_cinv" 1 0.1 0.3 \
    'lean-client-n1,lean-standalone,std-standalone' bodyless h1 interpreted \
    "$pin_arg" "$pin_arg" "server=${pin_arg};client=${pin_arg}" 50
  cinv_specs=(
    "lean-client-n1|h1|bodyless|default|unset|none"
    "lean-standalone|h1|bodyless|default|unset|none"
    "std-standalone|h1|bodyless|1|unset|none"
  )
  verify_run_rows cinv "$LAST_STDOUT" "$out_cinv" 1 0.100 0.300 interpreted "server=${pin_arg};client=${pin_arg}" "${cinv_specs[@]}"
fi
check_dir_empty "delegated timing dry-run" "$run_cinv" || true
check_env_processes_gone "delegated timing dry-run" "$run_cinv" || true
phase_done "$before" "delegated timing dry-run: interpreted C2 rows, cpu pinning, source dirs, raw files and cleanup"

# Heavy dry-run 3: handshake cold (default) and reuse.
for hs_label in cold reuse; do
  out_hs="$tmp_dir/out-hs-$hs_label"
  run_hs="$tmp_dir/tmp-hs-$hs_label"
  mkdir -p "$run_hs"
  before=$fail
  if [ "$hs_label" = reuse ]; then
    run_harness_cmd "hs-$hs_label" 180 "$run_hs" \
      --arms hyper-h1-single --protocol h1 --workloads handshake --handshake reuse \
      --warmup-seconds 0.1 --measure-seconds 0.3 --rounds 1 --out "$out_hs"
  else
    run_harness_cmd "hs-$hs_label" 180 "$run_hs" \
      --arms hyper-h1-single --protocol h1 --workloads handshake \
      --warmup-seconds 0.1 --measure-seconds 0.3 --rounds 1 --out "$out_hs"
  fi
  if [ "$LAST_RC" -ne 0 ]; then
    log_fail "handshake $hs_label dry-run: exit $LAST_RC"
    tail -n 10 "$LAST_STDERR" >&2 || true
  else
    verify_meta_block "hs-$hs_label" "$LAST_STDOUT" "$out_hs" 1 0.1 0.3 \
      hyper-h1-single handshake h1 native none none none 50
    hs_specs=("hyper-h1-single|h1|handshake|default|unset|$hs_label")
    verify_run_rows "hs-$hs_label" "$LAST_STDOUT" "$out_hs" 1 0.100 0.300 native none "${hs_specs[@]}"
  fi
  check_dir_empty "handshake $hs_label dry-run" "$run_hs" || true
  check_env_processes_gone "handshake $hs_label dry-run" "$run_hs" || true
  phase_done "$before" "handshake $hs_label dry-run: handshake=$hs_label row, raw files and cleanup"
done

# Heavy dry-run 5: max-connections/concurrency sweep order.
out_sweep="$tmp_dir/out-sweep"
run_sweep="$tmp_dir/tmp-sweep"
mkdir -p "$run_sweep"
before=$fail
run_harness_cmd sweep 180 "$run_sweep" \
  --arms hyper-h1-single-c2 --protocol h1 --workloads bodyless \
  --max-connections 2,4 --concurrency 1,2 --warmup-seconds 0.1 --measure-seconds 0.3 \
  --rounds 1 --out "$out_sweep"
if [ "$LAST_RC" -ne 0 ]; then
  log_fail "sweep dry-run: exit $LAST_RC"
  tail -n 10 "$LAST_STDERR" >&2 || true
else
  verify_meta_block sweep "$LAST_STDOUT" "$out_sweep" 1 0.1 0.3 \
    hyper-h1-single-c2 bodyless h1 native none none none 50
  sweep_specs=(
    "hyper-h1-single-c2|h1|bodyless|2|1|none"
    "hyper-h1-single-c2|h1|bodyless|2|2|none"
    "hyper-h1-single-c2|h1|bodyless|4|1|none"
    "hyper-h1-single-c2|h1|bodyless|4|2|none"
  )
  verify_run_rows sweep "$LAST_STDOUT" "$out_sweep" 1 0.100 0.300 native none "${sweep_specs[@]}"
fi
check_dir_empty "sweep dry-run" "$run_sweep" || true
check_env_processes_gone "sweep dry-run" "$run_sweep" || true
phase_done "$before" "sweep dry-run: max-connections major/concurrency minor order and cleanup"

# Heavy dry-run 6: delegated C1 backpressure h1 and h2.
for bp_proto in h1 h2; do
  out_bp="$tmp_dir/out-bp-$bp_proto"
  run_bp="$tmp_dir/tmp-bp-$bp_proto"
  mkdir -p "$run_bp"
  before=$fail
  run_harness_cmd "bp-$bp_proto" 600 "$run_bp" \
    --arms lean-client-n1 --protocol "$bp_proto" --workloads backpressure \
    --warmup-seconds 0.1 --measure-seconds 0.3 --rounds 1 --out "$out_bp"
  if [ "$LAST_RC" -ne 0 ]; then
    log_fail "backpressure $bp_proto dry-run: exit $LAST_RC"
    tail -n 10 "$LAST_STDERR" >&2 || true
  else
    verify_meta_block "bp-$bp_proto" "$LAST_STDOUT" "$out_bp" 1 0.1 0.3 \
      lean-client-n1 backpressure "$bp_proto" native none none none 50
    if [ "$bp_proto" = h1 ]; then
      bp_specs=("lean-client-n1|h1|backpressure|1|unset|none")
    else
      bp_specs=("lean-client-n1|h2|backpressure|default|unset|none")
    fi
    verify_run_rows "bp-$bp_proto" "$LAST_STDOUT" "$out_bp" 1 0.100 0.300 native none "${bp_specs[@]}"
  fi
  check_dir_empty "backpressure $bp_proto dry-run" "$run_bp" || true
  check_env_processes_gone "backpressure $bp_proto dry-run" "$run_bp" || true
  phase_done "$before" "backpressure $bp_proto dry-run: delegated C1 row, suffix/labels, raw files and cleanup"
done

# ---------------------------------------------------------------------------
# Standalone Node cluster wrapper accept and failure-propagation controls
# ---------------------------------------------------------------------------

start_wrapper_accept() {
  local peer_fifo="$tmp_dir/wrap-peer.fifo"
  local wrap_fifo="$tmp_dir/wrap-stdin.fifo"
  local wrap_run_tmp="$tmp_dir/tmp-wrap-accept"
  local before=$fail
  mkdir -p "$wrap_run_tmp"
  rm -f "$peer_fifo" "$wrap_fifo"
  mkfifo "$peer_fifo" || { log_fail "wrapper accept: mkfifo peer failed"; return 1; }
  if [ ! -x "$ANCHOR_BIN" ]; then
    log_fail "wrapper accept: anchor-hyper binary not executable: $ANCHOR_BIN"
    return 1
  fi
  local peer_out="$tmp_dir/wrap-peer.out" peer_err="$tmp_dir/wrap-peer.err"
  env TMPDIR="$wrap_run_tmp" "$ANCHOR_BIN" --role server --proto h1 --workload bodyless \
    <"$peer_fifo" >"$peer_out" 2>"$peer_err" &
  local peer_pid=$!
  exec 8>"$peer_fifo"
  local p="" i
  for ((i = 0; i < 2400; i++)); do
    p="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$peer_out" 2>/dev/null | head -n 1)"
    if [ -n "$p" ]; then break; fi
    if ! kill -0 "$peer_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ -z "$p" ]; then
    log_fail "wrapper accept: peer did not announce PORT"
    exec 8>&-
    kill "$peer_pid" 2>/dev/null || true
    wait "$peer_pid" 2>/dev/null || true
    return 1
  fi
  mkfifo "$wrap_fifo" || { log_fail "wrapper accept: mkfifo stdin failed"; return 1; }
  local wrap_out="$tmp_dir/wrap-accept.stdout" wrap_err="$tmp_dir/wrap-accept.stderr"
  local pidfile="$tmp_dir/wrap-accept.pidfile"
  local source_row="$tmp_dir/wrapper-source.row"
  rm -f "$pidfile"
  env TMPDIR="$wrap_run_tmp" node bench/scripts/node-cluster-client.mjs \
    --arm node-h1-cluster-c2 --round 3 --proto h1 --host 127.0.0.1 --port "$p" \
    --workload bodyless --warmup-seconds 0.1 --measure-seconds 0.3 --processes 2 \
    --concurrency 2 --connections 1 --max-connections default --m 1 --handshake none \
    --peer-pid "$peer_pid" --pinning none --observe-interval-ms 25 \
    --source-row "$source_row" --pidfile "$pidfile" \
    <"$wrap_fifo" >"$wrap_out" 2>"$wrap_err" &
  local wrap_pid=$!
  exec 9>"$wrap_fifo"
  local lines=0 found=0
  for ((i = 0; i < 1200; i++)); do
    lines="$(wc -l <"$wrap_out" 2>/dev/null | tr -d ' ')"
    if [ "${lines:-0}" -ge 3 ]; then found=1; break; fi
    if ! kill -0 "$wrap_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ "$found" -ne 1 ]; then
    log_fail "wrapper accept: did not print 3 rows before stdin EOF (lines=${lines:-0})"
  fi
  if ! kill -0 "$wrap_pid" 2>/dev/null; then
    log_fail "wrapper accept: process exited before stdin EOF (hold semantics violated)"
  fi
  if [ ! -s "$pidfile" ] || [ "$(wc -l <"$pidfile" | tr -d ' ')" -ne 2 ]; then
    log_fail "wrapper accept: pidfile missing or does not have 2 lines before EOF"
  fi
  exec 9>&-
  local wrap_rc=0
  local wstate="" wexit_ok=0
  for ((i = 0; i < 1200; i++)); do
    if [ ! -e "/proc/$wrap_pid/stat" ]; then wexit_ok=1; break; fi
    wstate="$(awk '{print $3}' "/proc/$wrap_pid/stat" 2>/dev/null || true)"
    if [ "$wstate" = Z ]; then wexit_ok=1; break; fi
    sleep 0.05
  done
  if [ "$wexit_ok" -ne 1 ]; then
    kill "$wrap_pid" 2>/dev/null || true
    log_fail "wrapper accept: process did not exit after stdin EOF"
  fi
  wait "$wrap_pid" || wrap_rc=$?
  local peer_kill_rc=0
  exec 8>&-
  kill "$peer_pid" 2>/dev/null || true
  wait "$peer_pid" 2>/dev/null || peer_kill_rc=$?
  if [ "$wrap_rc" -ne 0 ]; then
    log_fail "wrapper accept: exit $wrap_rc expected 0"
  fi
  if [ -s "$wrap_err" ]; then
    log_fail "wrapper accept: stderr not empty: $(head -n 1 "$wrap_err")"
  fi
  local -a wlines=()
  mapfile -t wlines <"$wrap_out" || true
  if [ "${#wlines[@]}" -ne 3 ]; then
    log_fail "wrapper accept: expected 3 stdout lines, got ${#wlines[@]}"
  else
    local agg="${wlines[0]}"
    if [[ $agg != cscale\ * ]]; then
      log_fail "wrapper accept: first line is not cscale"
    else
      local agg_sem_ok=1
      if ! parse_cscale_line "$agg"; then
        log_fail "wrapper accept aggregate: $ERR"
        agg_sem_ok=0
      elif ! validate_cscale_semantics 0 0; then
        log_fail "wrapper accept aggregate: $ERR"
        agg_sem_ok=0
      fi
      if [ "$agg_sem_ok" -eq 1 ]; then
        local checks=(
          "round:3" "arm:node-h1-cluster-c2" "client:node" "execution:anchor" "protocol:h1"
          "workload:bodyless" "runtime:multi-process" "workers:2" "declared_workers:2"
          "processes:2" "clients:1" "connections:2" "max_connections:default" "m:1"
          "concurrency:2" "pending_limit:2" "handshake:none" "warmup_s:0.100" "measure_s:0.300"
          "p50_agg:completed_weighted_mean" "p99_agg:completed_weighted_mean"
          "cpu_construction:proc-tree" "peer_port:$p" "pinning:none"
          "declared_construction:node-cluster-h1-sum-of-child-connections"
          "observation_source:node-cluster-client-proc" "observation_window:child-run"
          "duplex_211:not-applicable" "backpressure_construction:none"
          "source_harness:node-cluster-client" "source_row:$source_row"
        )
        local c k expv
        for c in "${checks[@]}"; do
          k="${c%%:*}"
          expv="${c#*:}"
          if [ "${KV[$k]:-}" != "$expv" ]; then
            log_fail "wrapper accept aggregate: $k=${KV[$k]:-<missing>} expected $expv"
          fi
        done
        if [ -n "${KV[server_cpu_s]:-}" ] && ! is_num3 "${KV[server_cpu_s]}"; then
          log_fail "wrapper accept aggregate: server_cpu_s=${KV[server_cpu_s]} not three decimals"
        fi
      fi
      CLUSTER_CHILDREN=("${wlines[1]}" "${wlines[2]}")
      if validate_cluster_group 0 0 "$agg"; then
        pass "wrapper accept: aggregate/child relations valid"
      else
        log_fail "wrapper accept cluster relations: $ERR"
      fi
      # pidfile matches child rows and children are reaped after EOF
      local child_pids=() ci cl cslot cpid pslot ppid
      for ((ci = 1; ci <= 2; ci++)); do
        cl="${wlines[$ci]}"
        if parse_child_line "$cl"; then
          child_pids+=("${KV[pid]}")
        else
          log_fail "wrapper accept child $ci: $ERR"
        fi
      done
      if [ "${#child_pids[@]}" -eq 2 ]; then
        local pi=0
        while read -r pslot ppid; do
          if [ "$pslot" != "$((pi + 1))" ] || [ "$ppid" != "${child_pids[$pi]}" ]; then
            log_fail "wrapper accept pidfile line $((pi + 1)) does not match child row pid ${child_pids[$pi]}"
          fi
          pi=$((pi + 1))
        done <"$pidfile"
        for cpid in "${child_pids[@]}"; do
          if kill -0 "$cpid" 2>/dev/null; then
            log_fail "wrapper accept: child pid $cpid still alive after wrapper exit"
          fi
        done
      fi
    fi
  fi
  check_dir_empty "wrapper accept" "$wrap_run_tmp" || true
  check_env_processes_gone "wrapper accept" "$wrap_run_tmp" || true
  phase_done "$before" "wrapper accept: stdin hold/EOF release, rows, pidfile, children reaped, cleanup"
}

start_wrapper_failure() {
  local before=$fail
  local closed_port
  closed_port="$(node -e 'const net=require("net");const s=net.createServer();s.listen(0,"127.0.0.1",()=>{const p=s.address().port;process.stdout.write(String(p));s.close();});' 2>/dev/null)"
  if ! is_pos_uint "$closed_port" || [ "$closed_port" -gt 65535 ]; then
    log_fail "wrapper failure: could not obtain closed loopback port: '$closed_port'"
    return 1
  fi
  local fail_tmp="$tmp_dir/tmp-wrap-fail"
  mkdir -p "$fail_tmp"
  local pidfile="$tmp_dir/wrap-fail.pidfile"
  local stdout="$tmp_dir/wrap-fail.stdout" stderr="$tmp_dir/wrap-fail.stderr"
  rm -f "$pidfile"
  local rc=0
  env TMPDIR="$fail_tmp" timeout --kill-after=5s 60s node bench/scripts/node-cluster-client.mjs \
    --round 1 --proto h1 --port "$closed_port" --workload bodyless --warmup-seconds 0.0 \
    --measure-seconds 0.2 --processes 2 --concurrency 2 --pidfile "$pidfile" \
    >"$stdout" 2>"$stderr" </dev/null || rc=$?
  if [ "$rc" -ne 1 ]; then log_fail "wrapper failure: exit $rc expected 1"; fi
  if ! grep -Fq 'FAIL node-cluster-client:' "$stderr"; then
    log_fail "wrapper failure: stderr missing FAIL node-cluster-client diagnostic"
  fi
  if ! grep -Fq 'ECONNREFUSED' "$stderr"; then
    log_fail "wrapper failure: stderr missing child connection failure context"
  fi
  local -a flines=()
  mapfile -t flines <"$stdout" || true
  if [ "${#flines[@]}" -ne 3 ]; then
    log_fail "wrapper failure: expected 3 stdout rows (aggregate+2 children), got ${#flines[@]}"
  else
    local agg="${flines[0]}"
    if [[ $agg != cscale\ * ]]; then
      log_fail "wrapper failure: first line is not cscale"
    else
      if parse_cscale_line "$agg" && validate_cscale_semantics 1 1; then
        if [ "${KV[failed]:-0}" -le 0 ] || [ "${KV[completed]:-0}" -ne 0 ]; then
          log_fail "wrapper failure: aggregate does not show failed>0 completed=0"
        fi
        if [ "${KV[arm]:-}" != node-h1-cluster-c2 ] || [ "${KV[processes]:-}" != 2 ] ||
          [ "${KV[handshake]:-}" != none ] || [ "${KV[peer_port]:-}" != "$closed_port" ]; then
          log_fail "wrapper failure: aggregate identity fields invalid"
        fi
      else
        log_fail "wrapper failure aggregate: $ERR"
      fi
      CLUSTER_CHILDREN=("${flines[1]}" "${flines[2]}")
      if validate_cluster_group 1 1 "$agg"; then
        pass "wrapper failure: aggregate/child failure relations valid"
      else
        log_fail "wrapper failure cluster relations: $ERR"
      fi
      local ci cl
      for ((ci = 1; ci <= 2; ci++)); do
        cl="${flines[$ci]}"
        if parse_child_line "$cl"; then
          if [ "${KV[status]}" != failed ] || [ "${KV[failed]}" -le 0 ] || [ "${KV[completed]}" -ne 0 ]; then
            log_fail "wrapper failure child $ci: status=${KV[status]} failed=${KV[failed]} completed=${KV[completed]} expected failed row"
          fi
        else
          log_fail "wrapper failure child $ci: $ERR"
        fi
      done
    fi
  fi
  if [ -s "$pidfile" ]; then
    local pslot ppid
    while read -r pslot ppid; do
      if [[ ${ppid:-} =~ ^[1-9][0-9]*$ ]] && kill -0 "$ppid" 2>/dev/null; then
        log_fail "wrapper failure: child pid $ppid still alive after nonzero exit"
      fi
    done <"$pidfile"
  fi
  check_dir_empty "wrapper failure" "$fail_tmp" || true
  check_env_processes_gone "wrapper failure" "$fail_tmp" || true
  phase_done "$before" "wrapper failure propagation: exit 1, failed rows, child context, no stuck children"
}

if [ -x "$ANCHOR_BIN" ]; then
  start_wrapper_accept
else
  log_fail "wrapper accept: anchor-hyper binary unavailable at $ANCHOR_BIN"
fi
start_wrapper_failure

# ---------------------------------------------------------------------------
# Final cleanup checks and summary
# ---------------------------------------------------------------------------

before=$fail
# no generated driver directories under the repository lake build trees
for d in packages/transport-leanin/.lake/build/client-investigation \
  packages/transport-std/.lake/build/client-investigation; do
  if [ -e "$d" ]; then
    if find "$d" -maxdepth 1 -name 'run.*' -print -quit 2>/dev/null | grep -q .; then
      log_fail "cleanup: generated driver directory remains under $d"
    fi
  fi
done
# detector positive/negative control for env-scoped leftover processes
probe_tmp="$tmp_dir/tmp-probe"
mkdir -p "$probe_tmp"
env TMPDIR="$probe_tmp" sleep 5 &
probe_pid=$!
probe_found=0
for i in $(seq 1 40); do
  if [ -n "$(list_env_processes "$probe_tmp")" ]; then probe_found=1; break; fi
  sleep 0.05
done
if [ "$probe_found" -ne 1 ]; then
  log_fail "cleanup detector positive control: did not find live probe process with TMPDIR=$probe_tmp"
fi
kill "$probe_pid" 2>/dev/null || true
wait "$probe_pid" 2>/dev/null || true
if [ -n "$(list_env_processes "$probe_tmp")" ]; then
  log_fail "cleanup detector negative control: probe process still visible after kill"
fi
rmdir "$probe_tmp" 2>/dev/null || true
phase_done "$before" "cleanup controls: no generated driver run dirs; env-process detector positive/negative control"

before=$fail
for label in main cinv hs-cold hs-reuse sweep bp-h1 bp-h2; do
  rt="$tmp_dir/tmp-$label"
  if [ -d "$rt" ]; then
    check_dir_empty "final $label" "$rt" || true
    check_env_processes_gone "final $label" "$rt" || true
  fi
done
for d in "$tmp_dir/tmp-wrap-accept" "$tmp_dir/tmp-wrap-fail"; do
  if [ -d "$d" ]; then
    check_dir_empty "final wrapper" "$d" || true
    check_env_processes_gone "final wrapper" "$d" || true
  fi
done
phase_done "$before" "final cleanup: all run temp dirs empty and no run-scoped processes remain"

# Remove contract temporary fixtures/dry-run outputs before the final summary.
rm -rf -- "$tmp_dir" 2>/dev/null || true
if [ -e "$tmp_dir" ]; then
  log_fail "cleanup: contract temporary directory was not removed: $tmp_dir"
else
  pass "cleanup: contract temporary fixtures and dry-run outputs removed"
fi

if [ "$fail" -eq 0 ]; then
  printf 'SUMMARY pass=%d fail=%d\n' "$pass_count" "$fail"
  printf 'PASS client-scaling-shape: all checks passed\n'
  exit 0
fi
printf 'SUMMARY pass=%d fail=%d\n' "$pass_count" "$fail" >&2
printf 'FAIL client-scaling-shape: %s check(s) failed\n' "$fail" >&2
exit 1

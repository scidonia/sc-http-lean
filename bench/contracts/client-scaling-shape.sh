#!/usr/bin/env bash
# shellcheck disable=SC2016
# shellcheck disable=SC2329
# Contract: the client scaling harness and Node cluster anchor expose a bounded
# external CLI with fixed-order row grammar, pre-work refusals, construction and
# aggregate/child relations, raw output artifacts, clean process/directory
# teardown, and a native LeanIn scratch cache whose generated lake-manifest.json
# carries the pinned adapter manifest's inherited `«leanin-core»` entry.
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
# Outcome: --help exits 0 without building or spawning peers/children and
# advertises the direct LeanIn backend, source_harness label, scratch cache,
# no-build refusal, 35 arms including loadgen-anchor-h1/h2, --matrix,
# matched/diagnostic/ceiling classification and the construction/role schema;
# harness and wrapper refusals exit nonzero before any build, output directory,
# peer, child, or row; fixed-order 56-key cscale-meta (cpu_quota_source,
# matrix_profile, matched_construction before caveat), 57-key harness cscale
# (11-key tail after source_row, optional LeanIn H2 delegated backpressure
# suffix after diagnostic_reason), 46-key wrapper cscale with its own parser and
# 24-key cscale-child grammar; 35 declared arms and 24 matched arms; meta
# cpu_quota=unavailable explicit token with cpu_quota_source=none, disclosure
# bindings and matrix construction relations; matched-reference,
# diagnostic-only and ceiling-reference classification with role, process-model,
# server-construction and CPU-construction relations; loadgen fix/refusal
# controls including missing h2load before work; metadata.txt headings and raw
# per-backend file sets (legacy 22-token anchor/loadgen cperf-client rows,
# 41/43-token delegated backpressure cperf rows); construction, vocabulary,
# declared vs observed, source_row, pinning, sweep, alternating round order, and
# Node cluster aggregate/child arithmetic relations; bounded loopback dry-runs
# for Node and hyper anchors, direct interpreted/native LeanIn timing, delegated
# C2 std-standalone timing, handshake cold/reuse, sweeps, delegated C1
# backpressure, a bounded matched/ceiling dry-run, and a standalone Node cluster
# wrapper accept and failure-propagation control; direct LeanIn raw client row
# and normalized
# cinv-timing grammar/bindings with the appended ordered sampler and loop
# fields total_wall_s, max_ns, sampler_kind=bounded-log-histogram,
# sampler_buckets=514, task_count, and lane_loops (lane:id pairs whose loop
# counts sum to task_count) after source_next_ns, before server_cpu_s in the
# timing row; native scratch cache shape, Main.lean identity,
# provenance, materialized dependency pins and build reuse; generated LeanIn
# scratch lake-manifest.json carrying the pinned adapter manifest's inherited
# `«leanin-core»` entry with type path, inherited true, copy false, manifestFile
# lake-manifest.json, scope "", and configFile/dir equal to
# packages/transport-leanin/lake-manifest.json, plus the manifest-derived
# leanin-core package file in the cached leanin checkout; synthetic manifest
# positive/missing-entry/wrong-dir controls with named diagnostics;
# trap-restored --no-build refusal controls (provenance, binary, materialized
# dependency) before --out creation or peer start; synthetic positive/negative
# parser, relation, label and raw-file controls. Live LeanIn H2 duplex
# execution is not
# required because the known receive-cancellation race (#211) makes it
# nondeterministic; the contract asserts the n4/n8 refusal wording with
# stable-arm names and direct interpreted timing provenance. No leftover temp
# directories or run-scoped processes remain. Measured throughput, percentile,
# CPU, and observed connection counts are never asserted. LeanIn H2
# backpressure rows preserve handshake=cold and the 96 KiB prefix/cancel suffix
# from the pinned C1 source row while their raw file base ends in -none. Run
# from the repository root inside the dev shell:
#   nix develop "path:$PWD" -c bash bench/contracts/client-scaling-shape.sh
set -u

fail=0
pass_count=0
tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/client-scaling-shape.XXXXXX")" || {
  printf 'FAIL setup: could not create a temporary directory\n' >&2
  exit 1
}
tmp_dir="$(cd "$tmp_dir" && pwd -P)"
NATIVE_CACHE_DIR="bench/results/client-scaling/native-build/leanin"
NATIVE_PROVENANCE_FILE="$NATIVE_CACHE_DIR/.lake/cscale-provenance"
NATIVE_BINARY_FILE="$NATIVE_CACHE_DIR/.lake/build/bin/cscale_leanin_driver"
NATIVE_DEP_DIR="$NATIVE_CACHE_DIR/.lake/packages/sc_tls"
CACHE_HIDDEN_HOLD=""
PROVENANCE_HOLD=""
BINARY_HOLD=""
DEP_HOLD=""
restore_native_cache_holds() {
  if [ -n "${DEP_HOLD:-}" ] && [ -e "$DEP_HOLD" ]; then
    if [ -e "$NATIVE_DEP_DIR" ]; then rm -rf -- "$NATIVE_DEP_DIR" 2>/dev/null || true; fi
    mv "$DEP_HOLD" "$NATIVE_DEP_DIR" 2>/dev/null || true
    DEP_HOLD=""
  fi
  if [ -n "${BINARY_HOLD:-}" ] && [ -e "$BINARY_HOLD" ]; then
    if [ -e "$NATIVE_BINARY_FILE" ]; then rm -f -- "$NATIVE_BINARY_FILE" 2>/dev/null || true; fi
    mv "$BINARY_HOLD" "$NATIVE_BINARY_FILE" 2>/dev/null || true
    BINARY_HOLD=""
  fi
  if [ -n "${PROVENANCE_HOLD:-}" ] && [ -e "$PROVENANCE_HOLD" ]; then
    if [ -e "$NATIVE_PROVENANCE_FILE" ]; then rm -f -- "$NATIVE_PROVENANCE_FILE" 2>/dev/null || true; fi
    mv "$PROVENANCE_HOLD" "$NATIVE_PROVENANCE_FILE" 2>/dev/null || true
    PROVENANCE_HOLD=""
  fi
  if [ -n "${CACHE_HIDDEN_HOLD:-}" ] && [ -e "$CACHE_HIDDEN_HOLD" ]; then
    if [ -e "$NATIVE_CACHE_DIR" ]; then rm -rf -- "$NATIVE_CACHE_DIR" 2>/dev/null || true; fi
    mv "$CACHE_HIDDEN_HOLD" "$NATIVE_CACHE_DIR" 2>/dev/null || true
    CACHE_HIDDEN_HOLD=""
  fi
}
cleanup_tmp() {
  restore_native_cache_holds
  if [ -n "${tmp_dir:-}" ] && [ -d "$tmp_dir" ]; then
    rm -rf -- "$tmp_dir" 2>/dev/null || true
  fi
}
trap cleanup_tmp EXIT
trap 'cleanup_tmp; exit 130' INT
trap 'cleanup_tmp; exit 143' TERM

pass() {
  printf 'PASS %s\n' "$*"
  pass_count=$((pass_count + 1))
}
log_fail() {
  printf 'FAIL %s\n' "$*" >&2
  fail=$((fail + 1))
}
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
  hyper-h2-multi-t1 hyper-h2-multi-t2 hyper-h2-multi-t4 hyper-h2-multi-t8
  loadgen-anchor-h1 loadgen-anchor-h2)
declare -a matched_arms=(lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  node-h1 node-h2
  node-h1-cluster-c2 node-h1-cluster-c4 node-h1-cluster-c8
  node-h2-cluster-c2 node-h2-cluster-c4 node-h2-cluster-c8
  hyper-h1-single hyper-h1-multi-t1 hyper-h1-multi-t2 hyper-h1-multi-t4 hyper-h1-multi-t8
  hyper-h2-single hyper-h2-multi-t1 hyper-h2-multi-t2 hyper-h2-multi-t4 hyper-h2-multi-t8
  loadgen-anchor-h1 loadgen-anchor-h2)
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
  backpressure_construction cpu_quota_source matrix_profile matched_construction caveat)
declare -a CSCALE_KEYS=(round arm client execution protocol workload runtime workers
  declared_workers processes clients connections max_connections m concurrency
  pending_limit handshake warmup_s measure_s wall_s completed failed busy req_s
  p50_ns p99_ns p50_agg p99_agg client_cpu_s server_cpu_s cpu_construction
  load_before load_after peer_port pinning declared_construction
  observed_connections_samples observed_connections_min
  observed_connections_median observed_connections_max observation_source
  observation_window duplex_211 backpressure_construction source_harness
  source_row total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s
  client_process_model client_role server_construction server_cpu_construction
  match_class matched_against diagnostic_reason)
declare -a WRAPPER_CSCALE_KEYS=(round arm client execution protocol workload runtime workers
  declared_workers processes clients connections max_connections m concurrency
  pending_limit handshake warmup_s measure_s wall_s completed failed busy req_s
  p50_ns p99_ns p50_agg p99_agg client_cpu_s server_cpu_s cpu_construction
  load_before load_after peer_port pinning declared_construction
  observed_connections_samples observed_connections_min
  observed_connections_median observed_connections_max observation_source
  observation_window duplex_211 backpressure_construction source_harness
  source_row)
declare -a CPERF_KEYS=(round arm client runtime protocol workload workers clients
  connections max_connections m concurrency pending_limit handshake warmup_s
  measure_s wall_s completed failed busy req_s p50_ns p99_ns client_cpu_s
  server_cpu_s load_before load_after peer_port total_wall_s window_cpu_s
  pre_window_cpu_s total_cpu_s client_process_model client_role server_construction
  server_cpu_construction match_class matched_against diagnostic_reason
  cpu_construction)
declare -a CHILD_KEYS=(round arm slot pid status connections max_connections m
  concurrency handshake warmup_s measure_s wall_s completed failed busy req_s
  p50_ns p99_ns observed_connections_samples observed_connections_min
  observed_connections_median observed_connections_max start_offset_ms)
declare -a CINV_CLIENT_KEYS=(client mode execution protocol workload arm runtime
  workers declared_workers connections max_connections m concurrency
  pending_limit handshake warmup_s measure_s requests wall_s completed failed
  busy req_s p50_ns p99_ns window_cpu_s pre_window_cpu_s total_cpu_s
  h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns h2_pull_total_ns run_p50_ns
  run_total_ns source_open_calls source_next_calls source_open_ns source_next_ns
  total_wall_s max_ns sampler_kind sampler_buckets task_count lane_loops)
declare -a CINV_TIMING_KEYS=(round arm client mode execution protocol workload
  runtime workers declared_workers connections max_connections m concurrency
  pending_limit handshake warmup_s measure_s requests wall_s completed failed
  busy req_s p50_ns p99_ns window_cpu_s pre_window_cpu_s total_cpu_s
  h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns h2_pull_total_ns run_p50_ns
  run_total_ns source_open_calls source_next_calls source_open_ns source_next_ns
  total_wall_s max_ns sampler_kind sampler_buckets task_count lane_loops
  server_cpu_s load_before load_after peer_port pinning)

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
for tool in bash node python3 timeout awk sed grep sort head tail tr cut paste getconf nproc \
  hostname date uname sleep mkdir rm cp mv touch seq wc cat mktemp find taskset cargo \
  lake lean git cmp sha256sum stat; do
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
    if [ "$line" != "$joined" ]; then
      ERR="irregular whitespace"
      return 1
    fi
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
    if [ -z "$value" ]; then
      ERR="empty value for $key"
      return 1
    fi
    KV[$key]="$value"
  done
  return 0
}

parse_cscale_line() {
  # $1 line; populates KV, HAS_BP_SUFFIX (harness 57-key row grammar)
  HAS_BP_SUFFIX=0
  local line="$1"
  local -a toks=()
  read -r -a toks <<<"$line"
  local n="${#toks[@]}"
  if [ "$n" -eq 58 ]; then
    parse_keyed_line "$line" cscale 58 "${CSCALE_KEYS[@]}"
    return $?
  elif [ "$n" -eq 60 ]; then
    local -a ext=("${CSCALE_KEYS[@]}" backpressure_prefix_bytes backpressure_cancel)
    parse_keyed_line "$line" cscale 60 "${ext[@]}" || return 1
    HAS_BP_SUFFIX=1
    return 0
  else
    ERR="expected 58 or 60 tokens for cscale, got $n"
    return 1
  fi
}

parse_wrapper_cscale_line() {
  # $1 line; wrapper aggregate 46-key row, no suffix; populates KV
  HAS_BP_SUFFIX=0
  parse_keyed_line "$1" cscale 47 "${WRAPPER_CSCALE_KEYS[@]}"
}

parse_child_line() {
  local line="$1"
  parse_keyed_line "$line" cscale-child 25 "${CHILD_KEYS[@]}"
}

declare -A CSC=()
declare -A RAW_CLIENT=()

manifest_field() {
  local file="$1" pkg="$2" field="$3"
  awk -v want="$pkg" -v field="$field" '
    BEGIN { RS = "}" }
    $0 ~ "\"name\": \"" want "\"" {
      if (match($0, "\"" field "\": \"[^\"]*\"")) {
        value = substr($0, RSTART, RLENGTH)
        sub("^\"" field "\": \"", "", value)
        sub(/"$/, "", value)
        print value
        exit
      }
    }
  ' "$file" 2>/dev/null
}

MANIFEST_ERR=""
manifest_entry_diagnostic() {
  # $1 manifest path, $2 pinned adapter manifest path. Sets MANIFEST_ERR.
  local manifest="$1" pinned="$2" diag rc=0
  MANIFEST_ERR=""
  diag="$(python3 - "$manifest" "$pinned" <<'PY' 2>&1
import json, sys

manifest_path, pinned_path = sys.argv[1], sys.argv[2]


def load(path, role):
    try:
        with open(path, encoding="utf-8") as handle:
            return json.load(handle)
    except Exception as exc:
        print(f"{role} manifest unreadable: {path}: {exc}")
        sys.exit(1)


def entries(data):
    pkgs = data.get("packages") if isinstance(data, dict) else None
    return pkgs if isinstance(pkgs, list) else []


scratch = load(manifest_path, "scratch")
pinned = load(pinned_path, "pinned adapter")
pinned_entries = [
    e for e in entries(pinned)
    if isinstance(e, dict) and e.get("name") == "«leanin-core»"
]
if not pinned_entries:
    print(f"pinned adapter manifest {pinned_path} lacks entry «leanin-core»")
    sys.exit(1)
pinned_entry = pinned_entries[0]
scratch_entries = [
    e for e in entries(scratch)
    if isinstance(e, dict) and e.get("name") == "«leanin-core»"
]
if not scratch_entries:
    print("missing entry «leanin-core»")
    sys.exit(1)
if len(scratch_entries) > 1:
    print(f"duplicate entry «leanin-core»: {len(scratch_entries)} entries")
    sys.exit(1)
entry = scratch_entries[0]
if "configFile" not in pinned_entry:
    print(f"pinned adapter manifest {pinned_path} entry «leanin-core» lacks configFile")
    sys.exit(1)
if "dir" not in pinned_entry:
    print(f"pinned adapter manifest {pinned_path} entry «leanin-core» lacks dir")
    sys.exit(1)
expected = {
    "type": "path",
    "inherited": True,
    "copy": False,
    "manifestFile": "lake-manifest.json",
    "scope": "",
    "configFile": pinned_entry["configFile"],
    "dir": pinned_entry["dir"],
}
for field, want in expected.items():
    if field not in entry:
        print(f"entry «leanin-core» missing field {field} (expected {want!r})")
        sys.exit(1)
    got = entry[field]
    if type(got) is not type(want) or got != want:
        print(f"entry «leanin-core» field {field}={got!r} expected {want!r}")
        sys.exit(1)
PY
)" || rc=$?
  if [ "$rc" -ne 0 ]; then
    MANIFEST_ERR="$(printf '%s\n' "$diag" | tail -n 1)"
    if [ -z "$MANIFEST_ERR" ]; then MANIFEST_ERR="manifest validator failed"; fi
    return 1
  fi
  return 0
}

manifest_lacks_entry_diagnostic() {
  # $1 manifest path, $2 entry name. Sets MANIFEST_ERR.
  local manifest="$1" name="$2" diag rc=0
  MANIFEST_ERR=""
  diag="$(python3 - "$manifest" "$name" <<'PY' 2>&1
import json, sys

manifest_path, name = sys.argv[1], sys.argv[2]
try:
    with open(manifest_path, encoding="utf-8") as handle:
        data = json.load(handle)
except Exception as exc:
    print(f"manifest unreadable: {manifest_path}: {exc}")
    sys.exit(1)
pkgs = data.get("packages") if isinstance(data, dict) else None
if not isinstance(pkgs, list):
    print(f"manifest packages missing or not a list: {manifest_path}")
    sys.exit(1)
for entry in pkgs:
    if isinstance(entry, dict) and entry.get("name") == name:
        print(f"unexpected entry {name!r} present in {manifest_path}")
        sys.exit(1)
PY
)" || rc=$?
  if [ "$rc" -ne 0 ]; then
    MANIFEST_ERR="$(printf '%s\n' "$diag" | tail -n 1)"
    if [ -z "$MANIFEST_ERR" ]; then MANIFEST_ERR="manifest entry check failed"; fi
    return 1
  fi
  return 0
}

manifest_leanin_core_relfile() {
  local pinned="$1" dir rel
  dir="$(python3 - "$pinned" <<'PY' 2>/dev/null
import json, sys
with open(sys.argv[1], encoding="utf-8") as handle:
    data = json.load(handle)
for entry in data.get("packages", []):
    if isinstance(entry, dict) and entry.get("name") == "«leanin-core»":
        print(entry.get("dir", ""))
        break
PY
)" || return 1
  case "$dir" in
    .lake/packages/leanin/*)
      rel="${dir#.lake/packages/leanin/}"
      printf '%s/lakefile.lean' "$rel"
      return 0
      ;;
    *)
      return 1
      ;;
  esac
}

check_generated_leanin_manifest() {
  local label="$1" manifest="$2" rel file
  if ! manifest_entry_diagnostic "$manifest" packages/transport-leanin/lake-manifest.json; then
    log_fail "$label manifest: $MANIFEST_ERR"
  fi
  if ! rel="$(manifest_leanin_core_relfile packages/transport-leanin/lake-manifest.json)"; then
    log_fail "$label manifest: pinned adapter entry «leanin-core» dir missing or outside .lake/packages/leanin/"
    return 0
  fi
  file="${manifest%/*}/.lake/packages/leanin/$rel"
  if [ ! -f "$file" ]; then
    log_fail "$label cache: cached leanin dependency missing manifest-derived package file .lake/packages/leanin/$rel"
  fi
}

check_manifest_lacks_entry() {
  local label="$1" manifest="$2" name="$3"
  if ! manifest_lacks_entry_diagnostic "$manifest" "$name"; then
    log_fail "$label manifest: $MANIFEST_ERR"
    return 1
  fi
  return 0
}

write_synthetic_manifest_fixtures() {
  local out_dir="$1"
  mkdir -p "$out_dir" || return 1
  python3 - "$out_dir" packages/transport-leanin/lake-manifest.json <<'PY'
import copy, json, sys

out_dir, pinned_path = sys.argv[1], sys.argv[2]
with open(pinned_path, encoding="utf-8") as handle:
    pinned = json.load(handle)
entries = [
    e for e in pinned.get("packages", [])
    if isinstance(e, dict) and e.get("name") == "«leanin-core»"
]
if not entries:
    print("pinned adapter manifest lacks entry «leanin-core»", file=sys.stderr)
    sys.exit(1)
entry = entries[0]
other = {
    "type": "path",
    "scope": "",
    "name": "other",
    "manifestFile": "lake-manifest.json",
    "inherited": False,
    "dir": "other",
    "copy": False,
    "configFile": "lakefile.lean",
}
base = {"version": "1.3.0", "packagesDir": ".lake/packages", "name": "synthetic-manifest-shape"}


def write(name, packages):
    data = dict(base, packages=packages)
    with open(f"{out_dir}/{name}", "w", encoding="utf-8") as handle:
        json.dump(data, handle, ensure_ascii=False, indent=1)
        handle.write("\n")


write("positive.json", [copy.deepcopy(entry)])
write("missing-entry.json", [other])
wrong = copy.deepcopy(entry)
wrong["dir"] = str(entry.get("dir", "")) + "-wrong"
write("wrong-dir.json", [wrong])
PY
}

run_leanin_manifest_controls() {
  local dir="$tmp_dir/leanin-manifest-controls"
  if ! write_synthetic_manifest_fixtures "$dir"; then
    log_fail "synthetic manifest controls: fixture generation failed"
    return 0
  fi
  if ! manifest_entry_diagnostic "$dir/positive.json" packages/transport-leanin/lake-manifest.json; then
    log_fail "synthetic manifest positive: expected accepted fixture rejected: $MANIFEST_ERR"
  fi
  if manifest_entry_diagnostic "$dir/missing-entry.json" packages/transport-leanin/lake-manifest.json; then
    log_fail "synthetic manifest missing-entry: fixture without «leanin-core» was accepted"
  elif [[ $MANIFEST_ERR != *'missing entry «leanin-core»'* ]]; then
    log_fail "synthetic manifest missing-entry: rejection lacked missing entry name: $MANIFEST_ERR"
  fi
  if manifest_entry_diagnostic "$dir/wrong-dir.json" packages/transport-leanin/lake-manifest.json; then
    log_fail "synthetic manifest wrong-dir: fixture with mismatched dir was accepted"
  elif [[ $MANIFEST_ERR != *'field dir='* ]]; then
    log_fail "synthetic manifest wrong-dir: rejection did not name dir field mismatch: $MANIFEST_ERR"
  fi
}

validate_cinv_driver_fields() {
  local label="$1" key
  [ "${KV[client]:-}" = leanin ] || {
    ERR="$label: client=${KV[client]:-} expected leanin"
    return 1
  }
  [ "${KV[mode]:-}" = timing ] || {
    ERR="$label: mode=${KV[mode]:-} expected timing"
    return 1
  }
  case "${KV[execution]:-}" in native | interpreted) ;; *)
    ERR="$label: execution invalid: ${KV[execution]:-}"
    return 1
    ;;
  esac
  case "${KV[protocol]:-}" in h1 | h2) ;; *)
    ERR="$label: protocol invalid: ${KV[protocol]:-}"
    return 1
    ;;
  esac
  [ -n "${KV[workload]:-}" ] || {
    ERR="$label: workload empty"
    return 1
  }
  [ -n "${KV[arm]:-}" ] || {
    ERR="$label: arm empty"
    return 1
  }
  [ "${KV[runtime]:-}" = leanin ] || {
    ERR="$label: runtime=${KV[runtime]:-} expected leanin"
    return 1
  }
  for key in workers declared_workers connections m concurrency pending_limit requests \
    completed failed busy p50_ns p99_ns h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns \
    h2_pull_total_ns run_p50_ns run_total_ns source_open_calls source_next_calls \
    source_open_ns source_next_ns; do
    if ! is_uint "${KV[$key]:-}"; then
      ERR="$label: $key not unsigned integer: ${KV[$key]:-}"
      return 1
    fi
  done
  for key in workers declared_workers connections m concurrency pending_limit; do
    if ! is_pos_uint "${KV[$key]:-}"; then
      ERR="$label: $key not positive integer: ${KV[$key]:-}"
      return 1
    fi
  done
  [ "${KV[workers]}" = "${KV[declared_workers]}" ] ||
    {
      ERR="$label: workers != declared_workers"
      return 1
    }
  if [ "${KV[max_connections]:-}" != default ] && ! is_pos_uint "${KV[max_connections]:-}"; then
    ERR="$label: max_connections invalid: ${KV[max_connections]:-}"
    return 1
  fi
  if [ "${KV[protocol]}" = h1 ] && [ "${KV[m]}" -ne 1 ]; then
    ERR="$label: h1 m must be 1"
    return 1
  fi
  case "${KV[handshake]:-}" in cold | reuse | none) ;; *)
    ERR="$label: handshake invalid: ${KV[handshake]:-}"
    return 1
    ;;
  esac
  for key in warmup_s measure_s wall_s req_s window_cpu_s pre_window_cpu_s total_cpu_s total_wall_s; do
    if ! is_num3 "${KV[$key]:-}"; then
      ERR="$label: $key not three decimals: ${KV[$key]:-}"
      return 1
    fi
  done
  if ! is_uint "${KV[max_ns]:-}"; then
    ERR="$label: max_ns not unsigned integer: ${KV[max_ns]:-}"
    return 1
  fi
  [ "${KV[sampler_kind]:-}" = bounded-log-histogram ] || {
    ERR="$label: sampler_kind=${KV[sampler_kind]:-} expected bounded-log-histogram"
    return 1
  }
  if ! is_pos_uint "${KV[sampler_buckets]:-}"; then
    ERR="$label: sampler_buckets not positive integer: ${KV[sampler_buckets]:-}"
    return 1
  fi
  if [ "${KV[sampler_buckets]}" != 514 ]; then
    ERR="$label: sampler_buckets=${KV[sampler_buckets]} expected 514"
    return 1
  fi
  if ! is_pos_uint "${KV[task_count]:-}"; then
    ERR="$label: task_count not positive integer: ${KV[task_count]:-}"
    return 1
  fi
  if ! [[ ${KV[lane_loops]:-} =~ ^[0-9]+:[0-9]+(,[0-9]+:[0-9]+)*$ ]]; then
    ERR="$label: lane_loops is malformed: ${KV[lane_loops]:-}"
    return 1
  fi
  local -a lane_pairs=()
  local lane_pair lane_loops_sum=0
  IFS=',' read -r -a lane_pairs <<<"${KV[lane_loops]}"
  for lane_pair in "${lane_pairs[@]}"; do
    lane_loops_sum=$((lane_loops_sum + 10#${lane_pair#*:}))
  done
  if [ "$lane_loops_sum" -ne "$((10#${KV[task_count]}))" ]; then
    ERR="$label: lane_loops loop sum $lane_loops_sum != task_count ${KV[task_count]}"
    return 1
  fi
  if [ "$((10#${KV[max_ns]}))" -lt "$((10#${KV[p99_ns]}))" ]; then
    ERR="$label: max_ns < p99_ns: ${KV[max_ns]} < ${KV[p99_ns]}"
    return 1
  fi
  [ "$((10#${KV[completed]}))" -gt 0 ] || {
    ERR="$label: completed must be > 0"
    return 1
  }
  [ "$((10#${KV[failed]}))" -eq 0 ] || {
    ERR="$label: failed must be 0: ${KV[failed]}"
    return 1
  }
  [ "$((10#${KV[busy]}))" -eq 0 ] || {
    ERR="$label: busy must be 0: ${KV[busy]}"
    return 1
  }
  [ "$((10#${KV[p50_ns]}))" -le "$((10#${KV[p99_ns]}))" ] ||
    {
      ERR="$label: p50_ns > p99_ns"
      return 1
    }
  local attempted=$((10#${KV[completed]} + 10#${KV[failed]} + 10#${KV[busy]}))
  [ "$((10#${KV[requests]}))" -eq "$attempted" ] ||
    {
      ERR="$label: requests=${KV[requests]} != completed+failed+busy $attempted"
      return 1
    }
  return 0
}

validate_cinv_against_cscale() {
  local label="$1" key
  for key in client execution protocol workload arm runtime workers declared_workers \
    connections max_connections m concurrency pending_limit handshake warmup_s measure_s \
    wall_s completed failed busy req_s p50_ns p99_ns; do
    if [ "${KV[$key]:-}" != "${CSC[$key]:-}" ]; then
      ERR="$label: $key=${KV[$key]:-} expected ${CSC[$key]:-}"
      return 1
    fi
  done
  if [ "${KV[window_cpu_s]:-}" != "${CSC[client_cpu_s]:-}" ]; then
    ERR="$label: window_cpu_s=${KV[window_cpu_s]:-} expected ${CSC[client_cpu_s]:-}"
    return 1
  fi
  return 0
}

validate_cinv_client_line() {
  local line="$1"
  parse_keyed_line "$line" cinv-client 45 "${CINV_CLIENT_KEYS[@]}" || return 1
  validate_cinv_driver_fields "cinv-client" || return 1
  validate_cinv_against_cscale "cinv-client" || return 1
  return 0
}

validate_cinv_timing_line() {
  local line="$1" key
  parse_keyed_line "$line" cinv-timing 51 "${CINV_TIMING_KEYS[@]}" || return 1
  validate_cinv_driver_fields "cinv-timing" || return 1
  [ "${KV[round]:-}" = 1 ] || {
    ERR="cinv-timing: round=${KV[round]:-} expected 1"
    return 1
  }
  is_num3 "${KV[server_cpu_s]:-}" ||
    {
      ERR="cinv-timing: server_cpu_s not three decimals: ${KV[server_cpu_s]:-}"
      return 1
    }
  for key in load_before load_after; do
    is_num "${KV[$key]:-}" || {
      ERR="cinv-timing: $key not numeric: ${KV[$key]:-}"
      return 1
    }
  done
  if ! is_pos_uint "${KV[peer_port]:-}" || [ "$((10#${KV[peer_port]}))" -gt 65535 ]; then
    ERR="cinv-timing: peer_port invalid: ${KV[peer_port]:-}"
    return 1
  fi
  [[ ${KV[pinning]:-} =~ $PINNING_RE ]] ||
    {
      ERR="cinv-timing: pinning malformed: ${KV[pinning]:-}"
      return 1
    }
  validate_cinv_against_cscale "cinv-timing" || return 1
  for key in round server_cpu_s load_before load_after peer_port pinning; do
    if [ "${KV[$key]:-}" != "${CSC[$key]:-}" ]; then
      ERR="cinv-timing: $key=${KV[$key]:-} expected ${CSC[$key]:-}"
      return 1
    fi
  done
  return 0
}

validate_direct_raw_presence() {
  local base="$1" ext srcdir
  for ext in row client.out client.err peer.out peer.err; do
    [ -f "$base.$ext" ] || {
      ERR="missing $base.$ext"
      return 1
    }
  done
  [ -s "$base.row" ] || {
    ERR="$base.row empty"
    return 1
  }
  [ -s "$base.client.out" ] || {
    ERR="$base.client.out empty"
    return 1
  }
  [ -s "$base.connections.samples" ] ||
    {
      ERR="$base.connections.samples missing or empty"
      return 1
    }
  for ext in source.out source.err children.row pidfile; do
    if [ -e "$base.$ext" ]; then
      ERR="unexpected $base.$ext for direct LeanIn row"
      return 1
    fi
  done
  srcdir="$(dirname "$base")/source/$(basename "$base")"
  if [ -d "$srcdir" ]; then
    ERR="unexpected delegated source directory $srcdir for direct LeanIn row"
    return 1
  fi
  return 0
}

validate_direct_leanin_raw_pair() {
  local base="$1" key
  validate_direct_raw_presence "$base" || return 1
  local -a clines=() tlines=()
  mapfile -t clines <"$base.client.out" || {
    ERR="could not read $base.client.out"
    return 1
  }
  if [ "${#clines[@]}" -ne 1 ]; then
    ERR="$base.client.out expected exactly 1 line, got ${#clines[@]}"
    return 1
  fi
  if ! validate_cinv_client_line "${clines[0]}"; then
    ERR="client.out: $ERR"
    return 1
  fi
  RAW_CLIENT=()
  for key in "${CINV_CLIENT_KEYS[@]}"; do RAW_CLIENT[$key]="${KV[$key]}"; done
  mapfile -t tlines <"$base.row" || {
    ERR="could not read $base.row"
    return 1
  }
  if [ "${#tlines[@]}" -ne 1 ]; then
    ERR="$base.row expected exactly 1 line, got ${#tlines[@]}"
    return 1
  fi
  if ! validate_cinv_timing_line "${tlines[0]}"; then
    ERR="row: $ERR"
    return 1
  fi
  for key in "${CINV_CLIENT_KEYS[@]}"; do
    if [ "${RAW_CLIENT[$key]:-}" != "${KV[$key]:-}" ]; then
      ERR="row/client.out mismatch for $key: ${KV[$key]:-} vs ${RAW_CLIENT[$key]:-}"
      return 1
    fi
  done
  return 0
}

load_meta_file() {
  # $1 file of 56 cscale-meta lines; populates MKV
  local file="$1" count idx line rest key value
  MKV=()
  ERR=""
  [ -f "$file" ] || {
    ERR="meta file missing: $file"
    return 1
  }
  count="$(wc -l <"$file" | tr -d ' ')"
  if [ "$count" -ne 56 ]; then
    ERR="expected 56 cscale-meta lines, got $count"
    return 1
  fi
  for ((idx = 0; idx < 56; idx++)); do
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
    if [ -z "$value" ]; then
      ERR="meta line $((idx + 1)) empty value for $key"
      return 1
    fi
    if [ "${META_KEYS[$idx]}" != "$key" ]; then
      ERR="meta line $((idx + 1)) expected key ${META_KEYS[$idx]}, got $key"
      return 1
    fi
    if [ -n "${MKV[$key]+x}" ]; then
      ERR="meta duplicate key $key"
      return 1
    fi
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
    if [ -z "${MKV[$key]:-}" ]; then
      ERR="meta $key empty"
      return 1
    fi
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
    if ! is_num "${MKV[$key]:-}"; then
      ERR="meta $key not numeric: ${MKV[$key]:-}"
      return 1
    fi
  done
  if ! is_num "${MKV[warmup_seconds]:-}"; then
    ERR="meta warmup_seconds invalid"
    return 1
  fi
  if ! is_num "${MKV[measure_seconds]:-}" || ! num_gt "${MKV[measure_seconds]}" 0; then
    ERR="meta measure_seconds invalid"
    return 1
  fi
  if ! is_pos_uint "${MKV[rounds]:-}"; then
    ERR="meta rounds invalid"
    return 1
  fi
  if ! is_pos_uint "${MKV[observation_interval_ms]:-}"; then
    ERR="meta observation_interval_ms invalid"
    return 1
  fi
  case "${MKV[execution]:-}" in native | interpreted) ;; *)
    ERR="meta execution invalid: ${MKV[execution]:-}"
    return 1
    ;;
  esac
  if [[ ${MKV[out_dir]:-} != /* ]]; then
    ERR="meta out_dir is not absolute"
    return 1
  fi
  local list
  for list in arms workloads protocols; do
    val="${MKV[$list]:-}"
    if [ -z "$val" ]; then
      ERR="meta $list empty"
      return 1
    fi
    IFS=',' read -r -a toks <<<"$val"
    for tok in "${toks[@]}"; do
      if [ -z "$tok" ]; then
        ERR="meta $list has empty entry"
        return 1
      fi
      case "$list" in
      arms)
        if ! in_array "$tok" "${declared_arms[@]}"; then
          ERR="meta arms unknown entry $tok"
          return 1
        fi
        ;;
      workloads)
        if ! in_array "$tok" "${declared_workloads[@]}"; then
          ERR="meta workloads unknown entry $tok"
          return 1
        fi
        ;;
      protocols)
        if [ "$tok" != h1 ] && [ "$tok" != h2 ]; then
          ERR="meta protocols unknown entry $tok"
          return 1
        fi
        ;;
      esac
    done
  done
  for key in kernel arch host cpu_model cpu_governor lscpu_architecture \
    lscpu_cpu_online lscpu_threads_per_core lscpu_cores_per_socket lscpu_sockets \
    lscpu_numa_nodes cpu_online cpus_allowed_list OMP_NUM_THREADS LEAN_NUM_THREADS \
    RAYON_NUM_THREADS TOKIO_WORKER_THREADS cpu_quota node_version cargo_version \
    rustc_version hyper_version tokio_version lean_version; do
    if [ -z "${MKV[$key]:-}" ]; then
      ERR="meta $key empty"
      return 1
    fi
  done
  for key in OMP_NUM_THREADS LEAN_NUM_THREADS RAYON_NUM_THREADS TOKIO_WORKER_THREADS; do
    if [[ ! ${MKV[$key]} =~ ^(unset|[0-9]+)$ ]]; then
      ERR="meta $key invalid: ${MKV[$key]}"
      return 1
    fi
  done
  if [[ ! ${MKV[cpu_quota]:-} =~ ^(unavailable|max(/[1-9][0-9]*)?|[0-9]+(/[1-9][0-9]*)?)$ ]]; then
    ERR="meta cpu_quota malformed: ${MKV[cpu_quota]:-}"
    return 1
  fi
  local qsrc="${MKV[cpu_quota_source]:-}"
  if [ "$qsrc" = none ]; then
    if [ "${MKV[cpu_quota]}" != unavailable ]; then
      ERR="meta cpu_quota_source=none requires cpu_quota=unavailable"
      return 1
    fi
  elif [[ $qsrc != /* || $qsrc == *[[:space:]]* || $qsrc == none ]]; then
    ERR="meta cpu_quota_source malformed: ${MKV[cpu_quota_source]:-}"
    return 1
  fi
  val="${MKV[usable_cpu_disclosure]:-}"
  local -A DISC=()
  local -a dtoks=()
  IFS=';' read -r -a dtoks <<<"$val"
  for tok in "${dtoks[@]}"; do
    if [[ $tok != ?*=* ]]; then
      ERR="meta usable_cpu_disclosure malformed token: $tok"
      return 1
    fi
    local dk="${tok%%=*}" dv="${tok#*=}"
    case "$dk" in
    nproc | nproc_all | affinity_count | cpu_quota | usable_cpus) ;;
    *)
      ERR="meta usable_cpu_disclosure unknown key: $dk"
      return 1
      ;;
    esac
    if [ -n "${DISC[$dk]+x}" ]; then
      ERR="meta usable_cpu_disclosure duplicate key: $dk"
      return 1
    fi
    if [ -z "$dv" ]; then
      ERR="meta usable_cpu_disclosure empty value for $dk"
      return 1
    fi
    DISC[$dk]="$dv"
  done
  for tok in nproc nproc_all affinity_count cpu_quota usable_cpus; do
    if [ -z "${DISC[$tok]:-}" ]; then
      ERR="meta usable_cpu_disclosure missing $tok="
      return 1
    fi
  done
  for tok in nproc nproc_all affinity_count usable_cpus; do
    if ! is_pos_uint "${DISC[$tok]}"; then
      ERR="meta usable_cpu_disclosure $tok not a positive integer: ${DISC[$tok]}"
      return 1
    fi
  done
  if [ "${DISC[nproc]}" != "${MKV[nproc]}" ] || [ "${DISC[nproc_all]}" != "${MKV[nproc_all]}" ]; then
    ERR="meta usable_cpu_disclosure nproc/nproc_all disagree with meta"
    return 1
  fi
  if [ "$((10#${DISC[usable_cpus]}))" -gt "$((10#${DISC[affinity_count]}))" ] ||
    [ "$((10#${DISC[usable_cpus]}))" -gt "$((10#${DISC[nproc_all]}))" ]; then
    ERR="meta usable_cpu_disclosure usable_cpus exceeds affinity/nproc_all"
    return 1
  fi
  if [ "${DISC[cpu_quota]}" != "${MKV[cpu_quota]}" ]; then
    ERR="meta usable_cpu_disclosure cpu_quota=${DISC[cpu_quota]} disagrees with meta cpu_quota=${MKV[cpu_quota]}"
    return 1
  fi
  case "${MKV[matrix_profile]:-}" in default | matched) ;; *)
    ERR="meta matrix_profile invalid: ${MKV[matrix_profile]:-}"
    return 1
    ;;
  esac
  local exp_matched_construction=none
  if [ "${MKV[matrix_profile]}" = matched ]; then
    exp_matched_construction="concurrency=8;connections=workers;workload=bodyless;server=anchor-hyper;roles=client-vs-anchor+loadgen-anchor-server-ceiling"
  fi
  if [ "${MKV[matched_construction]:-}" != "$exp_matched_construction" ]; then
    ERR="meta matched_construction=${MKV[matched_construction]:-} expected $exp_matched_construction for matrix_profile=${MKV[matrix_profile]}"
    return 1
  fi
  val="${MKV[connection_observation]:-}"
  for tok in '/proc/net/tcp' 'loopback' 'declared' 'observed' 'upper median' 'no data-path relay'; do
    if [[ $val != *"$tok"* ]]; then
      ERR="meta connection_observation missing $tok"
      return 1
    fi
  done
  val="${MKV[duplex_211]:-}"
  for tok in 'stable' 'refused' 'lean-client-n4' 'lean-client-n8' 'lean-standalone' 'anchor'; do
    if [[ $val != *"$tok"* ]]; then
      ERR="meta duplex_211 missing $tok"
      return 1
    fi
  done
  val="${MKV[backpressure_construction]:-}"
  for tok in 'delegated' 'run-client-perf' '98304' '1024-frame' '256KiB'; do
    if [[ $val != *"$tok"* ]]; then
      ERR="meta backpressure_construction missing $tok"
      return 1
    fi
  done
  val="${MKV[caveat]:-}"
  for tok in 'development-loop' 'usable_cpus=' 'not canonical' 're-measure'; do
    if [[ $val != *"$tok"* ]]; then
      ERR="meta caveat missing $tok"
      return 1
    fi
  done
  return 0
}

arm_meta_fields() {
  # $1 arm; sets A_CLIENT A_RUNTIME A_WORKERS A_PROCESSES A_CLIENTS
  local arm="$1"
  A_CLIENT="" A_RUNTIME="" A_WORKERS="" A_PROCESSES="" A_CLIENTS=1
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
  loadgen-anchor-h1 | loadgen-anchor-h2)
    A_CLIENT=h2load A_RUNTIME=h2load A_WORKERS=1 A_PROCESSES=1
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
  h2load) printf 'h2load-anchor-server-ceiling-%s' "$proto" ;;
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
  # $1 allow_none_server_cpu, $2 allow_failure, $3 wrapper_mode (0 harness 57-key, 1 wrapper 46-key)
  local allow_none="$1" allow_fail="$2" wrapper_mode="${3:-0}" key
  ERR=""
  local -a active_keys=("${CSCALE_KEYS[@]}")
  if [ "$wrapper_mode" -eq 1 ]; then
    active_keys=("${WRAPPER_CSCALE_KEYS[@]}")
  fi
  for key in "${active_keys[@]}"; do
    [ -n "${KV[$key]:-}" ] || {
      ERR="missing key $key"
      return 1
    }
  done
  if ! is_pos_uint "${KV[round]}"; then
    ERR="round invalid: ${KV[round]}"
    return 1
  fi
  if ! in_array "${KV[arm]}" "${declared_arms[@]}"; then
    ERR="unknown arm ${KV[arm]}"
    return 1
  fi
  if [ "$wrapper_mode" -eq 1 ]; then
    case "${KV[client]}" in leanin | std | node | hyper) ;; *)
      ERR="client invalid: ${KV[client]}"
      return 1
      ;;
    esac
  else
    case "${KV[client]}" in leanin | std | node | hyper | h2load) ;; *)
      ERR="client invalid: ${KV[client]}"
      return 1
      ;;
    esac
  fi
  case "${KV[execution]}" in native | interpreted | anchor) ;; *)
    ERR="execution invalid: ${KV[execution]}"
    return 1
    ;;
  esac
  case "${KV[protocol]}" in h1 | h2) ;; *)
    ERR="protocol invalid: ${KV[protocol]}"
    return 1
    ;;
  esac
  if ! in_array "${KV[workload]}" "${declared_workloads[@]}"; then
    ERR="unknown workload ${KV[workload]}"
    return 1
  fi
  if [ "$wrapper_mode" -eq 1 ]; then
    case "${KV[runtime]}" in leanin | std | single | multi | multi-process) ;; *)
      ERR="runtime invalid: ${KV[runtime]}"
      return 1
      ;;
    esac
  else
    case "${KV[runtime]}" in leanin | std | single | multi | multi-process | h2load) ;; *)
      ERR="runtime invalid: ${KV[runtime]}"
      return 1
      ;;
    esac
  fi
  for key in workers declared_workers processes clients connections m concurrency pending_limit; do
    if ! is_pos_uint "${KV[$key]}"; then
      ERR="$key not positive integer: ${KV[$key]}"
      return 1
    fi
  done
  if [ "${KV[workers]}" != "${KV[declared_workers]}" ]; then
    ERR="workers != declared_workers"
    return 1
  fi
  if [[ ${KV[max_connections]} != default ]] && ! is_pos_uint "${KV[max_connections]}"; then
    ERR="max_connections invalid: ${KV[max_connections]}"
    return 1
  fi
  if [ "${KV[max_connections]}" != default ] && [ "$((10#${KV[connections]}))" -gt "$((10#${KV[processes]} * 10#${KV[max_connections]}))" ] &&
    [ "${KV[client]}" = node ] && [ "${KV[runtime]}" = multi-process ]; then
    ERR="connections exceeds processes*max_connections for cluster"
    return 1
  fi
  if [ "${KV[protocol]}" = h1 ] && [ "${KV[m]}" != 1 ]; then
    ERR="h1 m must be 1"
    return 1
  fi
  for key in completed failed busy observed_connections_samples observed_connections_min \
    observed_connections_median observed_connections_max p50_ns p99_ns; do
    if ! is_uint "${KV[$key]}"; then
      ERR="$key not unsigned integer: ${KV[$key]}"
      return 1
    fi
  done
  if [ "${KV[pending_limit]}" -lt "${KV[concurrency]}" ]; then
    ERR="pending_limit below concurrency"
    return 1
  fi
  if [ "$allow_fail" -eq 0 ]; then
    if [ "${KV[completed]}" -eq 0 ] || [ "${KV[failed]}" -ne 0 ] || [ "${KV[busy]}" -ne 0 ]; then
      ERR="success row has completed=${KV[completed]} failed=${KV[failed]} busy=${KV[busy]}"
      return 1
    fi
  else
    if [ "${KV[busy]}" -ne 0 ]; then
      ERR="busy must be 0"
      return 1
    fi
    if [ "$((10#${KV[completed]} + 10#${KV[failed]}))" -eq 0 ]; then
      ERR="completed+failed must be > 0"
      return 1
    fi
  fi
  if [ "${KV[p50_ns]}" -gt "${KV[p99_ns]}" ]; then
    ERR="p50_ns > p99_ns"
    return 1
  fi
  local -a dec3_keys=(warmup_s measure_s wall_s req_s client_cpu_s)
  if [ "$wrapper_mode" -eq 0 ]; then
    dec3_keys+=(total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s)
  fi
  for key in "${dec3_keys[@]}"; do
    if ! is_num3 "${KV[$key]}"; then
      ERR="$key not three decimals: ${KV[$key]}"
      return 1
    fi
  done
  if [ "$wrapper_mode" -eq 0 ]; then
    if [ "${KV[client_cpu_s]}" != "${KV[window_cpu_s]}" ]; then
      ERR="client_cpu_s=${KV[client_cpu_s]} != window_cpu_s=${KV[window_cpu_s]}"
      return 1
    fi
  fi
  if [ "${KV[server_cpu_s]}" = none ]; then
    if [ "$allow_none" -ne 1 ]; then
      ERR="server_cpu_s=none not allowed"
      return 1
    fi
  elif ! is_num3 "${KV[server_cpu_s]}"; then
    ERR="server_cpu_s not three decimals or none: ${KV[server_cpu_s]}"
    return 1
  fi
  case "${KV[p50_agg]}" in single | completed_weighted_mean) ;; *)
    ERR="p50_agg invalid"
    return 1
    ;;
  esac
  if [ "${KV[p50_agg]}" != "${KV[p99_agg]}" ]; then
    ERR="p50_agg/p99_agg mismatch"
    return 1
  fi
  if [ "$wrapper_mode" -eq 1 ]; then
    case "${KV[cpu_construction]}" in driver-window | proc-tree) ;; *)
      ERR="cpu_construction invalid"
      return 1
      ;;
    esac
  else
    case "${KV[cpu_construction]}" in
    client-window-self | client-window-child-sum | loadgen-window-proc-tree | std-invocation-proc-tree) ;;
    *)
      ERR="cpu_construction invalid: ${KV[cpu_construction]}"
      return 1
      ;;
    esac
  fi
  case "${KV[observation_source]}" in proc-net-tcp | node-cluster-client-proc) ;; *)
    ERR="observation_source invalid"
    return 1
    ;;
  esac
  case "${KV[observation_window]}" in client-run | peer-active | child-run) ;; *)
    ERR="observation_window invalid"
    return 1
    ;;
  esac
  case "${KV[duplex_211]}" in not-applicable | stable-arm | anchor-unaffected) ;; *)
    ERR="duplex_211 invalid"
    return 1
    ;;
  esac
  case "${KV[backpressure_construction]}" in none | delegated-c1 | anchor-full-256KiB) ;; *)
    ERR="backpressure_construction invalid"
    return 1
    ;;
  esac
  if [ "$wrapper_mode" -eq 1 ]; then
    case "${KV[source_harness]}" in client-scaling-leanin-driver | run-client-investigation | run-client-perf | anchor-node-client | anchor-hyper-client | node-cluster-client) ;; *)
      ERR="source_harness invalid"
      return 1
      ;;
    esac
  else
    case "${KV[source_harness]}" in client-scaling-leanin-driver | run-client-investigation | run-client-perf | anchor-node-client | anchor-hyper-client | node-cluster-client | h2load) ;; *)
      ERR="source_harness invalid"
      return 1
      ;;
    esac
  fi
  for key in load_before load_after; do
    if ! is_num "${KV[$key]}"; then
      ERR="$key not numeric: ${KV[$key]}"
      return 1
    fi
  done
  if ! is_pos_uint "${KV[peer_port]}" || [ "$((10#${KV[peer_port]}))" -gt 65535 ]; then
    ERR="peer_port invalid: ${KV[peer_port]}"
    return 1
  fi
  if [[ ! ${KV[pinning]} =~ $PINNING_RE ]]; then
    ERR="pinning malformed: ${KV[pinning]}"
    return 1
  fi
  if [[ ! ${KV[declared_construction]} =~ ^[A-Za-z0-9-]+$ ]]; then
    ERR="declared_construction malformed"
    return 1
  fi
  if [ "${KV[observed_connections_samples]}" -lt 1 ]; then
    ERR="observed samples < 1"
    return 1
  fi
  if [ "${KV[observed_connections_min]}" -gt "${KV[observed_connections_median]}" ] ||
    [ "${KV[observed_connections_median]}" -gt "${KV[observed_connections_max]}" ]; then
    ERR="observed connections min/median/max out of order"
    return 1
  fi
  if [ -z "${KV[source_row]}" ]; then
    ERR="source_row empty"
    return 1
  fi

  local arm="${KV[arm]}"
  if ! arm_meta_fields "$arm"; then
    ERR="unhandled arm $arm"
    return 1
  fi
  if [ "${KV[client]}" != "$A_CLIENT" ]; then
    ERR="client=${KV[client]} expected $A_CLIENT for $arm"
    return 1
  fi
  if [ "${KV[runtime]}" != "$A_RUNTIME" ]; then
    ERR="runtime=${KV[runtime]} expected $A_RUNTIME for $arm"
    return 1
  fi
  if [ "${KV[workers]}" != "$A_WORKERS" ]; then
    ERR="workers=${KV[workers]} expected $A_WORKERS for $arm"
    return 1
  fi
  if [ "${KV[processes]}" != "$A_PROCESSES" ]; then
    ERR="processes=${KV[processes]} expected $A_PROCESSES for $arm"
    return 1
  fi
  if [ "${KV[clients]}" != "$A_CLIENTS" ]; then
    ERR="clients=${KV[clients]} expected $A_CLIENTS for $arm"
    return 1
  fi
  local exp_declared
  exp_declared="$(expected_declared_construction "$arm" "${KV[client]}" "${KV[protocol]}")"
  if [ "${KV[declared_construction]}" != "$exp_declared" ]; then
    ERR="declared_construction=${KV[declared_construction]} expected $exp_declared"
    return 1
  fi
  local exp_harness
  if [ "${KV[client]}" = h2load ]; then
    exp_harness=h2load
  else
    case "${KV[client]}" in
    node)
      if [ "${KV[runtime]}" = multi-process ]; then exp_harness=node-cluster-client; else exp_harness=anchor-node-client; fi
      ;;
    hyper) exp_harness=anchor-hyper-client ;;
    leanin)
      if [ "${KV[workload]}" = backpressure ]; then exp_harness=run-client-perf; else exp_harness="client-scaling-leanin-driver"; fi
      ;;
    std)
      if [ "${KV[workload]}" = backpressure ]; then exp_harness=run-client-perf; else exp_harness=run-client-investigation; fi
      ;;
    esac
  fi
  if [ "${KV[source_harness]}" != "$exp_harness" ]; then
    ERR="source_harness=${KV[source_harness]} expected $exp_harness"
    return 1
  fi
  if [ "${KV[client]}" = node ] || [ "${KV[client]}" = hyper ] || [ "${KV[client]}" = h2load ]; then
    if [ "${KV[execution]}" != anchor ]; then
      ERR="anchor row execution must be anchor"
      return 1
    fi
  elif [ "${KV[workload]}" = backpressure ]; then
    if [ "${KV[execution]}" != interpreted ]; then
      ERR="delegated backpressure row execution must be interpreted"
      return 1
    fi
  else
    case "${KV[execution]}" in native | interpreted) ;; *)
      ERR="delegated timing execution invalid"
      return 1
      ;;
    esac
  fi
  local eff_mc=1
  if [ "${KV[max_connections]}" != default ]; then eff_mc="${KV[max_connections]}"; fi
  local exp_connections="" unit_conn=""
  case "${KV[client]}" in
  std) exp_connections=1 ;;
  h2load) exp_connections=1 ;;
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
  if [ "${KV[workload]}" = handshake ]; then
    case "${KV[handshake]}" in cold | reuse) ;; *)
      ERR="handshake workload requires cold or reuse"
      return 1
      ;;
    esac
  elif is_leanin_h2bp_row "$arm" "${KV[protocol]}" "${KV[workload]}" "${KV[source_harness]}" "${KV[backpressure_construction]}"; then
    if [ "${KV[handshake]}" != cold ]; then
      ERR="LeanIn h2 delegated backpressure handshake must be cold"
      return 1
    fi
  else
    if [ "${KV[handshake]}" != none ]; then
      ERR="handshake=${KV[handshake]} must be none for workload ${KV[workload]}"
      return 1
    fi
  fi
  local exp_p50agg=single
  if [ "${KV[source_harness]}" = node-cluster-client ]; then exp_p50agg=completed_weighted_mean; fi
  if [ "${KV[p50_agg]}" != "$exp_p50agg" ]; then
    ERR="p50_agg=${KV[p50_agg]} expected $exp_p50agg"
    return 1
  fi
  if [ "$wrapper_mode" -eq 1 ]; then
    local exp_cpu_w=proc-tree
    if [ "${KV[source_harness]}" = run-client-investigation ] ||
      [ "${KV[source_harness]}" = client-scaling-leanin-driver ]; then
      exp_cpu_w=driver-window
    fi
    if [ "${KV[cpu_construction]}" != "$exp_cpu_w" ]; then
      ERR="cpu_construction=${KV[cpu_construction]} expected $exp_cpu_w"
      return 1
    fi
  else
    local exp_cpu=""
    case "${KV[source_harness]}" in
    node-cluster-client) exp_cpu=client-window-child-sum ;;
    h2load) exp_cpu=loadgen-window-proc-tree ;;
    run-client-perf)
      if [ "${KV[client]}" = std ]; then exp_cpu=std-invocation-proc-tree; else exp_cpu=client-window-self; fi
      ;;
    run-client-investigation | client-scaling-leanin-driver | anchor-node-client | anchor-hyper-client)
      exp_cpu=client-window-self
      ;;
    esac
    if [ "${KV[cpu_construction]}" != "$exp_cpu" ]; then
      ERR="cpu_construction=${KV[cpu_construction]} expected $exp_cpu"
      return 1
    fi
  fi
  local exp_source exp_window exp_pending
  exp_source=proc-net-tcp
  exp_window=client-run
  case "${KV[source_harness]}" in
  node-cluster-client)
    exp_source=node-cluster-client-proc
    exp_window=child-run
    ;;
  run-client-investigation | run-client-perf | client-scaling-leanin-driver | h2load) exp_window=peer-active ;;
  esac
  if [ "${KV[observation_source]}" != "$exp_source" ]; then
    ERR="observation_source=${KV[observation_source]} expected $exp_source"
    return 1
  fi
  if [ "${KV[observation_window]}" != "$exp_window" ]; then
    ERR="observation_window=${KV[observation_window]} expected $exp_window"
    return 1
  fi
  case "${KV[source_harness]}" in
  anchor-node-client | anchor-hyper-client | node-cluster-client | h2load) exp_pending="${KV[concurrency]}" ;;
  run-client-perf) exp_pending=64 ;;
  *) exp_pending="" ;;
  esac
  if [ -n "$exp_pending" ] && [ "${KV[pending_limit]}" != "$exp_pending" ]; then
    ERR="pending_limit=${KV[pending_limit]} expected $exp_pending"
    return 1
  fi
  if [ "${KV[source_harness]}" = run-client-investigation ] ||
    [ "${KV[source_harness]}" = client-scaling-leanin-driver ]; then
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
    if [ "$HAS_BP_SUFFIX" -ne 1 ]; then
      ERR="missing backpressure suffix for LeanIn h2 delegated backpressure"
      return 1
    fi
    if [ "${KV[backpressure_prefix_bytes]:-}" != 98304 ]; then
      ERR="backpressure_prefix_bytes must be 98304"
      return 1
    fi
    if [ "${KV[backpressure_cancel]:-}" != true ]; then
      ERR="backpressure_cancel must be true"
      return 1
    fi
  elif [ "$HAS_BP_SUFFIX" -ne 0 ]; then
    ERR="unexpected backpressure suffix"
    return 1
  fi
  if [ "$wrapper_mode" -eq 1 ]; then
    return 0
  fi
  local exp_model=""
  case "${KV[client]}:${KV[runtime]}" in
  leanin:leanin) exp_model=single-process-carrier-threads ;;
  std:std) exp_model=single-process-client-facade ;;
  node:single) exp_model=single-process-event-loop ;;
  node:multi-process) exp_model=multi-process-event-loops ;;
  hyper:single) exp_model=single-process-current-thread-runtime ;;
  hyper:multi) exp_model=single-process-multi-thread-tokio-runtime ;;
  h2load:h2load) exp_model=h2load-process ;;
  esac
  if [ -z "$exp_model" ] || [ "${KV[client_process_model]}" != "$exp_model" ]; then
    ERR="client_process_model=${KV[client_process_model]} expected $exp_model"
    return 1
  fi
  local exp_role=client-vs-anchor
  if [ "${KV[client]}" = h2load ]; then exp_role=loadgen-anchor-server-ceiling; fi
  if [ "${KV[client_role]}" != "$exp_role" ]; then
    ERR="client_role=${KV[client_role]} expected $exp_role"
    return 1
  fi
  if [ "${KV[server_cpu_construction]}" != peer-proc-tree-invocation ]; then
    ERR="server_cpu_construction=${KV[server_cpu_construction]} expected peer-proc-tree-invocation"
    return 1
  fi
  if [[ ! ${KV[server_construction]} =~ ^anchor-hyper\;runtime=(single|multi)\;workers=([1-9][0-9]*)\;declared_workers=([1-9][0-9]*|auto)\;workload=([a-z]+)\;max_streams=([0-9]+)$ ]]; then
    ERR="server_construction invalid: ${KV[server_construction]}"
    return 1
  fi
  local srv_runtime="${BASH_REMATCH[1]}" srv_workers="${BASH_REMATCH[2]}" srv_wl="${BASH_REMATCH[4]}" srv_max="${BASH_REMATCH[5]}"
  local exp_srv_wl="${KV[workload]}" exp_max_streams=0
  if [ "${KV[workload]}" = handshake ]; then exp_srv_wl=bodyless; fi
  if [ "${KV[protocol]}" = h2 ]; then exp_max_streams="${KV[m]}"; fi
  if [ "$srv_wl" != "$exp_srv_wl" ]; then
    ERR="server_construction workload=$srv_wl expected $exp_srv_wl"
    return 1
  fi
  if [ "$srv_max" != "$exp_max_streams" ]; then
    ERR="server_construction max_streams=$srv_max expected $exp_max_streams"
    return 1
  fi
  if [ "${KV[client]}" = h2load ]; then
    local exp_loadgen_m=1 exp_loadgen_conc=1
    if [ "${KV[protocol]}" = h2 ]; then exp_loadgen_m=8 exp_loadgen_conc=8; fi
    case "$arm" in
    loadgen-anchor-h1) [ "${KV[protocol]}" = h1 ] || { ERR="loadgen-anchor-h1 requires protocol h1"; return 1; } ;;
    loadgen-anchor-h2) [ "${KV[protocol]}" = h2 ] || { ERR="loadgen-anchor-h2 requires protocol h2"; return 1; } ;;
    esac
    if [ "${KV[workload]}" != bodyless ]; then
      ERR="loadgen workload must be bodyless: ${KV[workload]}"
      return 1
    fi
    if [ "${KV[handshake]}" != none ]; then
      ERR="loadgen handshake must be none: ${KV[handshake]}"
      return 1
    fi
    if [ "${KV[connections]}" != 1 ] || [ "${KV[max_connections]}" != default ] ||
      [ "${KV[m]}" != "$exp_loadgen_m" ] || [ "${KV[concurrency]}" != "$exp_loadgen_conc" ] ||
      [ "${KV[pending_limit]}" != "${KV[concurrency]}" ]; then
      ERR="loadgen construction fields invalid: connections=${KV[connections]} max_connections=${KV[max_connections]} m=${KV[m]} concurrency=${KV[concurrency]} pending=${KV[pending_limit]}"
      return 1
    fi
    if [ "${KV[match_class]}" != ceiling-reference ] ||
      [ "${KV[matched_against]}" != "server=anchor-hyper;workload=bodyless;protocol=${KV[protocol]};connections=1;m=${KV[m]}" ] ||
      [ "${KV[diagnostic_reason]}" != loadgen-ceiling ]; then
      ERR="loadgen classification invalid: class=${KV[match_class]} against=${KV[matched_against]} reason=${KV[diagnostic_reason]}"
      return 1
    fi
    return 0
  fi
  local expected_m=1
  if [ "${KV[protocol]}" = h2 ]; then expected_m=8; fi
  local reason="" candidate=0 arm_candidate
  for arm_candidate in "${matched_arms[@]}"; do
    if [ "$arm_candidate" = "$arm" ]; then candidate=1; fi
  done
  if [ "${KV[workload]}" = handshake ] &&
    { [ "${KV[handshake]}" = cold ] || [ "${KV[handshake]}" = reuse ]; }; then
    reason="handshake-${KV[handshake]}"
  elif [ "${KV[workload]}" != bodyless ]; then
    reason=workload-not-bodyless
  elif [ "${KV[handshake]}" != none ]; then
    reason="handshake-${KV[handshake]}"
  else
    case "$arm" in
    lean-standalone | lean-originpool | std-standalone) reason=non-distributed-client ;;
    node-h1-cluster-c1 | node-h2-cluster-c1) reason=cluster-c1-duplicate-single ;;
    hyper-h1-single-c2 | hyper-h1-single-c4 | hyper-h1-single-c8 | \
      hyper-h2-single-c2 | hyper-h2-single-c4 | hyper-h2-single-c8)
      reason=single-runtime-connections-sweep
      ;;
    esac
    if [ -z "$reason" ]; then
      if [ "${KV[connections]}" -ne "${KV[workers]}" ]; then
        reason=connections-not-workers
      elif [ "${KV[concurrency]}" -ne 8 ]; then
        reason=concurrency-not-matched
      elif [ "${KV[m]}" -ne "$expected_m" ]; then
        reason=m-not-matched
      elif [ "${KV[max_connections]}" != default ]; then
        reason=max-connections-not-default
      elif [ "$candidate" -ne 1 ]; then
        reason=arm-not-matched
      else
        case "$arm" in
        node-h1-cluster-* | node-h2-cluster-*)
          if [ "${KV[processes]}" -ne "${KV[workers]}" ]; then reason=arm-not-matched; fi
          ;;
        esac
      fi
    fi
  fi
  if [ -n "$reason" ]; then
    if [ "${KV[match_class]}" != diagnostic-only ] || [ "${KV[matched_against]}" != none ] ||
      [ "${KV[diagnostic_reason]}" != "$reason" ]; then
      ERR="classification expected diagnostic-only/none/$reason got ${KV[match_class]}/${KV[matched_against]}/${KV[diagnostic_reason]}"
      return 1
    fi
  else
    local exp_against="workers=${KV[workers]};connections=${KV[connections]};protocol=${KV[protocol]};m=${KV[m]};concurrency=8;workload=bodyless;server=anchor-hyper;server_runtime=${srv_runtime};server_workers=${srv_workers}"
    if [ "${KV[match_class]}" != matched-reference ] || [ "${KV[matched_against]}" != "$exp_against" ] ||
      [ "${KV[diagnostic_reason]}" != none ]; then
      ERR="classification expected matched-reference/$exp_against/none got ${KV[match_class]}/${KV[matched_against]}/${KV[diagnostic_reason]}"
      return 1
    fi
  fi
  return 0
}

validate_child_semantics() {
  # $1 allow_failure (uses KV from parse_child_line)
  local allow_fail="$1" key
  ERR=""
  for key in "${CHILD_KEYS[@]}"; do
    [ -n "${KV[$key]:-}" ] || {
      ERR="child missing key $key"
      return 1
    }
  done
  if ! is_pos_uint "${KV[round]}"; then
    ERR="child round invalid"
    return 1
  fi
  if ! in_array "${KV[arm]}" "${declared_arms[@]}"; then
    ERR="child arm invalid"
    return 1
  fi
  if ! is_pos_uint "${KV[slot]}"; then
    ERR="child slot invalid"
    return 1
  fi
  if ! is_pos_uint "${KV[pid]}"; then
    ERR="child pid invalid"
    return 1
  fi
  case "${KV[status]}" in ok | failed) ;; *)
    ERR="child status invalid"
    return 1
    ;;
  esac
  for key in connections m concurrency; do
    if ! is_pos_uint "${KV[$key]}"; then
      ERR="child $key invalid"
      return 1
    fi
  done
  if [[ ${KV[max_connections]} != default ]] && ! is_pos_uint "${KV[max_connections]}"; then
    ERR="child max_connections invalid"
    return 1
  fi
  case "${KV[handshake]}" in cold | reuse | none) ;; *)
    ERR="child handshake invalid"
    return 1
    ;;
  esac
  for key in warmup_s measure_s wall_s req_s start_offset_ms; do
    if ! is_num3 "${KV[$key]}"; then
      ERR="child $key not three decimals"
      return 1
    fi
  done
  for key in completed failed busy p50_ns p99_ns observed_connections_samples \
    observed_connections_min observed_connections_median observed_connections_max; do
    if ! is_uint "${KV[$key]}"; then
      ERR="child $key not unsigned integer"
      return 1
    fi
  done
  if [ "${KV[busy]}" -ne 0 ]; then
    ERR="child busy must be 0"
    return 1
  fi
  if [ "${KV[p50_ns]}" -gt "${KV[p99_ns]}" ]; then
    ERR="child p50 > p99"
    return 1
  fi
  if [ "${KV[observed_connections_samples]}" -lt 1 ]; then
    ERR="child observed samples < 1"
    return 1
  fi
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
    if [ "$allow_fail" -ne 1 ]; then
      ERR="child status failed on success run"
      return 1
    fi
    if [ "${KV[failed]}" -lt 1 ]; then
      ERR="child status failed requires failed>0"
      return 1
    fi
  fi
  return 0
}

validate_cluster_group() {
  # $1 allow_none_server_cpu, $2 allow_failure, $3 agg_line, $4 wrapper_mode (0 harness, 1 wrapper)
  local allow_none="$1" allow_fail="$2" agg_line="$3" wrapper_mode="${4:-0}"
  ERR=""
  local -a agg_keys=("${CSCALE_KEYS[@]}")
  if [ "$wrapper_mode" -eq 1 ]; then
    if ! parse_wrapper_cscale_line "$agg_line"; then return 1; fi
    agg_keys=("${WRAPPER_CSCALE_KEYS[@]}")
  else
    if ! parse_cscale_line "$agg_line"; then return 1; fi
  fi
  if ! validate_cscale_semantics "$allow_none" "$allow_fail" "$wrapper_mode"; then return 1; fi
  if [ "${KV[source_harness]}" != node-cluster-client ]; then
    ERR="cluster aggregate source_harness invalid"
    return 1
  fi
  local -A AGG=()
  local k
  for k in "${agg_keys[@]}"; do AGG[$k]="${KV[$k]}"; done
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
    if ! parse_child_line "$child_line"; then
      ERR="child $((i + 1)) parse: $ERR"
      return 1
    fi
    if ! validate_child_semantics "$allow_fail"; then
      ERR="child $((i + 1)): $ERR"
      return 1
    fi
    if [ "${KV[round]}" != "${AGG[round]}" ]; then
      ERR="child $((i + 1)) round mismatch"
      return 1
    fi
    if [ "${KV[arm]}" != "${AGG[arm]}" ]; then
      ERR="child $((i + 1)) arm mismatch"
      return 1
    fi
    if [ "${KV[slot]}" != "$((i + 1))" ]; then
      ERR="child slot order invalid at position $((i + 1)): slot=${KV[slot]}"
      return 1
    fi
    if [ "${AGG[workload]}" = handshake ]; then
      if [ "${KV[handshake]}" != "${AGG[handshake]}" ]; then
        ERR="child handshake mismatch"
        return 1
      fi
    else
      if [ "${KV[handshake]}" != none ]; then
        ERR="child handshake=${KV[handshake]} must be none"
        return 1
      fi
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
  if [ "$sum_completed" -ne "$((10#${AGG[completed]}))" ]; then
    ERR="aggregate completed != sum children"
    return 1
  fi
  if [ "$sum_failed" -ne "$((10#${AGG[failed]}))" ]; then
    ERR="aggregate failed != sum children"
    return 1
  fi
  if [ "$sum_busy" -ne "$((10#${AGG[busy]}))" ]; then
    ERR="aggregate busy != sum children"
    return 1
  fi
  if [ "$sum_conn" -ne "$((10#${AGG[connections]}))" ]; then
    ERR="aggregate connections != sum children"
    return 1
  fi
  if [ "$((10#${first_conn} * n))" -ne "$((10#${AGG[connections]}))" ]; then
    ERR="aggregate connections != child connections * processes"
    return 1
  fi
  if [ "$sum_conc" -ne "$((10#${AGG[concurrency]}))" ]; then
    ERR="aggregate concurrency != sum children"
    return 1
  fi
  if ! awk -v a="${AGG[req_s]}" -v s="$sum_req" 'BEGIN { d = a - s; if (d < 0) d = -d; exit !(d <= 0.002) }'; then
    ERR="aggregate req_s does not match sum of child req_s"
    return 1
  fi
  if [ "$calc_wall" != "${AGG[wall_s]}" ]; then
    ERR="aggregate wall_s != max child wall_s"
    return 1
  fi
  local exp_p50 exp_p99
  exp_p50="$(awk -v s="$sum_p50" -v c="$sum_completed" 'BEGIN { if (c == 0) printf "0"; else printf "%d", int(s / c + 0.5) }')"
  exp_p99="$(awk -v s="$sum_p99" -v c="$sum_completed" 'BEGIN { if (c == 0) printf "0"; else printf "%d", int(s / c + 0.5) }')"
  if [ "${AGG[p50_ns]}" != "$exp_p50" ]; then
    ERR="aggregate p50_ns != completed-weighted child mean"
    return 1
  fi
  if [ "${AGG[p99_ns]}" != "$exp_p99" ]; then
    ERR="aggregate p99_ns != completed-weighted child mean"
    return 1
  fi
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
  cpu_quota_source) printf '/sys/fs/cgroup/cpu.max' ;;
  matrix_profile) printf 'default' ;;
  matched_construction) printf 'none' ;;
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
  SYN[p99_agg]=single SYN[client_cpu_s]=0.100 SYN[server_cpu_s]=0.050
  SYN[total_wall_s]=0.500 SYN[window_cpu_s]=0.100 SYN[pre_window_cpu_s]=0.000 SYN[total_cpu_s]=0.100
  SYN[cpu_construction]=client-window-self SYN[load_before]=0.10 SYN[load_after]=0.20 SYN[peer_port]=12345 SYN[pinning]=none
  SYN[declared_construction]=node-single-h1-effective-max-connections SYN[observed_connections_samples]=3
  SYN[observed_connections_min]=0 SYN[observed_connections_median]=1 SYN[observed_connections_max]=1
  SYN[observation_source]=proc-net-tcp SYN[observation_window]=client-run SYN[duplex_211]=not-applicable
  SYN[backpressure_construction]=none SYN[source_harness]=anchor-node-client SYN[source_row]=synthetic/anchor.row
  SYN[client_process_model]=single-process-event-loop SYN[client_role]=client-vs-anchor
  SYN[server_construction]='anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=bodyless;max_streams=0'
  SYN[server_cpu_construction]=peer-proc-tree-invocation
  SYN[match_class]=diagnostic-only SYN[matched_against]=none SYN[diagnostic_reason]=concurrency-not-matched
}
make_syn_bp() {
  # $1 proto (h1|h2)
  local proto="$1" maxs=0
  SYN=() SYN_BP_SUFFIX=0
  SYN[round]=1 SYN[arm]=lean-client-n1 SYN[client]=leanin SYN[execution]=interpreted SYN[protocol]="$proto"
  SYN[workload]=backpressure SYN[runtime]=leanin SYN[workers]=1 SYN[declared_workers]=1 SYN[processes]=1
  SYN[clients]=1 SYN[connections]=1 SYN[m]=1 SYN[concurrency]=8 SYN[pending_limit]=64
  if [ "$proto" = h2 ]; then
    SYN[max_connections]=default SYN[m]=8 SYN[concurrency]=1 SYN[handshake]=cold
    SYN[declared_construction]=leanin-h2-one-connection-per-worker
    SYN_BP_SUFFIX=1
    maxs=8
  else
    SYN[max_connections]=1 SYN[m]=1 SYN[concurrency]=8 SYN[handshake]=none
    SYN[declared_construction]=leanin-h1-workers-x-effective-max-connections
  fi
  SYN[warmup_s]=0.100 SYN[measure_s]=0.300 SYN[wall_s]=0.400 SYN[completed]=100 SYN[failed]=0 SYN[busy]=0
  SYN[req_s]=100.000 SYN[p50_ns]=1000 SYN[p99_ns]=2000 SYN[p50_agg]=single SYN[p99_agg]=single
  SYN[client_cpu_s]=0.100 SYN[server_cpu_s]=0.050
  SYN[total_wall_s]=0.500 SYN[window_cpu_s]=0.100 SYN[pre_window_cpu_s]=0.000 SYN[total_cpu_s]=0.100
  SYN[cpu_construction]=client-window-self
  SYN[load_before]=0.10 SYN[load_after]=0.20 SYN[peer_port]=12345 SYN[pinning]=none
  SYN[observed_connections_samples]=3 SYN[observed_connections_min]=0 SYN[observed_connections_median]=1
  SYN[observed_connections_max]=1 SYN[observation_source]=proc-net-tcp SYN[observation_window]=peer-active
  SYN[duplex_211]=not-applicable SYN[backpressure_construction]=delegated-c1 SYN[source_harness]=run-client-perf
  SYN[source_row]="synthetic/bp-${proto}.row"
  SYN[client_process_model]=single-process-carrier-threads SYN[client_role]=client-vs-anchor
  SYN[server_construction]="anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=backpressure;max_streams=${maxs}"
  SYN[server_cpu_construction]=peer-proc-tree-invocation
  SYN[match_class]=diagnostic-only SYN[matched_against]=none SYN[diagnostic_reason]=workload-not-bodyless
}
make_syn_direct_leanin() {
  SYN=() SYN_BP_SUFFIX=0
  SYN[round]=1 SYN[arm]=lean-client-n1 SYN[client]=leanin SYN[execution]=interpreted SYN[protocol]=h1
  SYN[workload]=bodyless SYN[runtime]=leanin SYN[workers]=1 SYN[declared_workers]=1 SYN[processes]=1
  SYN[clients]=1 SYN[connections]=1 SYN[max_connections]=default SYN[m]=1 SYN[concurrency]=1
  SYN[pending_limit]=64 SYN[handshake]=none SYN[warmup_s]=0.100 SYN[measure_s]=0.300 SYN[wall_s]=0.400
  SYN[completed]=100 SYN[failed]=0 SYN[busy]=0 SYN[req_s]=100.000 SYN[p50_ns]=1000 SYN[p99_ns]=2000
  SYN[p50_agg]=single SYN[p99_agg]=single SYN[client_cpu_s]=0.100 SYN[server_cpu_s]=0.050
  SYN[window_cpu_s]=0.100 SYN[pre_window_cpu_s]=0.000 SYN[total_cpu_s]=0.100
  SYN[cpu_construction]=client-window-self SYN[load_before]=0.10 SYN[load_after]=0.20 SYN[peer_port]=12345
  SYN[pinning]=none SYN[declared_construction]=leanin-h1-workers-x-effective-max-connections
  SYN[observed_connections_samples]=3 SYN[observed_connections_min]=0 SYN[observed_connections_median]=1
  SYN[observed_connections_max]=1 SYN[observation_source]=proc-net-tcp SYN[observation_window]=peer-active
  SYN[duplex_211]=not-applicable SYN[backpressure_construction]=none
  SYN[source_harness]=client-scaling-leanin-driver SYN[source_row]=synthetic/direct.row
  SYN[total_wall_s]=0.500 SYN[max_ns]=3000 SYN[sampler_kind]=bounded-log-histogram
  SYN[sampler_buckets]=514 SYN[task_count]=1 SYN[lane_loops]=0:1
  SYN[client_process_model]=single-process-carrier-threads SYN[client_role]=client-vs-anchor
  SYN[server_construction]='anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=bodyless;max_streams=0'
  SYN[server_cpu_construction]=peer-proc-tree-invocation
  SYN[match_class]=diagnostic-only SYN[matched_against]=none SYN[diagnostic_reason]=concurrency-not-matched
}
make_syn_std_timing() {
  SYN=() SYN_BP_SUFFIX=0
  SYN[round]=1 SYN[arm]=std-standalone SYN[client]=std SYN[execution]=interpreted SYN[protocol]=h1
  SYN[workload]=bodyless SYN[runtime]=std SYN[workers]=1 SYN[declared_workers]=1 SYN[processes]=1
  SYN[clients]=1 SYN[connections]=1 SYN[max_connections]=1 SYN[m]=1 SYN[concurrency]=1
  SYN[pending_limit]=64 SYN[handshake]=none SYN[warmup_s]=0.100 SYN[measure_s]=0.300 SYN[wall_s]=0.400
  SYN[completed]=100 SYN[failed]=0 SYN[busy]=0 SYN[req_s]=100.000 SYN[p50_ns]=1000 SYN[p99_ns]=2000
  SYN[p50_agg]=single SYN[p99_agg]=single SYN[client_cpu_s]=0.100 SYN[server_cpu_s]=0.050
  SYN[total_wall_s]=0.500 SYN[window_cpu_s]=0.100 SYN[pre_window_cpu_s]=0.000 SYN[total_cpu_s]=0.100
  SYN[cpu_construction]=client-window-self SYN[load_before]=0.10 SYN[load_after]=0.20 SYN[peer_port]=12346
  SYN[pinning]=none SYN[declared_construction]=std-standalone-single-h1
  SYN[observed_connections_samples]=3 SYN[observed_connections_min]=0 SYN[observed_connections_median]=1
  SYN[observed_connections_max]=1 SYN[observation_source]=proc-net-tcp SYN[observation_window]=peer-active
  SYN[duplex_211]=not-applicable SYN[backpressure_construction]=none
  SYN[source_harness]=run-client-investigation SYN[source_row]=synthetic/std.row
  SYN[client_process_model]=single-process-client-facade SYN[client_role]=client-vs-anchor
  SYN[server_construction]='anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=bodyless;max_streams=0'
  SYN[server_cpu_construction]=peer-proc-tree-invocation
  SYN[match_class]=diagnostic-only SYN[matched_against]=none SYN[diagnostic_reason]=non-distributed-client
}
emit_syn_cinv_client() {
  local requests=$((10#${SYN[completed]} + 10#${SYN[failed]} + 10#${SYN[busy]}))
  printf 'cinv-client client=leanin mode=timing execution=%s protocol=%s workload=%s arm=%s runtime=leanin workers=%s declared_workers=%s connections=%s max_connections=%s m=%s concurrency=%s pending_limit=%s handshake=%s warmup_s=%s measure_s=%s requests=%s wall_s=%s completed=%s failed=%s busy=%s req_s=%s p50_ns=%s p99_ns=%s window_cpu_s=%s pre_window_cpu_s=0.000 total_cpu_s=0.010 h2_open_p50_ns=0 h2_open_total_ns=0 h2_pull_p50_ns=0 h2_pull_total_ns=0 run_p50_ns=0 run_total_ns=0 source_open_calls=0 source_next_calls=0 source_open_ns=0 source_next_ns=0 total_wall_s=%s max_ns=%s sampler_kind=%s sampler_buckets=%s task_count=%s lane_loops=%s\n' \
    "${SYN[execution]}" "${SYN[protocol]}" "${SYN[workload]}" "${SYN[arm]}" \
    "${SYN[workers]}" "${SYN[declared_workers]}" "${SYN[connections]}" \
    "${SYN[max_connections]}" "${SYN[m]}" "${SYN[concurrency]}" "${SYN[pending_limit]}" \
    "${SYN[handshake]}" "${SYN[warmup_s]}" "${SYN[measure_s]}" "$requests" "${SYN[wall_s]}" \
    "${SYN[completed]}" "${SYN[failed]}" "${SYN[busy]}" "${SYN[req_s]}" \
    "${SYN[p50_ns]}" "${SYN[p99_ns]}" "${SYN[client_cpu_s]}" \
    "${SYN[total_wall_s]}" "${SYN[max_ns]}" "${SYN[sampler_kind]}" \
    "${SYN[sampler_buckets]}" "${SYN[task_count]}" "${SYN[lane_loops]}"
}
emit_syn_cinv_timing() {
  local requests=$((10#${SYN[completed]} + 10#${SYN[failed]} + 10#${SYN[busy]}))
  printf 'cinv-timing round=1 arm=%s client=leanin mode=timing execution=%s protocol=%s workload=%s runtime=leanin workers=%s declared_workers=%s connections=%s max_connections=%s m=%s concurrency=%s pending_limit=%s handshake=%s warmup_s=%s measure_s=%s requests=%s wall_s=%s completed=%s failed=%s busy=%s req_s=%s p50_ns=%s p99_ns=%s window_cpu_s=%s pre_window_cpu_s=0.000 total_cpu_s=0.010 h2_open_p50_ns=0 h2_open_total_ns=0 h2_pull_p50_ns=0 h2_pull_total_ns=0 run_p50_ns=0 run_total_ns=0 source_open_calls=0 source_next_calls=0 source_open_ns=0 source_next_ns=0 total_wall_s=%s max_ns=%s sampler_kind=%s sampler_buckets=%s task_count=%s lane_loops=%s server_cpu_s=%s load_before=%s load_after=%s peer_port=%s pinning=%s\n' \
    "${SYN[arm]}" "${SYN[execution]}" "${SYN[protocol]}" "${SYN[workload]}" \
    "${SYN[workers]}" "${SYN[declared_workers]}" "${SYN[connections]}" \
    "${SYN[max_connections]}" "${SYN[m]}" "${SYN[concurrency]}" "${SYN[pending_limit]}" \
    "${SYN[handshake]}" "${SYN[warmup_s]}" "${SYN[measure_s]}" "$requests" "${SYN[wall_s]}" \
    "${SYN[completed]}" "${SYN[failed]}" "${SYN[busy]}" "${SYN[req_s]}" \
    "${SYN[p50_ns]}" "${SYN[p99_ns]}" "${SYN[client_cpu_s]}" \
    "${SYN[total_wall_s]}" "${SYN[max_ns]}" "${SYN[sampler_kind]}" \
    "${SYN[sampler_buckets]}" "${SYN[task_count]}" "${SYN[lane_loops]}" \
    "${SYN[server_cpu_s]}" "${SYN[load_before]}" "${SYN[load_after]}" \
    "${SYN[peer_port]}" "${SYN[pinning]}"
}

drop_syn_key_token() {
  local key="$1"
  awk -v k="$key=" '{ out=""; for (i=1; i<=NF; i++) { if (index($i,k) != 1) out = (out == "" ? $i : out " " $i) } print out }'
}
extract_syn_key_token() {
  local line="$1" key="$2"
  awk -v k="$key=" '{ for (i=1; i<=NF; i++) if (index($i,k) == 1) { print $i; exit } }' <<<"$line"
}
seed_syn_direct_raw() {
  local base="$1" client_line="$2" timing_line="$3"
  printf '%s\n' "$client_line" >"$base.client.out"
  printf '%s\n' "$timing_line" >"$base.row"
  printf 'PORT 12345\n' >"$base.peer.out"
  : >"$base.peer.err"
  : >"$base.client.err"
  printf '1\n' >"$base.connections.samples"
}

make_syn_cluster_agg() {
  SYN=() SYN_BP_SUFFIX=0
  SYN[round]=1 SYN[arm]=node-h1-cluster-c2 SYN[client]=node SYN[execution]=anchor SYN[protocol]=h1
  SYN[workload]=bodyless SYN[runtime]=multi-process SYN[workers]=2 SYN[declared_workers]=2 SYN[processes]=2
  SYN[clients]=1 SYN[connections]=2 SYN[max_connections]=default SYN[m]=1 SYN[concurrency]=2 SYN[pending_limit]=2
  SYN[handshake]=none SYN[warmup_s]=0.100 SYN[measure_s]=0.300 SYN[wall_s]=0.400 SYN[completed]=200
  SYN[failed]=0 SYN[busy]=0 SYN[req_s]=200.000 SYN[p50_ns]=1500 SYN[p99_ns]=3500
  SYN[p50_agg]=completed_weighted_mean SYN[p99_agg]=completed_weighted_mean
  SYN[client_cpu_s]=0.200 SYN[server_cpu_s]=0.100
  SYN[total_wall_s]=0.500 SYN[window_cpu_s]=0.200 SYN[pre_window_cpu_s]=0.000 SYN[total_cpu_s]=0.200
  SYN[cpu_construction]=client-window-child-sum
  SYN[load_before]=0.10 SYN[load_after]=0.20 SYN[peer_port]=12345 SYN[pinning]=none
  SYN[declared_construction]=node-cluster-h1-sum-of-child-connections
  SYN[observed_connections_samples]=3 SYN[observed_connections_min]=0 SYN[observed_connections_median]=2
  SYN[observed_connections_max]=2 SYN[observation_source]=node-cluster-client-proc
  SYN[observation_window]=child-run SYN[duplex_211]=not-applicable SYN[backpressure_construction]=none
  SYN[source_harness]=node-cluster-client SYN[source_row]=synthetic/cluster.row
  SYN[client_process_model]=multi-process-event-loops SYN[client_role]=client-vs-anchor
  SYN[server_construction]='anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=bodyless;max_streams=0'
  SYN[server_cpu_construction]=peer-proc-tree-invocation
  SYN[match_class]=diagnostic-only SYN[matched_against]=none SYN[diagnostic_reason]=concurrency-not-matched
}
make_syn_matched() {
  SYN=() SYN_BP_SUFFIX=0
  SYN[round]=1 SYN[arm]=hyper-h1-multi-t2 SYN[client]=hyper SYN[execution]=anchor SYN[protocol]=h1
  SYN[workload]=bodyless SYN[runtime]=multi SYN[workers]=2 SYN[declared_workers]=2 SYN[processes]=1
  SYN[clients]=1 SYN[connections]=2 SYN[max_connections]=default SYN[m]=1 SYN[concurrency]=8 SYN[pending_limit]=8
  SYN[handshake]=none SYN[warmup_s]=0.100 SYN[measure_s]=0.300 SYN[wall_s]=0.400 SYN[completed]=100
  SYN[failed]=0 SYN[busy]=0 SYN[req_s]=100.000 SYN[p50_ns]=1000 SYN[p99_ns]=2000 SYN[p50_agg]=single
  SYN[p99_agg]=single SYN[client_cpu_s]=0.100 SYN[server_cpu_s]=0.050
  SYN[total_wall_s]=0.500 SYN[window_cpu_s]=0.100 SYN[pre_window_cpu_s]=0.000 SYN[total_cpu_s]=0.100
  SYN[cpu_construction]=client-window-self SYN[load_before]=0.10 SYN[load_after]=0.20 SYN[peer_port]=12345 SYN[pinning]=none
  SYN[declared_construction]=hyper-h1-explicit-connection-pool SYN[observed_connections_samples]=3
  SYN[observed_connections_min]=0 SYN[observed_connections_median]=2 SYN[observed_connections_max]=2
  SYN[observation_source]=proc-net-tcp SYN[observation_window]=client-run SYN[duplex_211]=not-applicable
  SYN[backpressure_construction]=none SYN[source_harness]=anchor-hyper-client SYN[source_row]=synthetic/matched.row
  SYN[client_process_model]=single-process-multi-thread-tokio-runtime SYN[client_role]=client-vs-anchor
  SYN[server_construction]='anchor-hyper;runtime=multi;workers=2;declared_workers=2;workload=bodyless;max_streams=0'
  SYN[server_cpu_construction]=peer-proc-tree-invocation
  SYN[match_class]=matched-reference
  SYN[matched_against]='workers=2;connections=2;protocol=h1;m=1;concurrency=8;workload=bodyless;server=anchor-hyper;server_runtime=multi;server_workers=2'
  SYN[diagnostic_reason]=none
}
make_syn_loadgen() {
  SYN=() SYN_BP_SUFFIX=0
  SYN[round]=1 SYN[arm]=loadgen-anchor-h2 SYN[client]=h2load SYN[execution]=anchor SYN[protocol]=h2
  SYN[workload]=bodyless SYN[runtime]=h2load SYN[workers]=1 SYN[declared_workers]=1 SYN[processes]=1
  SYN[clients]=1 SYN[connections]=1 SYN[max_connections]=default SYN[m]=8 SYN[concurrency]=8 SYN[pending_limit]=8
  SYN[handshake]=none SYN[warmup_s]=0.100 SYN[measure_s]=0.300 SYN[wall_s]=0.400 SYN[completed]=100
  SYN[failed]=0 SYN[busy]=0 SYN[req_s]=100.000 SYN[p50_ns]=1000 SYN[p99_ns]=2000 SYN[p50_agg]=single
  SYN[p99_agg]=single SYN[client_cpu_s]=0.100 SYN[server_cpu_s]=0.050
  SYN[total_wall_s]=0.500 SYN[window_cpu_s]=0.100 SYN[pre_window_cpu_s]=0.000 SYN[total_cpu_s]=0.100
  SYN[cpu_construction]=loadgen-window-proc-tree SYN[load_before]=0.10 SYN[load_after]=0.20 SYN[peer_port]=12345 SYN[pinning]=none
  SYN[declared_construction]=h2load-anchor-server-ceiling-h2 SYN[observed_connections_samples]=3
  SYN[observed_connections_min]=0 SYN[observed_connections_median]=1 SYN[observed_connections_max]=1
  SYN[observation_source]=proc-net-tcp SYN[observation_window]=peer-active SYN[duplex_211]=not-applicable
  SYN[backpressure_construction]=none SYN[source_harness]=h2load SYN[source_row]=synthetic/loadgen.row
  SYN[client_process_model]=h2load-process SYN[client_role]=loadgen-anchor-server-ceiling
  SYN[server_construction]='anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=bodyless;max_streams=8'
  SYN[server_cpu_construction]=peer-proc-tree-invocation
  SYN[match_class]=ceiling-reference
  SYN[matched_against]='server=anchor-hyper;workload=bodyless;protocol=h2;connections=1;m=8'
  SYN[diagnostic_reason]=loadgen-ceiling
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
  local before label line expfile rc ok
  before=$fail
  if ! load_meta_file "$meta_valid"; then
    log_fail "synthetic meta positive: load failed: $ERR"
  elif ! validate_meta_semantics; then
    log_fail "synthetic meta positive: semantics failed: $ERR"
  fi
  phase_done "$before" "synthetic meta positive control: valid 56-key meta block accepted"

  before=$fail
  local meta_unavailable="$syn_dir/meta.unavailable" meta_matched="$syn_dir/meta.matched" meta_unavail_path="$syn_dir/meta.unavailable-path"
  sed -e 's/^cscale-meta cpu_quota=.*/cscale-meta cpu_quota=unavailable/' \
    -e 's/^cscale-meta cpu_quota_source=.*/cscale-meta cpu_quota_source=none/' \
    -e 's#^cscale-meta usable_cpu_disclosure=.*#cscale-meta usable_cpu_disclosure=nproc=4;nproc_all=8;affinity_count=4;cpu_quota=unavailable;usable_cpus=4#' \
    "$meta_valid" >"$meta_unavailable"
  if ! load_meta_file "$meta_unavailable" || ! validate_meta_semantics; then
    log_fail "synthetic meta positive unavailable/source-none: $ERR"
  fi
  sed -e 's/^cscale-meta cpu_quota=.*/cscale-meta cpu_quota=unavailable/' \
    -e 's#^cscale-meta usable_cpu_disclosure=.*#cscale-meta usable_cpu_disclosure=nproc=4;nproc_all=8;affinity_count=4;cpu_quota=unavailable;usable_cpus=4#' \
    "$meta_valid" >"$meta_unavail_path"
  if ! load_meta_file "$meta_unavail_path" || ! validate_meta_semantics; then
    log_fail "synthetic meta positive unavailable with path source: $ERR"
  fi
  sed -e 's/^cscale-meta matrix_profile=.*/cscale-meta matrix_profile=matched/' \
    -e 's#^cscale-meta matched_construction=.*#cscale-meta matched_construction=concurrency=8;connections=workers;workload=bodyless;server=anchor-hyper;roles=client-vs-anchor+loadgen-anchor-server-ceiling#' \
    "$meta_valid" >"$meta_matched"
  if ! load_meta_file "$meta_matched" || ! validate_meta_semantics; then
    log_fail "synthetic meta positive matched profile: $ERR"
  fi
  phase_done "$before" "synthetic meta positive controls: valid 56-key meta, unavailable/source-none and unavailable-path quota, and matched matrix construction accepted"

  before=$fail
  local meta_neg_names=(missing reordered badkey empty badgit source-missing source-empty \
    source-relative source-none-numeric quota-abc quota-unavailable-slash quota-numeric-abc \
    quota-max-zero disc-missing-quota disc-garbage-quota disc-empty-quota disc-usable-zero \
    disc-usable-text disc-nproc-mismatch disc-usable-exceeds matrix-bogus matrix-matched-none \
    matrix-default-matched)
  local meta_neg_frags=("expected 56" "expected key" "expected key" "empty value" "git_head" \
    "expected 56" "empty value for cpu_quota_source" "cpu_quota_source malformed" \
    "cpu_quota_source=none requires" "cpu_quota malformed" "cpu_quota malformed" \
    "cpu_quota malformed" "cpu_quota malformed" "missing cpu_quota=" \
    "disagrees with meta cpu_quota" "empty value for cpu_quota" "usable_cpus not a positive integer" \
    "usable_cpus not a positive integer" "nproc/nproc_all disagree" "usable_cpus exceeds" \
    "matrix_profile invalid" "matched_construction=" "expected none")
  local i
  for i in "${!meta_neg_names[@]}"; do
    label="${meta_neg_names[$i]}"
    expfile="$syn_dir/meta.$label"
    case "$label" in
    missing) head -n 55 "$meta_valid" >"$expfile" ;;
    reordered) awk 'NR==1{a=$0} NR==2{print; print a; next} NR>2{print}' "$meta_valid" >"$expfile" ;;
    badkey) sed '1s/^cscale-meta timestamp=/cscale-meta timestmp=/' "$meta_valid" >"$expfile" ;;
    empty) sed 's/^cscale-meta host=.*/cscale-meta host=/' "$meta_valid" >"$expfile" ;;
    badgit) sed 's/^cscale-meta git_head=.*/cscale-meta git_head=not40hex/' "$meta_valid" >"$expfile" ;;
    source-missing) grep -v '^cscale-meta cpu_quota_source=' "$meta_valid" >"$expfile" ;;
    source-empty) sed 's/^cscale-meta cpu_quota_source=.*/cscale-meta cpu_quota_source=/' "$meta_valid" >"$expfile" ;;
    source-relative) sed 's/^cscale-meta cpu_quota_source=.*/cscale-meta cpu_quota_source=relative\/cpu.max/' "$meta_valid" >"$expfile" ;;
    source-none-numeric) sed 's/^cscale-meta cpu_quota_source=.*/cscale-meta cpu_quota_source=none/' "$meta_valid" >"$expfile" ;;
    quota-abc) sed 's/^cscale-meta cpu_quota=.*/cscale-meta cpu_quota=abc/' "$meta_valid" >"$expfile" ;;
    quota-unavailable-slash) sed 's/^cscale-meta cpu_quota=.*/cscale-meta cpu_quota=unavailable\/1/' "$meta_valid" >"$expfile" ;;
    quota-numeric-abc) sed 's/^cscale-meta cpu_quota=.*/cscale-meta cpu_quota=400000\/abc/' "$meta_valid" >"$expfile" ;;
    quota-max-zero) sed 's/^cscale-meta cpu_quota=.*/cscale-meta cpu_quota=max\/0/' "$meta_valid" >"$expfile" ;;
    disc-missing-quota) sed 's#^cscale-meta usable_cpu_disclosure=.*#cscale-meta usable_cpu_disclosure=nproc=4;nproc_all=8;affinity_count=4;usable_cpus=4#' "$meta_valid" >"$expfile" ;;
    disc-garbage-quota) sed 's#^cscale-meta usable_cpu_disclosure=.*#cscale-meta usable_cpu_disclosure=nproc=4;nproc_all=8;affinity_count=4;cpu_quota=abc;usable_cpus=4#' "$meta_valid" >"$expfile" ;;
    disc-empty-quota) sed 's#^cscale-meta usable_cpu_disclosure=.*#cscale-meta usable_cpu_disclosure=nproc=4;nproc_all=8;affinity_count=4;cpu_quota=;usable_cpus=4#' "$meta_valid" >"$expfile" ;;
    disc-usable-zero) sed 's#^cscale-meta usable_cpu_disclosure=.*#cscale-meta usable_cpu_disclosure=nproc=4;nproc_all=8;affinity_count=4;cpu_quota=400000/100000;usable_cpus=0#' "$meta_valid" >"$expfile" ;;
    disc-usable-text) sed 's#^cscale-meta usable_cpu_disclosure=.*#cscale-meta usable_cpu_disclosure=nproc=4;nproc_all=8;affinity_count=4;cpu_quota=400000/100000;usable_cpus=abc#' "$meta_valid" >"$expfile" ;;
    disc-nproc-mismatch) sed 's#^cscale-meta usable_cpu_disclosure=.*#cscale-meta usable_cpu_disclosure=nproc=3;nproc_all=8;affinity_count=4;cpu_quota=400000/100000;usable_cpus=4#' "$meta_valid" >"$expfile" ;;
    disc-usable-exceeds) sed 's#^cscale-meta usable_cpu_disclosure=.*#cscale-meta usable_cpu_disclosure=nproc=4;nproc_all=8;affinity_count=4;cpu_quota=400000/100000;usable_cpus=5#' "$meta_valid" >"$expfile" ;;
    matrix-bogus) sed 's/^cscale-meta matrix_profile=.*/cscale-meta matrix_profile=bogus/' "$meta_valid" >"$expfile" ;;
    matrix-matched-none) sed 's/^cscale-meta matrix_profile=.*/cscale-meta matrix_profile=matched/' "$meta_valid" >"$expfile" ;;
    matrix-default-matched) sed 's#^cscale-meta matched_construction=.*#cscale-meta matched_construction=concurrency=8;connections=workers;workload=bodyless;server=anchor-hyper;roles=client-vs-anchor+loadgen-anchor-server-ceiling#' "$meta_valid" >"$expfile" ;;
    esac
    if syn_meta_rejected "$expfile"; then
      if [[ $ERR != *"${meta_neg_frags[$i]}"* ]]; then
        log_fail "synthetic meta negative $label: rejected with unexpected error: $ERR"
      fi
    else
      log_fail "synthetic meta negative $label: invalid meta block was accepted"
    fi
  done
  phase_done "$before" "synthetic meta negative controls: ${#meta_neg_names[@]} malformed/source/disclosure/matrix meta blocks rejected"

  make_syn_anchor
  local anchor_line
  anchor_line="$(emit_syn_cscale)"
  make_syn_bp h1
  local bp_h1_line
  bp_h1_line="$(emit_syn_cscale)"
  make_syn_bp h2
  local bp_h2_line
  bp_h2_line="$(emit_syn_cscale)"
  make_syn_direct_leanin
  local direct_line direct_client_line direct_timing_line
  direct_line="$(emit_syn_cscale)"
  direct_client_line="$(emit_syn_cinv_client)"
  direct_timing_line="$(emit_syn_cinv_timing)"
  make_syn_std_timing
  local std_line
  std_line="$(emit_syn_cscale)"
  make_syn_cluster_agg
  local cluster_agg_line
  cluster_agg_line="$(emit_syn_cscale)"
  make_syn_matched
  local matched_line
  matched_line="$(emit_syn_cscale)"
  make_syn_loadgen
  local loadgen_line
  loadgen_line="$(emit_syn_cscale)"
  local wrapper_line
  wrapper_line="$(awk '{printf "%s", $1; for (i = 2; i <= 47; i++) printf " %s", $i; print ""}' <<<"$anchor_line")"
  wrapper_line="${wrapper_line/ cpu_construction=client-window-self/ cpu_construction=proc-tree}"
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
  if ! syn_cscale_accepted "$direct_line"; then log_fail "synthetic direct LeanIn timing positive: $ERR"; fi
  if ! syn_cscale_accepted "$std_line"; then log_fail "synthetic delegated std timing positive: $ERR"; fi
  if ! syn_cscale_accepted "$cluster_agg_line"; then log_fail "synthetic cluster aggregate positive: $ERR"; fi
  if ! syn_cscale_accepted "$matched_line"; then log_fail "synthetic matched-reference positive: $ERR"; fi
  if ! syn_cscale_accepted "$loadgen_line"; then log_fail "synthetic loadgen ceiling positive: $ERR"; fi
  if ! parse_wrapper_cscale_line "$wrapper_line"; then
    log_fail "synthetic wrapper cscale positive parse: $ERR"
  elif ! validate_cscale_semantics 0 0 1; then
    log_fail "synthetic wrapper cscale positive semantics: $ERR"
  fi
  if parse_wrapper_cscale_line "$anchor_line"; then
    log_fail "synthetic wrapper cscale negative harness row: 57-key row accepted by wrapper parser"
  elif [[ $ERR != *"expected 47 tokens"* ]]; then
    log_fail "synthetic wrapper cscale negative harness row: unexpected error: $ERR"
  fi
  if parse_cscale_line "$wrapper_line"; then
    log_fail "synthetic wrapper cscale negative wrapper row: 46-key row accepted by harness parser"
  elif [[ $ERR != *"expected 58 or 60 tokens"* ]]; then
    log_fail "synthetic wrapper cscale negative wrapper row: unexpected error: $ERR"
  fi
  phase_done "$before" "synthetic cscale positive controls: anchor, delegated h1/h2 backpressure, direct LeanIn timing, delegated std timing, cluster aggregate, matched-reference, loadgen ceiling and separate wrapper schema accepted"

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
  neg_frags+=("expected 58 or 60 tokens" "position 2 expected round" "position 2 expected round" "expected 58 or 60 tokens" "unexpected backpressure suffix" "missing backpressure suffix")
  local derived_line="${bp_h1_line/ arm=lean-client-n1/ arm=lean-client-n2}"
  derived_line="${derived_line/ workers=1 declared_workers=1/ workers=2 declared_workers=2}"
  neg_names+=(wrong-suffix handshake-cold-anchor handshake-cold-h1bp derived-connections p50-agg-mismatch p50-gt-p99 observed-order bad-construction bad-source-harness bad-execution bad-observation bad-cpu-construction bad-runtime)
  neg_lines+=("${bp_h2_line/backpressure_prefix_bytes=98304/backpressure_prefix_bytes=4096}" "${anchor_line/ handshake=none/ handshake=cold}" "${bp_h1_line/ handshake=none/ handshake=cold}" "$derived_line" "${cluster_agg_line/ p50_agg=completed_weighted_mean/ p50_agg=single}" "${anchor_line/ p50_ns=1000/ p50_ns=3000}" "${anchor_line/ observed_connections_min=0/ observed_connections_min=2}" "${anchor_line/ declared_construction=node-single-h1-effective-max-connections/ declared_construction=node-cluster-h1-sum-of-child-connections}" "${anchor_line/ source_harness=anchor-node-client/ source_harness=anchor-hyper-client}" "${anchor_line/ execution=anchor/ execution=interpreted}" "${cluster_agg_line/ observation_source=node-cluster-client-proc/ observation_source=proc-net-tcp}" "${anchor_line/ cpu_construction=client-window-self/ cpu_construction=driver-window}" "${anchor_line/ runtime=single/ runtime=multi}")
  neg_frags+=("backpressure_prefix_bytes must be 98304" "must be none for workload bodyless" "must be none for workload backpressure" "connections=" "p50_agg" "p50_ns > p99_ns" "observed connections min/median/max out of order" "declared_construction=" "source_harness=" "execution" "observation_source=" "cpu_construction invalid" "runtime=")
  neg_names+=(direct-label-investigation std-label-direct)
  neg_lines+=("${direct_line/ source_harness=client-scaling-leanin-driver/ source_harness=run-client-investigation}" "${std_line/ source_harness=run-client-investigation/ source_harness=client-scaling-leanin-driver}")
  neg_frags+=("source_harness=" "source_harness=")
  local bp_h2_no_suffix="${bp_h2_line/ backpressure_prefix_bytes=98304 backpressure_cancel=true/}"
  local bp_h2_suffix_before_tail="${bp_h2_no_suffix/ total_wall_s=/ backpressure_prefix_bytes=98304 backpressure_cancel=true total_wall_s=}"
  local loadgen_bad_workload="${loadgen_line/ workload=bodyless/ workload=small}"
  loadgen_bad_workload="${loadgen_bad_workload/;workload=bodyless;/;workload=small;}"
  local loadgen_bad_m="${loadgen_line/ m=8 concurrency=8/ m=4 concurrency=8}"
  loadgen_bad_m="${loadgen_bad_m/;max_streams=8/;max_streams=4}"
  neg_names+=(tail-missing tail-reordered tail-extra suffix-misplaced-h2bp total-wall-bad-decimal \
    window-cpu-bad-decimal pre-window-bad-decimal total-cpu-bad-decimal client-cpu-mismatch \
    bad-process-model bad-role bad-server-construction bad-server-workload bad-server-max-streams \
    bad-server-cpu-construction matched-against-mismatch bad-diagnostic-reason wrong-match-class \
    bad-cpu-construction-field loadgen-bad-workload loadgen-bad-m loadgen-bad-class \
    loadgen-bad-process-model loadgen-bad-role loadgen-bad-construction loadgen-bad-harness \
    loadgen-bad-observation wrapper-shape-to-harness)
  neg_lines+=(
    "$(printf '%s\n' "$anchor_line" | drop_syn_key_token total_wall_s)"
    "${anchor_line/ total_wall_s=0.500 window_cpu_s=0.100/ window_cpu_s=0.100 total_wall_s=0.500}"
    "$anchor_line bogus=1"
    "$bp_h2_suffix_before_tail"
    "${anchor_line/ total_wall_s=0.500/ total_wall_s=0.5}"
    "${anchor_line/ window_cpu_s=0.100/ window_cpu_s=0.1}"
    "${anchor_line/ pre_window_cpu_s=0.000/ pre_window_cpu_s=0.00}"
    "${anchor_line/ total_cpu_s=0.100/ total_cpu_s=abc}"
    "${anchor_line/ window_cpu_s=0.100/ window_cpu_s=0.200}"
    "${anchor_line/ client_process_model=single-process-event-loop/ client_process_model=bogus}"
    "${anchor_line/ client_role=client-vs-anchor/ client_role=bogus}"
    "${anchor_line/ server_construction=anchor-hyper/ server_construction=bogus}"
    "${anchor_line/;workload=bodyless;/;workload=small;}"
    "${anchor_line/;max_streams=0/;max_streams=1}"
    "${anchor_line/ server_cpu_construction=peer-proc-tree-invocation/ server_cpu_construction=bogus}"
    "${matched_line/server_workers=2/server_workers=3}"
    "${matched_line/ diagnostic_reason=none/ diagnostic_reason=concurrency-not-matched}"
    "${matched_line/ match_class=matched-reference/ match_class=diagnostic-only}"
    "${anchor_line/ cpu_construction=client-window-self/ cpu_construction=bogus}"
    "$loadgen_bad_workload"
    "$loadgen_bad_m"
    "${loadgen_line/ match_class=ceiling-reference/ match_class=matched-reference}"
    "${loadgen_line/ client_process_model=h2load-process/ client_process_model=bogus}"
    "${loadgen_line/ client_role=loadgen-anchor-server-ceiling/ client_role=client-vs-anchor}"
    "${loadgen_line/ declared_construction=h2load-anchor-server-ceiling-h2/ declared_construction=h2load-anchor-server-ceiling-h1}"
    "${loadgen_line/ source_harness=h2load/ source_harness=anchor-hyper-client}"
    "${loadgen_line/ observation_window=peer-active/ observation_window=client-run}"
    "$wrapper_line"
  )
  neg_frags+=(
    "expected 58 or 60 tokens"
    "expected total_wall_s"
    "expected 58 or 60 tokens"
    "expected total_wall_s"
    "total_wall_s not three decimals"
    "window_cpu_s not three decimals"
    "pre_window_cpu_s not three decimals"
    "total_cpu_s not three decimals"
    "client_cpu_s=0.100 != window_cpu_s=0.200"
    "client_process_model="
    "client_role="
    "server_construction invalid"
    "server_construction workload="
    "server_construction max_streams="
    "server_cpu_construction="
    "classification expected"
    "classification expected"
    "classification expected"
    "cpu_construction invalid"
    "loadgen workload must be bodyless"
    "loadgen construction fields invalid"
    "loadgen classification invalid"
    "client_process_model="
    "client_role="
    "declared_construction="
    "source_harness="
    "observation_window="
    "expected 58 or 60 tokens"
  )
  for i in "${!neg_names[@]}"; do
    label="${neg_names[$i]}"
    line="${neg_lines[$i]}"
    # Verify the mutation actually changed the fixture so the detector is exercised.
    if [ "$line" = "$anchor_line" ] || [ "$line" = "$bp_h1_line" ] || [ "$line" = "$bp_h2_line" ] || [ "$line" = "$direct_line" ] || [ "$line" = "$std_line" ] || [ "$line" = "$cluster_agg_line" ] || [ "$line" = "$matched_line" ] || [ "$line" = "$loadgen_line" ]; then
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
  if ! parse_cscale_line "$direct_line"; then
    log_fail "synthetic direct raw setup: could not parse direct cscale row: $ERR"
  else
    CSC=()
    local ck
    for ck in "${CSCALE_KEYS[@]}"; do CSC[$ck]="${KV[$ck]}"; done
    local raw_dir="$syn_dir/raw-direct" rbase
    mkdir -p "$raw_dir"
    rbase="$raw_dir/ok"
    seed_syn_direct_raw "$rbase" "$direct_client_line" "$direct_timing_line"
    if ! validate_direct_leanin_raw_pair "$rbase"; then
      log_fail "synthetic direct raw pair positive: $ERR"
    fi

    rbase="$raw_dir/missing-client-out"
    seed_syn_direct_raw "$rbase" "$direct_client_line" "$direct_timing_line"
    rm -f "$rbase.client.out"
    if validate_direct_leanin_raw_pair "$rbase"; then
      log_fail "synthetic direct raw negative missing-client-out: accepted"
    elif [[ $ERR != *client.out* ]]; then
      log_fail "synthetic direct raw negative missing-client-out: unexpected error: $ERR"
    fi

    rbase="$raw_dir/unexpected-source-out"
    seed_syn_direct_raw "$rbase" "$direct_client_line" "$direct_timing_line"
    : >"$rbase.source.out"
    if validate_direct_leanin_raw_pair "$rbase"; then
      log_fail "synthetic direct raw negative unexpected-source-out: accepted"
    elif [[ $ERR != *unexpected*source.out* ]]; then
      log_fail "synthetic direct raw negative unexpected-source-out: unexpected error: $ERR"
    fi

    rbase="$raw_dir/source-dir"
    seed_syn_direct_raw "$rbase" "$direct_client_line" "$direct_timing_line"
    mkdir -p "$raw_dir/source/source-dir"
    if validate_direct_leanin_raw_pair "$rbase"; then
      log_fail "synthetic direct raw negative source-dir: accepted"
    elif [[ $ERR != *"source directory"* ]]; then
      log_fail "synthetic direct raw negative source-dir: unexpected error: $ERR"
    fi

    rbase="$raw_dir/reordered-client"
    seed_syn_direct_raw "$rbase" "$direct_client_line" "$direct_timing_line"
    printf '%s\n' "${direct_client_line/ client=leanin mode=timing/ mode=timing client=leanin}" >"$rbase.client.out"
    if validate_direct_leanin_raw_pair "$rbase"; then
      log_fail "synthetic direct raw negative reordered-client: accepted"
    elif [[ $ERR != *position* ]]; then
      log_fail "synthetic direct raw negative reordered-client: unexpected error: $ERR"
    fi

    rbase="$raw_dir/requests-relation"
    seed_syn_direct_raw "$rbase" "$direct_client_line" "$direct_timing_line"
    printf '%s\n' "${direct_client_line/ requests=100 / requests=99 }" >"$rbase.client.out"
    if validate_direct_leanin_raw_pair "$rbase"; then
      log_fail "synthetic direct raw negative requests-relation: accepted"
    elif [[ $ERR != *requests* ]]; then
      log_fail "synthetic direct raw negative requests-relation: unexpected error: $ERR"
    fi

    rbase="$raw_dir/timing-binding"
    seed_syn_direct_raw "$rbase" "$direct_client_line" "$direct_timing_line"
    printf '%s\n' "${direct_timing_line/ peer_port=12345 / peer_port=12346 }" >"$rbase.row"
    if validate_direct_leanin_raw_pair "$rbase"; then
      log_fail "synthetic direct raw negative timing-binding: accepted"
    elif [[ $ERR != *peer_port* ]]; then
      log_fail "synthetic direct raw negative timing-binding: unexpected error: $ERR"
    fi

    rbase="$raw_dir/mismatch-row-client"
    seed_syn_direct_raw "$rbase" "$direct_client_line" "$direct_timing_line"
    printf '%s\n' "${direct_timing_line/ wall_s=0.400 / wall_s=0.401 }" >"$rbase.row"
    if validate_direct_leanin_raw_pair "$rbase"; then
      log_fail "synthetic direct raw negative mismatch-row-client: accepted"
    elif [[ $ERR != *wall_s* ]]; then
      log_fail "synthetic direct raw negative mismatch-row-client: unexpected error: $ERR"
    fi

    rbase="$raw_dir/tail-binding"
    seed_syn_direct_raw "$rbase" "$direct_client_line" "$direct_timing_line"
    printf '%s\n' "${direct_timing_line/ total_wall_s=0.500 / total_wall_s=0.501 }" >"$rbase.row"
    if validate_direct_leanin_raw_pair "$rbase"; then
      log_fail "synthetic direct raw negative tail-binding: accepted"
    elif [[ $ERR != *total_wall_s* ]]; then
      log_fail "synthetic direct raw negative tail-binding: unexpected error: $ERR"
    fi

    local tail_keys=(total_wall_s max_ns sampler_kind sampler_buckets task_count lane_loops)
    local tail_tokens="" tk
    for tk in "${tail_keys[@]}"; do
      tail_tokens+=" $(extract_syn_key_token "$direct_timing_line" "$tk")"
    done
    local -a cinv_neg_names=() cinv_neg_lines=() cinv_neg_frags=() cinv_neg_kinds=()
    cinv_neg_names+=(wrong-sampler-kind buckets-513 buckets-zero total-wall-short total-wall-text \
      max-ns-negative max-ns-text max-ns-lt-p99 task-count-zero task-count-text \
      lane-loops-dash lane-loops-colon lane-loops-sum reorder-tail extra-tail-token)
    cinv_neg_kinds+=(client client client client client client client client client client \
      client client client client client)
    cinv_neg_lines+=(
      "${direct_client_line/ sampler_kind=bounded-log-histogram / sampler_kind=array }"
      "${direct_client_line/ sampler_buckets=514 / sampler_buckets=513 }"
      "${direct_client_line/ sampler_buckets=514 / sampler_buckets=0 }"
      "${direct_client_line/ total_wall_s=0.500 / total_wall_s=0.5 }"
      "${direct_client_line/ total_wall_s=0.500 / total_wall_s=abc }"
      "${direct_client_line/ max_ns=3000 / max_ns=-1 }"
      "${direct_client_line/ max_ns=3000 / max_ns=abc }"
      "${direct_client_line/ p99_ns=2000 / p99_ns=9000 }"
      "${direct_client_line/ task_count=1 / task_count=0 }"
      "${direct_client_line/ task_count=1 / task_count=abc }"
      "${direct_client_line/ lane_loops=0:1/ lane_loops=0-1}"
      "${direct_client_line/ lane_loops=0:1/ lane_loops=0:}"
      "${direct_client_line/ lane_loops=0:1/ lane_loops=0:2}"
      "${direct_client_line/ sampler_kind=bounded-log-histogram sampler_buckets=514 / sampler_buckets=514 sampler_kind=bounded-log-histogram }"
      "$direct_client_line sampler_buckets=514"
    )
    cinv_neg_frags+=(sampler_kind "expected 514" "sampler_buckets not positive" total_wall_s total_wall_s \
      max_ns max_ns "max_ns < p99_ns" task_count task_count lane_loops lane_loops \
      "lane_loops loop sum" position "expected 45 tokens")
    local missing_key
    for missing_key in "${tail_keys[@]}"; do
      cinv_neg_names+=("missing-${missing_key}")
      cinv_neg_kinds+=(client)
      cinv_neg_lines+=("$(printf '%s\n' "$direct_client_line" | drop_syn_key_token "$missing_key")")
      cinv_neg_frags+=("expected 45 tokens")
    done
    local timing_without_tail timing_tail_moved
    timing_without_tail="$(printf '%s\n' "$direct_timing_line" | drop_syn_key_token total_wall_s)"
    for tk in max_ns sampler_kind sampler_buckets task_count lane_loops; do
      timing_without_tail="$(printf '%s\n' "$timing_without_tail" | drop_syn_key_token "$tk")"
    done
    timing_tail_moved="$timing_without_tail$tail_tokens"
    cinv_neg_names+=(timing-missing-task-count timing-tail-after-pinning timing-max-ns-lt-p99 timing-extra-tail)
    cinv_neg_kinds+=(timing timing timing timing)
    cinv_neg_lines+=(
      "$(printf '%s\n' "$direct_timing_line" | drop_syn_key_token task_count)"
      "$timing_tail_moved"
      "${direct_timing_line/ max_ns=3000 / max_ns=1000 }"
      "$direct_timing_line sampler_buckets=514"
    )
    cinv_neg_frags+=("expected 51 tokens" total_wall_s "max_ns < p99_ns" "expected 51 tokens")
    local ni negline negkind negfrag
    for ni in "${!cinv_neg_names[@]}"; do
      label="${cinv_neg_names[$ni]}"
      negline="${cinv_neg_lines[$ni]}"
      negkind="${cinv_neg_kinds[$ni]}"
      negfrag="${cinv_neg_frags[$ni]}"
      if [ "$negline" = "$direct_client_line" ] || [ "$negline" = "$direct_timing_line" ]; then
        log_fail "synthetic cinv negative $label: fixture mutation did not apply"
        continue
      fi
      if [ "$negkind" = client ]; then
        if validate_cinv_client_line "$negline"; then
          log_fail "synthetic cinv negative $label: invalid client row was accepted"
        elif [[ $ERR != *"$negfrag"* ]]; then
          log_fail "synthetic cinv negative $label: rejected with unexpected error: $ERR"
        fi
      else
        if validate_cinv_timing_line "$negline"; then
          log_fail "synthetic cinv negative $label: invalid timing row was accepted"
        elif [[ $ERR != *"$negfrag"* ]]; then
          log_fail "synthetic cinv negative $label: rejected with unexpected error: $ERR"
        fi
      fi
    done
    # Restore CSC after the direct row was parsed for the positive pair.
    parse_cscale_line "$direct_line" || log_fail "synthetic direct raw setup: lost direct cscale row: $ERR"
    phase_done "$before" "synthetic cinv appended-field negative controls: ${#cinv_neg_names[@]} malformed/missing/reordered/relation rows rejected"
  fi
  phase_done "$before" "synthetic direct LeanIn raw controls: valid pair accepted; missing/extra files, token order, relation and binding negatives rejected"

  before=$fail
  local cl_names=(agg-completed-sum agg-connections-sum agg-concurrency-sum agg-wall-not-max agg-req-sum agg-weighted-p50 agg-weighted-p99 child-slot-order child-handshake-cold child-status-failed child-missing-key child-observed-order)
  local cl_aggs=() cl_children=() cl_frags=()
  local c_slot_swapped child_failed child_missing child_obs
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

  # LeanIn scratch manifest shape controls: positive fixture derived from the
  # pinned adapter entry accepted; missing-entry and wrong-dir fixtures rejected
  # with named diagnostics.
  before=$fail
  run_leanin_manifest_controls
  phase_done "$before" "synthetic LeanIn manifest controls: pinned inherited «leanin-core» entry accepted; missing-entry and wrong-dir fixtures rejected with named diagnostics"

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
    '--measure-seconds' '--no-build' '--execution' 'cscale-meta' 'cscale' 'cscale-child' \
    'client-scaling-leanin-driver' 'bench/results/client-scaling/native-build/leanin' \
    '.lake/cscale-provenance' '.lake/build/bin/cscale_leanin_driver' \
    '--no-build direct native rows require matching provenance' \
    'executable binary' 'materialized dependencies' \
    'refuse before --out creation/peer start' '--matrix' 'matched' 'h2load' \
    'matched-reference' 'diagnostic-only' 'ceiling-reference' \
    'loadgen-anchor-server-ceiling' 'cpu_quota_source' 'matrix_profile' \
    'matched_construction' 'server_construction' 'matched_against' \
    'diagnostic_reason' 'client_process_model' 'client_role'; do
    if ! grep -Fq -- "$tok" "$LAST_STDOUT"; then log_fail "help scaling: missing token $tok"; fi
  done
  if grep -Fq 'PORT ' "$LAST_STDOUT"; then log_fail "help scaling: emitted PORT (started a peer)"; fi
  check_dir_empty "help scaling" "$rt" || true
  phase_done "$before" "help scaling: exit 0 with declared arms/workloads/options/schema, direct LeanIn backend/cache/no-build refusal advertisement, and no build or peer"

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
  if [ -e "$marker" ]; then
    before_existed=1
    log_fail "harness refusal out-whitespace: marker path already exists: $marker"
  fi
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

make_path_without_h2load() {
  local dst="$1"
  rm -rf "$dst"
  mkdir -p "$dst"
  local tool path
  for tool in bash env node lake lean git timeout mkfifo sed awk grep sort head tail tr \
    cut paste getconf nproc hostname date uname sleep mkdir rm cp mv cmp touch seq wc cat \
    mktemp find sha256sum taskset cargo rustc; do
    path="$(command -v "$tool" 2>/dev/null || true)"
    if [ -n "$path" ]; then ln -s "$path" "$dst/$tool"; fi
  done
}

run_refusal_checks() {
  local before
  before=$fail
  harness_refusal_case arm-unknown 'unknown arm entry: nope' --arm nope
  harness_refusal_case matrix-invalid '--matrix expects default or matched, got: bogus' --matrix bogus
  harness_refusal_case matched-arm-not-matched 'unknown matched arm entry: node-h1-cluster-c1' --matrix matched --arms node-h1-cluster-c1
  harness_refusal_case matched-workload 'matched matrix profile requires --workloads bodyless, got: small' --matrix matched --workloads small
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
  harness_refusal_case loadgen-workload 'loadgen arms support only --workload bodyless, got small' --arm loadgen-anchor-h1 --workload small
  harness_refusal_case loadgen-handshake '--handshake is not applicable to loadgen arms' --arm loadgen-anchor-h1 --handshake cold
  harness_refusal_case loadgen-maxconn 'loadgen construction fixes --max-connections default for protocol h1, got 1' --arm loadgen-anchor-h1 --max-connections 1
  harness_refusal_case loadgen-conc 'loadgen construction fixes --concurrency 8 for protocol h2, got 1' --arm loadgen-anchor-h2 --concurrency 1
  harness_refusal_case loadgen-m 'loadgen construction fixes --m 8 for protocol h2, got 1' --arm loadgen-anchor-h2 --m 1
  harness_refusal_case loadgen-pending 'loadgen rows report pending_limit equal to concurrency; --pending-limit 2 must equal 1 for protocol h1' --arm loadgen-anchor-h1 --pending-limit 2
  harness_refusal_case loadgen-connections 'loadgen construction fixes --connections 1 for protocol h1, got 2' --arm loadgen-anchor-h1 --connections 2
  local no_h2load_path="$tmp_dir/path-no-h2load" no_h2load_rt="$tmp_dir/ref-no-h2load"
  make_path_without_h2load "$no_h2load_path"
  mkdir -p "$no_h2load_rt"
  local no_h2load_rc=0
  env TMPDIR="$no_h2load_rt" PATH="$no_h2load_path" timeout --kill-after=2s 15s \
    "$BASH" bench/scripts/run-client-scaling.sh --arm loadgen-anchor-h1 --workload bodyless \
    --no-build --out "$no_h2load_rt/out" \
    >"$tmp_dir/ref-no-h2load.stdout" 2>"$tmp_dir/ref-no-h2load.stderr" || no_h2load_rc=$?
  if [ "$no_h2load_rc" -ne 1 ]; then
    log_fail "harness refusal no-h2load: exit $no_h2load_rc expected 1"
  fi
  if [ -s "$tmp_dir/ref-no-h2load.stdout" ]; then
    log_fail "harness refusal no-h2load: stdout not empty"
  fi
  local no_h2load_first
  no_h2load_first="$(sed -n '1p' "$tmp_dir/ref-no-h2load.stderr")"
  if [ "$no_h2load_first" != 'FAIL run-client-scaling: h2load not found (required for loadgen-anchor-h1/loadgen-anchor-h2 ceiling arms; run inside the dev shell)' ]; then
    log_fail "harness refusal no-h2load: stderr first line: $no_h2load_first"
  fi
  if [ -e "$no_h2load_rt/out" ]; then
    log_fail "harness refusal no-h2load: --out directory was created"
  fi
  check_dir_empty "harness refusal no-h2load" "$no_h2load_rt" || true
  phase_done "$before" "harness refusals: loadgen workload/handshake/fixed-construction and missing-h2load controlled PATH refused before work"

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
  if [ "$A_CLIENT" != node ] && [ "$A_CLIENT" != hyper ] && [ "$A_CLIENT" != h2load ]; then
    if [ "$is_bp_lean" -eq 1 ]; then exec_label=interpreted; else exec_label="$execopt"; fi
  fi
  local connections=1
  case "$A_CLIENT" in
  std) connections=1 ;;
  h2load) connections=1 ;;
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
  leanin) if [ "$workload" = backpressure ]; then harness=run-client-perf; else harness="client-scaling-leanin-driver"; fi ;;
  std) if [ "$workload" = backpressure ]; then harness=run-client-perf; else harness=run-client-investigation; fi ;;
  h2load) harness=h2load ;;
  esac
  if [ "$A_CLIENT" = h2load ]; then
    if [ "$proto" = h1 ]; then conc_val=1; else conc_val=8; fi
    pending="$conc_val"
  fi
  local p50agg=single
  if [ "$harness" = node-cluster-client ]; then p50agg=completed_weighted_mean; fi
  local cpu_construct=""
  case "$harness" in
  node-cluster-client) cpu_construct=client-window-child-sum ;;
  h2load) cpu_construct=loadgen-window-proc-tree ;;
  run-client-perf)
    if [ "$A_CLIENT" = std ]; then cpu_construct=std-invocation-proc-tree; else cpu_construct=client-window-self; fi
    ;;
  *) cpu_construct=client-window-self ;;
  esac
  local obs_source=proc-net-tcp obs_window=client-run
  case "$harness" in
  node-cluster-client)
    obs_source=node-cluster-client-proc
    obs_window=child-run
    ;;
  run-client-investigation | run-client-perf | client-scaling-leanin-driver | h2load) obs_window=peer-active ;;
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
  local exp_model=""
  case "$A_CLIENT:$A_RUNTIME" in
  leanin:leanin) exp_model=single-process-carrier-threads ;;
  std:std) exp_model=single-process-client-facade ;;
  node:single) exp_model=single-process-event-loop ;;
  node:multi-process) exp_model=multi-process-event-loops ;;
  hyper:single) exp_model=single-process-current-thread-runtime ;;
  hyper:multi) exp_model=single-process-multi-thread-tokio-runtime ;;
  h2load:h2load) exp_model=h2load-process ;;
  esac
  local exp_role=client-vs-anchor
  if [ "$A_CLIENT" = h2load ]; then exp_role=loadgen-anchor-server-ceiling; fi
  local exp_class="" exp_reason=""
  if [ "$A_CLIENT" = h2load ]; then
    exp_class=ceiling-reference
    exp_reason=loadgen-ceiling
  else
    local candidate=0 arm_candidate
    for arm_candidate in "${matched_arms[@]}"; do
      if [ "$arm_candidate" = "$arm" ]; then candidate=1; fi
    done
    local expected_m=1
    if [ "$proto" = h2 ]; then expected_m=8; fi
    if [ "$workload" = handshake ] && { [ "$row_hs" = cold ] || [ "$row_hs" = reuse ]; }; then
      exp_reason="handshake-${row_hs}"
    elif [ "$workload" != bodyless ]; then
      exp_reason=workload-not-bodyless
    elif [ "$row_hs" != none ]; then
      exp_reason="handshake-${row_hs}"
    else
      case "$arm" in
      lean-standalone | lean-originpool | std-standalone) exp_reason=non-distributed-client ;;
      node-h1-cluster-c1 | node-h2-cluster-c1) exp_reason=cluster-c1-duplicate-single ;;
      hyper-h1-single-c2 | hyper-h1-single-c4 | hyper-h1-single-c8 | \
        hyper-h2-single-c2 | hyper-h2-single-c4 | hyper-h2-single-c8)
        exp_reason=single-runtime-connections-sweep
        ;;
      esac
      if [ -z "$exp_reason" ]; then
        if [ "$connections" -ne "$A_WORKERS" ]; then
          exp_reason=connections-not-workers
        elif [ "$conc_val" -ne 8 ]; then
          exp_reason=concurrency-not-matched
        elif [ "$m" -ne "$expected_m" ]; then
          exp_reason=m-not-matched
        elif [ "$maxc" != default ]; then
          exp_reason=max-connections-not-default
        elif [ "$candidate" -ne 1 ]; then
          exp_reason=arm-not-matched
        elif [ "$A_CLIENT" = node ] && [ "$A_RUNTIME" = multi-process ] && [ "$A_PROCESSES" -ne "$A_WORKERS" ]; then
          exp_reason=arm-not-matched
        fi
      fi
    fi
    if [ -z "$exp_reason" ]; then
      exp_class=matched-reference
      exp_reason=none
    else
      exp_class=diagnostic-only
    fi
  fi
  printf '%s\n' "$arm|$proto|$workload|$A_CLIENT|$A_RUNTIME|$A_WORKERS|$A_WORKERS|$A_PROCESSES|$A_CLIENTS|$connections|$maxc|$m|$conc_val|$pending|$row_hs|$sched_hs|$exec_label|$p50agg|$cpu_construct|$decl|$obs_source|$obs_window|$duplex|$bp|$harness|$mc|$conc|$exp_model|$exp_role|peer-proc-tree-invocation|$exp_class|$exp_reason"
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
  # ${11} server_cpus, ${12} client_cpus, ${13} pinning, ${14} observation_interval_ms,
  # ${15} matrix_profile (default default)
  local label="$1" stdout="$2" out_abs="$3" rounds="$4" warmup="$5" measure="$6"
  local arms_csv="$7" workloads_csv="$8" protocols_csv="$9" execution="${10}"
  local server_cpus_exp="${11}" client_cpus_exp="${12}" pinning_exp="${13}" obs_ms="${14}"
  local matrix_exp="${15:-default}"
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
    meta_expect "$label" matrix_profile "$matrix_exp"
    local exp_matched_construction=none
    if [ "$matrix_exp" = matched ]; then
      exp_matched_construction="concurrency=8;connections=workers;workload=bodyless;server=anchor-hyper;roles=client-vs-anchor+loadgen-anchor-server-ceiling"
    fi
    meta_expect "$label" matched_construction "$exp_matched_construction"
    # metadata.txt checks
    local mf="$out_abs/metadata.txt"
    if [ ! -s "$mf" ]; then
      log_fail "$label metadata: $mf missing or empty"
    else
      local head56="$tmp_dir/$label.metadata.head"
      head -n 56 "$mf" >"$head56"
      if ! cmp -s "$head56" "$meta_file"; then
        log_fail "$label metadata: first 56 lines do not equal stdout cscale-meta lines"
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
  phase_done "$before" "$label meta+metadata: 56-key fixed order, values, and metadata.txt sections"
}

check_legacy_cperf_raw_row() {
  # $1 file, $2 expected client, $3 expected runtime (or empty for either)
  local file="$1" exp_client="$2" exp_runtime="$3"
  local -a lines=() toks=()
  mapfile -t lines <"$file" || {
    ERR="could not read $file"
    return 1
  }
  if [ "${#lines[@]}" -ne 1 ]; then
    ERR="$file expected exactly 1 line, got ${#lines[@]}"
    return 1
  fi
  local line="${lines[0]}"
  if [[ $line != cperf-client\ * ]]; then
    ERR="$file missing cperf-client prefix"
    return 1
  fi
  read -r -a toks <<<"$line"
  if [ "${toks[*]}" != "$line" ]; then
    ERR="$file irregular whitespace"
    return 1
  fi
  local -a keys=(client protocol workload runtime workers declared_workers connections
    max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s completed
    failed busy req_s p50_ns p99_ns)
  if [ "${#toks[@]}" -ne 22 ]; then
    ERR="$file expected 22 tokens, got ${#toks[@]}"
    return 1
  fi
  local -A V=()
  local i key token val
  for ((i = 0; i < ${#keys[@]}; i++)); do
    key="${keys[$i]}"
    token="${toks[$((i + 1))]}"
    if [[ $token != "$key="* ]]; then
      ERR="$file token $((i + 2)) expected $key=<value>, got $token"
      return 1
    fi
    val="${token#"$key="}"
    if [ -z "$val" ]; then
      ERR="$file empty $key"
      return 1
    fi
    V[$key]="$val"
  done
  if [ "${V[client]}" != "$exp_client" ]; then
    ERR="$file client=${V[client]} expected $exp_client"
    return 1
  fi
  if [ -n "$exp_runtime" ] && [ "${V[runtime]}" != "$exp_runtime" ]; then
    ERR="$file runtime=${V[runtime]} expected $exp_runtime"
    return 1
  fi
  if ! is_pos_uint "${V[completed]}"; then
    ERR="$file completed must be > 0: ${V[completed]}"
    return 1
  fi
  if [ "${V[failed]}" != 0 ] || [ "${V[busy]}" != 0 ]; then
    ERR="$file failed/busy must be 0: ${V[failed]}/${V[busy]}"
    return 1
  fi
  if [ "${V[p50_ns]}" -gt "${V[p99_ns]}" ]; then
    ERR="$file p50_ns > p99_ns"
    return 1
  fi
  return 0
}

check_cperf_delegated_raw_row() {
  # $1 file, $2 protocol
  local file="$1" proto="$2"
  local -a lines=() toks=()
  mapfile -t lines <"$file" || {
    ERR="could not read $file"
    return 1
  }
  if [ "${#lines[@]}" -ne 1 ]; then
    ERR="$file expected exactly 1 line, got ${#lines[@]}"
    return 1
  fi
  local line="${lines[0]}"
  if [[ $line != cperf\ * ]]; then
    ERR="$file missing cperf prefix"
    return 1
  fi
  read -r -a toks <<<"$line"
  if [ "${toks[*]}" != "$line" ]; then
    ERR="$file irregular whitespace"
    return 1
  fi
  local -a keys=("${CPERF_KEYS[@]}")
  local expected=41
  if [ "$proto" = h2 ]; then
    keys+=(backpressure_prefix_bytes backpressure_cancel)
    expected=43
  fi
  if [ "${#toks[@]}" -ne "$((expected))" ]; then
    ERR="$file expected $expected tokens, got ${#toks[@]}"
    return 1
  fi
  if [ "${toks[0]}" != cperf ]; then
    ERR="$file expected prefix cperf, got ${toks[0]}"
    return 1
  fi
  local -A V=()
  local i key token val
  for ((i = 0; i < ${#keys[@]}; i++)); do
    key="${keys[$i]}"
    token="${toks[$((i + 1))]}"
    if [[ $token != "$key="* ]]; then
      ERR="$file token $((i + 2)) expected $key=<value>, got $token"
      return 1
    fi
    val="${token#"$key="}"
    if [ -z "$val" ]; then
      ERR="$file empty $key"
      return 1
    fi
    V[$key]="$val"
  done
  if [ "$proto" = h2 ]; then
    if [ "${V[backpressure_prefix_bytes]}" != 98304 ] || [ "${V[backpressure_cancel]}" != true ]; then
      ERR="$file h2 backpressure suffix values invalid"
      return 1
    fi
  fi
  if ! is_pos_uint "${V[completed]}"; then
    ERR="$file completed must be > 0: ${V[completed]}"
    return 1
  fi
  if [ "${V[failed]}" != 0 ] || [ "${V[busy]}" != 0 ]; then
    ERR="$file failed/busy must be 0: ${V[failed]}/${V[busy]}"
    return 1
  fi
  if [ "${V[p50_ns]}" -gt "${V[p99_ns]}" ]; then
    ERR="$file p50_ns > p99_ns"
    return 1
  fi
  return 0
}

check_raw_files() {
  # $1 label, $2 base path (without suffix), $3 source_harness, $4 aggregate row line (cluster only or empty),
  # $5 peer_port, $6 child lines file path (cluster only or empty)
  local label="$1" base="$2" harness="$3" agg_line="$4" peer_port="$5" child_file="$6"
  local ok=0
  for ext in row peer.out peer.err; do
    if [ ! -f "$base.$ext" ]; then
      log_fail "$label raw: missing $base.$ext"
      ok=1
    fi
  done
  if [ ! -s "$base.row" ]; then
    log_fail "$label raw: $base.row empty"
    ok=1
  fi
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
    if [ "$first_tok" != cperf-client ]; then
      log_fail "$label raw: anchor .row first token $first_tok expected cperf-client"
      ok=1
    fi
    local exp_client_raw=node exp_runtime_raw=single
    if [ "$harness" = anchor-hyper-client ]; then
      exp_client_raw=hyper
      exp_runtime_raw=""
    fi
    if ! check_legacy_cperf_raw_row "$base.row" "$exp_client_raw" "$exp_runtime_raw"; then
      log_fail "$label raw: $ERR"
      ok=1
    fi
    if [ ! -s "$base.client.out" ]; then
      log_fail "$label raw: $base.client.out missing or empty"
      ok=1
    fi
    if [ ! -f "$base.client.err" ]; then
      log_fail "$label raw: missing $base.client.err"
      ok=1
    fi
    if [ ! -s "$base.connections.samples" ]; then
      log_fail "$label raw: $base.connections.samples missing or empty"
      ok=1
    fi
    ;;
  client-scaling-leanin-driver)
    if [ "$first_tok" != cinv-timing ]; then
      log_fail "$label raw: direct LeanIn .row first token $first_tok expected cinv-timing"
      ok=1
    fi
    if ! validate_direct_raw_presence "$base"; then
      log_fail "$label raw: $ERR"
      ok=1
    fi
    ;;
  run-client-investigation | run-client-perf)
    if [ "$harness" = run-client-investigation ] && [ "$first_tok" != cinv-timing ]; then
      log_fail "$label raw: delegated timing .row first token $first_tok expected cinv-timing"
      ok=1
    fi
    if [ "$harness" = run-client-perf ]; then
      if [ "$first_tok" != cperf ]; then
        log_fail "$label raw: delegated backpressure .row first token $first_tok expected cperf"
        ok=1
      elif ! check_cperf_delegated_raw_row "$base.row" "${KV[protocol]:-}"; then
        log_fail "$label raw: $ERR"
        ok=1
      fi
    fi
    if [ ! -s "$base.source.out" ]; then
      log_fail "$label raw: $base.source.out missing or empty"
      ok=1
    fi
    if [ ! -f "$base.source.err" ]; then
      log_fail "$label raw: missing $base.source.err"
      ok=1
    fi
    if [ ! -s "$base.connections.samples" ]; then
      log_fail "$label raw: $base.connections.samples missing or empty"
      ok=1
    fi
    local row_base="${base##*/}"
    local srcdir
    srcdir="$(dirname "$base")/source/$row_base"
    if [ ! -d "$srcdir" ]; then
      log_fail "$label raw: missing delegated source directory $srcdir"
      ok=1
    else
      local nfiles
      nfiles="$(find "$srcdir" -type f 2>/dev/null | wc -l | tr -d ' ')"
      if [ "$nfiles" -lt 1 ]; then
        log_fail "$label raw: delegated source directory empty: $srcdir"
        ok=1
      fi
    fi
    ;;
  h2load)
    if [ "$first_tok" != cperf-client ]; then
      log_fail "$label raw: loadgen .row first token $first_tok expected cperf-client"
      ok=1
    fi
    if ! check_legacy_cperf_raw_row "$base.row" h2load h2load; then
      log_fail "$label raw: $ERR"
      ok=1
    fi
    if [ ! -s "$base.client.out" ]; then
      log_fail "$label raw: $base.client.out missing or empty"
      ok=1
    fi
    if [ ! -f "$base.client.err" ]; then
      log_fail "$label raw: missing $base.client.err"
      ok=1
    fi
    if [ ! -s "$base.connections.samples" ]; then
      log_fail "$label raw: $base.connections.samples missing or empty"
      ok=1
    fi
    ;;
  node-cluster-client)
    if [ "$first_tok" != cscale ]; then
      log_fail "$label raw: cluster .row first token $first_tok expected cscale"
      ok=1
    fi
    if [ -s "$base.row" ]; then
      local wrapper_row_line
      wrapper_row_line="$(sed -n '1p' "$base.row")"
      if ! parse_wrapper_cscale_line "$wrapper_row_line"; then
        log_fail "$label raw: cluster wrapper .row invalid: $ERR"
        ok=1
      fi
    fi
    if [ ! -s "$base.children.row" ]; then
      log_fail "$label raw: $base.children.row missing or empty"
      ok=1
    fi
    if [ ! -s "$base.source.out" ]; then
      log_fail "$label raw: $base.source.out missing or empty"
      ok=1
    fi
    if [ ! -f "$base.source.err" ]; then
      log_fail "$label raw: missing $base.source.err"
      ok=1
    fi
    if [ ! -s "$base.pidfile" ]; then
      log_fail "$label raw: $base.pidfile missing or empty"
      ok=1
    fi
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

check_direct_leanin_raw() {
  local label="$1" base="$2"
  if ! validate_direct_leanin_raw_pair "$base"; then
    log_fail "$label raw direct LeanIn: $ERR"
    return 1
  fi
  return 0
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
      if ! validate_cscale_semantics 0 0; then
        log_fail "$label row round $round seq $seq $arm: $ERR"
        row_errs=1
      fi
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
      # 21 obs_window 22 duplex 23 bp 24 harness 25 mc 26 conc 27 process_model 28 role
      # 29 server_cpu_construction 30 match_class 31 diagnostic_reason
      local exp_base="round${round}-s${seq}-${exp_fields[0]}-${exp_fields[1]}-${exp_fields[2]}-mc${exp_fields[10]}-m${exp_fields[11]}-c${exp_fields[12]}-${exp_fields[15]}"
      local base_path="$out_abs/$exp_base"
      local exp_path="$base_path.row"
      local exp_server_const="" peer_srv_runtime="" peer_srv_workers="" peer_srv_decl=""
      local peer_srv_line="" peer_srv_a="" peer_srv_b="" peer_srv_c="" peer_srv_d=""
      local peer_srv_wl="${exp_fields[2]}"
      if [ "$peer_srv_wl" = handshake ]; then peer_srv_wl=bodyless; fi
      local peer_max_streams=0
      if [ "${exp_fields[1]}" = h2 ]; then peer_max_streams="${exp_fields[11]}"; fi
      if [ -f "$base_path.peer.out" ]; then
        peer_srv_line="$(sed -n '/^serve-server /{p;q;}' "$base_path.peer.out" 2>/dev/null)"
      fi
      read -r peer_srv_a peer_srv_b peer_srv_c peer_srv_d <<<"$peer_srv_line"
      if [ "$peer_srv_a" = serve-server ] && [[ $peer_srv_b == runtime=* ]] &&
        [[ $peer_srv_c == workers=* ]] && [[ $peer_srv_d == declared_workers=* ]]; then
        peer_srv_runtime="${peer_srv_b#runtime=}"
        peer_srv_workers="${peer_srv_c#workers=}"
        peer_srv_decl="${peer_srv_d#declared_workers=}"
        exp_server_const="anchor-hyper;runtime=$peer_srv_runtime;workers=$peer_srv_workers;declared_workers=$peer_srv_decl;workload=$peer_srv_wl;max_streams=$peer_max_streams"
      fi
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
        "client_process_model:${exp_fields[27]}" "client_role:${exp_fields[28]}"
        "server_cpu_construction:${exp_fields[29]}" "match_class:${exp_fields[30]}"
        "diagnostic_reason:${exp_fields[31]}"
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
      if [ "${RV[round]}" != "$round" ]; then
        log_fail "$label row round $round seq $seq: round field ${RV[round]}"
        row_errs=1
      fi
      if [ "${RV[pinning]}" != "$pinning_exp" ]; then
        log_fail "$label row round $round seq $seq: pinning=${RV[pinning]} expected $pinning_exp"
        row_errs=1
      fi
      if [ "${RV[warmup_s]}" != "$warmup3" ]; then
        log_fail "$label row round $round seq $seq: warmup_s=${RV[warmup_s]} expected $warmup3"
        row_errs=1
      fi
      if [ "${RV[measure_s]}" != "$measure3" ]; then
        log_fail "$label row round $round seq $seq: measure_s=${RV[measure_s]} expected $measure3"
        row_errs=1
      fi
      if [ "${RV[source_row]}" != "$exp_path" ]; then
        log_fail "$label row round $round seq $seq: source_row=${RV[source_row]} expected $exp_path"
        row_errs=1
      fi
      if [ -z "$exp_server_const" ]; then
        log_fail "$label row round $round seq $seq: peer serve-server line missing in $base_path.peer.out"
        row_errs=1
      else
        if [ "${RV[server_construction]:-}" != "$exp_server_const" ]; then
          log_fail "$label row round $round seq $seq: server_construction=${RV[server_construction]:-} expected $exp_server_const"
          row_errs=1
        fi
        local exp_against=none
        if [ "${exp_fields[30]}" = ceiling-reference ]; then
          exp_against="server=anchor-hyper;workload=bodyless;protocol=${exp_fields[1]};connections=1;m=${exp_fields[11]}"
        elif [ "${exp_fields[30]}" = matched-reference ]; then
          exp_against="workers=${exp_fields[5]};connections=${exp_fields[9]};protocol=${exp_fields[1]};m=${exp_fields[11]};concurrency=8;workload=bodyless;server=anchor-hyper;server_runtime=$peer_srv_runtime;server_workers=$peer_srv_workers"
        fi
        if [ "${RV[matched_against]:-}" != "$exp_against" ]; then
          log_fail "$label row round $round seq $seq: matched_against=${RV[matched_against]:-} expected $exp_against"
          row_errs=1
        fi
      fi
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
            local pi pslot ppid cslot cpid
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
      if [ "${exp_fields[24]}" = client-scaling-leanin-driver ]; then
        CSC=()
        local ck_direct
        for ck_direct in "${CSCALE_KEYS[@]}"; do CSC[$ck_direct]="${RV[$ck_direct]}"; done
        if ! check_direct_leanin_raw "$label round $round seq $seq $arm" "$base_path"; then
          row_errs=1
        fi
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

git_clean() {
  env -u GIT_DIR -u GIT_WORK_TREE -u GIT_INDEX_FILE -u GIT_OBJECT_DIRECTORY \
    -u GIT_ALTERNATE_OBJECT_DIRECTORIES -u GIT_COMMON_DIR git "$@"
}

hide_native_cache() {
  if [ -e "$NATIVE_CACHE_DIR" ]; then
    local hold="${NATIVE_CACHE_DIR}.contract-hold.$$"
    if [ -e "$hold" ]; then
      log_fail "cache hide: hold path already exists: $hold"
      return 1
    fi
    if ! mv -- "$NATIVE_CACHE_DIR" "$hold"; then
      log_fail "cache hide: could not move $NATIVE_CACHE_DIR to $hold"
      return 1
    fi
    CACHE_HIDDEN_HOLD="$hold"
  fi
  return 0
}

restore_hidden_cache() {
  local hold="${CACHE_HIDDEN_HOLD:-}"
  if [ -z "$hold" ]; then
    if [ -e "$NATIVE_CACHE_DIR" ]; then
      log_fail "cache restore: no held cache but $NATIVE_CACHE_DIR exists"
    fi
    return 0
  fi
  if [ -e "$NATIVE_CACHE_DIR" ]; then
    local aside="$tmp_dir/cache-recreated.$$"
    rm -rf -- "$aside" 2>/dev/null || true
    if ! mv -- "$NATIVE_CACHE_DIR" "$aside"; then
      log_fail "cache restore: could not move recreated $NATIVE_CACHE_DIR aside"
      return 1
    fi
  fi
  if [ ! -e "$hold" ]; then
    log_fail "cache restore: held cache missing at $hold"
    CACHE_HIDDEN_HOLD=""
    return 1
  fi
  if ! mv -- "$hold" "$NATIVE_CACHE_DIR"; then
    log_fail "cache restore: could not restore $NATIVE_CACHE_DIR from $hold"
    return 1
  fi
  CACHE_HIDDEN_HOLD=""
  return 0
}

cache_refusal_case() {
  local label="$1"
  shift
  local rt="$tmp_dir/ref-cache-$label"
  mkdir -p "$rt"
  local out="$rt/out"
  local stdout="$tmp_dir/ref-cache-$label.stdout" stderr="$tmp_dir/ref-cache-$label.stderr"
  local rc=0
  env TMPDIR="$rt" timeout --kill-after=2s 60s bash bench/scripts/run-client-scaling.sh \
    --execution native --no-build --arms lean-client-n2 --protocols h1 --workloads bodyless \
    --warmup-seconds 0.1 --measure-seconds 0.3 --rounds 1 --out "$out" \
    >"$stdout" 2>"$stderr" || rc=$?
  if [ "$rc" -ne 1 ]; then
    log_fail "cache refusal $label: exit $rc expected 1"
  fi
  if [ -s "$stdout" ]; then
    log_fail "cache refusal $label: stdout not empty"
  fi
  local first
  first="$(sed -n '1p' "$stderr")"
  if [[ $first != "FAIL run-client-scaling: "* ]]; then
    log_fail "cache refusal $label: stderr first line lacks FAIL run-client-scaling prefix: $first"
  fi
  local frag
  for frag in "$@"; do
    if ! grep -Fq -- "$frag" "$stderr"; then
      log_fail "cache refusal $label: stderr lacks '$frag': $first"
    fi
  done
  if [ -e "$out" ]; then
    log_fail "cache refusal $label: --out directory was created"
  fi
  check_dir_empty "cache refusal $label" "$rt" || true
  check_env_processes_gone "cache refusal $label" "$rt" || true
}

run_native_direct_once() {
  local label="$1" tmo="$2" run_tmp="$3" out_dir="$4"
  shift 4
  mkdir -p "$run_tmp"
  run_harness_cmd "$label" "$tmo" "$run_tmp" \
    --execution native --arms lean-client-n2 --protocols h1 --workloads bodyless \
    --warmup-seconds 0.1 --measure-seconds 0.3 --rounds 1 "$@" --out "$out_dir"
  if [ "$LAST_RC" -ne 0 ]; then
    log_fail "$label: exit $LAST_RC"
    tail -n 10 "$LAST_STDERR" >&2 || true
  else
    verify_meta_block "$label" "$LAST_STDOUT" "$out_dir" 1 0.1 0.3 \
      lean-client-n2 bodyless h1 native none none none 50
    local native_specs=("lean-client-n2|h1|bodyless|default|unset|none")
    verify_run_rows "$label" "$LAST_STDOUT" "$out_dir" 1 0.100 0.300 native none "${native_specs[@]}"
  fi
  check_dir_empty "$label work dir" "$run_tmp" || true
  check_env_processes_gone "$label" "$run_tmp" || true
}

check_native_cache_shape() {
  local label="$1" file dep dir rev head status prov
  local before=$fail
  for file in Main.lean lakefile.lean lake-manifest.json lean-toolchain \
    .lake/cscale-provenance .lake/build/bin/cscale_leanin_driver; do
    if [ ! -e "$NATIVE_CACHE_DIR/$file" ]; then
      log_fail "$label cache: missing $NATIVE_CACHE_DIR/$file"
    fi
  done
  if [ -f "$NATIVE_CACHE_DIR/Main.lean" ] &&
    ! cmp -s bench/scripts/client-scaling-leanin-driver.lean "$NATIVE_CACHE_DIR/Main.lean"; then
    log_fail "$label cache: Main.lean is not byte-identical to bench/scripts/client-scaling-leanin-driver.lean"
  fi
  for file in lakefile.lean lake-manifest.json lean-toolchain; do
    if [ -f "$NATIVE_CACHE_DIR/$file" ] && [ ! -s "$NATIVE_CACHE_DIR/$file" ]; then
      log_fail "$label cache: $file empty"
    fi
  done
  if [ -f lean-toolchain ] && [ -f "$NATIVE_CACHE_DIR/lean-toolchain" ] &&
    ! cmp -s lean-toolchain "$NATIVE_CACHE_DIR/lean-toolchain"; then
    log_fail "$label cache: lean-toolchain does not match repository lean-toolchain"
  fi
  if [ -e "$NATIVE_BINARY_FILE" ] && [ ! -x "$NATIVE_BINARY_FILE" ]; then
    log_fail "$label cache: native driver binary not executable: $NATIVE_BINARY_FILE"
  fi
  if [ -f "$NATIVE_PROVENANCE_FILE" ]; then
    prov="$(tr -d '[:space:]' <"$NATIVE_PROVENANCE_FILE" 2>/dev/null || true)"
    if [[ ! $prov =~ ^[0-9a-f]{64}$ ]]; then
      log_fail "$label cache: provenance is not 64 lowercase hex digits: ${prov:-<empty>}"
    fi
  fi
  check_generated_leanin_manifest "$label cache" "$NATIVE_CACHE_DIR/lake-manifest.json"
  for dep in leanin sc_tls; do
    dir="$NATIVE_CACHE_DIR/.lake/packages/$dep"
    if [ ! -d "$dir" ]; then
      log_fail "$label cache: materialized dependency missing: $dir"
      continue
    fi
    rev="$(manifest_field packages/transport-leanin/lake-manifest.json "$dep" rev)"
    if [ -z "$rev" ]; then
      log_fail "$label cache: could not read manifest rev for $dep"
      continue
    fi
    head="$(git_clean -C "$dir" rev-parse HEAD 2>/dev/null || true)"
    if [ "$head" != "$rev" ]; then
      log_fail "$label cache: materialized dependency $dep HEAD ${head:-unreadable} does not match manifest rev $rev"
    fi
    status="$(git_clean -C "$dir" status --porcelain --untracked-files=no 2>/dev/null || true)"
    if [ -n "$status" ]; then
      log_fail "$label cache: materialized dependency $dep has modified tracked files: $status"
    fi
  done
  phase_done "$before" "$label cache shape: Main.lean identity, lake files, generated LeanIn manifest inherited «leanin-core» entry, cached leanin-core package file, executable, provenance and materialized dependency pins"
}

snapshot_native_cache_identity() {
  SNAP_PROV_SHA="$(sha256sum "$NATIVE_PROVENANCE_FILE" | awk '{print $1}')"
  SNAP_BIN_SHA="$(sha256sum "$NATIVE_BINARY_FILE" | awk '{print $1}')"
  SNAP_BIN_MTIME="$(stat -c '%y' "$NATIVE_BINARY_FILE")"
}

check_native_cache_identity() {
  local label="$1" prov now_bin_sha now_bin_mtime
  local before=$fail
  if [ ! -f "$NATIVE_PROVENANCE_FILE" ]; then
    log_fail "$label cache identity: provenance file missing"
  else
    prov="$(sha256sum "$NATIVE_PROVENANCE_FILE" | awk '{print $1}')"
    if [ "$prov" != "$SNAP_PROV_SHA" ]; then
      log_fail "$label cache identity: provenance content changed"
    fi
  fi
  if [ ! -x "$NATIVE_BINARY_FILE" ]; then
    log_fail "$label cache identity: binary missing or not executable"
  else
    now_bin_sha="$(sha256sum "$NATIVE_BINARY_FILE" | awk '{print $1}')"
    now_bin_mtime="$(stat -c '%y' "$NATIVE_BINARY_FILE")"
    if [ "$now_bin_sha" != "$SNAP_BIN_SHA" ]; then
      log_fail "$label cache identity: binary content changed"
    fi
    if [ "$now_bin_mtime" != "$SNAP_BIN_MTIME" ]; then
      log_fail "$label cache identity: binary executable mtime changed: $now_bin_mtime vs $SNAP_BIN_MTIME"
    fi
  fi
  phase_done "$before" "$label cache reuse: provenance/binary content and executable mtime unchanged"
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

# Heavy dry-run 2: direct LeanIn interpreted timing and delegated C2 std timing with
# CPU pinning, with the native scratch cache absent so no cache is required.
out_cinv="$tmp_dir/out-cinv"
run_cinv="$tmp_dir/tmp-cinv"
mkdir -p "$run_cinv"
before=$fail
pin_arg="$pin_cpu"
if [ -z "$pin_arg" ]; then pin_arg=0; fi
cinv_cache_present=0
cinv_prov_sha=""
cinv_bin_sha=""
cinv_bin_mtime=""
if [ -e "$NATIVE_CACHE_DIR" ]; then cinv_cache_present=1; fi
if [ -f "$NATIVE_PROVENANCE_FILE" ]; then
  cinv_prov_sha="$(sha256sum "$NATIVE_PROVENANCE_FILE" | awk '{print $1}')"
fi
if [ -x "$NATIVE_BINARY_FILE" ]; then
  cinv_bin_sha="$(sha256sum "$NATIVE_BINARY_FILE" | awk '{print $1}')"
  cinv_bin_mtime="$(stat -c '%y' "$NATIVE_BINARY_FILE")"
fi
hide_native_cache || true
run_harness_cmd cinv 600 "$run_cinv" \
  --arms lean-client-n1,lean-standalone,std-standalone --protocol h1 --workloads bodyless \
  --warmup-seconds 0.1 --measure-seconds 0.3 --execution interpreted --rounds 1 \
  --server-cpus "$pin_arg" --client-cpus "$pin_arg" --out "$out_cinv"
if [ "$LAST_RC" -ne 0 ]; then
  log_fail "interpreted timing dry-run: exit $LAST_RC"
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
if [ -e "$NATIVE_CACHE_DIR" ]; then
  log_fail "interpreted timing dry-run: native cache appeared at $NATIVE_CACHE_DIR (interpreted path must not require or create it)"
fi
restore_hidden_cache || true
if [ "$cinv_cache_present" -eq 1 ]; then
  if [ ! -d "$NATIVE_CACHE_DIR" ]; then
    log_fail "interpreted timing dry-run: original native cache not restored"
  else
    if [ -n "$cinv_prov_sha" ]; then
      now="$(sha256sum "$NATIVE_PROVENANCE_FILE" 2>/dev/null | awk '{print $1}')"
      [ "$now" = "$cinv_prov_sha" ] || log_fail "interpreted timing dry-run: restored provenance changed"
    fi
    if [ -n "$cinv_bin_sha" ]; then
      now_sha="$(sha256sum "$NATIVE_BINARY_FILE" 2>/dev/null | awk '{print $1}')"
      now_mtime="$(stat -c '%y' "$NATIVE_BINARY_FILE" 2>/dev/null || true)"
      [ "$now_sha" = "$cinv_bin_sha" ] || log_fail "interpreted timing dry-run: restored binary changed"
      [ "$now_mtime" = "$cinv_bin_mtime" ] || log_fail "interpreted timing dry-run: restored binary mtime changed"
    fi
  fi
fi
check_dir_empty "interpreted timing dry-run" "$run_cinv" || true
check_env_processes_gone "interpreted timing dry-run" "$run_cinv" || true
phase_done "$before" "interpreted timing dry-run: direct LeanIn driver + delegated C2 std rows, cpu pinning, raw sets, no native cache, cleanup"

# Heavy dry-run 3: direct native LeanIn timing, cache shape, build reuse and
# trap-restored --no-build provenance/binary/materialized-dependency refusals.
before=$fail
out_native1="$tmp_dir/out-native1"
run_native1="$tmp_dir/tmp-native1"
run_native_direct_once native1 900 "$run_native1" "$out_native1"
phase_done "$before" "native LeanIn dry-run: direct native row, raw files/source_harness, cache build/reuse, cleanup"

check_native_cache_shape native-initial

have_native_identity=0
if [ -f "$NATIVE_PROVENANCE_FILE" ] && [ -x "$NATIVE_BINARY_FILE" ]; then
  snapshot_native_cache_identity
  have_native_identity=1
else
  log_fail "native cache: provenance or executable binary missing before reuse controls"
fi

before=$fail
out_native2="$tmp_dir/out-native2"
run_native2="$tmp_dir/tmp-native2"
run_native_direct_once native2 300 "$run_native2" "$out_native2" --no-build
if [ "$have_native_identity" -eq 1 ]; then
  check_native_cache_identity native-no-build
fi
phase_done "$before" "native --no-build reuse: direct row green, cache provenance/binary/mtime unchanged"

before=$fail
out_native3="$tmp_dir/out-native3"
run_native3="$tmp_dir/tmp-native3"
run_native_direct_once native3 600 "$run_native3" "$out_native3"
if [ "$have_native_identity" -eq 1 ]; then
  check_native_cache_identity native-default-repeat
fi
phase_done "$before" "native default repeat: direct row green, cache provenance/binary/mtime unchanged"

# Refusal control 1: temporarily remove provenance, --no-build must refuse before
# --out/peer, then restore identical bytes/metadata and verify green.
before=$fail
if [ ! -f "$NATIVE_PROVENANCE_FILE" ]; then
  log_fail "provenance refusal control: native provenance file missing"
else
  prov_sha_before="$(sha256sum "$NATIVE_PROVENANCE_FILE" | awk '{print $1}')"
  prov_mtime_before="$(stat -c '%y' "$NATIVE_PROVENANCE_FILE")"
  prov_hold="$NATIVE_PROVENANCE_FILE.contract-hold.$$"
  if [ -e "$prov_hold" ]; then
    log_fail "provenance refusal control: hold path already exists: $prov_hold"
  elif mv -- "$NATIVE_PROVENANCE_FILE" "$prov_hold"; then
    PROVENANCE_HOLD="$prov_hold"
  else
    log_fail "provenance refusal control: could not move provenance to hold path"
  fi
  if [ -n "${PROVENANCE_HOLD:-}" ]; then
    cache_refusal_case provenance 'native driver provenance does not match' 'rerun without --no-build'
    if [ -e "$NATIVE_PROVENANCE_FILE" ]; then
      log_fail "provenance refusal control: refusal created a provenance file"
      rm -f -- "$NATIVE_PROVENANCE_FILE" || true
    fi
    if mv -- "$PROVENANCE_HOLD" "$NATIVE_PROVENANCE_FILE"; then
      PROVENANCE_HOLD=""
    else
      log_fail "provenance refusal control: failed to restore provenance"
    fi
  fi
  if [ -f "$NATIVE_PROVENANCE_FILE" ]; then
    prov_sha_after="$(sha256sum "$NATIVE_PROVENANCE_FILE" | awk '{print $1}')"
    prov_mtime_after="$(stat -c '%y' "$NATIVE_PROVENANCE_FILE")"
    [ "$prov_sha_after" = "$prov_sha_before" ] ||
      log_fail "provenance refusal control: restored bytes differ"
    [ "$prov_mtime_after" = "$prov_mtime_before" ] ||
      log_fail "provenance refusal control: restored mtime differs"
  else
    log_fail "provenance refusal control: provenance file not restored"
  fi
fi
phase_done "$before" "provenance refusal control: --no-build exits 1 before --out/peer with provenance diagnostic; original file restored"

before=$fail
out_prov_green="$tmp_dir/out-native-prov-green"
run_prov_green="$tmp_dir/tmp-native-prov-green"
run_native_direct_once native-prov-green 300 "$run_prov_green" "$out_prov_green" --no-build
phase_done "$before" "provenance refusal restore: --no-build direct row green after restoration"

# Refusal control 2: temporarily move the executable binary.
before=$fail
if [ ! -x "$NATIVE_BINARY_FILE" ]; then
  log_fail "binary refusal control: native binary missing before control"
else
  bin_sha_before="$(sha256sum "$NATIVE_BINARY_FILE" | awk '{print $1}')"
  bin_mtime_before="$(stat -c '%y' "$NATIVE_BINARY_FILE")"
  bin_hold="$NATIVE_BINARY_FILE.contract-hold.$$"
  if [ -e "$bin_hold" ]; then
    log_fail "binary refusal control: hold path already exists: $bin_hold"
  elif mv -- "$NATIVE_BINARY_FILE" "$bin_hold"; then
    BINARY_HOLD="$bin_hold"
  else
    log_fail "binary refusal control: could not move binary to hold path"
  fi
  if [ -n "${BINARY_HOLD:-}" ]; then
    cache_refusal_case binary-missing 'native driver binary missing' "$NATIVE_CACHE_DIR/.lake/build/bin/cscale_leanin_driver"
    if [ -e "$NATIVE_BINARY_FILE" ]; then
      log_fail "binary refusal control: refusal created a binary"
      rm -f -- "$NATIVE_BINARY_FILE" || true
    fi
    if mv -- "$BINARY_HOLD" "$NATIVE_BINARY_FILE"; then
      BINARY_HOLD=""
    else
      log_fail "binary refusal control: failed to restore binary"
    fi
  fi
  if [ -x "$NATIVE_BINARY_FILE" ]; then
    bin_sha_after="$(sha256sum "$NATIVE_BINARY_FILE" | awk '{print $1}')"
    bin_mtime_after="$(stat -c '%y' "$NATIVE_BINARY_FILE")"
    [ "$bin_sha_after" = "$bin_sha_before" ] ||
      log_fail "binary refusal control: restored binary bytes differ"
    [ "$bin_mtime_after" = "$bin_mtime_before" ] ||
      log_fail "binary refusal control: restored binary mtime differs"
  else
    log_fail "binary refusal control: binary not restored"
  fi
fi
phase_done "$before" "binary refusal control: --no-build exits 1 before --out/peer with missing-binary diagnostic; original binary restored"

before=$fail
out_bin_green="$tmp_dir/out-native-bin-green"
run_bin_green="$tmp_dir/tmp-native-bin-green"
run_native_direct_once native-bin-green 300 "$run_bin_green" "$out_bin_green" --no-build
phase_done "$before" "binary refusal restore: --no-build direct row green after restoration"

# Refusal control 3: temporarily move the materialized sc_tls dependency.
before=$fail
if [ ! -d "$NATIVE_DEP_DIR" ]; then
  log_fail "dependency refusal control: materialized sc_tls dependency missing before control"
else
  dep_rev="$(manifest_field packages/transport-leanin/lake-manifest.json sc_tls rev)"
  dep_hold="$NATIVE_DEP_DIR.contract-hold.$$"
  if [ -e "$dep_hold" ]; then
    log_fail "dependency refusal control: hold path already exists: $dep_hold"
  elif mv -- "$NATIVE_DEP_DIR" "$dep_hold"; then
    DEP_HOLD="$dep_hold"
  else
    log_fail "dependency refusal control: could not move dependency to hold path"
  fi
  if [ -n "${DEP_HOLD:-}" ]; then
    cache_refusal_case dependency-missing 'materialized dependency' 'sc_tls' '--no-build'
    if [ -e "$NATIVE_DEP_DIR" ]; then
      log_fail "dependency refusal control: refusal created a dependency directory"
      rm -rf -- "$NATIVE_DEP_DIR" || true
    fi
    if mv -- "$DEP_HOLD" "$NATIVE_DEP_DIR"; then
      DEP_HOLD=""
    else
      log_fail "dependency refusal control: failed to restore dependency"
    fi
  fi
  if [ -d "$NATIVE_DEP_DIR" ]; then
    dep_head="$(git_clean -C "$NATIVE_DEP_DIR" rev-parse HEAD 2>/dev/null || true)"
    [ "$dep_head" = "$dep_rev" ] ||
      log_fail "dependency refusal control: restored HEAD ${dep_head:-unreadable} != manifest rev $dep_rev"
    dep_status="$(git_clean -C "$NATIVE_DEP_DIR" status --porcelain --untracked-files=no 2>/dev/null || true)"
    [ -z "$dep_status" ] ||
      log_fail "dependency refusal control: restored dependency has modified tracked files: $dep_status"
  else
    log_fail "dependency refusal control: dependency directory not restored"
  fi
fi
phase_done "$before" "dependency refusal control: --no-build exits 1 before --out/peer with materialized-dependency diagnostic; original dependency restored"

before=$fail
out_dep_green="$tmp_dir/out-native-dep-green"
run_dep_green="$tmp_dir/tmp-native-dep-green"
run_native_direct_once native-dep-green 300 "$run_dep_green" "$out_dep_green" --no-build
phase_done "$before" "dependency refusal restore: --no-build direct row green after restoration"

before=$fail
check_native_cache_shape native-cache-final
tracked_results="$(git_clean ls-files -- bench/results 2>/dev/null || true)"
if [ -n "$tracked_results" ]; then
  log_fail "cache control: tracked files under bench/results: $tracked_results"
fi
if ! git_clean check-ignore -q "$NATIVE_CACHE_DIR"; then
  log_fail "cache control: $NATIVE_CACHE_DIR is not gitignored"
fi
phase_done "$before" "cache provenance: cache valid after controls, no tracked files under bench/results, cache path ignored"

before=$fail
out_final="$tmp_dir/out-native-final"
run_final="$tmp_dir/tmp-native-final"
run_native_direct_once native-final 300 "$run_final" "$out_final" --no-build
phase_done "$before" "final --no-build direct row green with restored cache"

# Heavy dry-run 4: handshake cold (default) and reuse.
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

# Heavy dry-run 7: matched matrix subset including both loadgen ceiling arms.
out_matched="$tmp_dir/out-matched"
run_matched="$tmp_dir/tmp-matched"
mkdir -p "$run_matched"
before=$fail
matched_arms_csv='lean-client-n1,node-h1-cluster-c2,hyper-h1-multi-t2,loadgen-anchor-h1,loadgen-anchor-h2'
run_harness_cmd matched 600 "$run_matched" \
  --matrix matched --arms "$matched_arms_csv" --protocols h1,h2 --workloads bodyless \
  --warmup-seconds 0.1 --measure-seconds 0.3 --rounds 1 --out "$out_matched"
if [ "$LAST_RC" -ne 0 ]; then
  log_fail "matched dry-run: exit $LAST_RC"
  tail -n 10 "$LAST_STDERR" >&2 || true
else
  verify_meta_block matched "$LAST_STDOUT" "$out_matched" 1 0.1 0.3 \
    "$matched_arms_csv" bodyless h1,h2 native none none none 50 matched
  matched_specs=(
    "lean-client-n1|h1|bodyless|default|8|none"
    "lean-client-n1|h2|bodyless|default|8|none"
    "node-h1-cluster-c2|h1|bodyless|default|8|none"
    "hyper-h1-multi-t2|h1|bodyless|default|8|none"
    "loadgen-anchor-h1|h1|bodyless|default|8|none"
    "loadgen-anchor-h2|h2|bodyless|default|8|none"
  )
  verify_run_rows matched "$LAST_STDOUT" "$out_matched" 1 0.100 0.300 native none "${matched_specs[@]}"
fi
check_dir_empty "matched dry-run" "$run_matched" || true
check_env_processes_gone "matched dry-run" "$run_matched" || true
phase_done "$before" "matched dry-run: 56-line matched meta, matched-reference and ceiling-reference rows, legacy anchor/loadgen raw rows, loadgen cleanup"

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
  mkfifo "$peer_fifo" || {
    log_fail "wrapper accept: mkfifo peer failed"
    return 1
  }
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
  mkfifo "$wrap_fifo" || {
    log_fail "wrapper accept: mkfifo stdin failed"
    return 1
  }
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
  local wrap_lines=0 found=0
  for ((i = 0; i < 1200; i++)); do
    wrap_lines="$(wc -l <"$wrap_out" 2>/dev/null | tr -d ' ')"
    if [ "${wrap_lines:-0}" -ge 3 ]; then
      found=1
      break
    fi
    if ! kill -0 "$wrap_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ "$found" -ne 1 ]; then
    log_fail "wrapper accept: did not print 3 rows before stdin EOF (lines=${wrap_lines:-0})"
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
    if [ ! -e "/proc/$wrap_pid/stat" ]; then
      wexit_ok=1
      break
    fi
    wstate="$(awk '{print $3}' "/proc/$wrap_pid/stat" 2>/dev/null || true)"
    if [ "$wstate" = Z ]; then
      wexit_ok=1
      break
    fi
    sleep 0.05
  done
  if [ "$wexit_ok" -ne 1 ]; then
    kill "$wrap_pid" 2>/dev/null || true
    log_fail "wrapper accept: process did not exit after stdin EOF"
  fi
  wait "$wrap_pid" || wrap_rc=$?
  exec 8>&-
  kill "$peer_pid" 2>/dev/null || true
  wait "$peer_pid" 2>/dev/null || true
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
      if ! parse_wrapper_cscale_line "$agg"; then
        log_fail "wrapper accept aggregate: $ERR"
        agg_sem_ok=0
      elif ! validate_cscale_semantics 0 0 1; then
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
      if validate_cluster_group 0 0 "$agg" 1; then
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
      if parse_wrapper_cscale_line "$agg" && validate_cscale_semantics 1 1 1; then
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
      if validate_cluster_group 1 1 "$agg" 1; then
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
  if [ -n "$(list_env_processes "$probe_tmp")" ]; then
    probe_found=1
    break
  fi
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
for label in main cinv native1 native2 native3 native-prov-green native-bin-green \
  native-dep-green native-final hs-cold hs-reuse sweep bp-h1 bp-h2 matched; do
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

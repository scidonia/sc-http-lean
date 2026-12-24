#!/usr/bin/env bash
# shellcheck disable=SC2016
# shellcheck disable=SC2329
# Contract: the client investigation harness exposes a bounded external CLI
# and summarizer shape under bench/scripts/run-client-investigation.sh and
# bench/scripts/client-callgrind-summarize.py, and its native LeanIn scratch
# lake-manifest.json carries the pinned adapter manifest's inherited
# `«leanin-core»` entry.
#
# Actor: a caller running the contract from the repository root inside the
# dev shell, invoking the investigation script's help, refusal, gate and
# bounded dry-run modes, the callgrind summarizer over synthetic raw profiles,
# and synthetic delegating valgrind/callgrind_control wrappers around a
# loopback anchor-hyper peer.
# Boundary: the process boundary - script CLI stdout/stderr/exit status,
# fixed-order cinv-meta/cinv-event/cinv-meter/cinv-timing/cinv-cg rows, raw
# files written under --out, synthetic profile fixtures, delegating tool
# wrappers, loopback 127.0.0.1 peer, and temporary build/driver/process
# cleanup. Nothing inside the drivers, clients, runtime or peer is reached.
# Outcome: --help lists modes, arms, workloads, options and defaults without
# building or starting a peer; invalid subcommands/options/values are refused
# before any work with diagnostics, no cinv-* rows and no --out directory;
# profile refuses missing valgrind/callgrind_control/taskset/python3 with
# exit 2 and callgrind-tooling-unavailable before build/run; validation
# refuses std-standalone h2/streaming/duplex/subscription, h1
# duplex/subscription, n4/n8 duplex under #211 while accepting stable duplex
# arms, backpressure, and invalid requests/concurrency/pending-limit/rounds/
# handshake/max-connections/CPU-list/m values; the summarizer accepts
# synthetic interpreted/native profiles with fixed grammar, execution echo,
# category/alloc/bucket invariants, syscall rows and percent-encoded symbol
# tokens, and refuses malformed/missing-events/missing-fn/non-positive/
# totals-mismatch/missing-file profiles with exit 1, empty stdout and a FAIL
# diagnostic; bounded interpreted and native timing dry-runs emit fixed-order
# cinv-meta with execution echo and cinv-timing rows with schema/relations
# (LeanIn cinv-client and cinv-timing rows append total_wall_s, max_ns,
# sampler_kind=bounded-log-histogram, sampler_buckets=514, task_count, and
# lane_loops after source_next_ns, before server_cpu_s in timing rows, while
# std-standalone rows keep the legacy key set), raw files, pinning echo,
# upload source-counter bindings, optional metered cinv-meter before
# cinv-timing for LeanIn arms and rejection for std-standalone, and matching
# c1/c8 LeanIn sampler/loop construction fields across timing and profile rows;
# synthetic LeanIn and legacy std raw/timing fixtures accept valid rows and
# reject malformed, missing, reordered, misplaced, or relation-breaking
# appended fields; bounded interpreted/native gated profile flows emit
# READY/GO/DONE, ordered cinv-event rows, callgrind_control on/off wrapper
# ordering, raw profile/driver artifacts, cinv-meta before cinv-cg and
# summarizer invariants; compare passthrough preserves the focused harness
# help/error behavior; interpreted drivers run from a unique per-run
# `.lake/build/client-investigation/run.<tmp>/Driver.lean` directory that
# cleanup removes while preserving pre-existing sentinel parent directories on
# --help, refusals and bounded timing runs; a native std timing row refreshes a
# stale cached sc_tls dependency to the manifest-pinned revision and restores
# the original cache; cinv-meta carries native_provenance immediately after
# execution (none for interpreted rows, the 64-hex digest matching the native
# cache .lake/cinv-provenance file for native rows), and phase 8 refuses a
# stale or missing provenance file before any peer/rows and accepts the
# restored matching file, plus phase-8 input-change refusal, dirty-cached-
# dependency refresh, and dirty-source refusal checks; the generated LeanIn
# scratch lake-manifest.json carries the pinned adapter manifest's inherited
# `«leanin-core»` entry with type path, inherited true, copy false, manifestFile
# lake-manifest.json, scope "", and configFile/dir equal to
# packages/transport-leanin/lake-manifest.json, the cached leanin checkout
# contains the manifest-derived leanin-core package file, the std scratch
# manifest has no `«leanin-core»` entry, and synthetic positive/missing-entry/
# wrong-dir manifest controls report named diagnostics; the summarizer emits a
# cross-cutting blocking-pool
# sub-attribution line and top blocking-pool-symbol rows between the 14 fixed
# bucket rows and syscall rows with the 14-bucket partition unchanged; all runs
# clean up generated driver directories, temporary directories and processes.
# Measured performance values are never asserted. Run from the repository root
# inside the dev shell:
#   nix develop "path:$PWD" -c bash bench/contracts/client-investigation-shape.sh
set -u

fail=0
tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/client-investigation-shape.XXXXXX")" || {
  printf 'FAIL setup: could not create a temporary directory\n' >&2
  exit 1
}
sentinel_parents=(packages/transport-leanin/.lake/build/client-investigation
  packages/transport-std/.lake/build/client-investigation)
sentinels_active=0
native_cache_dst=""
native_cache_backup=""
native_cache_test_active=0
provenance_dst=""
provenance_backup=""
provenance_test_active=0
provenance_probe_file=""
provenance_probe_active=0
dirty_guard_file=""
dirty_guard_backup=""
dirty_guard_marker=""
dirty_guard_active=0
cleanup_sentinels() {
  local d
  if [ "$sentinels_active" -ne 1 ]; then
    return 0
  fi
  for d in "${sentinel_parents[@]}"; do
    rm -f -- "$d/keep.marker" 2>/dev/null || true
    rmdir -- "$d" 2>/dev/null || true
  done
  sentinels_active=0
}
restore_native_cache() {
  if [ "$native_cache_test_active" -eq 1 ] && [ -n "$native_cache_backup" ] &&
    [ -e "$native_cache_backup" ]; then
    rm -rf -- "$native_cache_dst" 2>/dev/null || true
    mv -- "$native_cache_backup" "$native_cache_dst" 2>/dev/null || true
  fi
  native_cache_test_active=0
  native_cache_backup=""
  native_cache_dst=""
}
restore_native_provenance() {
  if [ "$provenance_test_active" -eq 1 ] && [ -n "$provenance_backup" ] &&
    [ -e "$provenance_backup" ]; then
    rm -f -- "$provenance_dst" 2>/dev/null || true
    mv -- "$provenance_backup" "$provenance_dst" 2>/dev/null || true
  fi
  provenance_test_active=0
  provenance_backup=""
  provenance_dst=""
}
cleanup_provenance_probe() {
  if [ "$provenance_probe_active" -eq 1 ] && [ -n "$provenance_probe_file" ]; then
    rm -f -- "$provenance_probe_file" 2>/dev/null || true
  fi
  provenance_probe_active=0
  provenance_probe_file=""
}
restore_dirty_guard() {
  if [ "$dirty_guard_active" -eq 1 ] && [ -n "$dirty_guard_file" ] &&
    [ -n "$dirty_guard_backup" ]; then
    if [ -f "$dirty_guard_backup" ] && [ -f "$dirty_guard_file" ] &&
      grep -Fq -- "$dirty_guard_marker" "$dirty_guard_file" 2>/dev/null; then
      cp -a -- "$dirty_guard_backup" "$dirty_guard_file" 2>/dev/null || true
    fi
  fi
  if [ -n "$dirty_guard_backup" ]; then
    rm -f -- "$dirty_guard_backup" 2>/dev/null || true
  fi
  dirty_guard_active=0
  dirty_guard_file=""
  dirty_guard_backup=""
  dirty_guard_marker=""
}
cleanup_tmp() {
  restore_native_provenance
  cleanup_provenance_probe
  restore_dirty_guard
  restore_native_cache
  cleanup_sentinels
  rm -rf "$tmp_dir" 2>/dev/null || true
}
trap cleanup_tmp EXIT
trap 'cleanup_tmp; exit 130' INT
trap 'cleanup_tmp; exit 143' TERM

log_fail() {
  printf 'FAIL %s\n' "$*" >&2
  fail=$((fail + 1))
}

phase_clean() {
  local before="$1" label="$2"
  if [ "$fail" -eq "$before" ]; then
    printf 'PASS %s\n' "$label"
  fi
}

is_uint() {
  [[ $1 =~ ^[0-9]+$ ]]
}

is_uint_pos() {
  [[ $1 =~ ^[0-9]+$ ]] && [ "$((10#$1))" -ge 1 ]
}

is_num() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]
}

is_num3() {
  [[ $1 =~ ^[0-9]+\.[0-9]{3}$ ]]
}

umax_ok() {
  # $1 candidate >= $2 expected, both decimal unsigned
  [ "$((10#$1))" -ge "$((10#$2))" ]
}

umax_le() {
  [ "$((10#$1))" -le "$((10#$2))" ]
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

META_KEYS=(timestamp host kernel arch nproc nproc_all cpu_model cpu_governor
  lscpu_architecture lscpu_cpu_online lscpu_threads_per_core lscpu_cores_per_socket
  lscpu_sockets lscpu_numa_nodes cpu_online cpus_allowed_list OMP_NUM_THREADS LEAN_NUM_THREADS
  node_version cargo_version rustc_version valgrind_version lean_version lean_commit git_head
  leanin_pin pinning server_cpus client_cpus load_before load_after mode execution
  native_provenance arm protocol workload handshake concurrency max_connections m clients
  requests warmup_requests
  warmup_seconds measure_seconds out_dir caveat)
RAW_KEYS=(client mode execution protocol workload arm runtime workers declared_workers connections
  max_connections m concurrency pending_limit handshake warmup_s measure_s requests wall_s
  completed failed busy req_s p50_ns p99_ns window_cpu_s pre_window_cpu_s total_cpu_s
  h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns h2_pull_total_ns run_p50_ns run_total_ns
  source_open_calls source_next_calls source_open_ns source_next_ns)
TIMING_KEYS=(round arm client mode execution protocol workload runtime workers declared_workers
  connections max_connections m concurrency pending_limit handshake warmup_s measure_s requests
  wall_s completed failed busy req_s p50_ns p99_ns window_cpu_s pre_window_cpu_s total_cpu_s
  h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns h2_pull_total_ns run_p50_ns run_total_ns
  source_open_calls source_next_calls source_open_ns source_next_ns server_cpu_s load_before
  load_after peer_port pinning)
LEANIN_TAIL_KEYS=(total_wall_s max_ns sampler_kind sampler_buckets task_count lane_loops)
LEANIN_RAW_KEYS=("${RAW_KEYS[@]}" "${LEANIN_TAIL_KEYS[@]}")
LEANIN_TIMING_KEYS=(round arm client mode execution protocol workload runtime workers declared_workers
  connections max_connections m concurrency pending_limit handshake warmup_s measure_s requests
  wall_s completed failed busy req_s p50_ns p99_ns window_cpu_s pre_window_cpu_s total_cpu_s
  h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns h2_pull_total_ns run_p50_ns run_total_ns
  source_open_calls source_next_calls source_open_ns source_next_ns
  total_wall_s max_ns sampler_kind sampler_buckets task_count lane_loops
  server_cpu_s load_before load_after peer_port pinning)
METER_KEYS=(client mode protocol workload arm workers ready parked carriers fired busy_ns busy_s
  poll_count)
BUCKET_ORDER_STR="awaited-send-recv pinned-entry-stop-item io-ref-latch refcount-mark alloc body-source-reader machine-cell-join stream-dispatch h1-pool-queue driver-schedule-wait http-protocol runtime-other system other"
CATEGORY_ORDER_STR="alloc system http runtime other"

declare -A TKV=()
declare -A RKV=()
declare -A MKV=()
LAST_RC=0
LAST_STDOUT=""
LAST_STDERR=""

if [ ! -f bench/lakefile.lean ] || [ ! -f packages/transport-leanin/lakefile.lean ] ||
  [ ! -f packages/transport-std/lakefile.lean ]; then
  printf 'FAIL run from the repository root (bench or package lakefiles not found)\n' >&2
  exit 1
fi
for file in bench/scripts/run-client-investigation.sh \
  bench/scripts/client-investigation-leanin-driver.lean \
  bench/scripts/client-investigation-std-driver.lean \
  bench/scripts/client-callgrind-summarize.py \
  bench/scripts/run-client-perf.sh \
  bench/anchor-hyper/Cargo.toml; do
  if [ ! -f "$file" ]; then
    printf 'FAIL required file missing: %s\n' "$file" >&2
    exit 1
  fi
done
for tool in bash env python3 awk sed grep mktemp timeout cmp rm mkdir cp tr wc head tail \
  sort cat date getconf hostname uname nproc mkfifo git lake lean readlink; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    printf 'FAIL required tool not found: %s\n' "$tool" >&2
    exit 1
  fi
done
BASH_BIN="$(command -v bash)"
ENV_BIN="$(command -v env)"
TRUE_BIN="$(type -P true || true)"
if [ -z "$TRUE_BIN" ] || [ ! -x "$TRUE_BIN" ]; then TRUE_BIN="/bin/true"; fi
ROOT_ABS="$(pwd -P)"
ANCHOR_BIN="bench/anchor-hyper/target/release/anchor-hyper"

for d in packages/transport-leanin/.lake/build/client-investigation \
  packages/transport-std/.lake/build/client-investigation; do
  if [ -e "$d" ]; then
    log_fail "setup: generated driver directory pre-exists: $d"
  fi
done

run_cinv() {
  # $1 label, $2 timeout seconds, $3 PATH override (empty inherits), $4 TMPDIR override (empty inherits)
  local label="$1" tmo="$2" path_override="$3" run_tmp="$4"
  shift 4
  LAST_STDOUT="$tmp_dir/$label.stdout"
  LAST_STDERR="$tmp_dir/$label.stderr"
  LAST_RC=0
  local -a cmd=(timeout --kill-after=5s "${tmo}s" "$ENV_BIN")
  if [ -n "$run_tmp" ]; then cmd+=("TMPDIR=$run_tmp"); fi
  if [ -n "$path_override" ]; then cmd+=("PATH=$path_override"); fi
  cmd+=("$BASH_BIN" bench/scripts/run-client-investigation.sh "$@")
  "${cmd[@]}" >"$LAST_STDOUT" 2>"$LAST_STDERR" || LAST_RC=$?
}

run_perf_direct() {
  local label="$1" tmo="$2"
  shift 2
  LAST_STDOUT="$tmp_dir/$label.stdout"
  LAST_STDERR="$tmp_dir/$label.stderr"
  LAST_RC=0
  timeout --kill-after=5s "${tmo}s" bash bench/scripts/run-client-perf.sh "$@" \
    >"$LAST_STDOUT" 2>"$LAST_STDERR" || LAST_RC=$?
}

run_summarizer() {
  local label="$1" tmo="$2"
  shift 2
  LAST_STDOUT="$tmp_dir/$label.stdout"
  LAST_STDERR="$tmp_dir/$label.stderr"
  LAST_RC=0
  timeout --kill-after=5s "${tmo}s" python3 bench/scripts/client-callgrind-summarize.py "$@" \
    >"$LAST_STDOUT" 2>"$LAST_STDERR" || LAST_RC=$?
}

make_run_tmp() {
  local label="$1"
  local dir="$tmp_dir/tmp-$label"
  mkdir -p "$dir"
  printf '%s' "$dir"
}

check_run_tmp_empty() {
  local label="$1" run_tmp="$2" entry
  local -a leftover=()
  for entry in "$run_tmp"/* "$run_tmp"/.[!.]* "$run_tmp"/..?*; do
    [ -e "$entry" ] || continue
    leftover+=("$entry")
  done
  if [ "${#leftover[@]}" -ne 0 ]; then
    log_fail "$label cleanup: temporary directory entries left under TMPDIR: ${leftover[*]}"
    return 1
  fi
  return 0
}

check_driver_dirs_absent() {
  local label="$1" d
  for d in packages/transport-leanin/.lake/build/client-investigation \
    packages/transport-std/.lake/build/client-investigation; do
    if [ -e "$d" ]; then
      log_fail "$label cleanup: generated driver directory remains: $d"
      return 1
    fi
  done
  return 0
}

list_root_leftovers() {
  local p pid cmd cwd
  for p in /proc/[0-9]*; do
    pid="${p#/proc/}"
    [ -r "$p/cmdline" ] || continue
    cmd="$(tr '\0' ' ' <"$p/cmdline" 2>/dev/null)" || continue
    case "$cmd" in
    *anchor-hyper*"--role server"* | *cinv_driver* | *"client-investigation"*"Driver.lean"* | \
      *"--mode profile"* | *"--mode timing"*) ;;
    *) continue ;;
    esac
    cwd="$(readlink "$p/cwd" 2>/dev/null)" || continue
    case "$cwd" in
    "$ROOT_ABS" | "$ROOT_ABS"/*) printf '%s %s\n' "$pid" "$cmd" ;;
    esac
  done
}

check_leftover_procs() {
  local label="$1" leftovers
  leftovers="$(list_root_leftovers)"
  if [ -n "$leftovers" ]; then
    log_fail "$label cleanup: leftover process(es) under repository: $(printf '%s' "$leftovers" | head -n 3)"
    return 1
  fi
  return 0
}

check_cleanup() {
  local label="$1" run_tmp="$2"
  local ok=1
  check_driver_dirs_absent "$label" || ok=0
  if [ -n "$run_tmp" ]; then
    check_run_tmp_empty "$label" "$run_tmp" || ok=0
  fi
  check_leftover_procs "$label" || ok=0
  return $((1 - ok))
}

rev_parse_head() {
  local dir="$1"
  env -u GIT_DIR -u GIT_WORK_TREE -u GIT_INDEX_FILE -u GIT_OBJECT_DIRECTORY \
    -u GIT_ALTERNATE_OBJECT_DIRECTORIES -u GIT_COMMON_DIR \
    git -C "$dir" rev-parse HEAD 2>/dev/null || true
}

check_sentinels_present() {
  local label="$1" d ok=1
  for d in "${sentinel_parents[@]}"; do
    if [ ! -f "$d/keep.marker" ]; then
      log_fail "$label cleanup-ownership: sentinel missing: $d/keep.marker"
      ok=0
    fi
  done
  return $((1 - ok))
}

check_no_run_dirs() {
  local label="$1" d entry
  for d in "${sentinel_parents[@]}"; do
    for entry in "$d"/run.*; do
      [ -e "$entry" ] || continue
      log_fail "$label cleanup-ownership: per-run driver directory remains: $entry"
      return 1
    done
  done
  return 0
}

check_provenance_refusal() {
  local label="$1" rc="$2" stdout="$3" stderr="$4" out_dir="$5" ok=1 entry
  local expected='native binary provenance does not match current template/toolchain/adapter/dependency inputs; rerun without --no-build'
  if [ "$rc" -eq 0 ]; then
    log_fail "$label native provenance: exited 0, expected nonzero refusal"
    ok=0
  fi
  if ! grep -Fq -- "$expected" "$stderr"; then
    log_fail "$label native provenance: stderr missing provenance mismatch diagnostic"
    ok=0
  fi
  if grep -q '^cinv-' "$stdout" "$stderr"; then
    log_fail "$label native provenance: emitted cinv-* rows on refusal"
    ok=0
  fi
  if grep -q '^PORT ' "$stdout" "$stderr"; then
    log_fail "$label native provenance: started a peer or emitted PORT on refusal"
    ok=0
  fi
  if [ -d "$out_dir" ]; then
    for entry in "$out_dir"/*; do
      [ -e "$entry" ] || continue
      log_fail "$label native provenance: refusal wrote output artifact: $entry"
      ok=0
    done
  fi
  return $((1 - ok))
}

create_sentinels() {
  local d
  for d in "${sentinel_parents[@]}"; do
    if [ -e "$d" ]; then
      log_fail "sentinel setup: generated driver directory pre-exists: $d"
      return 1
    fi
  done
  sentinels_active=1
  for d in "${sentinel_parents[@]}"; do
    mkdir -p "$d" || {
      log_fail "sentinel setup: could not create driver directory: $d"
      return 1
    }
    : >"$d/keep.marker" || {
      log_fail "sentinel setup: could not write sentinel marker: $d/keep.marker"
      return 1
    }
  done
  return 0
}

arm_workers() {
  case "$1" in
  lean-client-n1) printf '1' ;;
  lean-client-n2) printf '2' ;;
  lean-client-n4) printf '4' ;;
  lean-client-n8) printf '8' ;;
  *) printf '1' ;;
  esac
}

arm_connections() {
  local arm="$1" proto="$2" maxconn="$3" workers="$4" eff=1
  if [ "$maxconn" != default ]; then eff="$maxconn"; fi
  case "$arm" in
  std-standalone) printf '1' ;;
  lean-client-n1 | lean-client-n2 | lean-client-n4 | lean-client-n8)
    if [ "$proto" = h1 ]; then printf '%s' "$((workers * eff))"; else printf '%s' "$workers"; fi
    ;;
  lean-standalone | lean-originpool)
    if [ "$proto" = h1 ]; then printf '%s' "$eff"; else printf '1'; fi
    ;;
  *) printf '1' ;;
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

token_value_from_line() {
  local line="$1" key="$2" tok
  local -a toks=()
  read -r -a toks <<<"$line"
  for tok in "${toks[@]}"; do
    case "$tok" in
    "$key="*)
      printf '%s' "${tok#"$key="}"
      return 0
      ;;
    esac
  done
  return 1
}

row_is_leanin() {
  local line="$1" arm client
  client="$(token_value_from_line "$line" client || true)"
  if [ "$client" = leanin ]; then return 0; fi
  arm="$(token_value_from_line "$line" arm || true)"
  is_leanin_arm "$arm"
}

expected_construction_for() {
  # $1 arm, $2 workers, $3 concurrency; prints "task_count lane_loops"
  local arm="$1" workers="$2" conc="$3" w base rem count loops total=0
  if [ "$arm" = lean-standalone ] || [ "$arm" = lean-originpool ]; then
    printf '%s 0:%s' "$conc" "$conc"
    return 0
  fi
  base=$((conc / workers))
  rem=$((conc % workers))
  for ((w = 0; w < workers; w++)); do
    count=$base
    if [ "$w" -lt "$rem" ]; then count=$((count + 1)); fi
    loops="${loops:+$loops,}$w:$count"
    total=$((total + count))
  done
  printf '%s %s' "$total" "$loops"
}

validate_leanin_tail_fields() {
  local label="$1" total_wall_s="$2" max_ns="$3" sampler_kind="$4"
  local sampler_buckets="$5" task_count="$6" lane_loops="$7" p99_ns="$8"
  local ok=1 pair loops sum=0
  local -a pairs=()
  if ! is_num3 "$total_wall_s"; then
    log_fail "$label: total_wall_s is not three-decimal: $total_wall_s"
    ok=0
  fi
  if ! is_uint "$max_ns"; then
    log_fail "$label: max_ns is not an unsigned integer: $max_ns"
    ok=0
  fi
  if [ "$sampler_kind" != bounded-log-histogram ]; then
    log_fail "$label: sampler_kind=$sampler_kind expected bounded-log-histogram"
    ok=0
  fi
  if ! is_uint_pos "$sampler_buckets"; then
    log_fail "$label: sampler_buckets is not a positive integer: $sampler_buckets"
    ok=0
  elif [ "$sampler_buckets" != 514 ]; then
    log_fail "$label: sampler_buckets=$sampler_buckets expected 514"
    ok=0
  fi
  if ! is_uint_pos "$task_count"; then
    log_fail "$label: task_count is not a positive integer: $task_count"
    ok=0
  fi
  if ! [[ $lane_loops =~ ^[0-9]+:[0-9]+(,[0-9]+:[0-9]+)*$ ]]; then
    log_fail "$label: lane_loops is malformed: $lane_loops"
    ok=0
  else
    IFS=',' read -r -a pairs <<<"$lane_loops"
    for pair in "${pairs[@]}"; do
      loops="${pair#*:}"
      sum=$((sum + 10#$loops))
    done
    if is_uint_pos "$task_count" && [ "$sum" -ne "$((10#$task_count))" ]; then
      log_fail "$label: lane_loops loop sum $sum != task_count $task_count"
      ok=0
    fi
  fi
  if is_uint "$max_ns" && is_uint "$p99_ns" &&
    [ "$((10#$max_ns))" -lt "$((10#$p99_ns))" ]; then
    log_fail "$label: max_ns < p99_ns: $max_ns < $p99_ns"
    ok=0
  fi
  return $((1 - ok))
}

meta_val() {
  local file="$1" key="$2" line
  line="$(grep -m1 "^cinv-meta $key=" "$file" 2>/dev/null || true)"
  printf '%s' "${line#cinv-meta $key=}"
}

require_meta_eq() {
  local label="$1" mf="$2" key="$3" exp="$4" got
  got="$(meta_val "$mf" "$key")"
  if [ "$got" != "$exp" ]; then
    log_fail "$label meta: $key=$got expected $exp"
    return 1
  fi
  return 0
}

require_meta_match() {
  local label="$1" mf="$2" key="$3" re="$4" got
  got="$(meta_val "$mf" "$key")"
  if ! [[ $got =~ $re ]]; then
    log_fail "$label meta: $key=$got does not match $re"
    return 1
  fi
  return 0
}

native_provenance_path_for_arm() {
  case "$1" in
  std-standalone) printf '%s' bench/results/client-investigation/native-build/std/.lake/cinv-provenance ;;
  *) printf '%s' bench/results/client-investigation/native-build/leanin/.lake/cinv-provenance ;;
  esac
}

check_meta_native_provenance() {
  local label="$1" mf="$2" exec_exp="$3" arm="$4" got file fileval
  got="$(meta_val "$mf" native_provenance)"
  if [ "$exec_exp" = interpreted ]; then
    if [ "$got" != none ]; then
      log_fail "$label meta: native_provenance=$got expected none for interpreted"
      return 1
    fi
    return 0
  fi
  if ! [[ $got =~ ^[0-9a-f]{64}$ ]]; then
    log_fail "$label meta: native_provenance=$got is not 64 lowercase hex digits"
    return 1
  fi
  file="$(native_provenance_path_for_arm "$arm")"
  if [ ! -f "$file" ]; then
    log_fail "$label meta: native provenance file missing: $file"
    return 1
  fi
  fileval="$(tr -d '[:space:]' <"$file" 2>/dev/null || true)"
  if [ "$got" != "$fileval" ]; then
    log_fail "$label meta: native_provenance=$got does not match $file ($fileval)"
    return 1
  fi
  return 0
}

validate_meta_block() {
  local label="$1" mf="$2" count idx key line
  count="$(wc -l <"$mf" | tr -d ' ')"
  if [ "$count" -ne "${#META_KEYS[@]}" ]; then
    log_fail "$label meta: expected ${#META_KEYS[@]} cinv-meta rows, got $count"
    return 1
  fi
  for ((idx = 0; idx < ${#META_KEYS[@]}; idx++)); do
    key="${META_KEYS[$idx]}"
    line="$(sed -n "$((idx + 1))p" "$mf")"
    case "$line" in
    "cinv-meta $key="*) ;;
    *)
      log_fail "$label meta: position $((idx + 1)) expected key $key, got: $line"
      return 1
      ;;
    esac
    if [ -z "${line#cinv-meta $key=}" ]; then
      log_fail "$label meta: empty value for $key"
      return 1
    fi
  done
  return 0
}

validate_meta_general() {
  local label="$1" mf="$2" key got
  local ok=1
  require_meta_match "$label" "$mf" timestamp '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$' || ok=0
  for key in host kernel arch cpu_model lscpu_architecture cpu_online cpus_allowed_list \
    node_version cargo_version rustc_version valgrind_version lean_version leanin_pin \
    mode execution native_provenance arm protocol workload handshake max_connections out_dir caveat; do
    got="$(meta_val "$mf" "$key")"
    if [ -z "$got" ]; then log_fail "$label meta: $key is empty"; ok=0; fi
  done
  require_meta_match "$label" "$mf" execution '^(interpreted|native)$' || ok=0
  got="$(meta_val "$mf" native_provenance)"
  case "$(meta_val "$mf" execution)" in
  interpreted)
    if [ "$got" != none ]; then
      log_fail "$label meta: native_provenance=$got expected none for interpreted"
      ok=0
    fi
    ;;
  native)
    if ! [[ $got =~ ^[0-9a-f]{64}$ ]]; then
      log_fail "$label meta: native_provenance=$got is not 64 lowercase hex digits"
      ok=0
    fi
    ;;
  *) ;;
  esac
  for key in nproc nproc_all; do
    require_meta_match "$label" "$mf" "$key" '^[1-9][0-9]*$' || ok=0
  done
  for key in load_before load_after warmup_seconds measure_seconds; do
    require_meta_match "$label" "$mf" "$key" '^[0-9]+(\.[0-9]+)?$' || ok=0
  done
  for key in concurrency m clients requests warmup_requests; do
    require_meta_match "$label" "$mf" "$key" '^[0-9]+$' || ok=0
  done
  require_meta_match "$label" "$mf" git_head '^[0-9a-f]{40}$' || ok=0
  require_meta_match "$label" "$mf" pinning '^(none|server=[^;]+;client=[^;]+)$' || ok=0
  require_meta_match "$label" "$mf" server_cpus '^(none|[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*)$' || ok=0
  require_meta_match "$label" "$mf" client_cpus '^(none|[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*)$' || ok=0
  require_meta_match "$label" "$mf" out_dir '^/.*' || ok=0
  got="$(meta_val "$mf" caveat)"
  case "$got" in
  *loopback*"#211"*) ;;
  *)
    log_fail "$label meta: caveat does not carry the loopback and #211 statements: $got"
    ok=0
    ;;
  esac
  return $((1 - ok))
}

parse_keyed_line() {
  # $1 output array name, $2 label, $3 line, $4 prefix, $5 expected tokens, rest keys
  local out_name="$1" label="$2" line="$3" prefix="$4" expected_tokens="$5"
  shift 5
  local -a keys=("$@")
  local -n out_ref="$out_name"
  out_ref=()
  local -a tokens=()
  local joined n idx key token val
  read -r -a tokens <<<"$line"
  n="${#tokens[@]}"
  joined=""
  if [ "$n" -gt 0 ]; then
    joined="${tokens[*]}"
  fi
  if [ "$line" != "$joined" ]; then
    log_fail "$label: leading, trailing or repeated whitespace: $line"
    return 1
  fi
  if [ "$n" -ne "$expected_tokens" ]; then
    log_fail "$label: expected $expected_tokens tokens (prefix + ${#keys[@]} keys), got $n: $line"
    return 1
  fi
  if [ "${tokens[0]}" != "$prefix" ]; then
    log_fail "$label: expected prefix $prefix, got ${tokens[0]}"
    return 1
  fi
  for ((idx = 0; idx < ${#keys[@]}; idx++)); do
    key="${keys[$idx]}"
    token="${tokens[$((idx + 1))]}"
    case "$token" in
    "$key="*) val="${token#$key=}" ;;
    *)
      log_fail "$label: position $((idx + 2)) expected $key=<value>, got $token"
      return 1
      ;;
    esac
    if [ -z "$val" ]; then
      log_fail "$label: empty value for $key"
      return 1
    fi
    out_ref["$key"]="$val"
  done
  return 0
}

validate_raw_relations() {
  local label="$1" meta="$2" ok=1 key
  local -a uint_fields=(workers declared_workers connections m concurrency pending_limit requests
    completed failed busy p50_ns p99_ns h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns
    h2_pull_total_ns run_p50_ns run_total_ns source_open_calls source_next_calls source_open_ns
    source_next_ns)
  local -a num3_fields=(warmup_s measure_s wall_s req_s window_cpu_s pre_window_cpu_s total_cpu_s)
  for key in "${uint_fields[@]}"; do
    if ! is_uint "${RKV[$key]-}"; then
      log_fail "$label raw: $key is not an unsigned integer: ${RKV[$key]-<missing>}"
      ok=0
    fi
  done
  for key in "${num3_fields[@]}"; do
    if ! is_num3 "${RKV[$key]-}"; then
      log_fail "$label raw: $key is not three-decimal: ${RKV[$key]-<missing>}"
      ok=0
    fi
  done
  local is_leanin_row=0
  if [ "${RKV[client]-}" = leanin ] || is_leanin_arm "${RKV[arm]-}"; then
    is_leanin_row=1
    validate_leanin_tail_fields "$label raw" "${RKV[total_wall_s]-}" \
      "${RKV[max_ns]-}" "${RKV[sampler_kind]-}" "${RKV[sampler_buckets]-}" \
      "${RKV[task_count]-}" "${RKV[lane_loops]-}" "${RKV[p99_ns]-}" || ok=0
  fi
  if [ "$ok" -eq 1 ]; then
    local arm="${RKV[arm]}" proto="${RKV[protocol]}" maxconn="${RKV[max_connections]}"
    local workers exp_workers exp_conn exp_pending meta_warm meta_meas warm3 meas3
    workers="${RKV[workers]}"
    exp_workers="$(arm_workers "$arm")"
    if [ "$workers" != "$exp_workers" ] || [ "${RKV[declared_workers]}" != "$exp_workers" ]; then
      log_fail "$label raw: workers/declared_workers ${RKV[workers]}/${RKV[declared_workers]} expected $exp_workers"
      ok=0
    fi
    exp_conn="$(arm_connections "$arm" "$proto" "$maxconn" "$workers")"
    if [ "${RKV[connections]}" != "$exp_conn" ]; then
      log_fail "$label raw: connections=${RKV[connections]} expected $exp_conn"
      ok=0
    fi
    exp_pending=64
    if [ "$((10#${RKV[concurrency]}))" -gt "$exp_pending" ]; then exp_pending="$((10#${RKV[concurrency]}))"; fi
    if [ "${RKV[pending_limit]}" != "$exp_pending" ]; then
      log_fail "$label raw: pending_limit=${RKV[pending_limit]} expected $exp_pending"
      ok=0
    fi
    if [ "${RKV[mode]}" != timing ] && [ "${RKV[mode]}" != profile ]; then
      log_fail "$label raw: mode=${RKV[mode]} is not timing or profile"
      ok=0
    fi
    if [ "$((10#${RKV[completed]}))" -le 0 ]; then
      log_fail "$label raw: completed must be > 0: ${RKV[completed]}"
      ok=0
    fi
    if [ "${RKV[failed]}" -ne 0 ]; then
      log_fail "$label raw: failed must be 0: ${RKV[failed]}"
      ok=0
    fi
    if [ "${RKV[busy]}" -ne 0 ]; then
      log_fail "$label raw: busy must be 0: ${RKV[busy]}"
      ok=0
    fi
    if [ "${RKV[requests]}" -ne "$((RKV[completed] + RKV[failed] + RKV[busy]))" ]; then
      log_fail "$label raw: requests=${RKV[requests]} does not equal completed+failed+busy"
      ok=0
    fi
    if [ "$((10#${RKV[p50_ns]}))" -gt "$((10#${RKV[p99_ns]}))" ]; then
      log_fail "$label raw: p50_ns > p99_ns"
      ok=0
    fi
    if [ "$((10#${RKV[run_total_ns]}))" -gt 0 ] &&
      [ "$((10#${RKV[run_p50_ns]}))" -gt "$((10#${RKV[run_total_ns]}))" ]; then
      log_fail "$label raw: run_p50_ns > run_total_ns"
      ok=0
    fi
    if ! awk -v total="${RKV[total_cpu_s]}" -v win="${RKV[window_cpu_s]}" \
      -v pre="${RKV[pre_window_cpu_s]}" \
      'BEGIN { t=total+0; w=win+0; p=pre+0; d=t-p-w; if (d < 0) d = -d; exit !(t >= w && d <= 0.002) }'; then
      log_fail "$label raw: cpu relations invalid (total=${RKV[total_cpu_s]} pre=${RKV[pre_window_cpu_s]} window=${RKV[window_cpu_s]})"
      ok=0
    fi
    meta_warm="$(meta_val "$meta" warmup_seconds)"
    meta_meas="$(meta_val "$meta" measure_seconds)"
    warm3="$(awk -v v="$meta_warm" 'BEGIN { printf "%.3f", v + 0 }')"
    meas3="$(awk -v v="$meta_meas" 'BEGIN { printf "%.3f", v + 0 }')"
    if [ "${RKV[mode]}" = timing ]; then
      if [ "${RKV[warmup_s]}" != "$warm3" ]; then
        log_fail "$label raw: warmup_s=${RKV[warmup_s]} expected $warm3"
        ok=0
      fi
      if [ "${RKV[measure_s]}" != "$meas3" ]; then
        log_fail "$label raw: measure_s=${RKV[measure_s]} expected $meas3"
        ok=0
      fi
    fi
    local exp_client exp_runtime mv
    if [ "$arm" = std-standalone ]; then
      exp_client=std
      exp_runtime=std
    else
      exp_client=leanin
      exp_runtime=leanin
    fi
    if [ "${RKV[client]}" != "$exp_client" ] || [ "${RKV[runtime]}" != "$exp_runtime" ]; then
      log_fail "$label raw: client/runtime=${RKV[client]}/${RKV[runtime]} expected $exp_client/$exp_runtime"
      ok=0
    fi
    if [ "$is_leanin_row" -eq 1 ] && [ "$exp_client" = leanin ]; then
      local exp_tc exp_ll
      read -r exp_tc exp_ll < <(expected_construction_for "$arm" "${RKV[workers]}" "${RKV[concurrency]}")
      if [ "${RKV[task_count]}" != "$exp_tc" ] || [ "${RKV[lane_loops]}" != "$exp_ll" ]; then
        log_fail "$label raw: construction task_count/lane_loops=${RKV[task_count]}/${RKV[lane_loops]} expected $exp_tc/$exp_ll"
        ok=0
      fi
    fi
    for key in mode protocol workload arm execution max_connections m concurrency handshake; do
      mv="$(meta_val "$meta" "$key")"
      if [ "${RKV[$key]}" != "$mv" ]; then
        log_fail "$label raw: $key=${RKV[$key]} does not match meta $mv"
        ok=0
      fi
    done
  fi
  return $((1 - ok))
}

validate_meter_row() {
  local label="$1" line="$2" meta="$3" ok=1 key mv
  parse_keyed_line MKV "$label meter" "$line" cinv-meter $((1 + ${#METER_KEYS[@]})) \
    "${METER_KEYS[@]}" || return 1
  if [ "${MKV[client]}" != leanin ] || [ "${MKV[mode]}" != timing ]; then
    log_fail "$label meter: identity client/mode invalid: ${MKV[client]}/${MKV[mode]}"
    ok=0
  fi
  for key in protocol workload arm; do
    mv="$(meta_val "$meta" "$key")"
    if [ "${MKV[$key]}" != "$mv" ]; then
      log_fail "$label meter: $key=${MKV[$key]} does not match meta $mv"
      ok=0
    fi
  done
  mv="$(arm_workers "$(meta_val "$meta" arm)")"
  if [ "${MKV[workers]}" != "$mv" ]; then
    log_fail "$label meter: workers=${MKV[workers]} expected $mv"
    ok=0
  fi
  for key in ready parked carriers fired busy_ns poll_count; do
    if ! is_uint "${MKV[$key]}"; then
      log_fail "$label meter: $key is not an unsigned integer"
      ok=0
    fi
  done
  if ! is_num3 "${MKV[busy_s]}"; then
    log_fail "$label meter: busy_s is not three-decimal"
    ok=0
  fi
  if [ "$ok" -eq 1 ]; then
    if ! awk -v bs="${MKV[busy_s]}" -v bn="${MKV[busy_ns]}" \
      'BEGIN { d = (bs + 0) - (bn + 0) / 1e9; if (d < 0) d = -d; exit !(d <= 0.0010001) }'; then
      log_fail "$label meter: busy_s=${MKV[busy_s]} does not bind busy_ns=${MKV[busy_ns]}"
      ok=0
    fi
  fi
  return $((1 - ok))
}

validate_timing_row() {
  local label="$1" line="$2" meta="$3" expected_round="$4" ok=1 key mv
  local -a keys=("${TIMING_KEYS[@]}")
  local is_leanin_row=0
  if row_is_leanin "$line"; then
    is_leanin_row=1
    keys=("${LEANIN_TIMING_KEYS[@]}")
  fi
  parse_keyed_line TKV "$label timing" "$line" cinv-timing $((1 + ${#keys[@]})) \
    "${keys[@]}" || return 1
  if [ "$is_leanin_row" -eq 1 ]; then
    validate_leanin_tail_fields "$label timing" "${TKV[total_wall_s]-}" \
      "${TKV[max_ns]-}" "${TKV[sampler_kind]-}" "${TKV[sampler_buckets]-}" \
      "${TKV[task_count]-}" "${TKV[lane_loops]-}" "${TKV[p99_ns]-}" || ok=0
  fi
  if [ "${TKV[round]}" != "$expected_round" ]; then
    log_fail "$label timing: round=${TKV[round]} expected $expected_round"
    ok=0
  fi
  if [ "${TKV[mode]}" != timing ]; then
    log_fail "$label timing: mode=${TKV[mode]} expected timing"
    ok=0
  fi
  for key in protocol workload arm execution max_connections m concurrency handshake pinning; do
    mv="$(meta_val "$meta" "$key")"
    if [ "${TKV[$key]}" != "$mv" ]; then
      log_fail "$label timing: $key=${TKV[$key]} does not match meta $mv"
      ok=0
    fi
  done
  local exp_client exp_runtime
  if [ "${TKV[arm]}" = std-standalone ]; then
    exp_client=std
    exp_runtime=std
  else
    exp_client=leanin
    exp_runtime=leanin
  fi
  if [ "${TKV[client]}" != "$exp_client" ] || [ "${TKV[runtime]}" != "$exp_runtime" ]; then
    log_fail "$label timing: client/runtime=${TKV[client]}/${TKV[runtime]} expected $exp_client/$exp_runtime"
    ok=0
  fi
  for key in workers declared_workers connections m concurrency pending_limit requests completed \
    failed busy p50_ns p99_ns h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns h2_pull_total_ns \
    run_p50_ns run_total_ns source_open_calls source_next_calls source_open_ns source_next_ns \
    peer_port; do
    if ! is_uint "${TKV[$key]}"; then
      log_fail "$label timing: $key is not an unsigned integer: ${TKV[$key]-<missing>}"
      ok=0
    fi
  done
  for key in warmup_s measure_s wall_s req_s window_cpu_s pre_window_cpu_s total_cpu_s \
    server_cpu_s; do
    if ! is_num3 "${TKV[$key]}"; then
      log_fail "$label timing: $key is not three-decimal: ${TKV[$key]-<missing>}"
      ok=0
    fi
  done
  if ! is_num "${TKV[load_before]}" || ! is_num "${TKV[load_after]}"; then
    log_fail "$label timing: load_before/load_after not numeric"
    ok=0
  fi
  if [ "$ok" -eq 1 ]; then
    local workers exp_workers exp_conn exp_pending warm3 meas3 port
    workers="${TKV[workers]}"
    exp_workers="$(arm_workers "${TKV[arm]}")"
    if [ "$workers" != "$exp_workers" ] || [ "${TKV[declared_workers]}" != "$exp_workers" ]; then
      log_fail "$label timing: workers/declared_workers ${TKV[workers]}/${TKV[declared_workers]} expected $exp_workers"
      ok=0
    fi
    exp_conn="$(arm_connections "${TKV[arm]}" "${TKV[protocol]}" "${TKV[max_connections]}" "$workers")"
    if [ "${TKV[connections]}" != "$exp_conn" ]; then
      log_fail "$label timing: connections=${TKV[connections]} expected $exp_conn"
      ok=0
    fi
    exp_pending=64
    if [ "$((10#${TKV[concurrency]}))" -gt "$exp_pending" ]; then exp_pending="$((10#${TKV[concurrency]}))"; fi
    if [ "${TKV[pending_limit]}" != "$exp_pending" ]; then
      log_fail "$label timing: pending_limit=${TKV[pending_limit]} expected $exp_pending"
      ok=0
    fi
    warm3="$(awk -v v="$(meta_val "$meta" warmup_seconds)" 'BEGIN { printf "%.3f", v + 0 }')"
    meas3="$(awk -v v="$(meta_val "$meta" measure_seconds)" 'BEGIN { printf "%.3f", v + 0 }')"
    if [ "${TKV[warmup_s]}" != "$warm3" ] || [ "${TKV[measure_s]}" != "$meas3" ]; then
      log_fail "$label timing: warmup_s/measure_s ${TKV[warmup_s]}/${TKV[measure_s]} expected $warm3/$meas3"
      ok=0
    fi
    if [ "$((10#${TKV[completed]}))" -le 0 ]; then
      log_fail "$label timing: completed must be > 0"
      ok=0
    fi
    if [ "${TKV[failed]}" -ne 0 ] || [ "${TKV[busy]}" -ne 0 ]; then
      log_fail "$label timing: failed/busy must be 0: ${TKV[failed]}/${TKV[busy]}"
      ok=0
    fi
    if [ "$((10#${TKV[requests]}))" -ne "$((10#${TKV[completed]} + 10#${TKV[failed]} + 10#${TKV[busy]}))" ]; then
      log_fail "$label timing: requests does not equal completed+failed+busy"
      ok=0
    fi
    if [ "$((10#${TKV[p50_ns]}))" -gt "$((10#${TKV[p99_ns]}))" ]; then
      log_fail "$label timing: p50_ns > p99_ns"
      ok=0
    fi
    if [ "$((10#${TKV[run_total_ns]}))" -gt 0 ] &&
      [ "$((10#${TKV[run_p50_ns]}))" -gt "$((10#${TKV[run_total_ns]}))" ]; then
      log_fail "$label timing: run_p50_ns > run_total_ns"
      ok=0
    fi
    if [ "$((10#${TKV[h2_open_total_ns]}))" -gt 0 ] &&
      [ "$((10#${TKV[h2_open_p50_ns]}))" -gt "$((10#${TKV[h2_open_total_ns]}))" ]; then
      log_fail "$label timing: h2_open_p50_ns > h2_open_total_ns"
      ok=0
    fi
    if [ "$((10#${TKV[h2_pull_total_ns]}))" -gt 0 ] &&
      [ "$((10#${TKV[h2_pull_p50_ns]}))" -gt "$((10#${TKV[h2_pull_total_ns]}))" ]; then
      log_fail "$label timing: h2_pull_p50_ns > h2_pull_total_ns"
      ok=0
    fi
    if ! awk -v total="${TKV[total_cpu_s]}" -v win="${TKV[window_cpu_s]}" \
      -v pre="${TKV[pre_window_cpu_s]}" \
      'BEGIN { t=total+0; w=win+0; p=pre+0; d=t-p-w; if (d < 0) d = -d; exit !(t >= w && d <= 0.002) }'; then
      log_fail "$label timing: cpu relations invalid (total=${TKV[total_cpu_s]} pre=${TKV[pre_window_cpu_s]} window=${TKV[window_cpu_s]})"
      ok=0
    fi
    port="${TKV[peer_port]}"
    if [ "$((10#$port))" -lt 1 ] || [ "$((10#$port))" -gt 65535 ]; then
      log_fail "$label timing: peer_port out of range: $port"
      ok=0
    fi
    if [ "${TKV[protocol]}" = h1 ]; then
      for key in h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns h2_pull_total_ns; do
        if [ "${TKV[$key]}" != 0 ]; then
          log_fail "$label timing: h1 row has nonzero $key=${TKV[$key]}"
          ok=0
        fi
      done
    fi
    if [ "$is_leanin_row" -eq 1 ] && [ "$exp_client" = leanin ]; then
      local exp_tc exp_ll
      read -r exp_tc exp_ll < <(expected_construction_for "${TKV[arm]}" "${TKV[workers]}" "${TKV[concurrency]}")
      if [ "${TKV[task_count]}" != "$exp_tc" ] || [ "${TKV[lane_loops]}" != "$exp_ll" ]; then
        log_fail "$label timing: construction task_count/lane_loops=${TKV[task_count]}/${TKV[lane_loops]} expected $exp_tc/$exp_ll"
        ok=0
      fi
    fi
  fi
  return $((1 - ok))
}

validate_raw_against_timing() {
  local label="$1" line="$2" meta="$3" key ok=1
  local -a keys=("${RAW_KEYS[@]}")
  if row_is_leanin "$line"; then
    keys=("${LEANIN_RAW_KEYS[@]}")
  fi
  parse_keyed_line RKV "$label raw" "$line" cinv-client $((1 + ${#keys[@]})) \
    "${keys[@]}" || return 1
  for key in "${keys[@]}"; do
    if [ "${RKV[$key]}" != "${TKV[$key]-<missing>}" ]; then
      log_fail "$label raw: $key=${RKV[$key]} does not match timing row ${TKV[$key]-<missing>}"
      ok=0
    fi
  done
  validate_raw_relations "$label" "$meta" || ok=0
  return $((1 - ok))
}

capture_row_construction() {
  local row_file="$1" line tc ll
  line="$(grep '^cinv-client ' "$row_file" | head -n 1)"
  tc="$(token_value_from_line "$line" task_count || true)"
  ll="$(token_value_from_line "$line" lane_loops || true)"
  printf '%s %s\n' "$tc" "$ll"
}

drop_inv_key_token() {
  local key="$1"
  awk -v k="$key=" '{ out=""; for (i=1; i<=NF; i++) { if (index($i,k) != 1) out = (out == "" ? $i : out " " $i) } print out }'
}

extract_inv_key_token() {
  local line="$1" key="$2"
  awk -v k="$key=" '{ for (i=1; i<=NF; i++) if (index($i,k) == 1) { print $i; exit } }' <<<"$line"
}

syn_inv_value() {
  local client="$1" key="$2"
  case "$key" in
  client) if [ "$client" = std ]; then printf 'std'; else printf 'leanin'; fi ;;
  mode) printf 'timing' ;;
  execution) printf 'interpreted' ;;
  protocol) printf 'h1' ;;
  workload) printf 'bodyless' ;;
  arm) if [ "$client" = std ]; then printf 'std-standalone'; else printf 'lean-standalone'; fi ;;
  runtime) if [ "$client" = std ]; then printf 'std'; else printf 'leanin'; fi ;;
  workers) printf '1' ;;
  declared_workers) printf '1' ;;
  connections) printf '1' ;;
  max_connections) if [ "$client" = std ]; then printf '1'; else printf 'default'; fi ;;
  m) printf '1' ;;
  concurrency) printf '1' ;;
  pending_limit) printf '64' ;;
  handshake) printf 'none' ;;
  warmup_s) printf '0.100' ;;
  measure_s) printf '0.300' ;;
  requests) printf '100' ;;
  wall_s) printf '0.400' ;;
  completed) printf '100' ;;
  failed) printf '0' ;;
  busy) printf '0' ;;
  req_s) printf '100.000' ;;
  p50_ns) printf '1000' ;;
  p99_ns) printf '2000' ;;
  window_cpu_s) printf '0.010' ;;
  pre_window_cpu_s) printf '0.000' ;;
  total_cpu_s) printf '0.010' ;;
  h2_open_p50_ns | h2_open_total_ns | h2_pull_p50_ns | h2_pull_total_ns | \
    run_p50_ns | run_total_ns | source_open_calls | source_next_calls | \
    source_open_ns | source_next_ns) printf '0' ;;
  total_wall_s) printf '0.500' ;;
  max_ns) printf '3000' ;;
  sampler_kind) printf 'bounded-log-histogram' ;;
  sampler_buckets) printf '514' ;;
  task_count) printf '1' ;;
  lane_loops) printf '0:1' ;;
  server_cpu_s) printf '0.050' ;;
  load_before) printf '0.10' ;;
  load_after) printf '0.20' ;;
  peer_port) printf '12345' ;;
  pinning) printf 'none' ;;
  round) printf '1' ;;
  esac
}

emit_syn_inv_row() {
  local client="$1" kind="$2" line key
  local -a keys=()
  if [ "$kind" = raw ]; then
    if [ "$client" = std ]; then keys=("${RAW_KEYS[@]}"); else keys=("${LEANIN_RAW_KEYS[@]}"); fi
    line="cinv-client"
  else
    if [ "$client" = std ]; then keys=("${TIMING_KEYS[@]}"); else keys=("${LEANIN_TIMING_KEYS[@]}"); fi
    line="cinv-timing"
  fi
  for key in "${keys[@]}"; do
    line+=" $key=$(syn_inv_value "$client" "$key")"
  done
  printf '%s\n' "$line"
}

syn_row_validate_pair() {
  local meta="$1" timing="$2" raw="$3"
  validate_timing_row "synthetic" "$timing" "$meta" 1 || return 1
  validate_raw_against_timing "synthetic" "$raw" "$meta" || return 1
}

syn_row_validate_timing() {
  local meta="$1" timing="$2"
  validate_timing_row "synthetic" "$timing" "$meta" 1
}

syn_row_validate_raw() {
  local meta="$1" timing="$2" raw="$3"
  validate_timing_row "synthetic" "$timing" "$meta" 1 || return 1
  validate_raw_against_timing "synthetic" "$raw" "$meta" || return 1
}

run_syn_row_control() {
  local expect="$1" label="$2" frag="$3"
  shift 3
  local out rc=0
  out="$("$@" 2>&1)" || rc=$?
  if [ "$expect" = accept ]; then
    if [ "$rc" -eq 0 ]; then
      printf 'PASS synthetic row %s: valid fixture accepted\n' "$label"
    else
      log_fail "synthetic row $label: valid fixture rejected: $out"
    fi
  else
    if [ "$rc" -eq 0 ]; then
      log_fail "synthetic row $label: invalid fixture accepted"
      return 0
    fi
    if [ -n "$frag" ] && [[ $out != *"$frag"* ]]; then
      log_fail "synthetic row $label: rejected with unexpected diagnostic: $out"
    fi
    printf 'PASS synthetic row %s: invalid fixture rejected\n' "$label"
  fi
}

run_synthetic_row_controls() {
  local dir="$tmp_dir/synthetic-rows"
  mkdir -p "$dir" || {
    log_fail "synthetic row controls: could not create directory"
    return 1
  }
  local meta_leanin="$dir/meta.leanin" meta_std="$dir/meta.std"
  cat >"$meta_leanin" <<'EOF'
cinv-meta mode=timing
cinv-meta protocol=h1
cinv-meta workload=bodyless
cinv-meta arm=lean-standalone
cinv-meta execution=interpreted
cinv-meta max_connections=default
cinv-meta m=1
cinv-meta concurrency=1
cinv-meta handshake=none
cinv-meta pinning=none
cinv-meta warmup_seconds=0.1
cinv-meta measure_seconds=0.3
EOF
  cat >"$meta_std" <<'EOF'
cinv-meta mode=timing
cinv-meta protocol=h1
cinv-meta workload=bodyless
cinv-meta arm=std-standalone
cinv-meta execution=interpreted
cinv-meta max_connections=1
cinv-meta m=1
cinv-meta concurrency=1
cinv-meta handshake=none
cinv-meta pinning=none
cinv-meta warmup_seconds=0.1
cinv-meta measure_seconds=0.3
EOF
  local leanin_raw leanin_timing std_raw std_timing
  leanin_raw="$(emit_syn_inv_row leanin raw)"
  leanin_timing="$(emit_syn_inv_row leanin timing)"
  std_raw="$(emit_syn_inv_row std raw)"
  std_timing="$(emit_syn_inv_row std timing)"

  run_syn_row_control accept leanin-pair "" syn_row_validate_pair "$meta_leanin" "$leanin_timing" "$leanin_raw"
  run_syn_row_control accept std-pair "" syn_row_validate_pair "$meta_std" "$std_timing" "$std_raw"

  local tail_tokens="" tk
  for tk in "${LEANIN_TAIL_KEYS[@]}"; do
    tail_tokens+=" $(extract_inv_key_token "$leanin_timing" "$tk")"
  done
  local timing_without_tail
  timing_without_tail="$(printf '%s\n' "$leanin_timing" | drop_inv_key_token total_wall_s)"
  for tk in max_ns sampler_kind sampler_buckets task_count lane_loops; do
    timing_without_tail="$(printf '%s\n' "$timing_without_tail" | drop_inv_key_token "$tk")"
  done

  run_syn_row_control reject leanin-raw-missing-tail "expected 45 tokens" \
    syn_row_validate_raw "$meta_leanin" "$leanin_timing" \
    "${leanin_raw/ total_wall_s=0.500 max_ns=3000 sampler_kind=bounded-log-histogram sampler_buckets=514 task_count=1 lane_loops=0:1/}"
  run_syn_row_control reject leanin-timing-missing-tail "expected 51 tokens" \
    syn_row_validate_timing "$meta_leanin" "$timing_without_tail"
  local missing_key
  for missing_key in "${LEANIN_TAIL_KEYS[@]}"; do
    run_syn_row_control reject "leanin-timing-missing-$missing_key" "expected 51 tokens" \
      syn_row_validate_timing "$meta_leanin" \
      "$(printf '%s\n' "$leanin_timing" | drop_inv_key_token "$missing_key")"
    run_syn_row_control reject "leanin-raw-missing-$missing_key" "expected 45 tokens" \
      syn_row_validate_raw "$meta_leanin" "$leanin_timing" \
      "$(printf '%s\n' "$leanin_raw" | drop_inv_key_token "$missing_key")"
  done
  run_syn_row_control reject leanin-timing-wrong-sampler-kind "sampler_kind" \
    syn_row_validate_timing "$meta_leanin" \
    "${leanin_timing/sampler_kind=bounded-log-histogram/sampler_kind=array}"
  run_syn_row_control reject leanin-timing-buckets-513 "expected 514" \
    syn_row_validate_timing "$meta_leanin" \
    "${leanin_timing/sampler_buckets=514/sampler_buckets=513}"
  run_syn_row_control reject leanin-timing-buckets-zero "sampler_buckets is not a positive integer" \
    syn_row_validate_timing "$meta_leanin" \
    "${leanin_timing/sampler_buckets=514/sampler_buckets=0}"
  run_syn_row_control reject leanin-timing-total-wall-short "total_wall_s" \
    syn_row_validate_timing "$meta_leanin" \
    "${leanin_timing/total_wall_s=0.500/total_wall_s=0.5}"
  run_syn_row_control reject leanin-timing-total-wall-text "total_wall_s" \
    syn_row_validate_timing "$meta_leanin" \
    "${leanin_timing/total_wall_s=0.500/total_wall_s=abc}"
  run_syn_row_control reject leanin-timing-max-ns-negative "max_ns" \
    syn_row_validate_timing "$meta_leanin" \
    "${leanin_timing/max_ns=3000/max_ns=-1}"
  run_syn_row_control reject leanin-timing-max-ns-lt-p99 "max_ns < p99_ns" \
    syn_row_validate_timing "$meta_leanin" \
    "${leanin_timing/p99_ns=2000/p99_ns=9000}"
  run_syn_row_control reject leanin-timing-task-count-zero "task_count" \
    syn_row_validate_timing "$meta_leanin" \
    "${leanin_timing/task_count=1/task_count=0}"
  run_syn_row_control reject leanin-timing-lane-malformed "lane_loops" \
    syn_row_validate_timing "$meta_leanin" \
    "${leanin_timing/lane_loops=0:1/lane_loops=0-1}"
  run_syn_row_control reject leanin-timing-lane-sum "lane_loops loop sum" \
    syn_row_validate_timing "$meta_leanin" \
    "${leanin_timing/lane_loops=0:1/lane_loops=0:2}"
  run_syn_row_control reject leanin-timing-tail-order "position" \
    syn_row_validate_timing "$meta_leanin" \
    "${leanin_timing/sampler_kind=bounded-log-histogram sampler_buckets=514/sampler_buckets=514 sampler_kind=bounded-log-histogram}"
  run_syn_row_control reject leanin-timing-tail-after-pinning "total_wall_s" \
    syn_row_validate_timing "$meta_leanin" "${timing_without_tail}$tail_tokens"
  run_syn_row_control reject leanin-raw-wrong-sampler-kind "sampler_kind" \
    syn_row_validate_raw "$meta_leanin" "$leanin_timing" \
    "${leanin_raw/sampler_kind=bounded-log-histogram/sampler_kind=array}"
  run_syn_row_control reject leanin-raw-task-count-zero "task_count" \
    syn_row_validate_raw "$meta_leanin" "$leanin_timing" \
    "${leanin_raw/task_count=1/task_count=0}"
  run_syn_row_control reject leanin-raw-lane-sum "lane_loops loop sum" \
    syn_row_validate_raw "$meta_leanin" "$leanin_timing" \
    "${leanin_raw/lane_loops=0:1/lane_loops=0:2}"
  run_syn_row_control reject leanin-raw-max-ns-lt-p99 "max_ns < p99_ns" \
    syn_row_validate_raw "$meta_leanin" "$leanin_timing" \
    "${leanin_raw/p99_ns=2000/p99_ns=9000}"
  run_syn_row_control reject leanin-raw-tail-order "position" \
    syn_row_validate_raw "$meta_leanin" "$leanin_timing" \
    "${leanin_raw/sampler_kind=bounded-log-histogram sampler_buckets=514/sampler_buckets=514 sampler_kind=bounded-log-histogram}"
  run_syn_row_control reject leanin-tail-binding "total_wall_s" \
    syn_row_validate_pair "$meta_leanin" \
    "${leanin_timing/total_wall_s=0.500/total_wall_s=0.501}" "$leanin_raw"
  run_syn_row_control reject std-raw-with-tail "expected 39 tokens" \
    syn_row_validate_raw "$meta_std" "$std_timing" "$std_raw$tail_tokens"
  run_syn_row_control reject std-timing-with-tail "expected 45 tokens" \
    syn_row_validate_timing "$meta_std" "$std_timing$tail_tokens"
}

check_timing_raw_files() {
  # $1 label, $2 out_dir, $3 out_abs, $4 arm, $5 proto, $6 workload, $7 rounds, $8 metered yes/no
  # $9 meta_file, ${10} stdout_file, ${11} kind, ${12} handshake
  local label="$1" out_dir="$2" out_abs="$3" arm="$4" proto="$5" workload="$6"
  local rounds="$7" metered="$8" meta="$9" stdout="${10}" kind="${11}"
  local handshake="${12:-none}"
  local round base out_file row_file meter_file err_file peer_out peer_err
  local row_line meter_line raw_line meta_file port_line
  local ok=1
  for ((round = 1; round <= rounds; round++)); do
    base="$out_dir/round${round}-${arm}-${proto}-${workload}-${handshake}"
    out_file="$base.out"
    row_file="$base.row"
    meter_file="$base.meter"
    err_file="$base.err"
    peer_out="$base.peer.out"
    peer_err="$base.peer.err"
    for f in "$out_file" "$row_file" "$err_file" "$peer_out" "$peer_err"; do
      if [ ! -f "$f" ]; then
        log_fail "$label round $round: missing raw file $f"
        ok=0
      fi
    done
    [ "$ok" -eq 1 ] || continue
    if [ "$metered" = yes ]; then
      if [ ! -f "$meter_file" ]; then
        log_fail "$label round $round: missing meter raw file $meter_file"
        ok=0
      fi
    elif [ -e "$meter_file" ]; then
      log_fail "$label round $round: unexpected meter raw file $meter_file"
      ok=0
    fi

    row_line="$(grep "^cinv-timing " "$stdout" | sed -n "${round}p")"
    validate_timing_row "$label round $round" "$row_line" "$meta" "$round" || ok=0
    raw_line="$(grep '^cinv-client ' "$out_file" || true)"
    if [ "$(printf '%s\n' "$raw_line" | grep -c '^cinv-client ' || true)" -ne 1 ]; then
      log_fail "$label round $round: raw capture does not contain exactly one cinv-client row"
      ok=0
      continue
    fi
    if [ "$(cat "$row_file")" != "$raw_line" ]; then
      log_fail "$label round $round: raw .row does not equal the cinv-client row in .out"
      ok=0
    fi
    validate_raw_against_timing "$label round $round" "$raw_line" "$meta" || ok=0

    port_line="$(grep -c '^PORT [0-9]\{1,5\}$' "$peer_out" || true)"
    if [ "$port_line" -ne 1 ]; then
      log_fail "$label round $round: peer.out does not have exactly one PORT line"
      ok=0
    else
      local pout_port
      pout_port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$peer_out" | head -n1)"
      if [ "${TKV[peer_port]}" != "$pout_port" ]; then
        log_fail "$label round $round: timing peer_port=${TKV[peer_port]} does not match peer PORT $pout_port"
        ok=0
      fi
    fi

    if [ "$metered" = yes ]; then
      meter_line="$(grep "^cinv-meter " "$stdout" | sed -n "${round}p")"
      validate_meter_row "$label round $round" "$meter_line" "$meta" || ok=0
      if [ ! -f "$meter_file" ] || [ "$(cat "$meter_file")" != "$meter_line" ]; then
        log_fail "$label round $round: raw .meter does not equal the cinv-meter row"
        ok=0
      fi
      local meter_ln client_ln
      meter_ln="$(grep -n '^cinv-meter ' "$out_file" | head -n1 | cut -d: -f1)"
      client_ln="$(grep -n '^cinv-client ' "$out_file" | head -n1 | cut -d: -f1)"
      if [ -z "$meter_ln" ] || [ -z "$client_ln" ] || [ "$meter_ln" -ge "$client_ln" ]; then
        log_fail "$label round $round: driver capture does not place cinv-meter before cinv-client"
        ok=0
      fi
    else
      if grep -q '^cinv-meter ' "$out_file"; then
        log_fail "$label round $round: unexpected cinv-meter row in driver capture"
        ok=0
      fi
    fi

    if ! grep -q '^# raw topology$' "$out_abs/metadata.txt" ||
      ! grep -q '^# toolchain$' "$out_abs/metadata.txt"; then
      log_fail "$label round $round: metadata.txt missing raw topology/toolchain sections"
      ok=0
    fi

    case "$kind" in
    bodyless_h1)
      if [ "${TKV[h2_open_total_ns]}" -ne 0 ] || [ "${TKV[h2_pull_total_ns]}" -ne 0 ] ||
        [ "${TKV[h2_open_p50_ns]}" -ne 0 ] || [ "${TKV[h2_pull_p50_ns]}" -ne 0 ]; then
        log_fail "$label round $round: h1 bodyless has nonzero h2 stage timers"
        ok=0
      fi
      if [ "${TKV[run_total_ns]}" -le 0 ] || [ "${TKV[run_p50_ns]}" -le 0 ]; then
        log_fail "$label round $round: h1 bodyless has zero run stage timers"
        ok=0
      fi
      for key in source_open_calls source_next_calls source_open_ns source_next_ns; do
        if [ "${TKV[$key]}" -ne 0 ]; then
          log_fail "$label round $round: bodyless has nonzero $key=${TKV[$key]}"
          ok=0
        fi
      done
      ;;
    upload_h1)
      if [ "${TKV[source_open_calls]}" != "${TKV[completed]}" ]; then
        log_fail "$label round $round: upload source_open_calls=${TKV[source_open_calls]} != completed=${TKV[completed]}"
        ok=0
      fi
      if [ "${TKV[source_open_calls]}" -le 0 ] ||
        [ "${TKV[source_next_calls]}" -lt "$((8 * ${TKV[source_open_calls]}))" ] ||
        [ "${TKV[source_next_calls]}" -gt "$((9 * ${TKV[source_open_calls]}))" ]; then
        log_fail "$label round $round: upload source_next_calls=${TKV[source_next_calls]} not in [8,9]*source_open_calls=${TKV[source_open_calls]}"
        ok=0
      fi
      if [ "${TKV[source_open_ns]}" -le 0 ] || [ "${TKV[source_next_ns]}" -le 0 ]; then
        log_fail "$label round $round: upload source timers are not positive"
        ok=0
      fi
      if [ "${TKV[h2_open_total_ns]}" -ne 0 ] || [ "${TKV[h2_pull_total_ns]}" -ne 0 ]; then
        log_fail "$label round $round: h1 upload has nonzero h2 stage timers"
        ok=0
      fi
      if [ "${TKV[run_total_ns]}" -le 0 ]; then
        log_fail "$label round $round: h1 upload has zero run_total_ns"
        ok=0
      fi
      ;;
    streaming_h2)
      if [ "${TKV[h2_open_total_ns]}" -le 0 ] || [ "${TKV[h2_pull_total_ns]}" -le 0 ]; then
        log_fail "$label round $round: h2 streaming requires positive h2_open_total_ns and h2_pull_total_ns"
        ok=0
      fi
      if [ "${TKV[h2_open_p50_ns]}" -le 0 ] || [ "${TKV[h2_pull_p50_ns]}" -le 0 ]; then
        log_fail "$label round $round: h2 streaming requires positive h2_open_p50_ns and h2_pull_p50_ns"
        ok=0
      fi
      for key in source_open_calls source_next_calls source_open_ns source_next_ns; do
        if [ "${TKV[$key]}" -ne 0 ]; then
          log_fail "$label round $round: h2 streaming has nonzero $key=${TKV[$key]}"
          ok=0
        fi
      done
      ;;
    std_h1)
      if [ "${TKV[client]}" != std ] || [ "${TKV[runtime]}" != std ]; then
        log_fail "$label round $round: std row client/runtime=${TKV[client]}/${TKV[runtime]} expected std/std"
        ok=0
      fi
      if [ "${TKV[connections]}" != 1 ] || [ "${TKV[max_connections]}" != 1 ]; then
        log_fail "$label round $round: std connections/max_connections must be 1/1"
        ok=0
      fi
      if [ "${TKV[h2_open_total_ns]}" -ne 0 ] || [ "${TKV[h2_pull_total_ns]}" -ne 0 ]; then
        log_fail "$label round $round: std h1 row has nonzero h2 stage timers"
        ok=0
      fi
      if [ "${TKV[run_total_ns]}" -le 0 ]; then
        log_fail "$label round $round: std h1 row has zero run_total_ns"
        ok=0
      fi
      for key in source_open_calls source_next_calls source_open_ns source_next_ns; do
        if [ "${TKV[$key]}" -ne 0 ]; then
          log_fail "$label round $round: std bodyless has nonzero $key=${TKV[$key]}"
          ok=0
        fi
      done
      ;;
    handshake_h1)
      if [ "${TKV[workload]}" != handshake ] || [ "${TKV[handshake]}" != "$handshake" ]; then
        log_fail "$label round $round: handshake row workload/handshake=${TKV[workload]}/${TKV[handshake]} expected handshake/$handshake"
        ok=0
      fi
      if [ "${TKV[h2_open_total_ns]}" -ne 0 ] || [ "${TKV[h2_pull_total_ns]}" -ne 0 ] ||
        [ "${TKV[h2_open_p50_ns]}" -ne 0 ] || [ "${TKV[h2_pull_p50_ns]}" -ne 0 ]; then
        log_fail "$label round $round: h1 handshake has nonzero h2 stage timers"
        ok=0
      fi
      for key in source_open_calls source_next_calls source_open_ns source_next_ns; do
        if [ "${TKV[$key]}" -ne 0 ]; then
          log_fail "$label round $round: handshake has nonzero $key=${TKV[$key]}"
          ok=0
        fi
      done
      ;;
    esac
  done
  # metadata.txt meta block must equal the stdout meta block.
  local meta_from_meta="$tmp_dir/$label.metadata-meta"
  head -n "${#META_KEYS[@]}" "$out_abs/metadata.txt" >"$meta_from_meta" || true
  if ! cmp -s "$meta" "$meta_from_meta"; then
    log_fail "$label: metadata.txt leading meta block does not match stdout cinv-meta rows"
    ok=0
  fi
  return $((1 - ok))
}

verify_timing_run() {
  # $1 label, $2 rc, $3 stdout, $4 stderr, $5 out_dir, $6 expected_exec, $7 arm, $8 proto,
  # $9 workload, ${10} warmup_s option, ${11} measure_s option, ${12} rounds, ${13} metered yes/no,
  # ${14} kind, ${15} handshake, ${16} concurrency (default 1)
  local label="$1" rc="$2" stdout="$3" stderr="$4" out_dir="$5" expected_exec="$6"
  local arm="$7" proto="$8" workload="$9" warmup_s="${10}" measure_s="${11}"
  local rounds="${12}" metered="${13}" kind="${14}" handshake="${15:-none}"
  local expected_concurrency="${16:-1}"
  local ok=1 out_abs meta total_lines expected_lines i offset expected_prefix
  if [ "$rc" -ne 0 ]; then
    log_fail "$label: exited $rc, expected 0"
    tail -n 20 "$stderr" >&2 || true
    return 1
  fi
  if [ ! -d "$out_dir" ]; then
    log_fail "$label: --out directory missing: $out_dir"
    return 1
  fi
  out_abs="$(cd "$out_dir" && pwd)"
  meta="$tmp_dir/$label.meta"
  grep '^cinv-meta ' "$stdout" >"$meta" || true
  validate_meta_block "$label" "$meta" || ok=0
  validate_meta_general "$label" "$meta" || ok=0
  total_lines="$(wc -l <"$stdout" | tr -d ' ')"
  local meter_extra=0
  if [ "$metered" = yes ]; then meter_extra=1; fi
  expected_lines=$(( ${#META_KEYS[@]} + rounds * (1 + meter_extra) ))
  if [ "$total_lines" -ne "$expected_lines" ]; then
    log_fail "$label: stdout has $total_lines lines, expected $expected_lines"
    ok=0
  fi
  head -n "${#META_KEYS[@]}" "$stdout" >"$tmp_dir/$label.head" || true
  if ! cmp -s "$tmp_dir/$label.head" "$meta"; then
    log_fail "$label: leading stdout block is not exactly the cinv-meta block"
    ok=0
  fi
  offset=${#META_KEYS[@]}
  for ((i = 1; i <= rounds; i++)); do
    if [ "$metered" = yes ]; then
      offset=$((offset + 1))
      expected_prefix="$(sed -n "${offset}p" "$stdout" | cut -d' ' -f1-2)"
      if [ "$expected_prefix" != "cinv-meter client=leanin" ]; then
        log_fail "$label: line $offset expected cinv-meter before round $i timing row, got: $(sed -n "${offset}p" "$stdout")"
        ok=0
      fi
    fi
    offset=$((offset + 1))
    expected_prefix="$(sed -n "${offset}p" "$stdout" | cut -d' ' -f1)"
    if [ "$expected_prefix" != "cinv-timing" ]; then
      log_fail "$label: line $offset expected cinv-timing row for round $i"
      ok=0
    fi
  done
  if [ "$offset" -ne "$total_lines" ]; then
    log_fail "$label: trailing lines after timing rows"
    ok=0
  fi
  if [ "$ok" -eq 1 ]; then
    local mval expected_m exp_conn
    mval="$(meta_val "$meta" m)"
    if [ "$proto" = h2 ]; then expected_m=8; else expected_m=1; fi
    if [ "$mval" != "$expected_m" ]; then
      log_fail "$label meta: m=$mval expected $expected_m"
      ok=0
    fi
    exp_conn="$(arm_connections "$arm" "$proto" default "$(arm_workers "$arm")")"
    if [ "$arm" = std-standalone ]; then exp_conn=1; fi
    require_meta_eq "$label" "$meta" mode timing || ok=0
    require_meta_eq "$label" "$meta" execution "$expected_exec" || ok=0
    check_meta_native_provenance "$label" "$meta" "$expected_exec" "$arm" || ok=0
    require_meta_eq "$label" "$meta" arm "$arm" || ok=0
    require_meta_eq "$label" "$meta" protocol "$proto" || ok=0
    require_meta_eq "$label" "$meta" workload "$workload" || ok=0
    require_meta_eq "$label" "$meta" handshake "$handshake" || ok=0
    local expected_maxconn=default
    if [ "$arm" = std-standalone ]; then expected_maxconn=1; fi
    require_meta_eq "$label" "$meta" max_connections "$expected_maxconn" || ok=0
    require_meta_eq "$label" "$meta" m "$expected_m" || ok=0
    require_meta_eq "$label" "$meta" clients 1 || ok=0
    require_meta_eq "$label" "$meta" concurrency "$expected_concurrency" || ok=0
    require_meta_eq "$label" "$meta" requests 0 || ok=0
    require_meta_eq "$label" "$meta" warmup_requests 0 || ok=0
    require_meta_eq "$label" "$meta" warmup_seconds "$warmup_s" || ok=0
    require_meta_eq "$label" "$meta" measure_seconds "$measure_s" || ok=0
    require_meta_eq "$label" "$meta" out_dir "$out_abs" || ok=0
    require_meta_eq "$label" "$meta" server_cpus "$RUN_SERVER_CPUS" || ok=0
    require_meta_eq "$label" "$meta" client_cpus "$RUN_CLIENT_CPUS" || ok=0
    require_meta_eq "$label" "$meta" pinning "$RUN_PINNING" || ok=0
    check_timing_raw_files "$label" "$out_dir" "$out_abs" "$arm" "$proto" "$workload" \
      "$rounds" "$metered" "$meta" "$stdout" "$kind" "$handshake" || ok=0
  fi
  return $((1 - ok))
}

validate_cg_output() {
  # $1 label, $2 output file, $3 expected execution, $4 expected requests, $5 expected top,
  # $6 expected total ("-" skips independent-total check)
  local label="$1" file="$2" exec_exp="$3" req_exp="$4" top_exp="$5" total_exp="$6"
  local out
  if ! out="$(LC_ALL=C awk -v exec_exp="$exec_exp" -v req_exp="$req_exp" -v top_exp="$top_exp" \
    -v total_exp="$total_exp" -v bucket_order="$BUCKET_ORDER_STR" \
    -v category_order="$CATEGORY_ORDER_STR" '
function ew(msg) {
  print "ERROR: " msg
  bad = 1
  exit 1
}
function digits_ok(s) { return s ~ /^[0-9]+$/ }
function num3_ok(s) { return s ~ /^[0-9]+\.[0-9][0-9][0-9]$/ }
function one_dec_ok(s) { return s ~ /^[0-9]+\.[0-9]$/ }
function kv_value(tok, key,    p) {
  if (index(tok, key "=") != 1) return ""
  return substr(tok, length(key) + 2)
}
BEGIN {
  nb = split(bucket_order, buckets, " ")
  nc = split(category_order, cats, " ")
  state = "profile"
  cat_idx = 0
  bucket_idx = 0
  alloc_seen = 0
  alloc_symbol_count = 0
  alloc_symbol_calls_sum = 0
  alloc_symbol_ir_sum = 0
  blocking_seen = 0
  blocking_calls = 0
  blocking_ir = 0
  blocking_symbol_count = 0
  blocking_symbol_calls_sum = 0
  blocking_symbol_ir_sum = 0
  bucket_calls_sum = 0
  bprev_calls = ""
  bprev_ir = ""
  bprev_sym = ""
  syscall_count = 0
  symbol_count = 0
  started_symbols = 0
  started_syscalls = 0
  prev_kind = ""
  prev_calls = ""
  prev_ir = ""
  prev_sym = ""
}
{
  line = $0
  if (line ~ /\t/ || line ~ /^ / || line ~ / $/ || line ~ /  /) ew("line " NR ": malformed whitespace")
  n = split(line, t, " ")
  if (n < 2 || t[1] != "cinv-cg") ew("line " NR ": does not start with cinv-cg: " line)
  kind = t[2]
  if (state == "profile") {
    if (kind != "profile") ew("line " NR ": expected profile line first, got " kind)
    if (n != 6) ew("line " NR ": profile row expects 6 tokens, got " n)
    ev = kv_value(t[3], "execution")
    if (ev == "") ew("line " NR ": execution token malformed")
    if (ev != exec_exp) ew("line " NR ": execution=" ev " expected " exec_exp)
    tot = kv_value(t[4], "Ir_total")
    if (tot == "" || !digits_ok(tot)) ew("line " NR ": Ir_total malformed")
    total = tot + 0
    req = kv_value(t[5], "requests")
    if (req == "" || !digits_ok(req)) ew("line " NR ": requests malformed")
    if (req + 0 != req_exp + 0) ew("line " NR ": requests=" req " expected " req_exp)
    ipr = kv_value(t[6], "ir_per_req")
    if (ipr == "" || !one_dec_ok(ipr)) ew("line " NR ": ir_per_req malformed")
    if (total <= 0) ew("line " NR ": Ir_total must be positive")
    if (ipr != sprintf("%.1f", total / (req + 0))) ew("line " NR ": ir_per_req=" ipr " does not equal Ir_total/requests")
    if (total_exp != "-" && total != total_exp + 0) ew("line " NR ": Ir_total=" total " expected fixture total " total_exp)
    state = "categories"
    cat_idx = 1
    next
  }
  if (state == "categories") {
    if (kind != "category") ew("line " NR ": expected category row, got " kind)
    if (n != 5) ew("line " NR ": category row expects 5 tokens, got " n)
    if (t[3] != cats[cat_idx]) ew("line " NR ": category order expected " cats[cat_idx] ", got " t[3])
    irv = kv_value(t[4], "ir")
    if (irv == "" || !digits_ok(irv)) ew("line " NR ": category ir malformed")
    sh = kv_value(t[5], "share_pct")
    if (sh == "" || !one_dec_ok(sh)) ew("line " NR ": category share_pct malformed")
    cir = irv + 0
    cat_sum += cir
    exp_share = cir * 100.0 / total
    if (sh + 0 < exp_share - 0.06 || sh + 0 > exp_share + 0.06) ew("line " NR ": share_pct=" sh " inconsistent with ir=" cir)
    cat_idx++
    if (cat_idx > nc) state = "alloc"
    next
  }
  if (state == "alloc") {
    if (kind != "alloc") ew("line " NR ": expected alloc summary row, got " kind)
    if (n != 5) ew("line " NR ": alloc row expects 5 tokens, got " n)
    cv = kv_value(t[3], "calls")
    iv = kv_value(t[4], "ir")
    pv = kv_value(t[5], "ir_per_req")
    if (cv == "" || !digits_ok(cv)) ew("line " NR ": alloc calls malformed")
    if (iv == "" || !digits_ok(iv)) ew("line " NR ": alloc ir malformed")
    if (pv == "" || !one_dec_ok(pv)) ew("line " NR ": alloc ir_per_req malformed")
    alloc_calls = cv + 0
    alloc_ir = iv + 0
    if (pv != sprintf("%.1f", alloc_ir / (req_exp + 0))) ew("line " NR ": alloc ir_per_req does not match alloc ir/requests")
    alloc_seen = 1
    state = "alloc_symbols"
    next
  }
  if (state == "alloc_symbols" || state == "buckets") {
    if (kind == "alloc-symbol") {
      if (state != "alloc_symbols") ew("line " NR ": alloc-symbol row after bucket rows")
      if (n != 5) ew("line " NR ": alloc-symbol row expects 5 tokens, got " n)
      sym = kv_value(t[3], "symbol")
      cv = kv_value(t[4], "calls")
      iv = kv_value(t[5], "ir")
      if (sym == "") ew("line " NR ": alloc-symbol symbol malformed")
      if (cv == "" || !digits_ok(cv)) ew("line " NR ": alloc-symbol calls malformed")
      if (iv == "" || !digits_ok(iv)) ew("line " NR ": alloc-symbol ir malformed")
      if (alloc_symbol_count > 0) {
        if (prev_calls + 0 < cv + 0) ew("line " NR ": alloc-symbol not sorted by calls descending")
        if (prev_calls + 0 == cv + 0 && prev_ir + 0 < iv + 0) ew("line " NR ": alloc-symbol not sorted by ir descending within calls")
        if (prev_calls + 0 == cv + 0 && prev_ir + 0 == iv + 0 && sym < prev_sym) ew("line " NR ": alloc-symbol not sorted by symbol ascending within ties")
      }
      prev_calls = cv; prev_ir = iv; prev_sym = sym
      alloc_symbol_count++
      alloc_symbol_calls_sum += cv + 0
      alloc_symbol_ir_sum += iv + 0
      next
    }
    if (kind == "bucket") {
      if (state == "alloc_symbols") state = "buckets"
      if (n != 5) ew("line " NR ": bucket row expects 5 tokens, got " n)
      if (bucket_idx >= nb) ew("line " NR ": more than " nb " bucket rows")
      bname = buckets[bucket_idx + 1]
      if (t[3] != bname) ew("line " NR ": bucket order expected " bname ", got " t[3])
      iv = kv_value(t[4], "ir")
      cv = kv_value(t[5], "calls")
      if (iv == "" || !digits_ok(iv)) ew("line " NR ": bucket ir malformed")
      if (cv == "" || !digits_ok(cv)) ew("line " NR ": bucket calls malformed")
      bucket_sum += iv + 0
      bucket_calls_sum += cv + 0
      bucket_idx++
      next
    }
    if (state == "alloc_symbols") ew("line " NR ": expected alloc-symbol or bucket row, got " kind)
    if (bucket_idx != nb) ew("line " NR ": tail row before all " nb " buckets were emitted")
    if (kind == "blocking-pool") {
      if (n != 4) ew("line " NR ": blocking-pool row expects 4 tokens, got " n)
      cv = kv_value(t[3], "calls")
      iv = kv_value(t[4], "ir")
      if (cv == "" || !digits_ok(cv)) ew("line " NR ": blocking-pool calls malformed")
      if (iv == "" || !digits_ok(iv)) ew("line " NR ": blocking-pool ir malformed")
      blocking_calls = cv + 0
      blocking_ir = iv + 0
      blocking_seen = 1
      state = "blocking_symbols"
      next
    }
    ew("line " NR ": expected blocking-pool row after all " nb " buckets, got " kind)
  }
  if (state == "blocking_symbols") {
    if (kind == "blocking-pool-symbol") {
      if (n != 5) ew("line " NR ": blocking-pool-symbol row expects 5 tokens, got " n)
      sym = kv_value(t[3], "symbol")
      cv = kv_value(t[4], "calls")
      iv = kv_value(t[5], "ir")
      if (sym == "") ew("line " NR ": blocking-pool-symbol symbol malformed")
      if (cv == "" || !digits_ok(cv)) ew("line " NR ": blocking-pool-symbol calls malformed")
      if (iv == "" || !digits_ok(iv)) ew("line " NR ": blocking-pool-symbol ir malformed")
      if (blocking_symbol_count > 0) {
        if (bprev_calls + 0 < cv + 0) ew("line " NR ": blocking-pool-symbol not sorted by calls descending")
        if (bprev_calls + 0 == cv + 0 && bprev_ir + 0 < iv + 0) ew("line " NR ": blocking-pool-symbol not sorted by ir descending within calls")
        if (bprev_calls + 0 == cv + 0 && bprev_ir + 0 == iv + 0 && sym < bprev_sym) ew("line " NR ": blocking-pool-symbol not sorted by symbol ascending within ties")
      }
      bprev_calls = cv; bprev_ir = iv; bprev_sym = sym
      blocking_symbol_count++
      blocking_symbol_calls_sum += cv + 0
      blocking_symbol_ir_sum += iv + 0
      next
    }
    if (kind == "syscall" || kind == "symbol") {
      state = "tail"
    } else {
      ew("line " NR ": expected blocking-pool-symbol or tail row, got " kind)
    }
  }
  if (state == "tail") {
    if (started_symbols && kind == "syscall") ew("line " NR ": syscall row after symbol rows")
    if (kind == "syscall") {
      if (n != 5) ew("line " NR ": syscall row expects 5 tokens, got " n)
      sym = kv_value(t[3], "symbol")
      cv = kv_value(t[4], "calls")
      iv = kv_value(t[5], "ir")
      if (sym == "") ew("line " NR ": syscall symbol malformed")
      if (cv == "" || !digits_ok(cv)) ew("line " NR ": syscall calls malformed")
      if (iv == "" || !digits_ok(iv)) ew("line " NR ": syscall ir malformed")
      if (started_syscalls) {
        if (prev_calls + 0 < cv + 0) ew("line " NR ": syscall rows not sorted by calls descending")
        if (prev_calls + 0 == cv + 0 && prev_ir + 0 < iv + 0) ew("line " NR ": syscall rows not sorted by ir descending within calls")
        if (prev_calls + 0 == cv + 0 && prev_ir + 0 == iv + 0 && sym < prev_sym) ew("line " NR ": syscall rows not sorted by symbol ascending within ties")
      }
      prev_calls = cv; prev_ir = iv; prev_sym = sym
      started_syscalls = 1
      syscall_count++
      next
    }
    if (kind == "symbol") {
      if (n != 5) ew("line " NR ": symbol row expects 5 tokens, got " n)
      sym = kv_value(t[3], "symbol")
      cv = kv_value(t[4], "calls")
      iv = kv_value(t[5], "ir")
      if (sym == "") ew("line " NR ": symbol token malformed")
      if (cv == "" || !digits_ok(cv)) ew("line " NR ": symbol calls malformed")
      if (iv == "" || !digits_ok(iv)) ew("line " NR ": symbol ir malformed")
      if (started_symbols) {
        if (sym_prev_ir + 0 < iv + 0) ew("line " NR ": symbol rows not sorted by ir descending")
        if (sym_prev_ir + 0 == iv + 0 && sym_prev_calls + 0 < cv + 0) ew("line " NR ": symbol rows not sorted by calls descending within ir")
        if (sym_prev_ir + 0 == iv + 0 && sym_prev_calls + 0 == cv + 0 && sym < sym_prev_name) ew("line " NR ": symbol rows not sorted by symbol ascending within ties")
      }
      sym_prev_ir = iv; sym_prev_calls = cv; sym_prev_name = sym
      started_symbols = 1
      symbol_count++
      next
    }
    ew("line " NR ": unexpected tail row kind " kind)
  }
  ew("line " NR ": unexpected row kind " kind)
}
END {
  if (bad) exit 1
  if (cat_idx <= nc) ew("incomplete category rows")
  if (!alloc_seen) ew("missing alloc summary row")
  if (bucket_idx != nb) ew("expected " nb " bucket rows, got " bucket_idx)
  if (!blocking_seen) ew("missing blocking-pool summary row")
  if (symbol_count <= 0) ew("no top symbol rows emitted")
  if (alloc_symbol_count > top_exp + 0) ew("alloc-symbol rows " alloc_symbol_count " exceed --top " top_exp)
  if (blocking_symbol_count > top_exp + 0) ew("blocking-pool-symbol rows " blocking_symbol_count " exceed --top " top_exp)
  if (symbol_count > top_exp + 0) ew("symbol rows " symbol_count " exceed --top " top_exp)
  if (cat_sum != total) ew("category Ir sum " cat_sum " does not equal total " total)
  if (bucket_sum != total) ew("bucket Ir sum " bucket_sum " does not equal total " total)
  if (alloc_symbol_count < top_exp + 0) {
    if (alloc_symbol_calls_sum != alloc_calls) ew("alloc-symbol calls sum " alloc_symbol_calls_sum " != alloc calls " alloc_calls)
    if (alloc_symbol_ir_sum != alloc_ir) ew("alloc-symbol ir sum " alloc_symbol_ir_sum " != alloc ir " alloc_ir)
  }
  if (blocking_symbol_count < top_exp + 0) {
    if (blocking_symbol_calls_sum != blocking_calls) ew("blocking-pool-symbol calls sum " blocking_symbol_calls_sum " != blocking-pool calls " blocking_calls)
    if (blocking_symbol_ir_sum != blocking_ir) ew("blocking-pool-symbol ir sum " blocking_symbol_ir_sum " != blocking-pool ir " blocking_ir)
  }
  if (blocking_calls > bucket_calls_sum) ew("blocking-pool calls " blocking_calls " exceeds total bucket calls " bucket_calls_sum)
  if (blocking_ir > total) ew("blocking-pool ir " blocking_ir " exceeds total Ir " total)
  printf "OK total=%d requests=%d\n", total, req_exp
}
' "$file")"; then
    log_fail "$label cg output: $(printf '%s' "$out" | head -n 3)"
    return 1
  fi
  return 0
}

cg_row_value() {
  # $1 file, $2 kind (category|bucket), $3 name, $4 key
  awk -v kind="$2" -v name="$3" -v key="$4" '
    $1 == "cinv-cg" && $2 == kind && $3 == name {
      for (i = 4; i <= NF; i++) {
        if (index($i, key "=") == 1) { print substr($i, length(key) + 2); exit }
      }
    }
  ' "$1"
}

cg_alloc_value() {
  # $1 file, $2 key
  awk -v key="$2" '
    $1 == "cinv-cg" && $2 == "alloc" {
      for (i = 3; i <= NF; i++) {
        if (index($i, key "=") == 1) { print substr($i, length(key) + 2); exit }
      }
    }
  ' "$1"
}

cg_blocking_value() {
  # $1 file, $2 key
  awk -v key="$2" '
    $1 == "cinv-cg" && $2 == "blocking-pool" {
      for (i = 3; i <= NF; i++) {
        if (index($i, key "=") == 1) { print substr($i, length(key) + 2); exit }
      }
    }
  ' "$1"
}

validate_cg_expected_table() {
  # $1 label, $2 out file, $3 kind (category|bucket), $4 "name=value ..." pairs
  local label="$1" file="$2" kind="$3" pairs="$4" pair name exp got
  local ok=1
  for pair in $pairs; do
    name="${pair%%=*}"
    exp="${pair#*=}"
    got="$(cg_row_value "$file" "$kind" "$name" ir)"
    if [ "$got" != "$exp" ]; then
      log_fail "$label cg $kind $name ir=$got expected $exp"
      ok=0
    fi
  done
  return $((1 - ok))
}

proc_snapshot_note() {
  local label="$1" leftovers
  leftovers="$(list_root_leftovers)"
  if [ -n "$leftovers" ]; then
    log_fail "$label: leftover process(es) under repository: $(printf '%s' "$leftovers" | head -n 3)"
    return 1
  fi
  return 0
}

# ---------------------------------------------------------------------------
# Phase 1: required paths and help/CLI shape without build or peer.
# ---------------------------------------------------------------------------
phase1_before=$fail
printf 'PASS paths: investigation script, drivers, summarizer and contract present\n'

gate_path="$tmp_dir/gate-bin"
mkdir -p "$gate_path"
ln -s "$(command -v rm)" "$gate_path/rm"
ln -s "$(command -v awk)" "$gate_path/awk"
ln -s "$(command -v cat)" "$gate_path/cat"

help_out="$tmp_dir/help.stdout"
run_cinv help 20 "$gate_path" "" --help
if [ "$LAST_RC" -ne 0 ]; then
  log_fail "help: exited $LAST_RC, expected 0"
  tail -n 10 "$LAST_STDERR" >&2 || true
elif [ -s "$LAST_STDERR" ]; then
  log_fail "help: wrote stderr: $(head -n 3 "$LAST_STDERR")"
else
  help_fail=0
  for token in 'usage: bash bench/scripts/run-client-investigation.sh' 'modes:' \
    'profile' 'timing' 'compare' \
    'lean-client-n1' 'lean-client-n2' 'lean-client-n4' 'lean-client-n8' \
    'lean-standalone' 'lean-originpool' 'std-standalone' \
    'bodyless' 'small' 'upload' 'streaming' 'duplex' 'subscription' 'handshake' \
    '--arm' '--protocol' '--workload' '--handshake' '--requests' '--warmup-requests' \
    '--concurrency' '--max-connections' '--m' '--clients' '--pending-limit' \
    '--server-cpus' '--client-cpus' '--out' '--no-build' '--valgrind' \
    '--callgrind-control' '--native' '--warmup-seconds' '--measure-seconds' \
    '--rounds' '--metered' '-h, --help' \
    '--requests N (default 20)' '--warmup-requests N (default 10)' \
    '--warmup-seconds S (default 2)' '--measure-seconds S (default 5)' \
    '--rounds N (default 1)' 'backpressure' 'callgrind-tooling-unavailable'; do
    if ! grep -Fq -- "$token" "$help_out"; then
      log_fail "help: missing declared token: $token"
      help_fail=1
    fi
  done
  if grep -q '^cinv-' "$help_out"; then
    log_fail "help: emitted cinv-* rows"
    help_fail=1
  fi
  if [ "$help_fail" -eq 0 ]; then
    printf 'PASS help: lists modes, declared arms/workloads, options/defaults and host-gate note\n'
  fi
fi
run_cinv help-h 20 "$gate_path" "" -h
if [ "$LAST_RC" -ne 0 ] || [ ! -s "$LAST_STDOUT" ]; then
  log_fail "help -h: exited $LAST_RC with $(wc -c <"$LAST_STDOUT" | tr -d ' ') stdout bytes, expected 0/nonempty"
else
  printf 'PASS help-h: -h exits 0 with usage\n'
fi
run_cinv help-profile 20 "$gate_path" "" profile --help
if [ "$LAST_RC" -ne 0 ] || ! grep -Fq -- 'profile options:' "$LAST_STDOUT"; then
  log_fail "help profile --help: exited $LAST_RC or missing profile options"
else
  printf 'PASS help-profile: subcommand --help exits 0 with usage\n'
fi
if [ -e "$tmp_dir/help-out" ]; then
  log_fail "help: created an output directory"
fi
check_cleanup "help" "" || true

run_perf_direct perf-help-direct 20 --help
if [ "$LAST_RC" -ne 0 ]; then
  log_fail "compare direct help: exited $LAST_RC"
fi
run_cinv compare-help 20 "" "" compare --help
if [ "$LAST_RC" -ne 0 ]; then
  log_fail "compare --help: exited $LAST_RC"
elif [ ! -f "$tmp_dir/perf-help-direct.stdout" ] ||
  ! cmp -s "$tmp_dir/perf-help-direct.stdout" "$LAST_STDOUT"; then
  log_fail "compare --help: output differs from run-client-perf.sh --help"
elif [ -s "$LAST_STDERR" ]; then
  log_fail "compare --help: wrote stderr"
else
  printf 'PASS compare-passthrough-help: compare --help matches focused harness help byte-for-byte\n'
fi
run_perf_direct perf-bogus 20 --bogus-opt
perf_bogus_rc=$LAST_RC
run_cinv compare-bogus 20 "" "" compare --bogus-opt
if [ "$LAST_RC" -ne "$perf_bogus_rc" ] || [ "$LAST_RC" -eq 0 ]; then
  log_fail "compare-bogus: exit $LAST_RC does not match focused harness exit $perf_bogus_rc"
elif ! cmp -s "$tmp_dir/perf-bogus.stderr" "$LAST_STDERR"; then
  log_fail "compare-bogus: stderr differs from focused harness stderr"
else
  printf 'PASS compare-passthrough-error: compare error output/exit match focused harness\n'
fi
check_cleanup "compare-help" "" || true
phase_clean "$phase1_before" "phase-1: paths, help, compare passthrough"

# ---------------------------------------------------------------------------
# Phase 2: host gate and validation refusals.
# ---------------------------------------------------------------------------
phase2_before=$fail
true_bin="$TRUE_BIN"
if [ -z "$true_bin" ] || [ ! -x "$true_bin" ]; then
  true_bin="/bin/true"
fi

expect_gate() {
  # $1 label, $2 expected tool substring, $3 PATH override (empty inherit), rest args
  local label="$1" expected="$2" path_override="$3"
  shift 3
  local out_dir="$tmp_dir/gate-out-$label"
  rm -rf "$out_dir"
  run_cinv "gate-$label" 20 "$path_override" "" "$@" --out "$out_dir"
  local ok=1
  if [ "$LAST_RC" -ne 2 ]; then
    log_fail "gate-$label: exited $LAST_RC, expected 2"
    tail -n 5 "$LAST_STDERR" >&2 || true
    ok=0
  fi
  if ! grep -Fq 'FAIL callgrind-tooling-unavailable:' "$LAST_STDERR"; then
    log_fail "gate-$label: missing FAIL callgrind-tooling-unavailable diagnostic"
    ok=0
  fi
  if ! grep -Fq -- "$expected" "$LAST_STDERR"; then
    log_fail "gate-$label: diagnostic does not name $expected"
    ok=0
  fi
  if grep -q '^cinv-' "$LAST_STDOUT" "$LAST_STDERR"; then
    log_fail "gate-$label: emitted cinv-* rows"
    ok=0
  fi
  if [ -e "$out_dir" ]; then
    log_fail "gate-$label: created an output directory before the gate refusal"
    ok=0
  fi
  if [ "$ok" -eq 1 ]; then
    printf 'PASS gate-%s: exit 2 with callgrind-tooling-unavailable before build/run\n' "$label"
  fi
}

expect_gate no-valgrind 'valgrind not found' "" profile --valgrind /nonexistent/valgrind --requests 1
expect_gate no-callgrind-control 'callgrind_control not found' "" profile \
  --valgrind "$true_bin" --callgrind-control /nonexistent/callgrind_control --requests 1
expect_gate no-taskset 'taskset not found' "$gate_path" profile \
  --valgrind "$true_bin" --callgrind-control "$true_bin" --requests 1

gate_path2="$tmp_dir/gate-bin-python"
mkdir -p "$gate_path2"
ln -s "$(command -v rm)" "$gate_path2/rm"
ln -s "$(command -v awk)" "$gate_path2/awk"
ln -s "$(command -v cat)" "$gate_path2/cat"
dummy_taskset="$gate_path2/taskset"
printf '#!/bin/sh\nexit 0\n' >"$dummy_taskset"
chmod +x "$dummy_taskset"
expect_gate no-python3 'python3 not found' "$gate_path2" profile \
  --valgrind "$true_bin" --callgrind-control "$true_bin" --requests 1

expect_refusal() {
  # $1 label, $2 expected diagnostic substring, rest args
  local label="$1" expected="$2"
  shift 2
  local out_dir="$tmp_dir/refuse-out-$label"
  rm -rf "$out_dir"
  run_cinv "refuse-$label" 20 "$gate_path" "" "$@" --out "$out_dir"
  local ok=1
  if [ "$LAST_RC" -ne 1 ]; then
    log_fail "refuse-$label: exited $LAST_RC, expected 1"
    tail -n 5 "$LAST_STDERR" >&2 || true
    ok=0
  fi
  if ! grep -Fq -- "$expected" "$LAST_STDERR"; then
    log_fail "refuse-$label: stderr missing diagnostic: $expected"
    tail -n 5 "$LAST_STDERR" >&2 || true
    ok=0
  fi
  if grep -q '^cinv-' "$LAST_STDOUT" "$LAST_STDERR"; then
    log_fail "refuse-$label: emitted cinv-* rows"
    ok=0
  fi
  if [ -e "$out_dir" ]; then
    log_fail "refuse-$label: created an output directory before the refusal"
    ok=0
  fi
  if [ "$ok" -eq 1 ]; then
    printf 'PASS refusal-%s: exit 1 with diagnostic and no rows/out\n' "$label"
  fi
}

# No subcommand / unknown subcommand.
out_dir="$tmp_dir/refuse-out-nosub"
rm -rf "$out_dir"
run_cinv refuse-no-subcommand 20 "$gate_path" ""
if [ "$LAST_RC" -ne 1 ] ||
  ! grep -Fq 'expected subcommand profile|timing|compare' "$LAST_STDERR" ||
  ! grep -Fq 'usage: bash bench/scripts/run-client-investigation.sh' "$LAST_STDERR" ||
  [ -e "$out_dir" ]; then
  log_fail "refuse-no-subcommand: missing usage/refusal or wrong exit ($LAST_RC)"
else
  printf 'PASS refusal-no-subcommand: no-arg invocation exits 1 with usage/refusal\n'
fi
expect_refusal unknown-subcommand "expected subcommand profile|timing|compare, got 'bogus'" bogus
expect_refusal unknown-arm 'unknown arm entry: bogus' profile --arm bogus
expect_refusal unknown-protocol "--protocol expects h1 or h2, got 'h3'" profile --protocol h3
expect_refusal unknown-workload 'unknown workload entry: bogus' profile --workload bogus
expect_refusal backpressure 'backpressure is not supported by the client investigation harness' \
  profile --workload backpressure
expect_refusal std-h2 'std-standalone plans HTTP/1.1 only' profile --arm std-standalone --protocol h2
expect_refusal std-streaming 'not applicable to std-standalone' profile --arm std-standalone --workload streaming
expect_refusal std-duplex 'not applicable to std-standalone' profile --arm std-standalone --workload duplex
expect_refusal std-subscription 'not applicable to std-standalone' profile --arm std-standalone --workload subscription
expect_refusal h1-duplex '--workload duplex requires --protocol h2' \
  profile --arm lean-standalone --protocol h1 --workload duplex
expect_refusal h1-subscription '--workload subscription requires --protocol h2' \
  profile --arm lean-standalone --protocol h1 --workload subscription
expect_refusal duplex-n4 '#211' profile --arm lean-client-n4 --protocol h2 --workload duplex
expect_refusal duplex-n8 '#211' profile --arm lean-client-n8 --protocol h2 --workload duplex
expect_refusal bad-requests-zero '--requests must be at least 1' profile --requests 0
expect_refusal bad-requests-text '--requests expects a positive integer' profile --requests abc
expect_refusal bad-concurrency-zero '--concurrency must be at least 1' profile --concurrency 0
expect_refusal bad-pending-limit-below '--pending-limit 4 is below offered concurrency 8' \
  profile --concurrency 8 --pending-limit 4
expect_refusal bad-pending-limit-negative '--pending-limit expects a positive integer' \
  profile --pending-limit -1
expect_refusal bad-rounds '--rounds must be at least 1' timing --rounds 0
expect_refusal bad-measure-seconds '--measure-seconds must be positive' timing --measure-seconds 0
expect_refusal bad-warmup-seconds '--warmup-seconds expects seconds' timing --warmup-seconds -1
expect_refusal bad-handshake-bogus '--workload handshake requires --handshake cold|reuse' \
  profile --workload handshake --handshake bogus
expect_refusal bad-handshake-bodyless '--handshake cold applies only to --workload handshake' \
  profile --workload bodyless --handshake cold
expect_refusal bad-maxconn-zero '--max-connections must be at least 1' profile --max-connections 0
expect_refusal bad-maxconn-std 'std-standalone is fixed at --max-connections 1' \
  profile --arm std-standalone --max-connections 2
expect_refusal bad-server-cpus '--server-cpus expects a CPU list' profile --server-cpus abc
expect_refusal bad-client-cpus '--client-cpus expects a CPU list' profile --client-cpus x
expect_refusal bad-m-h1 '--m for h1/std-standalone must be 1' profile --protocol h1 --m 2
expect_refusal bad-clients-standalone '--clients for arm lean-standalone must be 1' \
  profile --arm lean-standalone --clients 2
expect_refusal bad-clients-originpool '--clients for lean-originpool must be 2' \
  profile --arm lean-originpool --clients 1
expect_refusal metered-profile '--metered applies only to timing mode' profile --metered
expect_refusal metered-std '--metered is only available for LeanIn arms' \
  timing --metered --arm std-standalone --protocol h1 --workload bodyless
expect_refusal unknown-argument 'unknown argument --bogus' profile --bogus

for stable_arm in lean-standalone lean-client-n1 lean-client-n2 lean-originpool; do
  label="duplex-stable-$stable_arm"
  out_dir="$tmp_dir/refuse-out-$label"
  rm -rf "$out_dir"
  run_cinv "refuse-$label" 20 "$gate_path" "" profile --arm "$stable_arm" --protocol h2 \
    --workload duplex --valgrind "$true_bin" --callgrind-control "$true_bin" --out "$out_dir"
  if [ "$LAST_RC" -ne 2 ] ||
    ! grep -Fq 'FAIL callgrind-tooling-unavailable:' "$LAST_STDERR" ||
    grep -Fq '#211' "$LAST_STDERR" || [ -e "$out_dir" ]; then
    log_fail "refuse-$label: expected validation acceptance reaching tool gate (exit 2), got rc=$LAST_RC: $(head -n 1 "$LAST_STDERR")"
  else
    printf 'PASS acceptance-%s: stable duplex arm accepted validation, reaches tool gate exit 2\n' "$stable_arm"
  fi
done
check_cleanup "refusals" "" || true
phase_clean "$phase2_before" "phase-2: host gate and validation refusals"

# ---------------------------------------------------------------------------
# Phase 2b: synthetic LeanIn and legacy std row grammar and relation controls.
# ---------------------------------------------------------------------------
phase2b_before=$fail
run_synthetic_row_controls
phase_clean "$phase2b_before" "phase-2b: synthetic LeanIn and legacy std rows accept valid rows and reject malformed/missing/reordered/misplaced/appended-tail/relation-breaking rows"

# ---------------------------------------------------------------------------
# Phase 3: callgrind summarizer synthetic fixtures and refusals.
# ---------------------------------------------------------------------------
phase3_before=$fail
fixtures="$tmp_dir/fixtures"
mkdir -p "$fixtures"

native_fixture="$fixtures/native-profile.prof"
cat >"$native_fixture" <<'EOF'
# synthetic native callgrind profile fixture
positions: line
events: Ir
summary: 0
fl=(1) /fake/libc.so.6
ob=(1) /fake/libc.so.6
fn=(1) malloc
0 1200
cfn=(2) operator new(unsigned long)
calls=1 0
0 0
fl=(2) /fake/alloc.cc
ob=(2) /fake/app
fn=(2) operator new(unsigned long)
0 300
fl=(3) /fake/client-investigation.lean
ob=(3) /fake/cinv
fn=(3) clientInvestigation__op
0 1100
fl=(4) /fake/transport.lean
ob=(4) /fake/app
fn=(4) TransportLeanin.Client.awaitedRoute
0 1300
fl=(5) /fake/runtime.lean
ob=(4) /fake/app
fn=(5) LeanIn.Runtime.PinnedEntry.await
0 1500
fn=(6) LeanIn.Runtime.IO.Ref.get
0 1000
fn=(7) lean_inc_ref
0 900
fn=(8) Http.Session.openReader
0 1700
fn=(9) LeanIn.Task.Join.onReady
0 1900
fn=(10) TransportLeanin.H2Connection.applyEvent
0 2100
fn=(11) TransportLeanin.H1Pool.acquireLease
0 2300
fn=(12) Http.Serve.handle
0 2500
cfn=(1)
calls=4 0
0 0
cfn=(14) read
calls=3 0
0 0
fn=(13) LeanIn.Runtime.step
0 2700
fn=(14)
0 600
fl=(6) /fake/libuv.c
ob=(6) /fake/libuv.so
fn=(15) uv__io_poll
0 400
fl=(7) /fake/app.c
ob=(7) /fake/app.c
fn=(16) custom work fn
0 500
totals: 22000
EOF

interpreted_fixture="$fixtures/interpreted-profile.prof"
cat >"$interpreted_fixture" <<'EOF'
# synthetic interpreted callgrind profile fixture
positions: line
events: Ir
summary: 0
fl=(1) /fake/interp.lean
ob=(1) /fake/lean
fn=(1) lean::ir::interpreter::eval_body
0 4000
cfn=(2) lean::ir::interpreter::call
calls=2 0
0 0
fn=(2)
0 2500
fn=(3) lp_cinv_timedLoop
0 1000
fn=(4) Http.Serve.handle
0 1500
cfn=(5) malloc
calls=1 0
0 0
fn=(5)
0 500
fn=(6) custom work fn
0 500
EOF

blocking_fixture="$fixtures/blocking-pool.prof"
cat >"$blocking_fixture" <<'EOF'
# synthetic blocking-pool callgrind profile fixture
positions: line
events: Ir
summary: 0
fl=(1) /fake/runtime.lean
ob=(1) /fake/app
fn=(1) LeanIn.Runtime.BlockingPool.take
0 300
cfn=(2) l_lean_BlockingPool_take_helper
calls=2 0
0 0
fn=(2) l_lean_BlockingPool_take_helper
0 400
cfn=(3) LeanIn.Runtime.spawnBlocking
calls=1 0
0 0
fn=(3) LeanIn.Runtime.spawnBlocking
0 100
fn=(4) LeanIn.Runtime.step
0 1200
cfn=(1)
calls=3 0
0 0
totals: 2000
EOF

blocking_nomatch_fixture="$fixtures/blocking-pool-nomatch.prof"
cat >"$blocking_nomatch_fixture" <<'EOF'
# synthetic no-blocking-pool callgrind profile fixture
positions: line
events: Ir
summary: 0
fl=(1) /fake/runtime.lean
ob=(1) /fake/app
fn=(1) LeanIn.Runtime.step
0 1200
totals: 1200
EOF

sum_self_ir() {
  awk '
    function trim(s) { gsub(/^[ \t]+|[ \t]+$/, "", s); return s }
    {
      line = trim($0)
      if (line == "" || line ~ /^#/) next
      c = substr(line, 1, 1)
      if (c ~ /[0-9*+-]/) {
        n = split(line, f, " ")
        if (callee) callee = 0
        else total += f[n] + 0
        next
      }
      callee = 0
      if (line ~ /^calls=/) callee = 1
    }
    END { printf "%.0f", total }
  ' "$1"
}

native_total="$(sum_self_ir "$native_fixture")"
interpreted_total="$(sum_self_ir "$interpreted_fixture")"
if [ "$native_total" != 22000 ] || [ "$interpreted_total" != 10000 ]; then
  log_fail "fixture setup: derived totals native=$native_total interpreted=$interpreted_total expected 22000/10000"
else
  printf 'PASS summarizer-fixtures: derived self Ir totals native=%s interpreted=%s\n' \
    "$native_total" "$interpreted_total"
fi
blocking_total="$(sum_self_ir "$blocking_fixture")"
blocking_nomatch_total="$(sum_self_ir "$blocking_nomatch_fixture")"
if [ "$blocking_total" != 2000 ] || [ "$blocking_nomatch_total" != 1200 ]; then
  log_fail "fixture setup: derived blocking totals blocking=$blocking_total no-match=$blocking_nomatch_total expected 2000/1200"
else
  printf 'PASS summarizer-fixtures-blocking: derived self Ir totals blocking=%s no-match=%s\n' \
    "$blocking_total" "$blocking_nomatch_total"
fi

run_cinv_summarize_positive() {
  # $1 label, $2 fixture, $3 execution, $4 requests, $5 top, $6 expected total
  local label="$1" fixture="$2" execution="$3" requests="$4" top="$5" total="$6"
  run_summarizer "$label" 30 --profile "$fixture" --requests "$requests" --execution "$execution" --top "$top"
  if [ "$LAST_RC" -ne 0 ]; then
    log_fail "$label: summarizer exited $LAST_RC, expected 0"
    tail -n 10 "$LAST_STDERR" >&2 || true
    return 1
  fi
  if [ -s "$LAST_STDERR" ]; then
    log_fail "$label: summarizer wrote stderr: $(head -n 2 "$LAST_STDERR")"
    return 1
  fi
  validate_cg_output "$label" "$LAST_STDOUT" "$execution" "$requests" "$top" "$total"
}

cg_native_before=$fail
if run_cinv_summarize_positive cg-native "$native_fixture" native 3 20 "$native_total"; then
  cg_out="$tmp_dir/cg-native.stdout"
  native_cats="alloc=1500 system=1000 http=2500 runtime=16500 other=500"
  native_buckets="awaited-send-recv=1300 pinned-entry-stop-item=1500 io-ref-latch=1000 refcount-mark=900 alloc=1500 body-source-reader=1700 machine-cell-join=1900 stream-dispatch=2100 h1-pool-queue=2300 driver-schedule-wait=1100 http-protocol=2500 runtime-other=2700 system=1000 other=500"
  validate_cg_expected_table "cg-native" "$cg_out" category "$native_cats" || true
  validate_cg_expected_table "cg-native" "$cg_out" bucket "$native_buckets" || true
  alloc_calls="$(cg_alloc_value "$cg_out" calls)"
  alloc_ir="$(cg_alloc_value "$cg_out" ir)"
  if [ "$alloc_calls" != 5 ] || [ "$alloc_ir" != 1500 ]; then
    log_fail "cg-native: alloc calls/ir=$alloc_calls/$alloc_ir expected 5/1500"
  fi
  for line in \
    'cinv-cg alloc-symbol symbol=operator%20new(unsigned%20long) calls=1 ir=300' \
    'cinv-cg alloc-symbol symbol=malloc calls=4 ir=1200' \
    'cinv-cg blocking-pool calls=0 ir=0' \
    'cinv-cg syscall symbol=read calls=3 ir=600' \
    'cinv-cg syscall symbol=uv__io_poll calls=0 ir=400' \
    'cinv-cg symbol symbol=LeanIn.Runtime.step calls=0 ir=2700' \
    'cinv-cg symbol symbol=custom%20work%20fn calls=0 ir=500'; do
    if ! grep -Fxq -- "$line" "$cg_out"; then
      log_fail "cg-native: missing expected output row: $line"
    fi
  done
  if ! grep -q '^cinv-cg profile execution=native ' "$cg_out"; then
    log_fail "cg-native: profile line missing execution=native"
  fi
  printf 'PASS cg-native: synthetic native profile accepted with fixed grammar, invariants and classification\n'
fi
phase_clean "$cg_native_before" "summarizer-native"

cg_interpreted_before=$fail
if run_cinv_summarize_positive cg-interpreted "$interpreted_fixture" interpreted 2 10 "$interpreted_total"; then
  cg_out="$tmp_dir/cg-interpreted.stdout"
  validate_cg_expected_table "cg-interpreted" "$cg_out" category \
    "alloc=500 system=0 http=1500 runtime=7500 other=500" || true
  validate_cg_expected_table "cg-interpreted" "$cg_out" bucket \
    "awaited-send-recv=0 pinned-entry-stop-item=0 io-ref-latch=0 refcount-mark=0 alloc=500 body-source-reader=0 machine-cell-join=0 stream-dispatch=0 h1-pool-queue=0 driver-schedule-wait=1000 http-protocol=1500 runtime-other=6500 system=0 other=500" || true
  for line in \
    'cinv-cg profile execution=interpreted Ir_total=10000 requests=2 ir_per_req=5000.0' \
    'cinv-cg alloc calls=1 ir=500 ir_per_req=250.0' \
    'cinv-cg symbol symbol=lean::ir::interpreter::eval_body calls=0 ir=4000' \
    'cinv-cg symbol symbol=lean::ir::interpreter::call calls=2 ir=2500' \
    'cinv-cg symbol symbol=lp_cinv_timedLoop calls=0 ir=1000' \
    'cinv-cg symbol symbol=custom%20work%20fn calls=0 ir=500'; do
    if ! grep -Fxq -- "$line" "$cg_out"; then
      log_fail "cg-interpreted: missing expected output row: $line"
    fi
  done
  printf 'PASS cg-interpreted: synthetic interpreted symbols accepted and classified\n'
fi
phase_clean "$cg_interpreted_before" "summarizer-interpreted"

# Same profile bytes with a different execution label echo: only the header label changes.
cg_echo_before=$fail
run_summarizer cg-native-exec-interpreted 30 --profile "$native_fixture" --requests 3 \
  --execution interpreted --top 20
if [ "$LAST_RC" -ne 0 ]; then
  log_fail "cg-exec-echo: summarizer exited $LAST_RC"
elif ! grep -q '^cinv-cg profile execution=interpreted ' "$LAST_STDOUT" ||
  ! cmp -s <(tail -n +2 "$tmp_dir/cg-native.stdout") <(tail -n +2 "$LAST_STDOUT"); then
  log_fail "cg-exec-echo: execution label not echoed independently of body classification"
else
  printf 'PASS cg-exec-echo: --execution label echoed in header while body rows stay identical\n'
fi
phase_clean "$cg_echo_before" "summarizer-execution-echo"

cg_blocking_before=$fail
if run_cinv_summarize_positive cg-blocking "$blocking_fixture" native 2 20 "$blocking_total"; then
  cg_out="$tmp_dir/cg-blocking.stdout"
  validate_cg_expected_table "cg-blocking" "$cg_out" category \
    "alloc=0 system=0 http=0 runtime=2000 other=0" || true
  validate_cg_expected_table "cg-blocking" "$cg_out" bucket \
    "awaited-send-recv=0 pinned-entry-stop-item=0 io-ref-latch=0 refcount-mark=0 alloc=0 body-source-reader=0 machine-cell-join=0 stream-dispatch=0 h1-pool-queue=0 driver-schedule-wait=0 http-protocol=0 runtime-other=2000 system=0 other=0" || true
  for line in \
    'cinv-cg bucket runtime-other ir=2000 calls=6' \
    'cinv-cg blocking-pool calls=6 ir=800' \
    'cinv-cg blocking-pool-symbol symbol=LeanIn.Runtime.BlockingPool.take calls=3 ir=300' \
    'cinv-cg blocking-pool-symbol symbol=l_lean_BlockingPool_take_helper calls=2 ir=400' \
    'cinv-cg blocking-pool-symbol symbol=LeanIn.Runtime.spawnBlocking calls=1 ir=100'; do
    if ! grep -Fxq -- "$line" "$cg_out"; then
      log_fail "cg-blocking: missing expected output row: $line"
    fi
  done
  if [ "$(grep -c '^cinv-cg blocking-pool-symbol ' "$cg_out" || true)" -ne 3 ]; then
    log_fail "cg-blocking: expected 3 blocking-pool-symbol rows"
  fi
  if [ "$(cg_blocking_value "$cg_out" calls)" != 6 ] || [ "$(cg_blocking_value "$cg_out" ir)" != 800 ]; then
    log_fail "cg-blocking: aggregate calls/ir=$(cg_blocking_value "$cg_out" calls)/$(cg_blocking_value "$cg_out" ir) expected 6/800"
  fi
  printf 'PASS cg-blocking: BlockingPool/spawnBlocking fixture emits aggregate and ordered top rows with unchanged 14-bucket partition\n'
fi
phase_clean "$cg_blocking_before" "summarizer-blocking-pool"

cg_blocking_top_before=$fail
if run_cinv_summarize_positive cg-blocking-top2 "$blocking_fixture" native 2 2 "$blocking_total"; then
  cg_out="$tmp_dir/cg-blocking-top2.stdout"
  if ! grep -Fxq -- 'cinv-cg blocking-pool calls=6 ir=800' "$cg_out"; then
    log_fail "cg-blocking-top2: missing aggregate blocking-pool row"
  fi
  if [ "$(grep -c '^cinv-cg blocking-pool-symbol ' "$cg_out" || true)" -ne 2 ]; then
    log_fail "cg-blocking-top2: expected exactly 2 blocking-pool-symbol rows for --top 2"
  fi
  if ! grep -Fxq -- 'cinv-cg blocking-pool-symbol symbol=LeanIn.Runtime.BlockingPool.take calls=3 ir=300' "$cg_out" ||
    ! grep -Fxq -- 'cinv-cg blocking-pool-symbol symbol=l_lean_BlockingPool_take_helper calls=2 ir=400' "$cg_out"; then
    log_fail "cg-blocking-top2: top-2 blocking-pool-symbol rows missing or misordered"
  fi
  if grep -Fq -- 'symbol=LeanIn.Runtime.spawnBlocking' "$cg_out"; then
    log_fail "cg-blocking-top2: third blocking-pool symbol emitted despite --top 2"
  fi
  printf 'PASS cg-blocking-top: --top bounds and orders blocking-pool-symbol rows\n'
fi
phase_clean "$cg_blocking_top_before" "summarizer-blocking-pool-top"

cg_blocking_nomatch_before=$fail
if run_cinv_summarize_positive cg-blocking-nomatch "$blocking_nomatch_fixture" interpreted 1 10 "$blocking_nomatch_total"; then
  cg_out="$tmp_dir/cg-blocking-nomatch.stdout"
  if ! grep -Fxq -- 'cinv-cg blocking-pool calls=0 ir=0' "$cg_out"; then
    log_fail "cg-blocking-nomatch: expected aggregate blocking-pool calls=0 ir=0"
  fi
  if [ "$(grep -c '^cinv-cg blocking-pool-symbol ' "$cg_out" || true)" -ne 0 ]; then
    log_fail "cg-blocking-nomatch: emitted blocking-pool-symbol rows with no matching symbols"
  fi
  printf 'PASS cg-blocking-nomatch: no-match profile emits blocking-pool calls=0 ir=0 and no symbol rows\n'
fi
phase_clean "$cg_blocking_nomatch_before" "summarizer-blocking-pool-nomatch"

expect_summary_refusal() {
  # $1 label, $2 expected substring, $3 profile path, $4 requests
  local label="$1" expected="$2" profile="$3" requests="${4:-3}"
  run_summarizer "cg-refuse-$label" 30 --profile "$profile" --requests "$requests"
  local ok=1
  if [ "$LAST_RC" -ne 1 ]; then
    log_fail "cg-refuse-$label: exited $LAST_RC, expected 1"
    ok=0
  fi
  if [ -s "$LAST_STDOUT" ]; then
    log_fail "cg-refuse-$label: wrote stdout on refusal"
    ok=0
  fi
  if ! grep -Fq 'FAIL client-callgrind-summarize:' "$LAST_STDERR"; then
    log_fail "cg-refuse-$label: stderr lacks FAIL client-callgrind-summarize prefix"
    ok=0
  fi
  if ! grep -Fq -- "$expected" "$LAST_STDERR"; then
    log_fail "cg-refuse-$label: stderr missing expected diagnostic: $expected"
    ok=0
  fi
  if [ "$ok" -eq 1 ]; then
    printf 'PASS cg-refuse-%s: exit 1, empty stdout, FAIL diagnostic\n' "$label"
  fi
}

printf '%s\n' 'summary: 0' 'fn=(1) Test' >"$fixtures/neg-missing-events.prof"
expect_summary_refusal missing-events 'profile has no events: line containing Ir' "$fixtures/neg-missing-events.prof"

printf '%s\n' 'positions: line' 'events: Dr' 'fn=(1) Foo' '0 10' >"$fixtures/neg-no-ir.prof"
expect_summary_refusal no-ir-event 'events: line does not contain Ir' "$fixtures/neg-no-ir.prof"

printf '%s\n' 'positions: line' 'events: Ir' 'summary: 0' >"$fixtures/neg-no-fn.prof"
expect_summary_refusal no-fn 'profile contains no fn= function sections' "$fixtures/neg-no-fn.prof"

printf '%s\n' 'positions: line' 'events: Ir' 'fn=(1) Foo' '0 0' >"$fixtures/neg-zero.prof"
expect_summary_refusal nonpositive-total 'profile has non-positive self Ir total' "$fixtures/neg-zero.prof"

printf '%s\n' 'positions: line' 'events: Ir' 'fn=(1) Foo' '0 nope' >"$fixtures/neg-malformed.prof"
expect_summary_refusal malformed 'malformed event count' "$fixtures/neg-malformed.prof"

mismatch_total=$((native_total - 1))
sed "s/^totals: 22000$/totals: $mismatch_total/" "$native_fixture" >"$fixtures/neg-totals.prof"
if ! grep -qx "totals: $mismatch_total" "$fixtures/neg-totals.prof"; then
  log_fail "cg-refuse-totals: fixture mutation did not apply"
else
  expect_summary_refusal totals-mismatch 'does not match parsed self Ir total' "$fixtures/neg-totals.prof"
fi

expect_summary_refusal missing-file 'FAIL client-callgrind-summarize:' "$fixtures/does-not-exist.prof"
phase_clean "$phase3_before" "phase-3: synthesizer accept/refuse invariants"

# ---------------------------------------------------------------------------
# Phase 4: anchor-hyper binary availability, then bounded timing dry-runs.
# ---------------------------------------------------------------------------
phase4_before=$fail
if [ ! -x "$ANCHOR_BIN" ]; then
  if ! command -v cargo >/dev/null 2>&1 || ! command -v rustc >/dev/null 2>&1; then
    log_fail "anchor-hyper binary missing at $ANCHOR_BIN and cargo/rustc not found to build it"
  elif timeout 300s cargo build --release --offline --manifest-path bench/anchor-hyper/Cargo.toml \
    >"$tmp_dir/anchor-build.log" 2>&1; then
    printf 'PASS anchor-build: built anchor-hyper release binary\n'
  else
    log_fail "anchor-hyper build failed (see log)"
    tail -n 10 "$tmp_dir/anchor-build.log" >&2 || true
  fi
fi
if [ ! -x "$ANCHOR_BIN" ]; then
  log_fail "anchor-hyper binary unavailable at $ANCHOR_BIN; skipping timing/profile dry-runs"
  exit 1
fi

interpreted_build_flags=()
if [ -f packages/transport-leanin/.lake/build/lib/lean/TransportLeanin.olean ] &&
  [ -f packages/transport-std/.lake/build/lib/lean/TransportStd.olean ] &&
  [ -f packages/transport-leanin/.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so ]; then
  interpreted_build_flags=(--no-build)
fi
native_leanin_build_flags=()
if [ -x bench/results/client-investigation/native-build/leanin/.lake/build/bin/cinv_driver ] &&
  [ -f packages/transport-leanin/.lake/build/lib/lean/TransportLeanin.olean ]; then
  native_leanin_build_flags=(--no-build)
fi
native_std_build_flags=()
if [ -x bench/results/client-investigation/native-build/std/.lake/build/bin/cinv_driver ] &&
  [ -f packages/transport-std/.lake/build/lib/lean/TransportStd.olean ]; then
  native_std_build_flags=(--no-build)
fi

RUN_PINNING="none"
RUN_SERVER_CPUS="none"
RUN_CLIENT_CPUS="none"
PIN_OPTS=()
if command -v taskset >/dev/null 2>&1; then
  cpus_pair="$(awk '
    /^Cpus_allowed_list:/ {
      n = split($2, parts, ",")
      c = 0
      for (i = 1; i <= n && c < 2; i++) {
        split(parts[i], r, "-")
        if (r[2] == "") { vals[c++] = r[1] + 0 }
        else { for (v = r[1] + 0; v <= r[2] + 0 && c < 2; v++) vals[c++] = v }
      }
      if (c == 1) vals[1] = vals[0]
      print vals[0], vals[1]
    }
  ' /proc/self/status)"
  if [ -n "$cpus_pair" ]; then
    read -r scpu ccpu <<<"$cpus_pair"
    if [ -n "${scpu:-}" ] && [ -n "${ccpu:-}" ]; then
      RUN_SERVER_CPUS="$scpu"
      RUN_CLIENT_CPUS="$ccpu"
      RUN_PINNING="server=$scpu;client=$ccpu"
      PIN_OPTS=(--server-cpus "$scpu" --client-cpus "$ccpu")
    fi
  fi
fi

manifest_controls_before=$fail
run_leanin_manifest_controls
phase_clean "$manifest_controls_before" "phase-4: synthetic LeanIn manifest controls: pinned inherited «leanin-core» entry accepted; missing-entry and wrong-dir fixtures rejected with named diagnostics"

timing1_out="$tmp_dir/out-timing-interpreted"
run_tmp1="$(make_run_tmp timing-interpreted)"
out_dir="$timing1_out"
rm -rf "$out_dir"
run_cinv timing-interpreted 300 "" "$run_tmp1" timing "${interpreted_build_flags[@]}" \
  --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.4 --rounds 2 \
  --arm lean-standalone --protocol h1 --workload bodyless "${PIN_OPTS[@]}"
verify_timing_run "timing-interpreted" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" "$out_dir" \
  interpreted lean-standalone h1 bodyless 0.1 0.4 2 no bodyless_h1 || true
check_cleanup "timing-interpreted" "$run_tmp1" || true

timing2_out="$tmp_dir/out-timing-native-upload"
run_tmp2="$(make_run_tmp timing-native-upload)"
out_dir="$timing2_out"
rm -rf "$out_dir"
run_cinv timing-native-upload 480 "" "$run_tmp2" timing --native "${native_leanin_build_flags[@]}" \
  --metered --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.4 --rounds 1 \
  --arm lean-standalone --protocol h1 --workload upload "${PIN_OPTS[@]}"
verify_timing_run "timing-native-upload" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" "$out_dir" \
  native lean-standalone h1 upload 0.1 0.4 1 yes upload_h1 || true
check_cleanup "timing-native-upload" "$run_tmp2" || true

timing3_out="$tmp_dir/out-timing-native-h2-streaming"
run_tmp3="$(make_run_tmp timing-native-h2-streaming)"
out_dir="$timing3_out"
rm -rf "$out_dir"
run_cinv timing-native-h2-streaming 480 "" "$run_tmp3" timing --native "${native_leanin_build_flags[@]}" \
  --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.4 --rounds 1 \
  --arm lean-standalone --protocol h2 --workload streaming "${PIN_OPTS[@]}"
verify_timing_run "timing-native-h2-streaming" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" "$out_dir" \
  native lean-standalone h2 streaming 0.1 0.4 1 no streaming_h2 || true
check_cleanup "timing-native-h2-streaming" "$run_tmp3" || true

# Generated LeanIn scratch manifest shape: checked after the native LeanIn
# timing rows even when the native command failed.
manifest_check_before=$fail
check_generated_leanin_manifest "phase4-native-leanin" \
  "bench/results/client-investigation/native-build/leanin/lake-manifest.json"

timing4_out="$tmp_dir/out-timing-native-std"
run_tmp4="$(make_run_tmp timing-native-std)"
out_dir="$timing4_out"
rm -rf "$out_dir"
run_cinv timing-native-std 480 "" "$run_tmp4" timing --native "${native_std_build_flags[@]}" \
  --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.4 --rounds 1 \
  --arm std-standalone --protocol h1 --workload bodyless "${PIN_OPTS[@]}"
verify_timing_run "timing-native-std" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" "$out_dir" \
  native std-standalone h1 bodyless 0.1 0.4 1 no std_h1 || true
check_cleanup "timing-native-std" "$run_tmp4" || true
check_manifest_lacks_entry "phase4-native-std" \
  "bench/results/client-investigation/native-build/std/lake-manifest.json" "«leanin-core»"
phase_clean "$manifest_check_before" "phase-4: generated LeanIn scratch manifest carries pinned inherited «leanin-core» entry and cached leanin-core package file; std scratch manifest omits it"

timing5_out="$tmp_dir/out-timing-handshake"
run_tmp5="$(make_run_tmp timing-handshake)"
out_dir="$timing5_out"
rm -rf "$out_dir"
run_cinv timing-handshake 300 "" "$run_tmp5" timing "${interpreted_build_flags[@]}" \
  --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 \
  --arm lean-standalone --protocol h1 --workload handshake --handshake reuse "${PIN_OPTS[@]}"
verify_timing_run "timing-handshake" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" "$out_dir" \
  interpreted lean-standalone h1 handshake 0.1 0.2 1 no handshake_h1 reuse || true
check_cleanup "timing-handshake" "$run_tmp5" || true

# Interpreted LeanIn h1 bodyless timing construction at concurrency 1 and 8.
for conc in 1 8; do
  label="timing-construction-c$conc"
  out_dir="$tmp_dir/out-$label"
  run_tmp="$(make_run_tmp "$label")"
  rm -rf "$out_dir"
  run_cinv "$label" 300 "" "$run_tmp" timing "${interpreted_build_flags[@]}" \
    --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 \
    --arm lean-standalone --protocol h1 --workload bodyless --concurrency "$conc" "${PIN_OPTS[@]}"
  verify_before=$fail
  verify_timing_run "$label" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" "$out_dir" \
    interpreted lean-standalone h1 bodyless 0.1 0.2 1 no bodyless_h1 none "$conc" || true
  if [ "$fail" -eq "$verify_before" ] && [ "$LAST_RC" -eq 0 ]; then
    capture_row_construction "$out_dir/round1-lean-standalone-h1-bodyless-none.row" \
      >"$tmp_dir/timing-c$conc.construction"
  else
    log_fail "$label: construction record unavailable"
  fi
  check_cleanup "$label" "$run_tmp" || true
done
phase_clean "$phase4_before" "phase-4: bounded interpreted/native timing and handshake dry-runs plus c1/c8 LeanIn construction rows"

# ---------------------------------------------------------------------------
# Phase 5: bounded gated profile flows with synthetic delegating wrappers.
# ---------------------------------------------------------------------------
phase5_before=$fail
missing_profile_tools=""
for t in valgrind callgrind_control taskset python3; do
  if ! command -v "$t" >/dev/null 2>&1; then
    missing_profile_tools="${missing_profile_tools:+$missing_profile_tools }$t"
  fi
done

create_wrappers() {
  local label="$1" real_vg="$2" real_cc="$3"
  local vgw="$tmp_dir/vg-$label.py" ccw="$tmp_dir/cc-$label.py"
  local vglog="$tmp_dir/vg-$label.log" cclog="$tmp_dir/cc-$label.log"
  cat >"$vgw" <<EOF
#!/usr/bin/env python3
import os, sys, time
REAL = "$real_vg"
LOG = "$vglog"
ts = time.monotonic_ns()
with open(LOG, "a", encoding="utf-8") as handle:
    handle.write("ts_ns=%d %s\n" % (ts, " ".join(sys.argv[1:])))
    handle.flush()
os.execv(REAL, [REAL] + sys.argv[1:])
EOF
  cat >"$ccw" <<EOF
#!/usr/bin/env python3
import os, sys, time
REAL = "$real_cc"
LOG = "$cclog"
ts = time.monotonic_ns()
with open(LOG, "a", encoding="utf-8") as handle:
    handle.write("ts_ns=%d %s\n" % (ts, " ".join(sys.argv[1:])))
    handle.flush()
os.execv(REAL, [REAL] + sys.argv[1:])
EOF
  chmod +x "$vgw" "$ccw"
  printf '%s %s %s %s' "$vgw" "$ccw" "$vglog" "$cclog"
}

validate_profile_flow() {
  # $1 label, $2 rc, $3 stdout, $4 stderr, $5 out_dir, $6 execution, $7 requests,
  # $8 warmup_requests, $9 vglog, ${10} cclog, ${11} arm, ${12} concurrency (default 1)
  local label="$1" rc="$2" stdout="$3" stderr="$4" out_dir="$5" execution="$6"
  local requests="$7" warmup_requests="$8" vglog="$9" cclog="${10}" arm="${11}"
  local concurrency="${12:-1}"
  local ok=1 out_abs meta total_lines i event_lines meta_lines
  local cg_lines first_cg total_cg
  if [ "$rc" -ne 0 ]; then
    log_fail "$label: exited $rc, expected 0"
    tail -n 20 "$stderr" >&2 || true
    return 1
  fi
  if [ ! -d "$out_dir" ]; then
    log_fail "$label: --out directory missing: $out_dir"
    return 1
  fi
  out_abs="$(cd "$out_dir" && pwd)"
  local events_expected=9
  event_lines="$tmp_dir/$label.events"
  meta="$tmp_dir/$label.meta"
  head -n "$events_expected" "$stdout" >"$event_lines" || true
  local -a event_names=(ready instrument_on go done_validated instrument_off client_stdin_closed client_exit server_stdin_closed server_exit)
  local prev_ts=0 seq name ts line ev
  for ((i = 1; i <= events_expected; i++)); do
    ev="${event_names[$((i - 1))]}"
    line="$(sed -n "${i}p" "$stdout")"
    if ! printf '%s\n' "$line" | grep -Eq "^cinv-event seq=$i name=$ev ts_ns=[0-9]+$"; then
      log_fail "$label: event line $i expected seq=$i name=$ev, got: $line"
      ok=0
      continue
    fi
    ts="${line##*ts_ns=}"
    if ! is_uint_pos "$ts"; then
      log_fail "$label: event $i ts_ns malformed: $ts"
      ok=0
    fi
    if [ "$i" -gt 1 ] && [ "$((10#$ts))" -lt "$((10#$prev_ts))" ]; then
      log_fail "$label: event $i ts_ns decreased"
      ok=0
    fi
    prev_ts="$ts"
  done
  # Meta lines follow the event block.
  sed -n "$((events_expected + 1)),$((events_expected + ${#META_KEYS[@]}))p" "$stdout" \
    >"$meta" || true
  validate_meta_block "$label" "$meta" || ok=0
  validate_meta_general "$label" "$meta" || ok=0
  total_lines="$(wc -l <"$stdout" | tr -d ' ')"
  if [ "$total_lines" -le "$((events_expected + ${#META_KEYS[@]}))" ]; then
    log_fail "$label: stdout has no cinv-cg lines after events/meta"
    ok=0
  fi
  local cg_start=$((events_expected + ${#META_KEYS[@]} + 1))
  tail -n "+$cg_start" "$stdout" >"$tmp_dir/$label.cg" || true
  if grep -q '^cinv-cg ' <(head -n "$((events_expected + ${#META_KEYS[@]}))" "$stdout"); then
    log_fail "$label: cinv-cg row emitted before event/meta block completed"
    ok=0
  fi
  if grep -vq '^cinv-cg ' "$tmp_dir/$label.cg"; then
    log_fail "$label: non-cinv-cg line after meta block"
    ok=0
  fi
  total_cg="$(grep -c '^cinv-cg ' "$tmp_dir/$label.cg" || true)"
  local cg_before=$fail
  validate_cg_output "$label" "$tmp_dir/$label.cg" "$execution" "$requests" 10 "-" || ok=0
  if [ "$fail" -ne "$cg_before" ]; then ok=0; fi
  first_cg="$(head -n 1 "$tmp_dir/$label.cg")"
  if ! printf '%s\n' "$first_cg" | grep -Eq "^cinv-cg profile execution=$execution Ir_total=[0-9]+ requests=$requests ir_per_req=[0-9]+\.[0-9]$"; then
    log_fail "$label: first cinv-cg row does not echo execution/requests: $first_cg"
    ok=0
  fi
  total_cg_value="$(printf '%s\n' "$first_cg" | sed -n 's/.*Ir_total=\([0-9]*\).*/\1/p')"
  if [ -z "$total_cg_value" ] || [ "$total_cg_value" -le 0 ]; then
    log_fail "$label: summarizer Ir_total not positive"
    ok=0
  fi

  # Raw artifacts under --out.
  local profile_file="$out_abs/callgrind.$arm.out"
  local control_file="$out_abs/callgrind.$arm.control.txt"
  local client_file="$out_abs/callgrind.$arm.client.txt"
  local client_err="$out_abs/callgrind.$arm.client.err"
  local row_file="$out_abs/callgrind.$arm.row"
  local events_file="$out_abs/callgrind.$arm.events.txt"
  local server_file="$out_abs/callgrind.$arm.server.txt"
  local server_err="$out_abs/callgrind.$arm.server.err"
  local metadata_file="$out_abs/metadata.txt"
  for f in "$profile_file" "$control_file" "$client_file" "$client_err" "$row_file" \
    "$events_file" "$server_file" "$server_err" "$metadata_file"; do
    if [ ! -f "$f" ]; then
      log_fail "$label: missing raw artifact $f"
      ok=0
    fi
  done
  [ "$ok" -eq 1 ] || return 1
  if [ ! -s "$profile_file" ] || ! grep -q '^events: Ir$' "$profile_file" ||
    ! grep -q '^fn=' "$profile_file"; then
    log_fail "$label: raw callgrind profile lacks events: Ir or fn= sections"
    ok=0
  fi
  if ! grep -Fq 'sending command instrumentation on' "$control_file" ||
    ! grep -Fq 'sending command instrumentation off' "$control_file"; then
    log_fail "$label: control log lacks instrumentation on/off records"
    ok=0
  fi
  if ! cmp -s "$event_lines" "$events_file"; then
    log_fail "$label: events.txt does not equal the stdout cinv-event rows"
    ok=0
  fi
  if [ "$(grep -c '^READY$' "$client_file" || true)" -ne 1 ] ||
    [ "$(grep -c '^DONE ' "$client_file" || true)" -ne 1 ] ||
    [ "$(grep -c '^cinv-client ' "$client_file" || true)" -ne 1 ]; then
    log_fail "$label: client capture does not have one READY, one DONE and one cinv-client row"
    ok=0
  fi
  local ready_ln done_ln done_row raw_line
  ready_ln="$(grep -n '^READY$' "$client_file" | head -n1 | cut -d: -f1)"
  done_ln="$(grep -n '^DONE ' "$client_file" | head -n1 | cut -d: -f1)"
  if [ -z "$ready_ln" ] || [ -z "$done_ln" ] || [ "$ready_ln" -ge "$done_ln" ]; then
    log_fail "$label: READY does not precede DONE in client capture"
    ok=0
  fi
  done_row="$(grep '^DONE ' "$client_file" | head -n1)"
  if ! printf '%s\n' "$done_row" | grep -Eq "^DONE requests=$requests completed=[0-9]+ failed=0 busy=0$"; then
    log_fail "$label: DONE row shape/bindings invalid: $done_row"
    ok=0
  else
    local done_completed
    done_completed="$(printf '%s\n' "$done_row" | sed -n 's/^DONE requests=[0-9]* completed=\([0-9]*\) failed=0 busy=0$/\1/p')"
    if [ "$done_completed" != "$requests" ]; then
      log_fail "$label: DONE completed=$done_completed does not equal requests=$requests"
      ok=0
    fi
  fi
  raw_line="$(grep '^cinv-client ' "$client_file" | head -n1)"
  if [ "$(cat "$row_file")" != "$raw_line" ]; then
    log_fail "$label: raw .row does not equal cinv-client row in client capture"
    ok=0
  fi
  local -a raw_keys=("${RAW_KEYS[@]}")
  if is_leanin_arm "$arm"; then
    raw_keys=("${LEANIN_RAW_KEYS[@]}")
  fi
  parse_keyed_line RKV "$label raw" "$raw_line" cinv-client $((1 + ${#raw_keys[@]})) \
    "${raw_keys[@]}" || ok=0
  if [ "$ok" -eq 1 ]; then
    validate_raw_relations "$label" "$meta" || ok=0
    require_meta_eq "$label" "$meta" mode profile || ok=0
    require_meta_eq "$label" "$meta" concurrency "$concurrency" || ok=0
    require_meta_eq "$label" "$meta" execution "$execution" || ok=0
    check_meta_native_provenance "$label" "$meta" "$execution" "$arm" || ok=0
    require_meta_eq "$label" "$meta" arm "$arm" || ok=0
    require_meta_eq "$label" "$meta" protocol h1 || ok=0
    require_meta_eq "$label" "$meta" workload bodyless || ok=0
    require_meta_eq "$label" "$meta" handshake none || ok=0
    require_meta_eq "$label" "$meta" requests "$requests" || ok=0
    require_meta_eq "$label" "$meta" warmup_requests "$warmup_requests" || ok=0
    require_meta_eq "$label" "$meta" warmup_seconds 0.000 || ok=0
    require_meta_eq "$label" "$meta" measure_seconds 0.000 || ok=0
    require_meta_eq "$label" "$meta" out_dir "$out_abs" || ok=0
    require_meta_eq "$label" "$meta" pinning none || ok=0
    require_meta_eq "$label" "$meta" server_cpus none || ok=0
    require_meta_eq "$label" "$meta" client_cpus none || ok=0
    if [ "${RKV[mode]}" != profile ] || [ "${RKV[execution]}" != "$execution" ] ||
      [ "${RKV[arm]}" != "$arm" ] || [ "${RKV[requests]}" != "$requests" ]; then
      log_fail "$label: raw row identity/requests mismatch"
      ok=0
    fi
    if [ "${RKV[completed]}" != "$requests" ]; then
      log_fail "$label: raw completed=${RKV[completed]} expected $requests"
      ok=0
    fi
  fi
  local meta_from_meta="$tmp_dir/$label.metadata-meta"
  head -n "${#META_KEYS[@]}" "$metadata_file" >"$meta_from_meta" || true
  if ! cmp -s "$meta" "$meta_from_meta"; then
    log_fail "$label: metadata.txt leading meta block does not match stdout cinv-meta rows"
    ok=0
  fi
  if ! grep -q '^# raw topology$' "$metadata_file" ||
    ! grep -q '^# toolchain$' "$metadata_file"; then
    log_fail "$label: metadata.txt missing raw topology/toolchain sections"
    ok=0
  fi
  if [ "$(grep -c '^PORT [0-9]\{1,5\}$' "$server_file" || true)" -ne 1 ]; then
    log_fail "$label: server capture does not have exactly one PORT line"
    ok=0
  fi

  # Wrapper invocation and ordering checks.
  local vg_profile_lines vg_extra_lines vg_profile_count
  vg_profile_lines="$(grep ' --tool=callgrind ' "$vglog" 2>/dev/null || true)"
  vg_profile_count="$(printf '%s\n' "$vg_profile_lines" | grep -c ' --tool=callgrind ' || true)"
  vg_extra_lines="$(grep -v ' --tool=callgrind ' "$vglog" 2>/dev/null | grep -v ' --version$' || true)"
  if [ "$vg_profile_count" -ne 1 ] || [ -n "$vg_extra_lines" ]; then
    log_fail "$label: valgrind wrapper log expected exactly one callgrind invocation and only version queries (count=$vg_profile_count extra=$vg_extra_lines)"
    ok=0
  else
    local vg_line vg_ts
    vg_line="$(printf '%s\n' "$vg_profile_lines" | head -n1)"
    vg_ts="${vg_line#ts_ns=}"
    vg_ts="${vg_ts%% *}"
    if ! is_uint_pos "$vg_ts"; then
      log_fail "$label: valgrind wrapper ts_ns malformed: $vg_ts"
      ok=0
    fi
    if ! printf '%s\n' "$vg_line" | grep -Fq -- '--tool=callgrind' ||
      ! printf '%s\n' "$vg_line" | grep -Fq -- '--instr-atstart=no' ||
      ! printf '%s\n' "$vg_line" | grep -Fq -- "--callgrind-out-file=$out_abs/callgrind.$arm.out" ||
      ! printf '%s\n' "$vg_line" | grep -Fq -- '--mode profile' ||
      ! printf '%s\n' "$vg_line" | grep -Fq -- "--execution $execution" ||
      ! printf '%s\n' "$vg_line" | grep -Fq -- "--requests $requests"; then
      log_fail "$label: valgrind wrapper invocation missing expected callgrind/profile arguments: $vg_line"
      ok=0
    fi
    if [ "$execution" = native ]; then
      if ! printf '%s\n' "$vg_line" | grep -Fq -- 'cinv_driver' ||
        printf '%s\n' "$vg_line" | grep -Fq -- '.lake/build/client-investigation/' ||
        printf '%s\n' "$vg_line" | grep -Fq -- 'Driver.lean'; then
        log_fail "$label: native profile did not run the native driver directly under valgrind"
        ok=0
      fi
    else
      local run_path_count
      run_path_count="$(printf '%s\n' "$vg_line" |
        grep -oE '\.lake/build/client-investigation/run\.[A-Za-z0-9]+/Driver\.lean' |
        wc -l | tr -d ' ')"
      if [ "$run_path_count" -ne 1 ] ||
        printf '%s\n' "$vg_line" | grep -Fq -- '.lake/build/client-investigation/Driver.lean'; then
        log_fail "$label: interpreted profile did not run the Lean driver from a unique per-run directory via lake env"
        ok=0
      fi
    fi
    local ev1_ts ev2_ts ev4_ts ev5_ts
    ev1_ts="$(sed -n '1p' "$event_lines")"
    ev1_ts="${ev1_ts##*ts_ns=}"
    ev2_ts="$(sed -n '2p' "$event_lines")"
    ev2_ts="${ev2_ts##*ts_ns=}"
    ev4_ts="$(sed -n '4p' "$event_lines")"
    ev4_ts="${ev4_ts##*ts_ns=}"
    ev5_ts="$(sed -n '5p' "$event_lines")"
    ev5_ts="${ev5_ts##*ts_ns=}"
    if [ "$((10#$vg_ts))" -gt "$((10#$ev1_ts))" ]; then
      log_fail "$label: valgrind wrapper timestamp is after READY event"
      ok=0
    fi
    if [ ! -s "$cclog" ] || [ "$(wc -l <"$cclog" | tr -d ' ')" -ne 2 ]; then
      log_fail "$label: callgrind_control wrapper log expected exactly two invocations"
      ok=0
    else
      local cc_on cc_off on_ts on_rest on_pid off_ts off_rest off_pid
      cc_on="$(sed -n '1p' "$cclog")"
      cc_off="$(sed -n '2p' "$cclog")"
      on_ts="${cc_on#ts_ns=}"
      on_ts="${on_ts%% *}"
      on_rest="${cc_on#* }"
      off_ts="${cc_off#ts_ns=}"
      off_ts="${off_ts%% *}"
      off_rest="${cc_off#* }"
      if ! [[ $on_rest =~ ^-i\ on\ [0-9]+$ ]] || ! [[ $off_rest =~ ^-i\ off\ [0-9]+$ ]]; then
        log_fail "$label: callgrind_control wrapper args not '-i on PID' then '-i off PID': $on_rest / $off_rest"
        ok=0
      else
        on_pid="${on_rest##* }"
        off_pid="${off_rest##* }"
        if [ "$on_pid" != "$off_pid" ]; then
          log_fail "$label: callgrind_control on/off targeted different pids: $on_pid vs $off_pid"
          ok=0
        fi
      fi
      if ! is_uint_pos "$on_ts" || ! is_uint_pos "$off_ts"; then
        log_fail "$label: callgrind_control wrapper ts_ns malformed"
        ok=0
      else
        if [ "$((10#$on_ts))" -lt "$((10#$ev1_ts))" ] || [ "$((10#$on_ts))" -gt "$((10#$ev2_ts))" ]; then
          log_fail "$label: callgrind_control -i on timestamp outside ready..instrument_on events"
          ok=0
        fi
        if [ "$((10#$off_ts))" -lt "$((10#$ev4_ts))" ] || [ "$((10#$off_ts))" -gt "$((10#$ev5_ts))" ]; then
          log_fail "$label: callgrind_control -i off timestamp outside done_validated..instrument_off events"
          ok=0
        fi
      fi
    fi
  fi
  return $((1 - ok))
}

if [ -n "$missing_profile_tools" ]; then
  profile_gate_before=$fail
  run_cinv profile-host-gate 20 "$gate_path" "" profile --out "$tmp_dir/gate-out-profile-host" \
    --valgrind /nonexistent/valgrind --requests 1
  if [ "$LAST_RC" -ne 2 ] ||
    ! grep -Fq 'FAIL callgrind-tooling-unavailable:' "$LAST_STDERR" ||
    [ -e "$tmp_dir/gate-out-profile-host" ]; then
    log_fail "profile-host-gate: missing host tools ($missing_profile_tools) did not yield exit-2 gate refusal"
  else
    printf 'PASS profile-gated-host-tools: host tool(s) absent (%s); exit-2 gate refusal asserted and real profile flows skipped\n' \
      "$missing_profile_tools"
  fi
  phase_clean "$profile_gate_before" "profile-host-tools-gated"
else
  real_valgrind="$(command -v valgrind)"
  real_control="$(command -v callgrind_control)"

  # Interpreted profile flow.
  ip_before=$fail
  read -r ip_vgw ip_ccw ip_vglog ip_cclog <<<"$(create_wrappers interpreted \
    "$real_valgrind" "$real_control")"
  : >"$ip_vglog"
  : >"$ip_cclog"
  ip_out="$tmp_dir/out-profile-interpreted"
  ip_tmp="$(make_run_tmp profile-interpreted)"
  rm -rf "$ip_out"
  run_cinv profile-interpreted 300 "" "$ip_tmp" profile "${interpreted_build_flags[@]}" \
    --out "$ip_out" --requests 1 --warmup-requests 0 --arm lean-standalone --protocol h1 \
    --workload bodyless --valgrind "$ip_vgw" --callgrind-control "$ip_ccw"
  validate_profile_flow "profile-interpreted" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" \
    "$ip_out" interpreted 1 0 "$ip_vglog" "$ip_cclog" "lean-standalone" 1 || true
  if [ "$LAST_RC" -eq 0 ] && [ -f "$ip_out/callgrind.lean-standalone.row" ]; then
    capture_row_construction "$ip_out/callgrind.lean-standalone.row" \
      >"$tmp_dir/profile-c1.construction"
  fi
  check_cleanup "profile-interpreted" "$ip_tmp" || true
  phase_clean "$ip_before" "profile-interpreted: gated READY/GO/DONE flow and summarizer shape"

  # Interpreted profile flow at concurrency 8 for construction parity with timing.
  p8_before=$fail
  read -r p8_vgw p8_ccw p8_vglog p8_cclog <<<"$(create_wrappers interpreted-c8 \
    "$real_valgrind" "$real_control")"
  : >"$p8_vglog"
  : >"$p8_cclog"
  p8_out="$tmp_dir/out-profile-interpreted-c8"
  p8_tmp="$(make_run_tmp profile-interpreted-c8)"
  rm -rf "$p8_out"
  run_cinv profile-interpreted-c8 300 "" "$p8_tmp" profile "${interpreted_build_flags[@]}" \
    --out "$p8_out" --requests 1 --warmup-requests 0 --concurrency 8 \
    --arm lean-standalone --protocol h1 --workload bodyless \
    --valgrind "$p8_vgw" --callgrind-control "$p8_ccw"
  validate_profile_flow "profile-interpreted-c8" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" \
    "$p8_out" interpreted 1 0 "$p8_vglog" "$p8_cclog" "lean-standalone" 8 || true
  if [ "$LAST_RC" -eq 0 ] && [ -f "$p8_out/callgrind.lean-standalone.row" ]; then
    capture_row_construction "$p8_out/callgrind.lean-standalone.row" \
      >"$tmp_dir/profile-c8.construction"
  fi
  check_cleanup "profile-interpreted-c8" "$p8_tmp" || true
  phase_clean "$p8_before" "profile-interpreted-c8: gated READY/GO/DONE flow at concurrency 8"

  parity_before=$fail
  if [ -f "$tmp_dir/timing-c1.construction" ] && [ -f "$tmp_dir/timing-c8.construction" ] &&
    [ -f "$tmp_dir/profile-c1.construction" ] && [ -f "$tmp_dir/profile-c8.construction" ]; then
    timing_c1="$(cat "$tmp_dir/timing-c1.construction")"
    timing_c8="$(cat "$tmp_dir/timing-c8.construction")"
    profile_c1="$(cat "$tmp_dir/profile-c1.construction")"
    profile_c8="$(cat "$tmp_dir/profile-c8.construction")"
    exp_c1="$(expected_construction_for lean-standalone 1 1)"
    exp_c8="$(expected_construction_for lean-standalone 1 8)"
    if [ "$timing_c8" != "$profile_c8" ]; then
      log_fail "construction parity: timing c8 '$timing_c8' != profile c8 '$profile_c8'"
    fi
    if [ "$timing_c1" != "$profile_c1" ]; then
      log_fail "construction parity: timing c1 '$timing_c1' != profile c1 '$profile_c1'"
    fi
    if [ "$timing_c8" != "$exp_c8" ] || [ "$timing_c1" != "$exp_c1" ]; then
      log_fail "construction parity: c8 '$timing_c8' c1 '$timing_c1' expected c8 '$exp_c8' c1 '$exp_c1'"
    fi
    if [ "$timing_c1" = "$timing_c8" ]; then
      log_fail "construction parity: c1 construction '$timing_c1' does not differ from c8 '$timing_c8'"
    fi
    phase_clean "$parity_before" "construction parity: timing and profile c8 rows share task_count/lane_loops ($exp_c8), c1 rows share $exp_c1 and differ"
  else
    log_fail "construction parity: missing timing/profile c1 or c8 construction records"
  fi

  # Native profile flow.
  np_before=$fail
  read -r np_vgw np_ccw np_vglog np_cclog <<<"$(create_wrappers native \
    "$real_valgrind" "$real_control")"
  : >"$np_vglog"
  : >"$np_cclog"
  np_out="$tmp_dir/out-profile-native"
  np_tmp="$(make_run_tmp profile-native)"
  rm -rf "$np_out"
  run_cinv profile-native 480 "" "$np_tmp" profile --native "${native_leanin_build_flags[@]}" \
    --out "$np_out" --requests 2 --warmup-requests 1 --arm lean-standalone --protocol h1 \
    --workload bodyless --valgrind "$np_vgw" --callgrind-control "$np_ccw"
  validate_profile_flow "profile-native" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" \
    "$np_out" native 2 1 "$np_vglog" "$np_cclog" "lean-standalone" || true
  check_cleanup "profile-native" "$np_tmp" || true
  phase_clean "$np_before" "profile-native: gated READY/GO/DONE native flow and summarizer shape"
fi
phase_clean "$phase5_before" "phase-5: bounded gated profile flows"

# ---------------------------------------------------------------------------
# Phase 6: cleanup ownership with pre-existing client-investigation sentinels.
# ---------------------------------------------------------------------------
phase6_before=$fail
if create_sentinels; then
  printf 'PASS sentinel-setup: pre-existing keep.marker sentinels created in both driver parents\n'
fi
if [ "$sentinels_active" -eq 1 ]; then
  sentinel_ok=1
  run_cinv sentinel-help 20 "$gate_path" "" --help
  if [ "$LAST_RC" -ne 0 ] ||
    ! grep -Fq -- 'usage: bash bench/scripts/run-client-investigation.sh' "$LAST_STDOUT"; then
    log_fail "sentinel-help: exited $LAST_RC without usage"
    sentinel_ok=0
  fi
  check_sentinels_present sentinel-help || sentinel_ok=0
  check_no_run_dirs sentinel-help || sentinel_ok=0
  if [ "$sentinel_ok" -eq 1 ]; then
    printf 'PASS sentinel-help: --help leaves pre-existing sentinel driver directories untouched\n'
  fi

  sentinel_ok=1
  sentinel_refuse_out="$tmp_dir/refuse-out-sentinel-duplex-n4"
  rm -rf "$sentinel_refuse_out"
  run_cinv sentinel-refuse-duplex-n4 20 "$gate_path" "" profile \
    --arm lean-client-n4 --protocol h2 --workload duplex --out "$sentinel_refuse_out"
  if [ "$LAST_RC" -ne 1 ] || ! grep -Fq -- '#211' "$LAST_STDERR" ||
    [ -e "$sentinel_refuse_out" ]; then
    log_fail "sentinel-refuse-duplex-n4: expected validation refusal exit 1 with #211 and no out dir (rc=$LAST_RC)"
    sentinel_ok=0
  fi
  check_sentinels_present sentinel-refuse-duplex-n4 || sentinel_ok=0
  check_no_run_dirs sentinel-refuse-duplex-n4 || sentinel_ok=0
  if [ "$sentinel_ok" -eq 1 ]; then
    printf 'PASS sentinel-refusal: validation refusal leaves pre-existing sentinel driver directories untouched\n'
  fi

  sentinel_ok=1
  sentinel_timing_out="$tmp_dir/out-timing-sentinel"
  sentinel_run_tmp="$(make_run_tmp timing-sentinel)"
  out_dir="$sentinel_timing_out"
  rm -rf "$out_dir"
  run_cinv timing-sentinel 300 "" "$sentinel_run_tmp" timing "${interpreted_build_flags[@]}" \
    --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 \
    --arm lean-standalone --protocol h1 --workload bodyless "${PIN_OPTS[@]}"
  verify_timing_run "timing-sentinel" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" "$out_dir" \
    interpreted lean-standalone h1 bodyless 0.1 0.2 1 no bodyless_h1 || true
  if [ "$LAST_RC" -ne 0 ]; then sentinel_ok=0; fi
  check_sentinels_present timing-sentinel || sentinel_ok=0
  check_no_run_dirs timing-sentinel || sentinel_ok=0
  check_run_tmp_empty timing-sentinel "$sentinel_run_tmp" || sentinel_ok=0
  if [ "$sentinel_ok" -eq 1 ]; then
    printf 'PASS sentinel-timing: bounded timing run removes its own per-run driver directory and leaves pre-existing sentinels intact\n'
  fi

  cleanup_sentinels
  sentinel_ok=1
  for d in "${sentinel_parents[@]}"; do
    if [ -e "$d" ]; then
      log_fail "sentinel-cleanup: driver directory remains after sentinel removal: $d"
      sentinel_ok=0
    fi
  done
  if [ "$sentinel_ok" -eq 1 ]; then
    printf 'PASS sentinel-cleanup: contract removed sentinel markers and empty parent directories\n'
  fi
fi
phase_clean "$phase6_before" "phase-6: cleanup ownership with pre-existing sentinel driver directories"

# ---------------------------------------------------------------------------
# Phase 7: native dependency cache pin validation and refresh.
# ---------------------------------------------------------------------------
phase7_before=$fail
std_native_root="bench/results/client-investigation/native-build/std"
std_native_bin="$std_native_root/.lake/build/bin/cinv_driver"
std_sc_tls_cache="$std_native_root/.lake/packages/sc_tls"
std_sc_tls_src="packages/transport-std/.lake/packages/sc_tls"
expected_sc_tls_rev="d6496a88f9a08288b9fb418a40144095175deb86"
if [ -x "$std_native_bin" ] && [ -d "$std_sc_tls_cache" ] && [ -d "$std_sc_tls_src" ]; then
  cache_ok=1
  src_head="$(rev_parse_head "$std_sc_tls_src")"
  cache_head="$(rev_parse_head "$std_sc_tls_cache")"
  if [ "$src_head" != "$expected_sc_tls_rev" ]; then
    log_fail "cache-pin: materialized $std_sc_tls_src HEAD '$src_head' expected $expected_sc_tls_rev"
    cache_ok=0
  fi
  if [ "$cache_head" != "$expected_sc_tls_rev" ]; then
    log_fail "cache-pin: cached $std_sc_tls_cache HEAD '$cache_head' expected $expected_sc_tls_rev"
    cache_ok=0
  fi
  cache_backup="$std_sc_tls_cache.contract-backup.$$"
  if [ -e "$cache_backup" ]; then
    log_fail "cache-pin: backup path already exists: $cache_backup"
    cache_ok=0
  fi
  if [ "$cache_ok" -eq 1 ]; then
    native_cache_dst="$std_sc_tls_cache"
    native_cache_backup="$cache_backup"
    native_cache_test_active=1
    if ! mv -- "$std_sc_tls_cache" "$cache_backup"; then
      log_fail "cache-pin: could not move cached sc_tls dependency aside"
      cache_ok=0
    elif ! { mkdir -p "$std_sc_tls_cache" &&
      printf 'stale-cache-marker\n' >"$std_sc_tls_cache/stale.marker"; }; then
      log_fail "cache-pin: could not create stale cached dependency directory"
      cache_ok=0
    else
      cache_out="$tmp_dir/out-timing-native-cache-pin"
      cache_tmp="$(make_run_tmp timing-native-cache-pin)"
      out_dir="$cache_out"
      rm -rf "$out_dir"
      run_cinv timing-native-cache-pin 300 "" "$cache_tmp" timing --native --no-build \
        --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 \
        --arm std-standalone --protocol h1 --workload bodyless "${PIN_OPTS[@]}"
      verify_timing_run "timing-native-cache-pin" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" \
        "$out_dir" native std-standalone h1 bodyless 0.1 0.2 1 no std_h1 || true
      if [ "$LAST_RC" -ne 0 ]; then cache_ok=0; fi
      check_run_tmp_empty "timing-native-cache-pin" "$cache_tmp" || cache_ok=0
      refreshed_head="$(rev_parse_head "$std_sc_tls_cache")"
      if [ "$refreshed_head" != "$expected_sc_tls_rev" ]; then
        log_fail "cache-pin: refreshed cached sc_tls HEAD '$refreshed_head' expected $expected_sc_tls_rev"
        cache_ok=0
      fi
      if [ -e "$std_sc_tls_cache/stale.marker" ]; then
        log_fail "cache-pin: stale cached dependency marker survived refresh"
        cache_ok=0
      fi
    fi
    restore_native_cache
    if [ ! -d "$std_sc_tls_cache" ] ||
      [ "$(rev_parse_head "$std_sc_tls_cache")" != "$expected_sc_tls_rev" ]; then
      log_fail "cache-pin: original cached sc_tls dependency was not restored"
      cache_ok=0
    fi
    if [ "$cache_ok" -eq 1 ]; then
      printf 'PASS cache-pin: stale sc_tls cache refreshed from manifest-pinned source by a native --no-build timing row and restored\n'
    fi
  fi
else
  printf 'PASS cache-pin: native std cache absent on this host; stale-cache refresh check gated\n'
fi
phase_clean "$phase7_before" "phase-7: native dependency cache pin validation and refresh"

# ---------------------------------------------------------------------------
# Phase 8: native provenance tamper refusal and matching path.
# ---------------------------------------------------------------------------
phase8_before=$fail
std_native_root="${std_native_root:-bench/results/client-investigation/native-build/std}"
std_native_bin="${std_native_bin:-$std_native_root/.lake/build/bin/cinv_driver}"
std_prov_file="$std_native_root/.lake/cinv-provenance"
if [ -x "$std_native_bin" ]; then
  prov_ok=1
  if [ ! -f "$std_prov_file" ]; then
    log_fail "native-provenance: expected provenance file missing: $std_prov_file"
    prov_ok=0
  else
    stored_prov="$(tr -d '[:space:]' <"$std_prov_file" 2>/dev/null || true)"
    if ! [[ $stored_prov =~ ^[0-9a-f]{64}$ ]]; then
      log_fail "native-provenance: stored provenance digest malformed: '$stored_prov'"
      prov_ok=0
    fi
  fi
  if [ "$prov_ok" -eq 1 ]; then
    prov_backup="$std_prov_file.contract-backup.$$"
    if [ -e "$prov_backup" ]; then
      log_fail "native-provenance: backup path already exists: $prov_backup"
      prov_ok=0
    else
      provenance_dst="$std_prov_file"
      provenance_backup="$prov_backup"
      provenance_test_active=1
      if ! cp -a -- "$std_prov_file" "$prov_backup"; then
        log_fail "native-provenance: could not back up provenance file"
        prov_ok=0
      else
        # Tamper 1: replace the digest with 64 zeros.
        if ! printf '%064d\n' 0 >"$std_prov_file"; then
          log_fail "native-provenance: could not write tampered digest"
          prov_ok=0
        fi
        if [ "$prov_ok" -eq 1 ]; then
          prov_tmp1="$(make_run_tmp timing-native-prov-bad-digest)"
          out_dir="$tmp_dir/out-timing-native-prov-bad-digest"
          rm -rf "$out_dir"
          run_cinv timing-native-prov-bad-digest 120 "" "$prov_tmp1" timing --native --no-build \
            --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 \
            --arm std-standalone --protocol h1 --workload bodyless "${PIN_OPTS[@]}"
          check_provenance_refusal "timing-native-prov-bad-digest" "$LAST_RC" \
            "$LAST_STDOUT" "$LAST_STDERR" "$out_dir" || prov_ok=0
          check_run_tmp_empty "timing-native-prov-bad-digest" "$prov_tmp1" || prov_ok=0
          check_cleanup "timing-native-prov-bad-digest" "" || prov_ok=0
        fi
        # Tamper 2: remove the provenance file entirely.
        rm -f -- "$std_prov_file"
        if [ "$prov_ok" -eq 1 ]; then
          prov_tmp2="$(make_run_tmp timing-native-prov-missing)"
          out_dir="$tmp_dir/out-timing-native-prov-missing"
          rm -rf "$out_dir"
          run_cinv timing-native-prov-missing 120 "" "$prov_tmp2" timing --native --no-build \
            --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 \
            --arm std-standalone --protocol h1 --workload bodyless "${PIN_OPTS[@]}"
          check_provenance_refusal "timing-native-prov-missing" "$LAST_RC" \
            "$LAST_STDOUT" "$LAST_STDERR" "$out_dir" || prov_ok=0
          check_run_tmp_empty "timing-native-prov-missing" "$prov_tmp2" || prov_ok=0
          check_cleanup "timing-native-prov-missing" "" || prov_ok=0
        fi
        restore_native_provenance
        if [ ! -f "$std_prov_file" ] ||
          [ "$(tr -d '[:space:]' <"$std_prov_file" 2>/dev/null || true)" != "$stored_prov" ]; then
          log_fail "native-provenance: original provenance file was not restored"
          prov_ok=0
        fi
        if [ "$prov_ok" -eq 1 ]; then
          printf 'PASS native-provenance-refusal: stale and missing provenance files refused with diagnostic before peer/rows and restored\n'
          prov_tmp3="$(make_run_tmp timing-native-prov-ok)"
          out_dir="$tmp_dir/out-timing-native-prov-ok"
          rm -rf "$out_dir"
          run_cinv timing-native-prov-ok 300 "" "$prov_tmp3" timing --native --no-build \
            --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 \
            --arm std-standalone --protocol h1 --workload bodyless "${PIN_OPTS[@]}"
          verify_timing_run "timing-native-prov-ok" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" \
            "$out_dir" native std-standalone h1 bodyless 0.1 0.2 1 no std_h1 || true
          prov_meta="$(meta_val "$tmp_dir/timing-native-prov-ok.meta" native_provenance)"
          prov_file_after="$(tr -d '[:space:]' <"$std_prov_file" 2>/dev/null || true)"
          if [ "$LAST_RC" -ne 0 ] || [ "$prov_meta" != "$stored_prov" ] ||
            [ "$prov_file_after" != "$stored_prov" ]; then
            log_fail "native-provenance-match: rc=$LAST_RC meta='$prov_meta' file='$prov_file_after' expected '$stored_prov'"
            prov_ok=0
          else
            printf 'PASS native-provenance-match: native --no-build timing row exits 0 with meta native_provenance matching the stored provenance file\n'
          fi
          check_run_tmp_empty "timing-native-prov-ok" "$prov_tmp3" || true
          check_cleanup "timing-native-prov-ok" "" || true
        fi

        # Input-change refusal: an untracked .lean input under Http changes the
        # fingerprint and must be refused by --no-build before any peer/rows.
        if [ "$prov_ok" -eq 1 ]; then
          input_probe="Http/cinv-provenance-probe.lean"
          if [ -e "$input_probe" ]; then
            log_fail "native-provenance-input: probe path already exists: $input_probe"
            prov_ok=0
          else
            provenance_probe_file="$input_probe"
            provenance_probe_active=1
            if ! printf '%s\n' '-- untracked contract provenance probe' >"$input_probe"; then
              log_fail "native-provenance-input: could not create untracked Http probe"
              prov_ok=0
            else
              prov_tmp4="$(make_run_tmp timing-native-prov-input)"
              out_dir="$tmp_dir/out-timing-native-prov-input"
              rm -rf "$out_dir"
              run_cinv timing-native-prov-input 120 "" "$prov_tmp4" timing --native --no-build \
                --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 \
                --arm std-standalone --protocol h1 --workload bodyless "${PIN_OPTS[@]}"
              check_provenance_refusal "timing-native-prov-input" "$LAST_RC" \
                "$LAST_STDOUT" "$LAST_STDERR" "$out_dir" || prov_ok=0
              check_run_tmp_empty "timing-native-prov-input" "$prov_tmp4" || prov_ok=0
              check_cleanup "timing-native-prov-input" "" || prov_ok=0
            fi
            cleanup_provenance_probe
            if [ -e "$input_probe" ]; then
              log_fail "native-provenance-input: untracked probe was not removed"
              prov_ok=0
            fi
            if [ "$prov_ok" -eq 1 ]; then
              printf 'PASS native-provenance-input-refusal: untracked Http .lean input change refused by --no-build provenance check and probe removed\n'
            fi
          fi
        fi
        if [ "$prov_ok" -eq 1 ]; then
          prov_tmp5="$(make_run_tmp timing-native-prov-input-restored)"
          out_dir="$tmp_dir/out-timing-native-prov-input-restored"
          rm -rf "$out_dir"
          run_cinv timing-native-prov-input-restored 300 "" "$prov_tmp5" timing --native --no-build \
            --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 \
            --arm std-standalone --protocol h1 --workload bodyless "${PIN_OPTS[@]}"
          fail_before=$fail
          verify_timing_run "timing-native-prov-input-restored" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" \
            "$out_dir" native std-standalone h1 bodyless 0.1 0.2 1 no std_h1 || true
          if [ "$fail" -ne "$fail_before" ]; then prov_ok=0; fi
          prov_meta="$(meta_val "$tmp_dir/timing-native-prov-input-restored.meta" native_provenance)"
          prov_file_after="$(tr -d '[:space:]' <"$std_prov_file" 2>/dev/null || true)"
          if [ "$LAST_RC" -ne 0 ] || [ "$prov_meta" != "$stored_prov" ] ||
            [ "$prov_file_after" != "$stored_prov" ]; then
            log_fail "native-provenance-input-match: rc=$LAST_RC meta='$prov_meta' file='$prov_file_after' expected '$stored_prov'"
            prov_ok=0
          else
            printf 'PASS native-provenance-input-match: --no-build timing row exits 0 with meta native_provenance matching stored digest after probe removal\n'
          fi
          check_run_tmp_empty "timing-native-prov-input-restored" "$prov_tmp5" || prov_ok=0
          check_cleanup "timing-native-prov-input-restored" "" || prov_ok=0
        fi

        std_cache_dep="$std_native_root/.lake/packages/sc_tls"
        std_source_dep="packages/transport-std/.lake/packages/sc_tls"
        # Dirty-cache refresh: a modified tracked file in the cached dependency
        # is removed and re-copied from the clean materialized source.
        if [ "$prov_ok" -eq 1 ] && [ -d "$std_cache_dep" ] && [ -d "$std_source_dep" ]; then
          cache_readme="$std_cache_dep/README.md"
          if [ ! -f "$cache_readme" ]; then
            log_fail "native-provenance-dirty-cache: tracked README missing: $cache_readme"
            prov_ok=0
          else
            dirty_guard_file="$cache_readme"
            dirty_guard_backup="$tmp_dir/dirty-cache-backup"
            dirty_guard_marker="# cinv-contract-dirty-cache-marker"
            dirty_guard_active=1
            if ! cp -a -- "$cache_readme" "$dirty_guard_backup"; then
              log_fail "native-provenance-dirty-cache: could not back up cached README"
              restore_dirty_guard
              prov_ok=0
            elif ! printf '\n%s\n' "$dirty_guard_marker" >>"$cache_readme"; then
              log_fail "native-provenance-dirty-cache: could not append dirty marker to cached README"
              restore_dirty_guard
              prov_ok=0
            else
              dirty_tmp="$(make_run_tmp timing-native-prov-dirty-cache)"
              out_dir="$tmp_dir/out-timing-native-prov-dirty-cache"
              rm -rf "$out_dir"
              run_cinv timing-native-prov-dirty-cache 300 "" "$dirty_tmp" timing --native --no-build \
                --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 \
                --arm std-standalone --protocol h1 --workload bodyless "${PIN_OPTS[@]}"
              fail_before=$fail
              verify_timing_run "timing-native-prov-dirty-cache" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" \
                "$out_dir" native std-standalone h1 bodyless 0.1 0.2 1 no std_h1 || true
              if [ "$fail" -ne "$fail_before" ]; then prov_ok=0; fi
              prov_meta="$(meta_val "$tmp_dir/timing-native-prov-dirty-cache.meta" native_provenance)"
              prov_file_after="$(tr -d '[:space:]' <"$std_prov_file" 2>/dev/null || true)"
              cache_status="$(git -C "$std_cache_dep" status --porcelain --untracked-files=no 2>/dev/null || echo INSPECT_FAILED)"
              if [ "$LAST_RC" -ne 0 ] || [ "$prov_meta" != "$stored_prov" ] ||
                [ "$prov_file_after" != "$stored_prov" ]; then
                log_fail "native-provenance-dirty-cache: rc=$LAST_RC meta='$prov_meta' file='$prov_file_after' expected '$stored_prov'"
                prov_ok=0
              fi
              if [ -n "$cache_status" ]; then
                log_fail "native-provenance-dirty-cache: cached dep tracked status not clean: $cache_status"
                prov_ok=0
              fi
              if [ -f "$cache_readme" ] && grep -Fq -- "$dirty_guard_marker" "$cache_readme"; then
                log_fail "native-provenance-dirty-cache: dirty marker survived cache refresh"
                prov_ok=0
              fi
              restore_dirty_guard
              check_run_tmp_empty "timing-native-prov-dirty-cache" "$dirty_tmp" || prov_ok=0
              check_cleanup "timing-native-prov-dirty-cache" "" || prov_ok=0
              if [ "$prov_ok" -eq 1 ]; then
                printf 'PASS native-provenance-dirty-cache: dirty tracked cached sc_tls refreshed clean from source with matching provenance meta\n'
              fi
            fi
          fi
        fi

        # Dirty-source refusal (optional bounded check): a modified tracked file
        # in the materialized dependency fails validation with a clear diagnostic.
        if [ "$prov_ok" -eq 1 ] && [ -d "$std_source_dep" ]; then
          src_readme="$std_source_dep/README.md"
          if [ ! -f "$src_readme" ]; then
            log_fail "native-provenance-dirty-source: tracked README missing: $src_readme"
            prov_ok=0
          else
            dirty_guard_file="$src_readme"
            dirty_guard_backup="$tmp_dir/dirty-source-backup"
            dirty_guard_marker="# cinv-contract-dirty-source-marker"
            dirty_guard_active=1
            if ! cp -a -- "$src_readme" "$dirty_guard_backup"; then
              log_fail "native-provenance-dirty-source: could not back up source README"
              restore_dirty_guard
              prov_ok=0
            elif ! printf '\n%s\n' "$dirty_guard_marker" >>"$src_readme"; then
              log_fail "native-provenance-dirty-source: could not append dirty marker to source README"
              restore_dirty_guard
              prov_ok=0
            else
              src_tmp="$(make_run_tmp timing-native-prov-dirty-source)"
              out_dir="$tmp_dir/out-timing-native-prov-dirty-source"
              rm -rf "$out_dir"
              run_cinv timing-native-prov-dirty-source 120 "" "$src_tmp" timing --native --no-build \
                --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 \
                --arm std-standalone --protocol h1 --workload bodyless "${PIN_OPTS[@]}"
              src_ok=1
              if [ "$LAST_RC" -eq 0 ]; then
                log_fail "native-provenance-dirty-source: exited 0, expected dirty-source refusal"
                src_ok=0
              fi
              if ! grep -Fq -- 'has modified tracked files (expected clean source at manifest rev' "$LAST_STDERR"; then
                log_fail "native-provenance-dirty-source: stderr missing dirty materialized source diagnostic"
                src_ok=0
              fi
              if grep -q '^cinv-' "$LAST_STDOUT" "$LAST_STDERR" ||
                grep -q '^PORT ' "$LAST_STDOUT" "$LAST_STDERR"; then
                log_fail "native-provenance-dirty-source: emitted rows or peer PORT on refusal"
                src_ok=0
              fi
              if [ -d "$out_dir" ]; then
                for entry in "$out_dir"/*; do
                  [ -e "$entry" ] || continue
                  log_fail "native-provenance-dirty-source: refusal wrote output artifact: $entry"
                  src_ok=0
                done
              fi
              if [ "$src_ok" -ne 1 ]; then prov_ok=0; fi
              check_run_tmp_empty "timing-native-prov-dirty-source" "$src_tmp" || prov_ok=0
              check_cleanup "timing-native-prov-dirty-source" "" || prov_ok=0
              restore_dirty_guard
              src_status="$(git -C "$std_source_dep" status --porcelain --untracked-files=no 2>/dev/null || echo INSPECT_FAILED)"
              if [ -n "$src_status" ]; then
                log_fail "native-provenance-dirty-source: materialized source not clean after restore: $src_status"
                prov_ok=0
              fi
              if [ "$prov_ok" -eq 1 ]; then
                printf 'PASS native-provenance-dirty-source: modified tracked materialized sc_tls refused with clean-source diagnostic and restored\n'
                src_tmp2="$(make_run_tmp timing-native-prov-source-restored)"
                out_dir="$tmp_dir/out-timing-native-prov-source-restored"
                rm -rf "$out_dir"
                run_cinv timing-native-prov-source-restored 300 "" "$src_tmp2" timing --native --no-build \
                  --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 \
                  --arm std-standalone --protocol h1 --workload bodyless "${PIN_OPTS[@]}"
                fail_before=$fail
                verify_timing_run "timing-native-prov-source-restored" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" \
                  "$out_dir" native std-standalone h1 bodyless 0.1 0.2 1 no std_h1 || true
                if [ "$fail" -ne "$fail_before" ]; then prov_ok=0; fi
                prov_meta="$(meta_val "$tmp_dir/timing-native-prov-source-restored.meta" native_provenance)"
                if [ "$LAST_RC" -ne 0 ] || [ "$prov_meta" != "$stored_prov" ]; then
                  log_fail "native-provenance-source-restored: rc=$LAST_RC meta='$prov_meta' expected '$stored_prov'"
                  prov_ok=0
                else
                  printf 'PASS native-provenance-source-restored: --no-build timing row exits 0 after clean source restore with matching provenance meta\n'
                fi
                check_run_tmp_empty "timing-native-prov-source-restored" "$src_tmp2" || prov_ok=0
                check_cleanup "timing-native-prov-source-restored" "" || prov_ok=0
              fi
            fi
          fi
        fi

        # Root-config input-change refusal: repository-root lakefile.lean is part
        # of the provenance fingerprint; modify it, assert refusal, restore exact
        # bytes (trap-safe via restore_dirty_guard), then assert the matching path.
        if [ "$prov_ok" -eq 1 ]; then
          root_lakefile="lakefile.lean"
          if [ ! -f "$root_lakefile" ]; then
            log_fail "native-provenance-root-config: root lakefile missing: $root_lakefile"
            prov_ok=0
          else
            root_sha_before="$(sha256sum "$root_lakefile" | awk '{print $1}')"
            dirty_guard_file="$root_lakefile"
            dirty_guard_backup="$tmp_dir/root-lakefile-backup"
            dirty_guard_marker="# cinv-contract-dirty-root-lakefile-marker"
            dirty_guard_active=1
            if ! cp -a -- "$root_lakefile" "$dirty_guard_backup"; then
              log_fail "native-provenance-root-config: could not back up root lakefile.lean"
              restore_dirty_guard
              prov_ok=0
            elif ! printf '\n%s\n' "$dirty_guard_marker" >>"$root_lakefile"; then
              log_fail "native-provenance-root-config: could not append marker to root lakefile.lean"
              restore_dirty_guard
              prov_ok=0
            else
              root_sha_mutated="$(sha256sum "$root_lakefile" | awk '{print $1}')"
              if [ "$root_sha_mutated" = "$root_sha_before" ]; then
                log_fail "native-provenance-root-config: root lakefile hash did not change after marker append"
                prov_ok=0
              fi
              root_tmp="$(make_run_tmp timing-native-prov-root-config)"
              out_dir="$tmp_dir/out-timing-native-prov-root-config"
              rm -rf "$out_dir"
              run_cinv timing-native-prov-root-config 120 "" "$root_tmp" timing --native --no-build \
                --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 \
                --arm std-standalone --protocol h1 --workload bodyless "${PIN_OPTS[@]}"
              check_provenance_refusal "timing-native-prov-root-config" "$LAST_RC" \
                "$LAST_STDOUT" "$LAST_STDERR" "$out_dir" || prov_ok=0
              check_run_tmp_empty "timing-native-prov-root-config" "$root_tmp" || prov_ok=0
              check_cleanup "timing-native-prov-root-config" "" || prov_ok=0
              restore_dirty_guard
              if [ -e "$tmp_dir/root-lakefile-backup" ]; then
                log_fail "native-provenance-root-config: root lakefile backup was not removed"
                prov_ok=0
              fi
              root_sha_after="$(sha256sum "$root_lakefile" 2>/dev/null | awk '{print $1}')"
              if [ "$root_sha_after" != "$root_sha_before" ]; then
                log_fail "native-provenance-root-config: root lakefile sha256 not restored: $root_sha_after vs $root_sha_before"
                prov_ok=0
              fi
              if ! git diff --quiet -- "$root_lakefile"; then
                log_fail "native-provenance-root-config: root lakefile has unstaged diff after restore"
                prov_ok=0
              fi
              if [ "$prov_ok" -eq 1 ]; then
                printf 'PASS native-provenance-root-config-refusal: modified repository-root lakefile refused by --no-build provenance check and exact backup restored\n'
                root_tmp2="$(make_run_tmp timing-native-prov-root-restored)"
                out_dir="$tmp_dir/out-timing-native-prov-root-restored"
                rm -rf "$out_dir"
                run_cinv timing-native-prov-root-restored 300 "" "$root_tmp2" timing --native --no-build \
                  --out "$out_dir" --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 \
                  --arm std-standalone --protocol h1 --workload bodyless "${PIN_OPTS[@]}"
                fail_before=$fail
                verify_timing_run "timing-native-prov-root-restored" "$LAST_RC" "$LAST_STDOUT" "$LAST_STDERR" \
                  "$out_dir" native std-standalone h1 bodyless 0.1 0.2 1 no std_h1 || true
                if [ "$fail" -ne "$fail_before" ]; then prov_ok=0; fi
                prov_meta="$(meta_val "$tmp_dir/timing-native-prov-root-restored.meta" native_provenance)"
                prov_file_after="$(tr -d '[:space:]' <"$std_prov_file" 2>/dev/null || true)"
                if [ "$LAST_RC" -ne 0 ] || [ "$prov_meta" != "$stored_prov" ] ||
                  [ "$prov_file_after" != "$stored_prov" ]; then
                  log_fail "native-provenance-root-restored: rc=$LAST_RC meta='$prov_meta' file='$prov_file_after' expected '$stored_prov'"
                  prov_ok=0
                else
                  printf 'PASS native-provenance-root-restored: --no-build timing row exits 0 after exact root lakefile restore with matching provenance meta\n'
                fi
                check_run_tmp_empty "timing-native-prov-root-restored" "$root_tmp2" || prov_ok=0
                check_cleanup "timing-native-prov-root-restored" "" || prov_ok=0
              fi
            fi
          fi
        fi
      fi
    fi
  fi
else
  printf 'PASS native-provenance: native std cache absent on this host; provenance checks gated\n'
fi
phase_clean "$phase8_before" "phase-8: native provenance tamper refusal and matching path"

# Final cleanup check.
check_cleanup "final" "" || true

if [ "$fail" -eq 0 ]; then
  printf 'PASS client-investigation-shape: all checks passed\n'
  exit 0
fi
printf 'FAIL client-investigation-shape: %s check(s) failed\n' "$fail" >&2
exit 1

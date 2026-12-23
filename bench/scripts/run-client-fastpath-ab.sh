#!/usr/bin/env bash
# shellcheck disable=SC2329
# Paired client fast-path A/B measurement wrapper.
#
# Actor: a caller running this script from the repository root through the dev shell. It
# extracts the nominated base revision with `git archive` into a fresh temporary tree, validates
# and materializes the pinned LeanIn/sc_tls dependencies from the current worktree's materialized
# packages, builds the base and current trees in separate sequential build steps, and invokes the
# existing pinned client harnesses as subprocesses in alternating base/optimized order per round.
#
# Boundary: this script's CLI/stdout/stderr/exit status, the public CLI and stdout row grammar of
# `bench/scripts/run-client-perf.sh` and `bench/scripts/run-client-investigation.sh` run from each
# tree, the loopback `anchor-hyper` peer those scripts start, the raw logs/rows/profiles written
# under `--out`, and temporary base-tree cleanup. No client/server private state is named.
#
# Modes:
#   canonical  runs `bench/scripts/run-client-perf.sh --rounds 1 ...` in the base and optimized
#              trees for each paired round and pairs the emitted `cperf` rows by selection.
#   timing     runs `bench/scripts/run-client-investigation.sh timing --native --rounds 1 ...`
#              in both trees for each paired round and pairs the `cinv-timing` rows.
#   profile    runs `bench/scripts/run-client-investigation.sh profile --native ...` in both
#              trees for each paired round and pairs the `cinv-cg` summary metrics.
#
# Declared subprocess arms:
#   canonical: lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8 lean-standalone
#              lean-originpool std-standalone node-h1 node-h2 hyper-h1-single hyper-h1-multi
#              hyper-h2-single hyper-h2-multi
#   timing/profile: lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8 lean-standalone
#              lean-originpool std-standalone
# Declared subprocess workloads:
#   canonical: bodyless small upload streaming duplex subscription handshake backpressure
#   timing/profile: bodyless small upload streaming duplex subscription handshake
#   (backpressure is refused by timing/profile and may be selected only through canonical;
#    std-standalone is h1-only and supports bodyless/small/upload/handshake [plus backpressure
#    in canonical]; streaming/duplex/subscription require h2; duplex on lean-client-n4/n8 is
#    refused under the known HTTP/2 duplex receive-cancellation race (#211); stable duplex arms
#    are lean-standalone, lean-client-n1, lean-client-n2 and lean-originpool)
#
# Defaults:
#   canonical: --arms lean-standalone,lean-client-n1,lean-client-n2,lean-client-n4,lean-originpool,std-standalone
#              --workloads bodyless,small,upload,streaming,subscription,handshake
#   timing/profile: --arm lean-standalone --protocol h1 --workload bodyless --concurrency 1
#              --max-connections default --m default (1 h1/std, 8 h2) --clients default
#              (2 originpool, 1 otherwise) --pending-limit max(64, concurrency)
#   all: --base-rev 6d93a02c90156a0100655c9163800c4175270f0a
#        --out bench/results/client-fastpath-ab --rounds 1
#        --warmup-seconds 2 --measure-seconds 5 (canonical/timing; rejected for profile)
#        --requests 20 --warmup-requests 10 (profile; rejected for canonical/timing)
#
# Base tree and dependency policy:
#   * The base revision is resolved to a full 40-hex commit and extracted with
#     `git archive <commit> | tar -x -C <fresh temp dir>/base`; a minimal detached `.git/HEAD`
#     records the base commit for the subprocess harnesses' `git rev-parse HEAD`.
#   * GIT_DIR/GIT_WORK_TREE/GIT_INDEX_FILE/GIT_OBJECT_DIRECTORY/GIT_ALTERNATE_OBJECT_DIRECTORIES/
#     GIT_COMMON_DIR are unset before any git operation.
#   * Pinned LeanIn and sc_tls revisions are read from the package lake-manifest.json files.
#     The current worktree's materialized packages under
#     `packages/transport-{leanin,std}/.lake/packages/` must exist, have HEAD equal to the pinned
#     revision, and have no modified tracked files. Base-revision manifests must pin the same
#     revisions. The validated materialized packages are copied into the base tree and
#     re-validated. Existing native-build cached dependencies under
#     `bench/results/client-investigation/native-build/*/.lake/packages/` are also validated when
#     present (missing/mismatched/dirty are refused).
#   * With builds enabled (default), each tree is built sequentially (anchor-hyper release
#     offline, then TransportLeanin and TransportStd) with bounded timeouts. The caller may wrap
#     the whole invocation in `systemd-run --user --scope -p MemoryMax=6G -p MemorySwapMax=0
#     -p CPUQuota=400% -- ...`; this script never starts a nested systemd scope. Builds are not
#     run in parallel and no shared package `.lake` output is removed.
#   * `--no-build` requires the required binaries and (for timing/profile) native driver binary
#     plus provenance to exist and be non-stale in both the base and optimized trees; a freshly
#     extracted base archive normally lacks them, so `--no-build` refuses with the missing/stale
#     inputs named. The subprocess investigation script additionally verifies the exact native
#     provenance fingerprint before starting a peer.
#
# Raw files under --out:
#   logs/build-<base|optimized>-<anchor|leanin|std>.log
#   logs/<mode>-r<round>-<base|optimized>.out and .err
#   raw/<mode>/r<round>/<base|optimized>/  (subprocess script --out directory)
#   metadata.txt                            (cfab-meta lines plus raw topology/toolchain/events)
#   The temporary base tree lives outside the repository and is removed by the EXIT/INT/TERM
#   trap; `--out` raw files and shared current-tree build outputs are kept.
#
# Stdout schema (fixed; printed after all selected runs succeed):
#   1. `cfab-meta <key>=<value>` lines first, in this exact key order:
#      timestamp host kernel arch nproc nproc_all cpu_model cpu_governor no_governor topology
#      lean_version lean_commit leanin_pin leanin_rev sc_tls_pin sc_tls_rev
#      git_head_base git_head_optimized mode execution
#      native_provenance_base native_provenance_optimized
#      binary_sha256_base binary_sha256_optimized
#      pinning server_cpus client_cpus load_before load_after base_rev out_dir selection
#      construction caveat
#   2. `cfab-event seq=<n> name=<event> variant=<base|optimized|both> round=<0|N>` lines in
#      execution order (archive_extracted, deps_validated, build_start/build_done or
#      build_skipped, and run_start/run_done/pairs_emitted for each alternating round).
#   3. `cfab-pair round=<outer> mode=<canonical|timing|profile> variant=<selection-id>
#      metric=<metric> unit=<unit> base=<value> optimized=<value>
#      ratio_opt_over_base=<ratio|na> construction=<token> <identity fields...>` rows.
#      `ratio_opt_over_base` is optimized/base (dimensionless, four decimals; `na` when base is
#      zero). `construction` and `unit` are row-local; measured values are never asserted.
#      canonical pairs every `cperf` row; `cperf-headroom` rows stay in raw logs only.
#      canonical identity: arm client runtime protocol workload workers clients connections
#      max_connections m concurrency pending_limit handshake. Metrics/units: req_s
#      (requests_per_second), p50_ns (ns), p99_ns (ns), client_cpu_s (s), server_cpu_s (s).
#      timing identity: arm client runtime protocol workload workers clients connections
#      max_connections m concurrency pending_limit handshake execution. Metrics/units: req_s
#      (requests_per_second), p50_ns (ns), p99_ns (ns), window_cpu_s (s), total_cpu_s (s),
#      server_cpu_s (s), run_p50_ns (ns), h2_open_p50_ns (ns), h2_pull_p50_ns (ns),
#      source_open_calls (calls), source_open_ns (ns), source_next_calls (calls),
#      source_next_ns (ns).
#      profile identity: arm client runtime protocol workload workers clients connections
#      max_connections m concurrency pending_limit handshake requests warmup_requests execution.
#      Metrics: Ir_total (instructions), ir_per_req (instructions_per_request), alloc_calls
#      (calls), alloc_ir (instructions), alloc_ir_per_req (instructions_per_request),
#      blocking_pool_calls (calls), blocking_pool_ir (instructions), category_<name>_ir
#      (instructions, alloc/system/http/runtime/other), bucket_<name>_ir (instructions) and
#      bucket_<name>_calls (calls) for the 14 fixed buckets.
#   Pinning is `none` or `server=<LIST|none>;client=<LIST|none>`. The caveat records same-host
#   loopback development-loop measurements, #211 unchanged, and callgrind attribution limits.
#   Invalid arguments, unknown modes/options/names, bad base revisions, missing/mismatched/dirty
#   dependencies, missing host tools and unsupported selections exit nonzero before any build or
#   peer, print no cfab-* rows, and create no --out directory. Profile host-tool refusal exits 2
#   with `FAIL callgrind-tooling-unavailable`.
#
# Run from the repository root inside the dev shell:
#   nix develop "path:$PWD" -c bash bench/scripts/run-client-fastpath-ab.sh timing \
#     --arm lean-standalone --protocol h2 --workload bodyless
#   (timing and profile always invoke their subprocess with --native.)
set -u

unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_COMMON_DIR
export CARGO_NET_OFFLINE=true

default_base_rev="6d93a02c90156a0100655c9163800c4175270f0a"
perf_arms=(lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  lean-standalone lean-originpool std-standalone
  node-h1 node-h2 hyper-h1-single hyper-h1-multi hyper-h2-single hyper-h2-multi)
perf_workloads=(bodyless small upload streaming duplex subscription handshake backpressure)
inv_arms=(lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  lean-standalone lean-originpool std-standalone)
inv_workloads=(bodyless small upload streaming duplex subscription handshake)
default_canonical_arms="lean-standalone,lean-client-n1,lean-client-n2,lean-client-n4,lean-originpool,std-standalone"
default_canonical_workloads="bodyless,small,upload,streaming,subscription,handshake"

mode=""
base_rev="$default_base_rev"
out_dir="bench/results/client-fastpath-ab"
rounds=1
warmup_seconds=2
measure_seconds=5
server_cpus=""
client_cpus=""
no_build=0
arms_arg="$default_canonical_arms"
workloads_arg="$default_canonical_workloads"
arm="lean-standalone"
protocol="h1"
workload="bodyless"
handshake=""
concurrency=1
max_connections="default"
m_opt=0
clients=0
pending_limit=0
requests=20
warmup_requests=10

set_warmup_seconds=0
set_measure_seconds=0
set_server_cpus=0
set_client_cpus=0
set_arms=0
set_workloads=0
set_arm=0
set_protocol=0
set_workload=0
set_handshake=0
set_concurrency=0
set_max_connections=0
set_m=0
set_clients=0
set_pending_limit=0
set_requests=0
set_warmup_requests=0
help_requested=0

repo_root=""

tmp_parent=""
cleanup() {
  set +e
  if [ -n "$tmp_parent" ] && [ -d "$tmp_parent" ]; then
    rm -rf -- "$tmp_parent"
  fi
  tmp_parent=""
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

usage() {
  cat <<'EOF'
usage: bash bench/scripts/run-client-fastpath-ab.sh <canonical|timing|profile> [options]
       bash bench/scripts/run-client-fastpath-ab.sh --mode <canonical|timing|profile> [options]
       bash bench/scripts/run-client-fastpath-ab.sh --help

Paired base-vs-optimized client fast-path A/B wrapper. Run from the repository root through
the dev shell. Extracts the base revision with git archive into a fresh temporary tree, validates
and materializes pinned LeanIn/sc_tls dependencies, builds both trees sequentially, and invokes
the pinned client harness scripts as subprocesses in alternating base/optimized order per round.

modes:
  canonical  bench/scripts/run-client-perf.sh rows paired by selection (interpreted Lean clients)
  timing     bench/scripts/run-client-investigation.sh timing --native rows paired per selection
  profile    bench/scripts/run-client-investigation.sh profile --native summary metrics paired

common options:
  --base-rev REV         base revision (default: 6d93a02c90156a0100655c9163800c4175270f0a)
  --out DIR              raw output/metadata directory (default: bench/results/client-fastpath-ab)
  --rounds N             paired rounds, alternating base/optimized order (default 1)
  --server-cpus LIST     pin the peer with taskset -c LIST
  --client-cpus LIST     pin the client with taskset -c LIST
  --no-build             refuse unless required binaries/provenance exist and are fresh in both
                         trees (a fresh base archive normally lacks them, so this refuses)
  -h, --help             print this usage and exit 0 without building or running anything

canonical options:
  --arms LIST            comma-separated arm subset
                         (default: lean-standalone,lean-client-n1,lean-client-n2,lean-client-n4,lean-originpool,std-standalone)
  --workloads LIST       comma-separated workload subset
                         (default: bodyless,small,upload,streaming,subscription,handshake)
  --warmup-seconds S     same-process discard warmup seconds (default 2)
  --measure-seconds S    measured window seconds (default 5)
  arms: lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8 lean-standalone
        lean-originpool std-standalone node-h1 node-h2 hyper-h1-single hyper-h1-multi
        hyper-h2-single hyper-h2-multi
  workloads: bodyless small upload streaming duplex subscription handshake backpressure
  (duplex excluded on lean-client-n4/n8 under #211; backpressure allowed only in this mode)

timing options:
  --arm ARM              (default lean-standalone)
  --protocol <h1|h2>     (default h1)
  --workload WL          (default bodyless; backpressure refused here)
  --handshake <cold|reuse>  applies only to --workload handshake (default cold)
  --concurrency N        offered concurrency (default 1)
  --max-connections <default|n>  (default default; std-standalone fixed at 1)
  --m N                  HTTP/2 max streams (default 1 h1/std, 8 h2)
  --clients N            (default 2 for lean-originpool, 1 otherwise)
  --pending-limit N      (default max(64, concurrency))
  --warmup-seconds S     warmup window seconds (default 2)
  --measure-seconds S    measured window seconds (default 5)

profile options:
  --arm ARM --protocol <h1|h2> --workload WL --handshake <cold|reuse>
  --concurrency N --max-connections <default|n> --m N --clients N --pending-limit N
  --requests N           measured operations (default 20)
  --warmup-requests N    warmup operations (default 10)

timing/profile arms: lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  lean-standalone lean-originpool std-standalone
  workloads: bodyless small upload streaming duplex subscription handshake
  (std-standalone is h1 only with bodyless/small/upload/handshake; streaming/duplex/subscription
   require h2; duplex on lean-client-n4/n8 is refused under #211; backpressure is refused)

profile host gate:
  profile requires valgrind, callgrind_control, taskset and python3; a missing tool exits 2 with
  a `FAIL callgrind-tooling-unavailable` diagnostic before any build or run.

output schema:
  cfab-meta lines in fixed key order, then cfab-event ordering lines, then cfab-pair rows with
  row-local unit/construction and ratio_opt_over_base=optimized/base (or na when base is 0).
  Raw subprocess stdout/stderr, rows, profiles and metadata.txt are written under --out.
EOF
}

fail() {
  printf 'FAIL run-client-fastpath-ab: %s\n' "$*" >&2
  exit 1
}

in_array() {
  local needle="$1"
  shift
  local candidate
  for candidate in "$@"; do
    if [ "$candidate" = "$needle" ]; then return 0; fi
  done
  return 1
}

in_list() {
  local needle="$1" list="$2"
  [[ ",$list," == *",$needle,"* ]]
}

join_csv() {
  local IFS=,
  printf '%s' "$*"
}

validate_name() {
  local label="$1" value="$2"
  shift 2
  local candidate
  for candidate in "$@"; do
    if [ "$value" = "$candidate" ]; then return 0; fi
  done
  fail "unknown $label entry: $value"
}

validate_name_list() {
  local label="$1" list="$2"
  shift 2
  [ -n "$list" ] || fail "$label list must not be empty"
  local -a parts=()
  IFS=',' read -r -a parts <<<"$list"
  local item
  for item in "${parts[@]}"; do
    [ -n "$item" ] || fail "$label list contains an empty entry"
    validate_name "$label" "$item" "$@"
  done
}

validate_positive_int() {
  local flag="$1" value="$2"
  [[ $value =~ ^[0-9]{1,12}$ ]] || fail "$flag expects a positive integer, got: $value"
  [ "$((10#$value))" -ge 1 ] || fail "$flag must be at least 1, got: $value"
}

validate_natural() {
  local flag="$1" value="$2"
  [[ $value =~ ^[0-9]{1,12}$ ]] || fail "$flag expects a nonnegative integer, got: $value"
}

validate_seconds() {
  local flag="$1" value="$2" positive="$3"
  [[ $value =~ ^[0-9]+([.][0-9]{1,3})?$ ]] || fail "$flag expects seconds, got: $value"
  if [ "$positive" = yes ] && ! [[ $value =~ [1-9] ]]; then
    fail "$flag must be positive, got: $value"
  fi
}

validate_cpu_list() {
  local flag="$1" value="$2"
  [[ $value =~ ^[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*$ ]] ||
    fail "$flag expects a CPU list such as 0-3 or 0,2, got: $value"
}

three_decimal() {
  awk -v v="$1" 'BEGIN { printf "%.3f", v + 0 }'
}

clean_meta() {
  local value="$1"
  value="${value//$'\n'/ }"
  value="${value//$'\r'/ }"
  value="$(printf '%s' "$value" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')"
  if [ -z "$value" ]; then value="unknown"; fi
  printf '%s' "$value"
}

tokenize_meta() {
  local value
  value="$(clean_meta "$1")"
  value="${value// /_}"
  value="${value//$'\t'/_}"
  printf '%s' "$value"
}

loadavg_one() {
  local value
  value="$(awk '{print $1}' /proc/loadavg 2>/dev/null)"
  [[ $value =~ ^[0-9]+([.][0-9]+)?$ ]] || return 1
  printf '%s' "$value"
}

git_clean() {
  env -u GIT_DIR -u GIT_WORK_TREE -u GIT_INDEX_FILE -u GIT_OBJECT_DIRECTORY \
    -u GIT_ALTERNATE_OBJECT_DIRECTORIES -u GIT_COMMON_DIR git "$@"
}

manifest_field() {
  local file="$1" pkg="$2" field="$3"
  awk -v want="$pkg" -v want_field="$field" '
    BEGIN { RS = "}" }
    $0 ~ "\"name\"[[:space:]]*:[[:space:]]*\"" want "\"" {
      if (match($0, "\"" want_field "\"[[:space:]]*:[[:space:]]*\"[^\"]*\"")) {
        value = substr($0, RSTART, RLENGTH)
        sub("^\"" want_field "\"[[:space:]]*:[[:space:]]*\"", "", value)
        sub(/"$/, "", value)
        print value
        exit
      }
    }
  ' "$file" 2>/dev/null
}

LEANIN_REV=""
LEANIN_PIN=""
SC_TLS_REV=""
SC_TLS_PIN=""
BASE_LEANIN_REV=""
BASE_LEANIN_PIN=""
BASE_SC_TLS_REV=""
BASE_SC_TLS_PIN=""

read_pins() {
  local tree="$1" tag="$2"
  local lf="$tree/packages/transport-leanin/lake-manifest.json"
  local sf="$tree/packages/transport-std/lake-manifest.json"
  local lr lp sr sp ssr ssp
  lr="$(manifest_field "$lf" leanin rev)"
  lp="$(manifest_field "$lf" leanin inputRev)"
  sr="$(manifest_field "$lf" sc_tls rev)"
  sp="$(manifest_field "$lf" sc_tls inputRev)"
  ssr="$(manifest_field "$sf" sc_tls rev)"
  ssp="$(manifest_field "$sf" sc_tls inputRev)"
  [[ $lr =~ ^[0-9a-f]{40}$ ]] ||
    fail "could not read a 40-hex pinned leanin revision from $lf"
  [[ $sr =~ ^[0-9a-f]{40}$ ]] ||
    fail "could not read a 40-hex pinned sc_tls revision from $lf"
  [[ $ssr =~ ^[0-9a-f]{40}$ ]] ||
    fail "could not read a 40-hex pinned sc_tls revision from $sf"
  [ -n "$lp" ] || fail "could not read the pinned leanin inputRev from $lf"
  [ -n "$sp" ] || fail "could not read the pinned sc_tls inputRev from $lf"
  [ -n "$ssp" ] || fail "could not read the pinned sc_tls inputRev from $sf"
  [ "$ssr" = "$sr" ] ||
    fail "pinned sc_tls revisions differ between transport-leanin ($sr) and transport-std ($ssr)"
  [ "$ssp" = "$sp" ] ||
    fail "pinned sc_tls inputRev values differ between transport-leanin ($sp) and transport-std ($ssp)"
  if [ "$tag" = current ]; then
    LEANIN_REV="$lr"
    LEANIN_PIN="$lp"
    SC_TLS_REV="$sr"
    SC_TLS_PIN="$sp"
  else
    BASE_LEANIN_REV="$lr"
    BASE_LEANIN_PIN="$lp"
    BASE_SC_TLS_REV="$sr"
    BASE_SC_TLS_PIN="$sp"
  fi
}

validate_dep_dir() {
  local label="$1" dir="$2" want_rev="$3" head status
  [ -d "$dir" ] || fail "missing $label dependency at $dir (expected revision $want_rev)"
  head="$(git_clean -C "$dir" rev-parse HEAD 2>/dev/null)" ||
    fail "$label dependency at $dir has no readable git HEAD (expected revision $want_rev)"
  [[ $head =~ ^[0-9a-f]{40}$ ]] ||
    fail "$label dependency at $dir has an invalid git HEAD '$head' (expected revision $want_rev)"
  [ "$head" = "$want_rev" ] ||
    fail "$label dependency at $dir HEAD $head does not match pinned revision $want_rev"
  if ! status="$(git_clean -C "$dir" status --porcelain --untracked-files=no 2>/dev/null)"; then
    fail "could not inspect tracked-file status of $label dependency at $dir"
  fi
  if [ -n "$status" ]; then
    status="${status//$'\n'/ }"
    fail "$label dependency at $dir has modified tracked files (expected clean at revision $want_rev): $status"
  fi
}

validate_current_deps() {
  validate_dep_dir "materialized" "$repo_root/packages/transport-leanin/.lake/packages/leanin" "$LEANIN_REV"
  validate_dep_dir "materialized" "$repo_root/packages/transport-leanin/.lake/packages/sc_tls" "$SC_TLS_REV"
  validate_dep_dir "materialized" "$repo_root/packages/transport-std/.lake/packages/sc_tls" "$SC_TLS_REV"
}

validate_cached_deps() {
  local tree="$1" variant="$2"
  local nb="$tree/bench/results/client-investigation/native-build"
  [ -d "$nb" ] || return 0
  if [ -d "$nb/leanin" ]; then
    [ -d "$nb/leanin/.lake/packages" ] ||
      fail "missing cached dependency directory for $variant leanin native build at $nb/leanin/.lake/packages"
    validate_dep_dir "cached $variant leanin-build" "$nb/leanin/.lake/packages/leanin" "$LEANIN_REV"
    validate_dep_dir "cached $variant leanin-build" "$nb/leanin/.lake/packages/sc_tls" "$SC_TLS_REV"
  fi
  if [ -d "$nb/std" ]; then
    [ -d "$nb/std/.lake/packages" ] ||
      fail "missing cached dependency directory for $variant std native build at $nb/std/.lake/packages"
    validate_dep_dir "cached $variant std-build" "$nb/std/.lake/packages/sc_tls" "$SC_TLS_REV"
  fi
}

copy_dep() {
  local label="$1" src="$2" dst="$3" want_rev="$4"
  [ -d "$src" ] || fail "missing materialized dependency source for $label at $src"
  [ ! -e "$dst" ] || fail "base tree dependency destination already exists: $dst"
  cp -a "$src" "$dst" || fail "could not copy materialized dependency $label from $src to $dst"
  validate_dep_dir "base $label" "$dst" "$want_rev"
}

materialize_base_deps() {
  mkdir -p "$base_dir/packages/transport-leanin/.lake/packages" \
    "$base_dir/packages/transport-std/.lake/packages" ||
    fail "could not create base tree dependency directories"
  copy_dep "leanin" "$repo_root/packages/transport-leanin/.lake/packages/leanin" \
    "$base_dir/packages/transport-leanin/.lake/packages/leanin" "$LEANIN_REV"
  copy_dep "sc_tls" "$repo_root/packages/transport-leanin/.lake/packages/sc_tls" \
    "$base_dir/packages/transport-leanin/.lake/packages/sc_tls" "$SC_TLS_REV"
  copy_dep "sc_tls" "$repo_root/packages/transport-std/.lake/packages/sc_tls" \
    "$base_dir/packages/transport-std/.lake/packages/sc_tls" "$SC_TLS_REV"
}

event_lines=()
event_seq=0
emit_event() {
  local name="$1" variant="$2" round="$3"
  event_seq=$((event_seq + 1))
  event_lines+=("cfab-event seq=$event_seq name=$name variant=$variant round=$round")
}

pair_lines=()

# Row parsing helpers -------------------------------------------------------

declare -A ROW=()
LINE_TOKENS=()
CTX=""
row_fail() {
  fail "row invalid${CTX:+ ($CTX)}: $*"
}

split_row_line() {
  local line="$1"
  LINE_TOKENS=()
  read -r -a LINE_TOKENS <<<"$line"
  local joined="${LINE_TOKENS[*]}"
  [ "$line" = "$joined" ] || row_fail "leading, trailing or repeated whitespace: $line"
}

parse_kv_tokens() {
  ROW=()
  local tok k v
  for tok in "$@"; do
    if [[ $tok != *=* ]] || [ "${tok%%=*}" = "" ] || [ "${tok#*=}" = "" ]; then
      row_fail "malformed key=value token: '$tok'"
    fi
    k="${tok%%=*}"
    v="${tok#*=}"
    if [ "${ROW[$k]+set}" = set ]; then
      row_fail "duplicate key '$k'"
    fi
    ROW["$k"]="$v"
  done
}

require_uint() {
  local key="$1" value="${ROW[$1]:-}"
  [[ $value =~ ^[0-9]+$ ]] || row_fail "$key is not an unsigned integer: '$value'"
}

require_pos_uint() {
  local key="$1" value="${ROW[$1]:-}"
  require_uint "$key"
  [ "$((10#$value))" -ge 1 ] || row_fail "$key must be positive: '$value'"
}

require_three_decimal() {
  local key="$1" value="${ROW[$1]:-}"
  [[ $value =~ ^[0-9]+\.[0-9]{3}$ ]] ||
    row_fail "$key is not a three-decimal number: '$value'"
}

require_number() {
  local key="$1" value="${ROW[$1]:-}"
  [[ $value =~ ^[0-9]+([.][0-9]+)?$ ]] || row_fail "$key is not a number: '$value'"
}

require_row_keys() {
  local required_text="$1" allowed_text="$2"
  local key
  local -a required_keys=() allowed_keys=()
  read -r -a required_keys <<<"$required_text"
  read -r -a allowed_keys <<<"$allowed_text"
  for key in "${required_keys[@]}"; do
    [ -n "${ROW[$key]+set}" ] || row_fail "missing key '$key'"
  done
  for key in "${!ROW[@]}"; do
    in_array "$key" "${allowed_keys[@]}" || row_fail "unexpected key '$key'"
  done
}

calc_ratio() {
  local base="$1" opt="$2" out
  out="$(awk -v b="$base" -v o="$opt" 'BEGIN {
    if ((b + 0) == 0) { print "na"; exit }
    printf "%.4f\n", (o + 0) / (b + 0)
  }')" || fail "could not compute ratio for base=$base optimized=$opt"
  if [ "$out" != "na" ] && ! [[ $out =~ ^[0-9]+\.[0-9]{4}$ ]]; then
    fail "computed ratio is malformed: '$out'"
  fi
  printf '%s' "$out"
}

emit_pair() {
  local round="$1" pair_mode="$2" variant="$3" metric="$4" unit="$5"
  local base_val="$6" opt_val="$7" construction="$8" identity="$9"
  local ratio
  ratio="$(calc_ratio "$base_val" "$opt_val")"
  pair_lines+=("cfab-pair round=$round mode=$pair_mode variant=$variant metric=$metric unit=$unit base=$base_val optimized=$opt_val ratio_opt_over_base=$ratio construction=$construction $identity")
}

# Subprocess meta provenance tracking ---------------------------------------

NATIVE_PROV_BASE="none"
NATIVE_PROV_OPTIMIZED="none"

record_provenance() {
  local tag="$1" prov="$2"
  [[ $prov =~ ^[0-9a-f]{64}$ ]] ||
    fail "subprocess native_provenance is not 64 lowercase hex digits: '$prov'"
  if [ "$tag" = base ]; then
    if [ "$NATIVE_PROV_BASE" = none ]; then
      NATIVE_PROV_BASE="$prov"
    elif [ "$NATIVE_PROV_BASE" != "$prov" ]; then
      fail "base native provenance changed between rounds: $NATIVE_PROV_BASE vs $prov"
    fi
  else
    if [ "$NATIVE_PROV_OPTIMIZED" = none ]; then
      NATIVE_PROV_OPTIMIZED="$prov"
    elif [ "$NATIVE_PROV_OPTIMIZED" != "$prov" ]; then
      fail "optimized native provenance changed between rounds: $NATIVE_PROV_OPTIMIZED vs $prov"
    fi
  fi
}

# Canonical mode parser -----------------------------------------------------

CANON_CORE_KEYS=(round arm client runtime protocol workload workers clients connections
  max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s completed
  failed busy req_s p50_ns p99_ns client_cpu_s server_cpu_s load_before load_after peer_port)
CANON_TAIL_KEYS=(total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s client_process_model
  client_role server_construction server_cpu_construction match_class matched_against
  diagnostic_reason cpu_construction)
CANON_SUFFIX_KEYS=(backpressure_prefix_bytes backpressure_cancel)
CANON_REQUIRED=("${CANON_CORE_KEYS[@]}")
CANON_ALLOWED=("${CANON_CORE_KEYS[@]}" "${CANON_SUFFIX_KEYS[@]}")
CANON_ALLOWED_NEW=("${CANON_CORE_KEYS[@]}" "${CANON_TAIL_KEYS[@]}" "${CANON_SUFFIX_KEYS[@]}")
CANON_IDENTITY=(arm client runtime protocol workload workers clients connections max_connections
  m concurrency pending_limit handshake)
CANON_METRIC_KEYS=(req_s p50_ns p99_ns client_cpu_s server_cpu_s)
CANON_UNITS=(requests_per_second ns ns s s)
declare -A CANON_DATA=()
CANON_BASE_ORDER=()
CANON_OPT_ORDER=()

parse_canonical_file() {
  local file="$1" tag="$2"
  local line key val pair_key metric
  local meta_git="" meta_arms="" meta_workloads="" meta_rounds=""
  local -A seen=()
  local lineno=0
  while IFS= read -r line || [ -n "$line" ]; do
    lineno=$((lineno + 1))
    CTX="$file:$lineno"
    case "$line" in
    "cperf-meta "*)
      local rest="${line#cperf-meta }"
      key="${rest%%=*}"
      val="${rest#*=}"
      case "$key" in
      git_head) meta_git="$val" ;;
      arms) meta_arms="$val" ;;
      workloads) meta_workloads="$val" ;;
      rounds) meta_rounds="$val" ;;
      esac
      ;;
    "cperf "*)
      split_row_line "$line"
      [ "${LINE_TOKENS[0]}" = "cperf" ] || row_fail "does not start with cperf"
      parse_kv_tokens "${LINE_TOKENS[@]:1}"
      local -a canon_tokens=("${LINE_TOKENS[@]:1}")
      local canon_schema="" canon_suffix=0 canon_idx canon_key canon_expected
      case "${#canon_tokens[@]}" in
      28)
        canon_schema=legacy
        ;;
      30)
        canon_schema=legacy
        canon_suffix=1
        ;;
      40)
        canon_schema=new
        ;;
      42)
        canon_schema=new
        canon_suffix=1
        ;;
      *)
        row_fail "cperf row has ${#canon_tokens[@]} key tokens (expected 28/30 legacy or 40/42 standardized)"
        ;;
      esac
      for ((canon_idx = 0; canon_idx < ${#CANON_CORE_KEYS[@]}; canon_idx++)); do
        canon_key="${canon_tokens[$canon_idx]%%=*}"
        canon_expected="${CANON_CORE_KEYS[$canon_idx]}"
        [ "$canon_key" = "$canon_expected" ] ||
          row_fail "cperf token $((canon_idx + 2)) expected key '$canon_expected', got '$canon_key'"
      done
      canon_idx=${#CANON_CORE_KEYS[@]}
      if [ "$canon_schema" = new ]; then
        local canon_tail_idx
        for ((canon_tail_idx = 0; canon_tail_idx < ${#CANON_TAIL_KEYS[@]}; canon_tail_idx++)); do
          canon_key="${canon_tokens[$((canon_idx + canon_tail_idx))]%%=*}"
          canon_expected="${CANON_TAIL_KEYS[$canon_tail_idx]}"
          [ "$canon_key" = "$canon_expected" ] ||
            row_fail "cperf token $((canon_idx + canon_tail_idx + 2)) expected key '$canon_expected', got '$canon_key'"
        done
        canon_idx=$((canon_idx + ${#CANON_TAIL_KEYS[@]}))
      fi
      if [ "$canon_suffix" -eq 1 ]; then
        canon_key="${canon_tokens[$canon_idx]%%=*}"
        [ "$canon_key" = backpressure_prefix_bytes ] ||
          row_fail "backpressure_prefix_bytes must be the penultimate key, got '$canon_key'"
        canon_key="${canon_tokens[$((canon_idx + 1))]%%=*}"
        [ "$canon_key" = backpressure_cancel ] ||
          row_fail "backpressure_cancel must be the last key, got '$canon_key'"
        [ "${ROW[backpressure_prefix_bytes]}" = "98304" ] ||
          row_fail "backpressure_prefix_bytes must be 98304: '${ROW[backpressure_prefix_bytes]}'"
        [ "${ROW[backpressure_cancel]}" = "true" ] ||
          row_fail "backpressure_cancel must be true: '${ROW[backpressure_cancel]}'"
      fi
      if [ "$canon_schema" = legacy ]; then
        require_row_keys "${CANON_REQUIRED[*]}" "${CANON_ALLOWED[*]}"
      else
        require_row_keys "${CANON_REQUIRED[*]} ${CANON_TAIL_KEYS[*]}" "${CANON_ALLOWED_NEW[*]}"
      fi
      require_pos_uint round
      [ "${ROW[round]}" = "1" ] ||
        row_fail "round=${ROW[round]} but each subprocess invocation uses --rounds 1"
      in_array "${ROW[arm]}" "${perf_arms[@]}" || row_fail "unknown arm '${ROW[arm]}'"
      case "${ROW[protocol]}" in h1 | h2) ;; *) row_fail "unknown protocol '${ROW[protocol]}'" ;; esac
      in_array "${ROW[workload]}" "${perf_workloads[@]}" ||
        row_fail "unknown workload '${ROW[workload]}'"
      case "${ROW[handshake]}" in cold | reuse | none) ;; *) row_fail "invalid handshake '${ROW[handshake]}'" ;; esac
      case "${ROW[max_connections]}" in
      default) ;;
      [1-9]*)
        [[ ${ROW[max_connections]} =~ ^[1-9][0-9]*$ ]] ||
          row_fail "invalid max_connections '${ROW[max_connections]}'"
        ;;
      *) row_fail "invalid max_connections '${ROW[max_connections]}'" ;;
      esac
      require_pos_uint workers
      require_pos_uint clients
      require_pos_uint connections
      require_pos_uint m
      require_pos_uint concurrency
      require_pos_uint pending_limit
      require_pos_uint completed
      require_uint failed
      require_uint busy
      [ "${ROW[failed]}" = "0" ] || row_fail "failed must be 0: ${ROW[failed]}"
      [ "${ROW[busy]}" = "0" ] || row_fail "busy must be 0: ${ROW[busy]}"
      require_uint p50_ns
      require_uint p99_ns
      [ "$((10#${ROW[p50_ns]}))" -le "$((10#${ROW[p99_ns]}))" ] ||
        row_fail "p50_ns > p99_ns: ${ROW[p50_ns]} > ${ROW[p99_ns]}"
      require_three_decimal warmup_s
      require_three_decimal measure_s
      require_three_decimal wall_s
      require_three_decimal req_s
      require_three_decimal client_cpu_s
      require_three_decimal server_cpu_s
      require_number load_before
      require_number load_after
      require_pos_uint peer_port
      if [ "$canon_schema" = new ]; then
        require_three_decimal total_wall_s
        require_three_decimal window_cpu_s
        require_three_decimal pre_window_cpu_s
        require_three_decimal total_cpu_s
        [ "${ROW[client_cpu_s]}" = "${ROW[window_cpu_s]}" ] ||
          row_fail "client_cpu_s=${ROW[client_cpu_s]} != window_cpu_s=${ROW[window_cpu_s]}"
        local canon_expected_model=""
        case "${ROW[client]}:${ROW[runtime]}" in
        leanin:leanin) canon_expected_model=single-process-carrier-threads ;;
        std:std) canon_expected_model=single-process-client-facade ;;
        node:single) canon_expected_model=single-process-event-loop ;;
        hyper:single) canon_expected_model=single-process-current-thread-runtime ;;
        hyper:multi) canon_expected_model=single-process-multi-thread-tokio-runtime ;;
        *) row_fail "unknown client/runtime for client_process_model: '${ROW[client]}/${ROW[runtime]}'" ;;
        esac
        [ "${ROW[client_process_model]}" = "$canon_expected_model" ] ||
          row_fail "client_process_model='${ROW[client_process_model]}' expected '$canon_expected_model'"
        [ "${ROW[client_role]}" = "client-vs-anchor" ] ||
          row_fail "client_role='${ROW[client_role]}' expected 'client-vs-anchor'"
        [ "${ROW[match_class]}" = "diagnostic-only" ] ||
          row_fail "match_class='${ROW[match_class]}' expected 'diagnostic-only'"
        [ "${ROW[matched_against]}" = "none" ] ||
          row_fail "matched_against='${ROW[matched_against]}' expected 'none'"
        [ "${ROW[diagnostic_reason]}" = "focused-client-harness" ] ||
          row_fail "diagnostic_reason='${ROW[diagnostic_reason]}' expected 'focused-client-harness'"
        [ "${ROW[server_cpu_construction]}" = "peer-proc-tree-invocation" ] ||
          row_fail "server_cpu_construction='${ROW[server_cpu_construction]}' expected 'peer-proc-tree-invocation'"
        [[ ${ROW[server_construction]} =~ ^anchor-hyper\;runtime=(single|multi)\;workers=[1-9][0-9]*\;declared_workers=([1-9][0-9]*|auto)\;workload=[a-z]+\;max_streams=[0-9]+$ ]] ||
          row_fail "server_construction invalid: '${ROW[server_construction]}'"
        local canon_expected_cpu=""
        if [ "${ROW[client]}" = "std" ]; then
          canon_expected_cpu=std-invocation-proc-tree
        else
          canon_expected_cpu=client-window-self
        fi
        [ "${ROW[cpu_construction]}" = "$canon_expected_cpu" ] ||
          row_fail "cpu_construction='${ROW[cpu_construction]}' expected '$canon_expected_cpu'"
      fi
      pair_key=""
      for key in "${CANON_IDENTITY[@]}"; do
        pair_key+="${ROW[$key]}|"
      done
      pair_key="${pair_key%|}"
      if [ -n "${seen[$pair_key]:-}" ]; then
        row_fail "duplicate cperf selection row: $pair_key"
      fi
      seen["$pair_key"]=1
      if [ "$tag" = base ]; then
        CANON_BASE_ORDER+=("$pair_key")
      else
        CANON_OPT_ORDER+=("$pair_key")
      fi
      for key in "${CANON_REQUIRED[@]}"; do
        CANON_DATA["$tag|$pair_key|$key"]="${ROW[$key]}"
      done
      for metric in "${CANON_METRIC_KEYS[@]}"; do
        CANON_DATA["$tag|$pair_key|$metric"]="${ROW[$metric]}"
      done
      ;;
    *) ;;
    esac
  done <"$file"
  CTX="$file"
  local want_head
  if [ "$tag" = base ]; then want_head="$base_commit"; else want_head="$optimized_head"; fi
  [ -n "$meta_git" ] || row_fail "missing cperf-meta git_head"
  [ "$meta_git" = "$want_head" ] ||
    row_fail "cperf-meta git_head=$meta_git does not match $tag tree head $want_head"
  [ -n "$meta_arms" ] || row_fail "missing cperf-meta arms"
  [ "$meta_arms" = "$arms_effective_csv" ] ||
    row_fail "cperf-meta arms=$meta_arms does not match selected arms $arms_effective_csv"
  [ -n "$meta_workloads" ] || row_fail "missing cperf-meta workloads"
  [ "$meta_workloads" = "$workloads_effective_csv" ] ||
    row_fail "cperf-meta workloads=$meta_workloads does not match selected workloads $workloads_effective_csv"
  [ -n "$meta_rounds" ] || row_fail "missing cperf-meta rounds"
  [ "$meta_rounds" = "1" ] || row_fail "cperf-meta rounds=$meta_rounds, expected 1"
}

pair_canonical_round() {
  local round="$1"
  [ "${#CANON_BASE_ORDER[@]}" -gt 0 ] || fail "canonical round $round: base tree emitted no cperf rows"
  [ "${#CANON_BASE_ORDER[@]}" -eq "${#CANON_OPT_ORDER[@]}" ] ||
    fail "canonical round $round: base emitted ${#CANON_BASE_ORDER[@]} cperf rows and optimized emitted ${#CANON_OPT_ORDER[@]}"
  local key field b o idx metric unit variant ident construction
  local -A opt_seen=()
  for key in "${CANON_OPT_ORDER[@]}"; do
    [ -z "${opt_seen[$key]:-}" ] || fail "canonical round $round: duplicate optimized cperf selection row: $key"
    opt_seen["$key"]=1
    [ -n "${CANON_DATA["base|$key|arm"]+set}" ] ||
      fail "canonical round $round: optimized cperf row has no matching base row: $key"
  done
  for key in "${CANON_BASE_ORDER[@]}"; do
    for field in "${CANON_IDENTITY[@]}"; do
      b="${CANON_DATA["base|$key|$field"]}"
      o="${CANON_DATA["optimized|$key|$field"]}"
      [ "$b" = "$o" ] ||
        fail "canonical round $round: identity mismatch for $field (base=$b optimized=$o) on $key"
    done
    variant="${CANON_DATA["base|$key|arm"]}/${CANON_DATA["base|$key|protocol"]}/${CANON_DATA["base|$key|workload"]}/mc${CANON_DATA["base|$key|max_connections"]}/m${CANON_DATA["base|$key|m"]}/c${CANON_DATA["base|$key|concurrency"]}/${CANON_DATA["base|$key|handshake"]}"
    ident=""
    for field in "${CANON_IDENTITY[@]}"; do
      ident="${ident:+$ident }$field=${CANON_DATA["base|$key|$field"]}"
    done
    for ((idx = 0; idx < ${#CANON_METRIC_KEYS[@]}; idx++)); do
      metric="${CANON_METRIC_KEYS[$idx]}"
      unit="${CANON_UNITS[$idx]}"
      construction="cperf_${metric}_base_archive_vs_worktree"
      b="${CANON_DATA["base|$key|$metric"]}"
      o="${CANON_DATA["optimized|$key|$metric"]}"
      emit_pair "$round" canonical "$variant" "$metric" "$unit" "$b" "$o" "$construction" "$ident"
    done
  done
}

# Timing mode parser --------------------------------------------------------

TIMING_CORE_KEYS=(round arm client mode execution protocol workload runtime workers
  declared_workers connections max_connections m concurrency pending_limit handshake warmup_s
  measure_s requests wall_s completed failed busy req_s p50_ns p99_ns window_cpu_s
  pre_window_cpu_s total_cpu_s h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns h2_pull_total_ns
  run_p50_ns run_total_ns source_open_calls source_next_calls source_open_ns source_next_ns)
TIMING_TAIL_KEYS=(total_wall_s max_ns sampler_kind sampler_buckets task_count lane_loops)
TIMING_TRAILER_KEYS=(server_cpu_s load_before load_after peer_port pinning)
TIMING_KEYS=("${TIMING_CORE_KEYS[@]}" "${TIMING_TRAILER_KEYS[@]}")
TIMING_NEW_KEYS=("${TIMING_CORE_KEYS[@]}" "${TIMING_TAIL_KEYS[@]}" "${TIMING_TRAILER_KEYS[@]}")
TIMING_METRICS=(req_s p50_ns p99_ns window_cpu_s total_cpu_s server_cpu_s run_p50_ns
  h2_open_p50_ns h2_pull_p50_ns source_open_calls source_open_ns source_next_calls
  source_next_ns)
TIMING_UNITS=(requests_per_second ns ns s s s ns ns ns calls ns calls ns)
declare -A TIMING_DATA=()

parse_timing_file() {
  local file="$1" tag="$2"
  local line key val lineno=0 timing_line="" timing_count=0
  local -A meta=()
  while IFS= read -r line || [ -n "$line" ]; do
    lineno=$((lineno + 1))
    CTX="$file:$lineno"
    case "$line" in
    "cinv-meta "*)
      local rest="${line#cinv-meta }"
      key="${rest%%=*}"
      val="${rest#*=}"
      if [ -n "${meta[$key]+set}" ]; then
        row_fail "duplicate cinv-meta key '$key'"
      fi
      meta["$key"]="$val"
      ;;
    "cinv-timing "*)
      timing_count=$((timing_count + 1))
      if [ "$timing_count" -gt 1 ]; then
        row_fail "multiple cinv-timing rows from a single-round invocation"
      fi
      timing_line="$line"
      ;;
    *) ;;
    esac
  done <"$file"
  CTX="$file"
  [ "$timing_count" -eq 1 ] || row_fail "expected exactly one cinv-timing row, got $timing_count"
  [ "${meta[mode]:-}" = "timing" ] || row_fail "cinv-meta mode='${meta[mode]:-}' expected timing"
  [ "${meta[execution]:-}" = "native" ] || row_fail "cinv-meta execution='${meta[execution]:-}' expected native"
  local want_head
  if [ "$tag" = base ]; then want_head="$base_commit"; else want_head="$optimized_head"; fi
  [ "${meta[git_head]:-}" = "$want_head" ] ||
    row_fail "cinv-meta git_head='${meta[git_head]:-}' does not match $tag tree head $want_head"
  [ "${meta[leanin_pin]:-}" = "$LEANIN_PIN" ] ||
    row_fail "cinv-meta leanin_pin='${meta[leanin_pin]:-}' does not match $LEANIN_PIN"
  [ "${meta[pinning]:-}" = "$pin_val" ] ||
    row_fail "cinv-meta pinning='${meta[pinning]:-}' does not match $pin_val"
  [ "${meta[server_cpus]:-}" = "${server_cpus:-none}" ] ||
    row_fail "cinv-meta server_cpus='${meta[server_cpus]:-}' does not match ${server_cpus:-none}"
  [ "${meta[client_cpus]:-}" = "${client_cpus:-none}" ] ||
    row_fail "cinv-meta client_cpus='${meta[client_cpus]:-}' does not match ${client_cpus:-none}"
  [ "${meta[arm]:-}" = "$arm" ] || row_fail "cinv-meta arm='${meta[arm]:-}' does not match $arm"
  [ "${meta[protocol]:-}" = "$protocol" ] ||
    row_fail "cinv-meta protocol='${meta[protocol]:-}' does not match $protocol"
  [ "${meta[workload]:-}" = "$workload" ] ||
    row_fail "cinv-meta workload='${meta[workload]:-}' does not match $workload"
  [ "${meta[handshake]:-}" = "$handshake_val" ] ||
    row_fail "cinv-meta handshake='${meta[handshake]:-}' does not match $handshake_val"
  [ "${meta[concurrency]:-}" = "$concurrency" ] ||
    row_fail "cinv-meta concurrency='${meta[concurrency]:-}' does not match $concurrency"
  [ "${meta[max_connections]:-}" = "$max_conn_label" ] ||
    row_fail "cinv-meta max_connections='${meta[max_connections]:-}' does not match $max_conn_label"
  [ "${meta[m]:-}" = "$m_val" ] || row_fail "cinv-meta m='${meta[m]:-}' does not match $m_val"
  [ "${meta[clients]:-}" = "$clients_val" ] ||
    row_fail "cinv-meta clients='${meta[clients]:-}' does not match $clients_val"
  record_provenance "$tag" "${meta[native_provenance]:-}"

  CTX="$file (cinv-timing row)"
  split_row_line "$timing_line"
  [ "${LINE_TOKENS[0]}" = "cinv-timing" ] || row_fail "does not start with cinv-timing"
  parse_kv_tokens "${LINE_TOKENS[@]:1}"
  local -a timing_tokens=("${LINE_TOKENS[@]:1}")
  local timing_schema="" timing_idx timing_key
  local -a timing_expected_keys=()
  if [ "${#timing_tokens[@]}" -eq "${#TIMING_KEYS[@]}" ]; then
    timing_schema=legacy
    timing_expected_keys=("${TIMING_KEYS[@]}")
  elif [ "${#timing_tokens[@]}" -eq "${#TIMING_NEW_KEYS[@]}" ]; then
    timing_schema=new
    timing_expected_keys=("${TIMING_NEW_KEYS[@]}")
  else
    row_fail "cinv-timing row has ${#timing_tokens[@]} key tokens (expected ${#TIMING_KEYS[@]} legacy or ${#TIMING_NEW_KEYS[@]} standardized)"
  fi
  for ((timing_idx = 0; timing_idx < ${#timing_expected_keys[@]}; timing_idx++)); do
    timing_key="${timing_tokens[$timing_idx]%%=*}"
    [ "$timing_key" = "${timing_expected_keys[$timing_idx]}" ] ||
      row_fail "cinv-timing token $((timing_idx + 2)) expected key '${timing_expected_keys[$timing_idx]}', got '$timing_key'"
  done
  require_row_keys "${timing_expected_keys[*]}" "${timing_expected_keys[*]}"
  local i
  for i in round workers declared_workers connections m concurrency pending_limit requests \
    completed failed busy p50_ns p99_ns h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns \
    h2_pull_total_ns run_p50_ns run_total_ns source_open_calls source_next_calls \
    source_open_ns source_next_ns peer_port; do
    require_uint "$i"
  done
  for i in warmup_s measure_s wall_s req_s window_cpu_s pre_window_cpu_s total_cpu_s \
    server_cpu_s; do
    require_three_decimal "$i"
  done
  require_number load_before
  require_number load_after
  require_pos_uint round
  [ "${ROW[round]}" = "1" ] || row_fail "round=${ROW[round]} expected 1"
  [ "${ROW[mode]}" = "timing" ] || row_fail "mode=${ROW[mode]} expected timing"
  [ "${ROW[execution]}" = "native" ] || row_fail "execution=${ROW[execution]} expected native"
  [ "${ROW[arm]}" = "$arm" ] || row_fail "arm=${ROW[arm]} expected $arm"
  [ "${ROW[client]}" = "$client_kind" ] || row_fail "client=${ROW[client]} expected $client_kind"
  [ "${ROW[runtime]}" = "$runtime_kind" ] || row_fail "runtime=${ROW[runtime]} expected $runtime_kind"
  [ "${ROW[protocol]}" = "$protocol" ] || row_fail "protocol=${ROW[protocol]} expected $protocol"
  [ "${ROW[workload]}" = "$workload" ] || row_fail "workload=${ROW[workload]} expected $workload"
  [ "${ROW[handshake]}" = "$handshake_val" ] || row_fail "handshake=${ROW[handshake]} expected $handshake_val"
  [ "${ROW[workers]}" = "$workers_val" ] || row_fail "workers=${ROW[workers]} expected $workers_val"
  [ "${ROW[declared_workers]}" = "$workers_val" ] ||
    row_fail "declared_workers=${ROW[declared_workers]} expected $workers_val"
  [ "${ROW[connections]}" = "$connections_val" ] ||
    row_fail "connections=${ROW[connections]} expected $connections_val"
  [ "${ROW[max_connections]}" = "$max_conn_label" ] ||
    row_fail "max_connections=${ROW[max_connections]} expected $max_conn_label"
  [ "${ROW[m]}" = "$m_val" ] || row_fail "m=${ROW[m]} expected $m_val"
  [ "${ROW[concurrency]}" = "$concurrency" ] ||
    row_fail "concurrency=${ROW[concurrency]} expected $concurrency"
  [ "${ROW[pending_limit]}" = "$pending_val" ] ||
    row_fail "pending_limit=${ROW[pending_limit]} expected $pending_val"
  [ "${ROW[warmup_s]}" = "$warmup_s_3" ] || row_fail "warmup_s=${ROW[warmup_s]} expected $warmup_s_3"
  [ "${ROW[measure_s]}" = "$measure_s_3" ] || row_fail "measure_s=${ROW[measure_s]} expected $measure_s_3"
  [ "${ROW[pinning]}" = "$pin_val" ] || row_fail "pinning=${ROW[pinning]} expected $pin_val"
  require_pos_uint completed
  [ "${ROW[failed]}" = "0" ] || row_fail "failed must be 0: ${ROW[failed]}"
  [ "$((10#${ROW[requests]}))" -eq "$((10#${ROW[completed]} + 10#${ROW[failed]} + 10#${ROW[busy]}))" ] ||
    row_fail "requests=${ROW[requests]} != completed+failed+busy"
  [ "$((10#${ROW[p50_ns]}))" -le "$((10#${ROW[p99_ns]}))" ] ||
    row_fail "p50_ns > p99_ns: ${ROW[p50_ns]} > ${ROW[p99_ns]}"
  if [ "$timing_schema" = new ]; then
    require_three_decimal total_wall_s
    require_uint max_ns
    [ "${ROW[sampler_kind]}" = "bounded-log-histogram" ] ||
      row_fail "sampler_kind='${ROW[sampler_kind]}' expected 'bounded-log-histogram'"
    require_pos_uint sampler_buckets
    [ "${ROW[sampler_buckets]}" = "514" ] ||
      row_fail "sampler_buckets=${ROW[sampler_buckets]} expected 514"
    require_pos_uint task_count
    [[ ${ROW[lane_loops]} =~ ^[0-9]+:[0-9]+(,[0-9]+:[0-9]+)*$ ]] ||
      row_fail "lane_loops is malformed: '${ROW[lane_loops]}'"
    local -a lane_pairs=()
    IFS=',' read -r -a lane_pairs <<<"${ROW[lane_loops]}"
    local lane_pair lane_loops_sum=0 lane_count
    for lane_pair in "${lane_pairs[@]}"; do
      lane_count="${lane_pair#*:}"
      lane_loops_sum=$((10#$lane_loops_sum + 10#$lane_count))
    done
    [ "$lane_loops_sum" -eq "$((10#${ROW[task_count]}))" ] ||
      row_fail "lane_loops loop sum $lane_loops_sum != task_count ${ROW[task_count]}"
    [ "$((10#${ROW[max_ns]}))" -ge "$((10#${ROW[p99_ns]}))" ] ||
      row_fail "max_ns=${ROW[max_ns]} < p99_ns=${ROW[p99_ns]}"
  fi
  require_pos_uint peer_port
  for key in "${timing_expected_keys[@]}"; do
    TIMING_DATA["$tag|$key"]="${ROW[$key]}"
  done
}

pair_timing_round() {
  local round="$1"
  local field b o idx metric unit variant ident construction
  local -a identity_fields=(arm client runtime protocol workload workers connections max_connections
    m concurrency pending_limit handshake)
  for field in "${identity_fields[@]}"; do
    b="${TIMING_DATA["base|$field"]:-}"
    o="${TIMING_DATA["optimized|$field"]:-}"
    [ -n "$b" ] && [ -n "$o" ] ||
      fail "timing round $round: missing identity field $field from a paired row"
    [ "$b" = "$o" ] ||
      fail "timing round $round: identity mismatch for $field (base=$b optimized=$o)"
  done
  variant="${arm}/${protocol}/${workload}/${handshake_val}/c${concurrency}/mc${max_conn_label}/m${m_val}"
  ident="arm=${arm} client=${client_kind} runtime=${runtime_kind} protocol=${protocol} workload=${workload} workers=${workers_val} clients=${clients_val} connections=${connections_val} max_connections=${max_conn_label} m=${m_val} concurrency=${concurrency} pending_limit=${pending_val} handshake=${handshake_val} execution=native"
  for ((idx = 0; idx < ${#TIMING_METRICS[@]}; idx++)); do
    metric="${TIMING_METRICS[$idx]}"
    unit="${TIMING_UNITS[$idx]}"
    construction="cinv_timing_${metric}_base_archive_vs_worktree"
    b="${TIMING_DATA["base|$metric"]:-}"
    o="${TIMING_DATA["optimized|$metric"]:-}"
    [ -n "$b" ] && [ -n "$o" ] ||
      fail "timing round $round: missing metric $metric from a paired row"
    emit_pair "$round" timing "$variant" "$metric" "$unit" "$b" "$o" "$construction" "$ident"
  done
}

# Profile mode parser -------------------------------------------------------

PROFILE_CATEGORIES=(alloc system http runtime other)
PROFILE_BUCKETS=(awaited-send-recv pinned-entry-stop-item io-ref-latch refcount-mark alloc
  body-source-reader machine-cell-join stream-dispatch h1-pool-queue driver-schedule-wait
  http-protocol runtime-other system other)
declare -A PROFILE_METRICS=()

parse_profile_file() {
  local file="$1" tag="$2"
  local line lineno=0
  local -A meta=()
  local -A seen_meta=() seen_cat=() seen_bucket=()
  local profile_count=0 alloc_count=0 blocking_count=0
  local metric
  while IFS= read -r line || [ -n "$line" ]; do
    lineno=$((lineno + 1))
    CTX="$file:$lineno"
    case "$line" in
    "cinv-meta "*)
      local rest="${line#cinv-meta }"
      local key="${rest%%=*}"
      local val="${rest#*=}"
      if [ -n "${seen_meta[$key]:-}" ]; then
        row_fail "duplicate cinv-meta key '$key'"
      fi
      seen_meta["$key"]=1
      meta["$key"]="$val"
      ;;
    "cinv-cg "*)
      split_row_line "$line"
      [ "${LINE_TOKENS[0]}" = "cinv-cg" ] || row_fail "does not start with cinv-cg"
      local kind="${LINE_TOKENS[1]:-}"
      case "$kind" in
      profile)
        profile_count=$((profile_count + 1))
        [ "$profile_count" -eq 1 ] || row_fail "multiple cinv-cg profile rows"
        parse_kv_tokens "${LINE_TOKENS[@]:2}"
        require_row_keys "execution Ir_total requests ir_per_req" \
          "execution Ir_total requests ir_per_req"
        [ "${ROW[execution]}" = "native" ] || row_fail "profile execution='${ROW[execution]}' expected native"
        [ "${ROW[requests]}" = "$requests" ] ||
          row_fail "profile requests='${ROW[requests]}' expected $requests"
        require_pos_uint Ir_total
        require_number ir_per_req
        PROFILE_METRICS["$tag|Ir_total"]="${ROW[Ir_total]}"
        PROFILE_METRICS["$tag|ir_per_req"]="${ROW[ir_per_req]}"
        ;;
      alloc)
        alloc_count=$((alloc_count + 1))
        [ "$alloc_count" -eq 1 ] || row_fail "multiple cinv-cg alloc rows"
        parse_kv_tokens "${LINE_TOKENS[@]:2}"
        require_row_keys "calls ir ir_per_req" "calls ir ir_per_req"
        require_uint calls
        require_uint ir
        require_number ir_per_req
        PROFILE_METRICS["$tag|alloc_calls"]="${ROW[calls]}"
        PROFILE_METRICS["$tag|alloc_ir"]="${ROW[ir]}"
        PROFILE_METRICS["$tag|alloc_ir_per_req"]="${ROW[ir_per_req]}"
        ;;
      category)
        local cname="${LINE_TOKENS[2]:-}"
        in_array "$cname" "${PROFILE_CATEGORIES[@]}" || row_fail "unknown category '$cname'"
        [ -n "${seen_cat[$cname]:-}" ] && row_fail "duplicate category '$cname'"
        parse_kv_tokens "${LINE_TOKENS[@]:3}"
        require_row_keys "ir share_pct" "ir share_pct"
        require_uint ir
        require_number share_pct
        seen_cat["$cname"]=1
        PROFILE_METRICS["$tag|category_${cname}_ir"]="${ROW[ir]}"
        ;;
      blocking-pool)
        blocking_count=$((blocking_count + 1))
        [ "$blocking_count" -eq 1 ] || row_fail "multiple cinv-cg blocking-pool rows"
        parse_kv_tokens "${LINE_TOKENS[@]:2}"
        require_row_keys "calls ir" "calls ir"
        require_uint calls
        require_uint ir
        PROFILE_METRICS["$tag|blocking_pool_calls"]="${ROW[calls]}"
        PROFILE_METRICS["$tag|blocking_pool_ir"]="${ROW[ir]}"
        ;;
      bucket)
        local bname="${LINE_TOKENS[2]:-}"
        in_array "$bname" "${PROFILE_BUCKETS[@]}" || row_fail "unknown bucket '$bname'"
        [ -n "${seen_bucket[$bname]:-}" ] && row_fail "duplicate bucket '$bname'"
        parse_kv_tokens "${LINE_TOKENS[@]:3}"
        require_row_keys "ir calls" "ir calls"
        require_uint ir
        require_uint calls
        seen_bucket["$bname"]=1
        PROFILE_METRICS["$tag|bucket_${bname}_ir"]="${ROW[ir]}"
        PROFILE_METRICS["$tag|bucket_${bname}_calls"]="${ROW[calls]}"
        ;;
      alloc-symbol | blocking-pool-symbol | syscall | symbol) ;;
      *) row_fail "unknown cinv-cg row kind '$kind'" ;;
      esac
      ;;
    *) ;;
    esac
  done <"$file"
  CTX="$file"
  [ "$profile_count" -eq 1 ] || row_fail "expected exactly one cinv-cg profile row, got $profile_count"
  [ "$alloc_count" -eq 1 ] || row_fail "expected exactly one cinv-cg alloc row, got $alloc_count"
  [ "$blocking_count" -eq 1 ] ||
    row_fail "expected exactly one cinv-cg blocking-pool row, got $blocking_count"
  local cname bname
  for cname in "${PROFILE_CATEGORIES[@]}"; do
    [ -n "${seen_cat[$cname]:-}" ] || row_fail "missing cinv-cg category row '$cname'"
  done
  for bname in "${PROFILE_BUCKETS[@]}"; do
    [ -n "${seen_bucket[$bname]:-}" ] || row_fail "missing cinv-cg bucket row '$bname'"
  done
  [ "${meta[mode]:-}" = "profile" ] || row_fail "cinv-meta mode='${meta[mode]:-}' expected profile"
  [ "${meta[execution]:-}" = "native" ] || row_fail "cinv-meta execution='${meta[execution]:-}' expected native"
  local want_head
  if [ "$tag" = base ]; then want_head="$base_commit"; else want_head="$optimized_head"; fi
  [ "${meta[git_head]:-}" = "$want_head" ] ||
    row_fail "cinv-meta git_head='${meta[git_head]:-}' does not match $tag tree head $want_head"
  [ "${meta[leanin_pin]:-}" = "$LEANIN_PIN" ] ||
    row_fail "cinv-meta leanin_pin='${meta[leanin_pin]:-}' does not match $LEANIN_PIN"
  [ "${meta[pinning]:-}" = "$pin_val" ] ||
    row_fail "cinv-meta pinning='${meta[pinning]:-}' does not match $pin_val"
  [ "${meta[server_cpus]:-}" = "${server_cpus:-none}" ] ||
    row_fail "cinv-meta server_cpus='${meta[server_cpus]:-}' does not match ${server_cpus:-none}"
  [ "${meta[client_cpus]:-}" = "${client_cpus:-none}" ] ||
    row_fail "cinv-meta client_cpus='${meta[client_cpus]:-}' does not match ${client_cpus:-none}"
  [ "${meta[arm]:-}" = "$arm" ] || row_fail "cinv-meta arm='${meta[arm]:-}' does not match $arm"
  [ "${meta[protocol]:-}" = "$protocol" ] ||
    row_fail "cinv-meta protocol='${meta[protocol]:-}' does not match $protocol"
  [ "${meta[workload]:-}" = "$workload" ] ||
    row_fail "cinv-meta workload='${meta[workload]:-}' does not match $workload"
  [ "${meta[handshake]:-}" = "$handshake_val" ] ||
    row_fail "cinv-meta handshake='${meta[handshake]:-}' does not match $handshake_val"
  [ "${meta[concurrency]:-}" = "$concurrency" ] ||
    row_fail "cinv-meta concurrency='${meta[concurrency]:-}' does not match $concurrency"
  [ "${meta[max_connections]:-}" = "$max_conn_label" ] ||
    row_fail "cinv-meta max_connections='${meta[max_connections]:-}' does not match $max_conn_label"
  [ "${meta[m]:-}" = "$m_val" ] || row_fail "cinv-meta m='${meta[m]:-}' does not match $m_val"
  [ "${meta[clients]:-}" = "$clients_val" ] ||
    row_fail "cinv-meta clients='${meta[clients]:-}' does not match $clients_val"
  [ "${meta[requests]:-}" = "$requests" ] ||
    row_fail "cinv-meta requests='${meta[requests]:-}' does not match $requests"
  [ "${meta[warmup_requests]:-}" = "$warmup_requests" ] ||
    row_fail "cinv-meta warmup_requests='${meta[warmup_requests]:-}' does not match $warmup_requests"
  record_provenance "$tag" "${meta[native_provenance]:-}"
  # Check that every expected metric was filled.
  for metric in Ir_total ir_per_req alloc_calls alloc_ir alloc_ir_per_req blocking_pool_calls \
    blocking_pool_ir; do
    [ -n "${PROFILE_METRICS["$tag|$metric"]+set}" ] || row_fail "missing metric $metric"
  done
  for cname in "${PROFILE_CATEGORIES[@]}"; do
    [ -n "${PROFILE_METRICS["$tag|category_${cname}_ir"]+set}" ] ||
      row_fail "missing category metric $cname"
  done
  for bname in "${PROFILE_BUCKETS[@]}"; do
    [ -n "${PROFILE_METRICS["$tag|bucket_${bname}_ir"]+set}" ] ||
      row_fail "missing bucket metric $bname ir"
    [ -n "${PROFILE_METRICS["$tag|bucket_${bname}_calls"]+set}" ] ||
      row_fail "missing bucket metric $bname calls"
  done
}

emit_profile_metric() {
  local round="$1" variant="$2" ident="$3" metric="$4" unit="$5"
  local b="${PROFILE_METRICS["base|$metric"]:-}"
  local o="${PROFILE_METRICS["optimized|$metric"]:-}"
  [ -n "$b" ] && [ -n "$o" ] ||
    fail "profile round $round: missing paired metric $metric"
  local construction="cinv_cg_${metric}_base_archive_vs_worktree"
  emit_pair "$round" profile "$variant" "$metric" "$unit" "$b" "$o" "$construction" "$ident"
}

pair_profile_round() {
  local round="$1"
  local cname bname metric variant ident
  variant="${arm}/${protocol}/${workload}/${handshake_val}/c${concurrency}/mc${max_conn_label}/m${m_val}/req${requests}/warm${warmup_requests}"
  ident="arm=${arm} client=${client_kind} runtime=${runtime_kind} protocol=${protocol} workload=${workload} workers=${workers_val} clients=${clients_val} connections=${connections_val} max_connections=${max_conn_label} m=${m_val} concurrency=${concurrency} pending_limit=${pending_val} handshake=${handshake_val} requests=${requests} warmup_requests=${warmup_requests} execution=native"
  emit_profile_metric "$round" "$variant" "$ident" Ir_total instructions
  emit_profile_metric "$round" "$variant" "$ident" ir_per_req instructions_per_request
  emit_profile_metric "$round" "$variant" "$ident" alloc_calls calls
  emit_profile_metric "$round" "$variant" "$ident" alloc_ir instructions
  emit_profile_metric "$round" "$variant" "$ident" alloc_ir_per_req instructions_per_request
  emit_profile_metric "$round" "$variant" "$ident" blocking_pool_calls calls
  emit_profile_metric "$round" "$variant" "$ident" blocking_pool_ir instructions
  for cname in "${PROFILE_CATEGORIES[@]}"; do
    emit_profile_metric "$round" "$variant" "$ident" "category_${cname}_ir" instructions
  done
  for bname in "${PROFILE_BUCKETS[@]}"; do
    emit_profile_metric "$round" "$variant" "$ident" "bucket_${bname}_ir" instructions
    emit_profile_metric "$round" "$variant" "$ident" "bucket_${bname}_calls" calls
  done
}

# No-build and build helpers ------------------------------------------------

NO_BUILD_MISSING=()

collect_no_build_missing() {
  local variant="$1" tree="$2" pkg="$3"
  local anchor="$tree/bench/anchor-hyper/target/release/anchor-hyper"
  local leanin_olean="$tree/packages/transport-leanin/.lake/build/lib/lean/TransportLeanin.olean"
  local std_olean="$tree/packages/transport-std/.lake/build/lib/lean/TransportStd.olean"
  [ -x "$anchor" ] || NO_BUILD_MISSING+=("$variant anchor-hyper binary missing at $anchor")
  [ -f "$leanin_olean" ] ||
    NO_BUILD_MISSING+=("$variant TransportLeanin build output missing at $leanin_olean")
  [ -f "$std_olean" ] ||
    NO_BUILD_MISSING+=("$variant TransportStd build output missing at $std_olean")
  if [ "$mode" = timing ] || [ "$mode" = profile ]; then
    local nb="$tree/bench/results/client-investigation/native-build/$pkg"
    local driver="$nb/.lake/build/bin/cinv_driver"
    local prov="$nb/.lake/cinv-provenance"
    [ -x "$driver" ] || NO_BUILD_MISSING+=("$variant native driver binary missing at $driver")
    if [ -f "$prov" ]; then
      local p
      p="$(tr -d '[:space:]' <"$prov" 2>/dev/null || true)"
      if ! [[ $p =~ ^[0-9a-f]{64}$ ]]; then
        NO_BUILD_MISSING+=("$variant native provenance invalid at $prov")
      else
        local template newer="" f src
        if [ "$pkg" = std ]; then
          template="bench/scripts/client-investigation-std-driver.lean"
          src="$tree/packages/transport-std/TransportStd"
        else
          template="bench/scripts/client-investigation-leanin-driver.lean"
          src="$tree/packages/transport-leanin/TransportLeanin"
        fi
        for f in "$tree/lean-toolchain" "$tree/lakefile.lean" "$tree/lake-manifest.json" \
          "$tree/$template" "$nb/Main.lean" "$nb/lakefile.lean" "$nb/lake-manifest.json"; do
          if [ -f "$f" ] && [ "$f" -nt "$prov" ]; then
            newer="$f"
            break
          fi
        done
        if [ -z "$newer" ] && [ -f "$tree/Http.lean" ] && [ "$tree/Http.lean" -nt "$prov" ]; then
          newer="$tree/Http.lean"
        fi
        if [ -z "$newer" ] && [ -d "$tree/Http" ]; then
          newer="$(find "$tree/Http" -type f -name '*.lean' -newer "$prov" -print -quit 2>/dev/null || true)"
        fi
        if [ -z "$newer" ] && [ -d "$src" ]; then
          newer="$(find "$src" -type f -name '*.lean' -newer "$prov" -print -quit 2>/dev/null || true)"
        fi
        if [ -n "$newer" ]; then
          NO_BUILD_MISSING+=("$variant native provenance stale: $newer newer than $prov")
        fi
      fi
    else
      NO_BUILD_MISSING+=("$variant native provenance missing at $prov")
    fi
  fi
}

run_build_step() {
  local label="$1" dir="$2" log="$3"
  shift 3
  local rc=0
  (cd "$dir" && timeout --kill-after=5s 1800s "$@") >"$log" 2>&1 || rc=$?
  if [ "$rc" -ne 0 ]; then
    printf 'FAIL run-client-fastpath-ab: build step %s exited %s (log: %s)\n' "$label" "$rc" "$log" >&2
    tail -n 20 "$log" >&2 || true
    fail "build failed: $label"
  fi
}

build_variant() {
  local variant="$1" tree="$2"
  local logs="$out_dir_abs/logs"
  emit_event build_start "$variant" 0
  run_build_step "$variant anchor-hyper" "$tree" "$logs/build-$variant-anchor.log" \
    cargo build --release --offline --manifest-path bench/anchor-hyper/Cargo.toml
  [ -x "$tree/bench/anchor-hyper/target/release/anchor-hyper" ] ||
    fail "anchor-hyper binary missing after $variant build"
  run_build_step "$variant TransportLeanin" "$tree/packages/transport-leanin" \
    "$logs/build-$variant-leanin.log" lake build TransportLeanin
  run_build_step "$variant TransportStd" "$tree/packages/transport-std" \
    "$logs/build-$variant-std.log" lake build TransportStd
  emit_event build_done "$variant" 0
}

invoke_tree_script() {
  local variant="$1" tree="$2" log_base="$3"
  shift 3
  local rc=0
  (cd "$tree" && timeout --kill-after=10s 3600s bash "$@") >"$log_base.out" 2>"$log_base.err" || rc=$?
  if [ "$rc" -ne 0 ]; then
    printf 'FAIL run-client-fastpath-ab: %s invocation exited %s (stdout: %s.out stderr: %s.err)\n' \
      "$variant" "$rc" "$log_base" "$log_base" >&2
    tail -n 20 "$log_base.err" >&2 || true
    fail "$variant subprocess invocation failed"
  fi
}

# Option parsing ------------------------------------------------------------

if [ "$#" -eq 0 ]; then
  usage >&2
  fail "expected mode canonical|timing|profile"
fi

case "$1" in
-h | --help)
  usage
  exit 0
  ;;
canonical | timing | profile)
  mode="$1"
  shift
  ;;
--mode)
  [ "$#" -ge 2 ] || fail "--mode expects a value"
  mode="$2"
  shift 2
  ;;
--mode=*)
  mode="${1#--mode=}"
  shift
  ;;
*)
  usage >&2
  fail "expected mode canonical|timing|profile, got '$1'"
  ;;
esac
case "$mode" in
canonical | timing | profile) ;;
*)
  usage >&2
  fail "unknown mode: '$mode'"
  ;;
esac

while [ "$#" -gt 0 ]; do
  case "$1" in
  -h | --help)
    help_requested=1
    shift
    ;;
  --no-build)
    no_build=1
    shift
    ;;
  --base-rev)
    [ "$#" -ge 2 ] || fail "--base-rev expects a value"
    base_rev="$2"
    shift 2
    ;;
  --base-rev=*)
    base_rev="${1#*=}"
    shift
    ;;
  --out)
    [ "$#" -ge 2 ] || fail "--out expects a directory"
    out_dir="$2"
    shift 2
    ;;
  --out=*)
    out_dir="${1#*=}"
    shift
    ;;
  --rounds)
    [ "$#" -ge 2 ] || fail "--rounds expects a value"
    rounds="$2"
    shift 2
    ;;
  --rounds=*)
    rounds="${1#*=}"
    shift
    ;;
  --warmup-seconds)
    [ "$#" -ge 2 ] || fail "--warmup-seconds expects a value"
    warmup_seconds="$2"
    set_warmup_seconds=1
    shift 2
    ;;
  --warmup-seconds=*)
    warmup_seconds="${1#*=}"
    set_warmup_seconds=1
    shift
    ;;
  --measure-seconds)
    [ "$#" -ge 2 ] || fail "--measure-seconds expects a value"
    measure_seconds="$2"
    set_measure_seconds=1
    shift 2
    ;;
  --measure-seconds=*)
    measure_seconds="${1#*=}"
    set_measure_seconds=1
    shift
    ;;
  --server-cpus)
    [ "$#" -ge 2 ] || fail "--server-cpus expects a value"
    server_cpus="$2"
    set_server_cpus=1
    shift 2
    ;;
  --server-cpus=*)
    server_cpus="${1#*=}"
    set_server_cpus=1
    shift
    ;;
  --client-cpus)
    [ "$#" -ge 2 ] || fail "--client-cpus expects a value"
    client_cpus="$2"
    set_client_cpus=1
    shift 2
    ;;
  --client-cpus=*)
    client_cpus="${1#*=}"
    set_client_cpus=1
    shift
    ;;
  --arms)
    [ "$#" -ge 2 ] || fail "--arms expects a value"
    arms_arg="$2"
    set_arms=1
    shift 2
    ;;
  --arms=*)
    arms_arg="${1#*=}"
    set_arms=1
    shift
    ;;
  --workloads)
    [ "$#" -ge 2 ] || fail "--workloads expects a value"
    workloads_arg="$2"
    set_workloads=1
    shift 2
    ;;
  --workloads=*)
    workloads_arg="${1#*=}"
    set_workloads=1
    shift
    ;;
  --arm)
    [ "$#" -ge 2 ] || fail "--arm expects a value"
    arm="$2"
    set_arm=1
    shift 2
    ;;
  --arm=*)
    arm="${1#*=}"
    set_arm=1
    shift
    ;;
  --protocol)
    [ "$#" -ge 2 ] || fail "--protocol expects a value"
    protocol="$2"
    set_protocol=1
    shift 2
    ;;
  --protocol=*)
    protocol="${1#*=}"
    set_protocol=1
    shift
    ;;
  --workload)
    [ "$#" -ge 2 ] || fail "--workload expects a value"
    workload="$2"
    set_workload=1
    shift 2
    ;;
  --workload=*)
    workload="${1#*=}"
    set_workload=1
    shift
    ;;
  --handshake)
    [ "$#" -ge 2 ] || fail "--handshake expects a value"
    handshake="$2"
    set_handshake=1
    shift 2
    ;;
  --handshake=*)
    handshake="${1#*=}"
    set_handshake=1
    shift
    ;;
  --concurrency)
    [ "$#" -ge 2 ] || fail "--concurrency expects a value"
    concurrency="$2"
    set_concurrency=1
    shift 2
    ;;
  --concurrency=*)
    concurrency="${1#*=}"
    set_concurrency=1
    shift
    ;;
  --max-connections)
    [ "$#" -ge 2 ] || fail "--max-connections expects a value"
    max_connections="$2"
    set_max_connections=1
    shift 2
    ;;
  --max-connections=*)
    max_connections="${1#*=}"
    set_max_connections=1
    shift
    ;;
  --m)
    [ "$#" -ge 2 ] || fail "--m expects a value"
    m_opt="$2"
    set_m=1
    shift 2
    ;;
  --m=*)
    m_opt="${1#*=}"
    set_m=1
    shift
    ;;
  --clients)
    [ "$#" -ge 2 ] || fail "--clients expects a value"
    clients="$2"
    set_clients=1
    shift 2
    ;;
  --clients=*)
    clients="${1#*=}"
    set_clients=1
    shift
    ;;
  --pending-limit)
    [ "$#" -ge 2 ] || fail "--pending-limit expects a value"
    pending_limit="$2"
    set_pending_limit=1
    shift 2
    ;;
  --pending-limit=*)
    pending_limit="${1#*=}"
    set_pending_limit=1
    shift
    ;;
  --requests)
    [ "$#" -ge 2 ] || fail "--requests expects a value"
    requests="$2"
    set_requests=1
    shift 2
    ;;
  --requests=*)
    requests="${1#*=}"
    set_requests=1
    shift
    ;;
  --warmup-requests)
    [ "$#" -ge 2 ] || fail "--warmup-requests expects a value"
    warmup_requests="$2"
    set_warmup_requests=1
    shift 2
    ;;
  --warmup-requests=*)
    warmup_requests="${1#*=}"
    set_warmup_requests=1
    shift
    ;;
  *)
    usage >&2
    fail "unknown argument $1"
    ;;
  esac
done

if [ "$help_requested" -eq 1 ]; then
  usage
  exit 0
fi

# CLI validation ------------------------------------------------------------

canonical_arm_workload_applicable() {
  local a="$1" w="$2"
  case "$a" in
  std-standalone)
    case "$w" in bodyless | small | upload | handshake | backpressure) return 0 ;; *) return 1 ;; esac
    ;;
  lean-client-n1 | lean-client-n2 | lean-client-n4 | lean-client-n8 | lean-standalone | lean-originpool)
    return 0
    ;;
  node-h1 | hyper-h1-single | hyper-h1-multi)
    case "$w" in duplex | subscription) return 1 ;; *) return 0 ;; esac
    ;;
  node-h2 | hyper-h2-single | hyper-h2-multi)
    return 0
    ;;
  esac
  return 1
}

arms_effective_csv=""
workloads_effective_csv=""
selected_perf_arms=()
selected_perf_workloads=()
client_kind=""
runtime_kind=""
workers_val=""
connections_val=""
max_conn_label="default"
effective_max_conn=1
m_val="1"
clients_val="1"
pending_val="64"
handshake_val="none"
pin_val="none"
warmup_s_3=""
measure_s_3=""
native_pkg=""
base_dir=""
base_commit=""
optimized_head=""
out_dir_abs=""
run_timestamp=""

# CLI validation ------------------------------------------------------------

if [ "$mode" = canonical ]; then
  [ "$set_arm" -eq 0 ] || fail "--arm is not supported in canonical mode"
  [ "$set_protocol" -eq 0 ] || fail "--protocol is not supported in canonical mode"
  [ "$set_workload" -eq 0 ] || fail "--workload is not supported in canonical mode"
  [ "$set_handshake" -eq 0 ] || fail "--handshake is not supported in canonical mode"
  [ "$set_concurrency" -eq 0 ] || fail "--concurrency is not supported in canonical mode"
  [ "$set_max_connections" -eq 0 ] || fail "--max-connections is not supported in canonical mode"
  [ "$set_m" -eq 0 ] || fail "--m is not supported in canonical mode"
  [ "$set_clients" -eq 0 ] || fail "--clients is not supported in canonical mode"
  [ "$set_pending_limit" -eq 0 ] || fail "--pending-limit is not supported in canonical mode"
  [ "$set_requests" -eq 0 ] || fail "--requests is not supported in canonical mode"
  [ "$set_warmup_requests" -eq 0 ] || fail "--warmup-requests is not supported in canonical mode"
else
  [ "$set_arms" -eq 0 ] || fail "--arms is not supported in $mode mode (use --arm)"
  [ "$set_workloads" -eq 0 ] ||
    fail "--workloads is not supported in $mode mode (use --workload)"
  if [ "$mode" = timing ]; then
    [ "$set_requests" -eq 0 ] ||
      fail "--requests is not supported in timing mode (use profile mode)"
    [ "$set_warmup_requests" -eq 0 ] ||
      fail "--warmup-requests is not supported in timing mode"
  else
    [ "$set_warmup_seconds" -eq 0 ] ||
      fail "--warmup-seconds is not supported in profile mode"
    [ "$set_measure_seconds" -eq 0 ] ||
      fail "--measure-seconds is not supported in profile mode"
  fi
fi

[ -n "$base_rev" ] || fail "--base-rev expects a non-empty revision"
[ -n "$out_dir" ] || fail "--out expects a non-empty directory"

validate_positive_int "--rounds" "$rounds"
rounds=$((10#$rounds))

if [ "$set_server_cpus" -eq 1 ]; then
  [ -n "$server_cpus" ] || fail "--server-cpus expects a CPU list"
  validate_cpu_list "--server-cpus" "$server_cpus"
fi
if [ "$set_client_cpus" -eq 1 ]; then
  [ -n "$client_cpus" ] || fail "--client-cpus expects a CPU list"
  validate_cpu_list "--client-cpus" "$client_cpus"
fi
if [ -n "$server_cpus" ] || [ -n "$client_cpus" ]; then
  pin_val="server=${server_cpus:-none};client=${client_cpus:-none}"
else
  pin_val="none"
fi

if [ "$mode" = canonical ]; then
  validate_name_list "arm" "$arms_arg" "${perf_arms[@]}"
  validate_name_list "workload" "$workloads_arg" "${perf_workloads[@]}"
  for candidate in "${perf_arms[@]}"; do
    if in_list "$candidate" "$arms_arg"; then selected_perf_arms+=("$candidate"); fi
  done
  for candidate in "${perf_workloads[@]}"; do
    if in_list "$candidate" "$workloads_arg"; then selected_perf_workloads+=("$candidate"); fi
  done
  arms_effective_csv="$(join_csv "${selected_perf_arms[@]}")"
  workloads_effective_csv="$(join_csv "${selected_perf_workloads[@]}")"
  if in_list "duplex" "$workloads_effective_csv"; then
    if in_list "lean-client-n4" "$arms_effective_csv" ||
      in_list "lean-client-n8" "$arms_effective_csv"; then
      fail "--workload duplex on lean-client-n4/lean-client-n8 is excluded by the known HTTP/2 duplex receive-cancellation race (#211); remove n4/n8 or duplex"
    fi
  fi
  applicable=0
  for candidate_arm in "${selected_perf_arms[@]}"; do
    for candidate_workload in "${selected_perf_workloads[@]}"; do
      if canonical_arm_workload_applicable "$candidate_arm" "$candidate_workload"; then
        applicable=1
      fi
    done
  done
  [ "$applicable" -eq 1 ] ||
    fail "no applicable arm/workload rows resolved from the requested selection"
  validate_seconds "--warmup-seconds" "$warmup_seconds" no
  validate_seconds "--measure-seconds" "$measure_seconds" yes
else
  validate_name "arm" "$arm" "${inv_arms[@]}"
  case "$protocol" in
  h1 | h2) ;;
  *) fail "--protocol expects h1 or h2, got '$protocol'" ;;
  esac
  case "$workload" in
  backpressure)
    fail "--workload backpressure is not supported by the client investigation harness; use canonical mode or the focused client-performance harness"
    ;;
  esac
  validate_name "workload" "$workload" "${inv_workloads[@]}"
  if [ "$arm" = std-standalone ]; then
    [ "$protocol" = h1 ] ||
      fail "std-standalone plans HTTP/1.1 only; --protocol expects h1, got '$protocol'"
    case "$workload" in
    bodyless | small | upload | handshake) ;;
    *) fail "--workload $workload is not applicable to std-standalone (no streaming or source-body route)" ;;
    esac
  fi
  if [ "$protocol" = h1 ] && { [ "$workload" = duplex ] || [ "$workload" = subscription ]; }; then
    fail "--workload $workload requires --protocol h2"
  fi
  if [ "$workload" = duplex ]; then
    case "$arm" in
    lean-client-n4 | lean-client-n8)
      fail "--workload duplex on arm $arm is excluded by the known HTTP/2 duplex receive-cancellation race (#211); use lean-standalone, lean-client-n1, lean-client-n2 or lean-originpool"
      ;;
    esac
  fi
  if [ "$workload" = handshake ]; then
    if [ -z "$handshake" ]; then handshake="cold"; fi
    case "$handshake" in
    cold | reuse) ;;
    *) fail "--workload handshake requires --handshake cold|reuse, got '$handshake'" ;;
    esac
  else
    if [ -z "$handshake" ]; then handshake="none"; fi
    case "$handshake" in
    none) ;;
    *) fail "--handshake $handshake applies only to --workload handshake" ;;
    esac
  fi
  handshake_val="$handshake"

  validate_positive_int "--concurrency" "$concurrency"
  concurrency=$((10#$concurrency))
  validate_natural "--m" "$m_opt"
  m_opt=$((10#$m_opt))
  validate_natural "--clients" "$clients"
  clients=$((10#$clients))
  validate_natural "--pending-limit" "$pending_limit"
  pending_limit=$((10#$pending_limit))
  if [ "$mode" = profile ]; then
    validate_positive_int "--requests" "$requests"
    requests=$((10#$requests))
    validate_natural "--warmup-requests" "$warmup_requests"
    warmup_requests=$((10#$warmup_requests))
  else
    validate_seconds "--warmup-seconds" "$warmup_seconds" no
    validate_seconds "--measure-seconds" "$measure_seconds" yes
  fi

  if [ "$arm" = std-standalone ]; then
    case "$max_connections" in
    default | 1)
      max_conn_label="1"
      effective_max_conn=1
      ;;
    *) fail "std-standalone is fixed at --max-connections 1, got '$max_connections'" ;;
    esac
  else
    case "$max_connections" in
    default)
      max_conn_label="default"
      effective_max_conn=1
      ;;
    *)
      validate_positive_int "--max-connections" "$max_connections"
      effective_max_conn=$((10#$max_connections))
      max_conn_label="$effective_max_conn"
      ;;
    esac
  fi

  if [ "$protocol" = h1 ] || [ "$arm" = std-standalone ]; then
    if [ "$m_opt" -ne 0 ] && [ "$m_opt" -ne 1 ]; then
      fail "--m for h1/std-standalone must be 1, got $m_opt"
    fi
    m_val=1
  else
    if [ "$m_opt" -eq 0 ]; then m_val=8; else m_val="$m_opt"; fi
  fi

  if [ "$arm" = lean-originpool ]; then
    if [ "$clients" -ne 0 ] && [ "$clients" -ne 2 ]; then
      fail "--clients for lean-originpool must be 2, got $clients"
    fi
    clients_val=2
  else
    if [ "$clients" -ne 0 ] && [ "$clients" -ne 1 ]; then
      fail "--clients for arm $arm must be 1, got $clients"
    fi
    clients_val=1
  fi

  if [ "$pending_limit" -eq 0 ]; then
    pending_val="$concurrency"
    if [ "$pending_val" -lt 64 ]; then pending_val=64; fi
  else
    validate_positive_int "--pending-limit" "$pending_limit"
    if [ "$pending_limit" -lt "$concurrency" ]; then
      fail "--pending-limit $pending_limit is below offered concurrency $concurrency"
    fi
    pending_val="$pending_limit"
  fi

  if [ "$arm" = std-standalone ]; then
    client_kind="std"
    runtime_kind="std"
    native_pkg="std"
  else
    client_kind="leanin"
    runtime_kind="leanin"
    native_pkg="leanin"
  fi
  case "$arm" in
  lean-client-n1) workers_val=1 ;;
  lean-client-n2) workers_val=2 ;;
  lean-client-n4) workers_val=4 ;;
  lean-client-n8) workers_val=8 ;;
  *) workers_val=1 ;;
  esac
  if [ "$protocol" = h1 ] || [ "$arm" = std-standalone ]; then
    case "$arm" in
    lean-standalone | lean-originpool | std-standalone) connections_val="$effective_max_conn" ;;
    *) connections_val=$((workers_val * effective_max_conn)) ;;
    esac
  else
    case "$arm" in
    lean-standalone | lean-originpool) connections_val=1 ;;
    *) connections_val="$workers_val" ;;
    esac
  fi
  if [ "$arm" = std-standalone ]; then connections_val=1; fi
fi

# Host tools ----------------------------------------------------------------

profile_gate_tool() {
  local tool="$1"
  if ! command -v "$tool" >/dev/null 2>&1; then
    printf 'FAIL callgrind-tooling-unavailable: %s not found; client callgrind profiling needs host-gated tools not supplied by the flake dev shell (valgrind, callgrind_control, util-linux taskset) plus python3\n' "$tool" >&2
    exit 2
  fi
}

check_tool() {
  local tool="$1"
  command -v "$tool" >/dev/null 2>&1 || fail "required tool not found: $tool"
}

if [ "$mode" = profile ]; then
  profile_gate_tool valgrind
  profile_gate_tool callgrind_control
  profile_gate_tool taskset
  profile_gate_tool python3
fi

for tool in git tar lake lean timeout mkfifo sed awk grep getconf nproc hostname date uname \
  sha256sum find sort cp rm mkdir mktemp head tail tr cat wc; do
  check_tool "$tool"
done
if [ "$mode" = canonical ]; then
  check_tool cargo
  check_tool rustc
  check_tool node
elif [ "$no_build" -eq 0 ]; then
  check_tool cargo
  check_tool rustc
fi
if [ -n "$server_cpus" ] || [ -n "$client_cpus" ]; then
  check_tool taskset
fi

if [ "$mode" = timing ]; then
  warmup_s_3="$(three_decimal "$warmup_seconds")"
  measure_s_3="$(three_decimal "$measure_seconds")"
fi

# Repository, base revision, and dependency validation ----------------------

repo_root="$(pwd -P)" || fail "could not resolve the current directory"

common_files=(lakefile.lean lake-manifest.json lean-toolchain bench/lakefile.lean
  bench/anchor-hyper/Cargo.toml packages/transport-leanin/lakefile.lean
  packages/transport-leanin/lake-manifest.json packages/transport-std/lakefile.lean
  packages/transport-std/lake-manifest.json)
if [ "$mode" = canonical ]; then
  mode_files=(bench/scripts/run-client-perf.sh bench/scripts/client-perf-leanin-driver.lean
    bench/scripts/client-perf-std-driver.lean bench/anchor-node/client.mjs)
else
  mode_files=(bench/scripts/run-client-investigation.sh
    bench/scripts/client-investigation-leanin-driver.lean
    bench/scripts/client-investigation-std-driver.lean
    bench/scripts/client-callgrind-summarize.py)
fi
for f in "${common_files[@]}" "${mode_files[@]}"; do
  [ -f "$repo_root/$f" ] || fail "run from the repository root: missing $f"
done

base_commit="$(git_clean rev-parse --verify --quiet "${base_rev}^{commit}" 2>/dev/null)" ||
  fail "base revision is invalid or missing: $base_rev"
[[ $base_commit =~ ^[0-9a-f]{40}$ ]] ||
  fail "base revision did not resolve to a 40-hex commit: '$base_commit' (from '$base_rev')"
optimized_head="$(git_clean rev-parse --verify HEAD 2>/dev/null)" ||
  fail "could not resolve the optimized worktree git HEAD"
[[ $optimized_head =~ ^[0-9a-f]{40}$ ]] ||
  fail "optimized worktree git HEAD is not 40 lowercase hex digits: '$optimized_head'"
for f in "${common_files[@]}" "${mode_files[@]}"; do
  git_clean cat-file -e "$base_commit:$f" 2>/dev/null ||
    fail "base revision $base_commit is missing required file: $f"
done

read_pins "$repo_root" current
validate_current_deps
validate_cached_deps "$repo_root" optimized

# Base archive extraction and dependency materialization --------------------

tmp_parent="$(mktemp -d "${TMPDIR:-/tmp}/client-fastpath-ab.XXXXXX")" ||
  fail "could not create temporary directory"
base_dir="$tmp_parent/base"
mkdir -p "$base_dir" || fail "could not create base archive directory: $base_dir"
if ! (
  set -o pipefail
  cd "$repo_root" && git_clean archive --format=tar "$base_commit" | tar -x -C "$base_dir"
); then
  fail "could not extract base revision $base_commit with git archive"
fi
git_clean init -q "$base_dir" || fail "could not initialize scratch git metadata in base tree"
printf '%s\n' "$base_commit" >"$base_dir/.git/HEAD" || fail "could not write base tree HEAD"
base_head_check="$(git_clean -C "$base_dir" rev-parse HEAD 2>/dev/null)" ||
  fail "base tree git HEAD is not readable"
if [ "$base_head_check" != "$base_commit" ]; then
  fail "base tree git HEAD '$base_head_check' does not match $base_commit"
fi
read_pins "$base_dir" base
if [ "$BASE_LEANIN_REV" != "$LEANIN_REV" ] || [ "$BASE_LEANIN_PIN" != "$LEANIN_PIN" ] ||
  [ "$BASE_SC_TLS_REV" != "$SC_TLS_REV" ] || [ "$BASE_SC_TLS_PIN" != "$SC_TLS_PIN" ]; then
  fail "base revision $base_commit dependency pins differ from optimized worktree pins (base leanin=$BASE_LEANIN_PIN/$BASE_LEANIN_REV sc_tls=$BASE_SC_TLS_PIN/$BASE_SC_TLS_REV; optimized leanin=$LEANIN_PIN/$LEANIN_REV sc_tls=$SC_TLS_PIN/$SC_TLS_REV)"
fi
materialize_base_deps
validate_cached_deps "$base_dir" base
emit_event archive_extracted both 0
emit_event deps_validated both 0

if [ "$no_build" -eq 1 ]; then
  NO_BUILD_MISSING=()
  collect_no_build_missing base "$base_dir" "$native_pkg"
  collect_no_build_missing optimized "$repo_root" "$native_pkg"
  if [ "${#NO_BUILD_MISSING[@]}" -gt 0 ]; then
    no_build_list=""
    for item in "${NO_BUILD_MISSING[@]}"; do
      no_build_list="${no_build_list:+$no_build_list; }$item"
    done
    fail "--no-build refuses: required binary or provenance missing or stale: $no_build_list"
  fi
fi

# Output directory, builds, and paired rounds -------------------------------

run_timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)" || fail "date -u failed"
mkdir -p "$out_dir" || fail "could not create --out directory: $out_dir"
out_dir_abs="$(cd "$out_dir" && pwd -P)" || fail "could not resolve --out directory: $out_dir"
mkdir -p "$out_dir_abs/logs" "$out_dir_abs/raw" || fail "could not create raw output directories"

if [ "$no_build" -eq 1 ]; then
  emit_event build_skipped base 0
  emit_event build_skipped optimized 0
else
  build_variant base "$base_dir"
  build_variant optimized "$repo_root"
fi

load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before the run"
order=()
run_args=()

for ((round = 1; round <= rounds; round++)); do
  if [ $((round % 2)) -eq 1 ]; then
    order=(base optimized)
  else
    order=(optimized base)
  fi
  for variant in "${order[@]}"; do
    if [ "$variant" = base ]; then tree_dir="$base_dir"; else tree_dir="$repo_root"; fi
    raw_dir="$out_dir_abs/raw/$mode/r$round/$variant"
    log_base="$out_dir_abs/logs/${mode}-r${round}-${variant}"
    mkdir -p "$raw_dir" || fail "could not create raw output directory: $raw_dir"
    emit_event run_start "$variant" "$round"
    run_args=()
    case "$mode" in
    canonical)
      run_args=(--rounds 1 --warmup-seconds "$warmup_seconds" --measure-seconds "$measure_seconds"
        --out "$raw_dir" --arms "$arms_effective_csv" --workloads "$workloads_effective_csv")
      if [ -n "$server_cpus" ]; then run_args+=(--server-cpus "$server_cpus"); fi
      if [ -n "$client_cpus" ]; then run_args+=(--client-cpus "$client_cpus"); fi
      invoke_tree_script "$variant" "$tree_dir" "$log_base" \
        bench/scripts/run-client-perf.sh "${run_args[@]}"
      ;;
    timing)
      run_args=(--native --arm "$arm" --protocol "$protocol" --workload "$workload"
        --handshake "$handshake_val" --concurrency "$concurrency"
        --max-connections "$max_conn_label" --m "$m_val" --clients "$clients_val"
        --pending-limit "$pending_val" --warmup-seconds "$warmup_seconds"
        --measure-seconds "$measure_seconds" --rounds 1 --out "$raw_dir")
      if [ -n "$server_cpus" ]; then run_args+=(--server-cpus "$server_cpus"); fi
      if [ -n "$client_cpus" ]; then run_args+=(--client-cpus "$client_cpus"); fi
      if [ "$no_build" -eq 1 ]; then run_args+=(--no-build); fi
      invoke_tree_script "$variant" "$tree_dir" "$log_base" \
        bench/scripts/run-client-investigation.sh timing "${run_args[@]}"
      ;;
    profile)
      run_args=(--native --arm "$arm" --protocol "$protocol" --workload "$workload"
        --handshake "$handshake_val" --concurrency "$concurrency"
        --max-connections "$max_conn_label" --m "$m_val" --clients "$clients_val"
        --pending-limit "$pending_val" --requests "$requests"
        --warmup-requests "$warmup_requests" --out "$raw_dir")
      if [ -n "$server_cpus" ]; then run_args+=(--server-cpus "$server_cpus"); fi
      if [ -n "$client_cpus" ]; then run_args+=(--client-cpus "$client_cpus"); fi
      if [ "$no_build" -eq 1 ]; then run_args+=(--no-build); fi
      invoke_tree_script "$variant" "$tree_dir" "$log_base" \
        bench/scripts/run-client-investigation.sh profile "${run_args[@]}"
      ;;
    esac
    emit_event run_done "$variant" "$round"
  done
  base_stdout="$out_dir_abs/logs/${mode}-r${round}-base.out"
  opt_stdout="$out_dir_abs/logs/${mode}-r${round}-optimized.out"
  case "$mode" in
  canonical)
    CANON_DATA=()
    CANON_BASE_ORDER=()
    CANON_OPT_ORDER=()
    parse_canonical_file "$base_stdout" base
    parse_canonical_file "$opt_stdout" optimized
    pair_canonical_round "$round"
    ;;
  timing)
    TIMING_DATA=()
    parse_timing_file "$base_stdout" base
    parse_timing_file "$opt_stdout" optimized
    pair_timing_round "$round"
    ;;
  profile)
    PROFILE_METRICS=()
    parse_profile_file "$base_stdout" base
    parse_profile_file "$opt_stdout" optimized
    pair_profile_round "$round"
    ;;
  esac
  emit_event pairs_emitted both "$round"
done

load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after the run"

# Metadata assembly and stdout ----------------------------------------------

if [ "$mode" = canonical ]; then
  base_bin="$base_dir/bench/anchor-hyper/target/release/anchor-hyper"
  opt_bin="$repo_root/bench/anchor-hyper/target/release/anchor-hyper"
  bin_target="anchor-hyper"
  NATIVE_PROV_BASE="none"
  NATIVE_PROV_OPTIMIZED="none"
else
  base_bin="$base_dir/bench/results/client-investigation/native-build/$native_pkg/.lake/build/bin/cinv_driver"
  opt_bin="$repo_root/bench/results/client-investigation/native-build/$native_pkg/.lake/build/bin/cinv_driver"
  bin_target="native-${native_pkg}-driver"
  [ "$NATIVE_PROV_BASE" != "none" ] || fail "base native provenance was not recorded"
  [ "$NATIVE_PROV_OPTIMIZED" != "none" ] ||
    fail "optimized native provenance was not recorded"
fi

sha256_file() {
  local path="$1" out
  [ -f "$path" ] || fail "binary missing for sha256: $path"
  out="$(sha256sum "$path" 2>/dev/null | awk '{print $1}')"
  [[ $out =~ ^[0-9a-f]{64}$ ]] || fail "could not compute sha256 for $path"
  printf '%s' "$out"
}
binary_sha256_base_val="$(sha256_file "$base_bin")"
binary_sha256_optimized_val="$(sha256_file "$opt_bin")"

lscpu_txt=""
if command -v lscpu >/dev/null 2>&1; then lscpu_txt="$(lscpu 2>/dev/null || true)"; fi
lscpu_field() {
  printf '%s\n' "$lscpu_txt" | sed -n "s/^[[:space:]]*$1:[[:space:]]*//p" | head -n 1
}

host_val="$(clean_meta "$(hostname 2>/dev/null || uname -n)")"
kernel_val="$(clean_meta "$(uname -r)")"
arch_val="$(clean_meta "$(uname -m)")"
nproc_val="$(nproc 2>/dev/null)"
[[ $nproc_val =~ ^[1-9][0-9]*$ ]] || fail "nproc is not a positive integer: '$nproc_val'"
nproc_all_val="$(nproc --all 2>/dev/null)"
[[ $nproc_all_val =~ ^[1-9][0-9]*$ ]] ||
  fail "nproc --all is not a positive integer: '$nproc_all_val'"
cpu_model_val="$(clean_meta "$(lscpu_field 'Model name')")"
governor_raw="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || true)"
if [ -n "$governor_raw" ]; then
  cpu_governor_val="$(clean_meta "$governor_raw")"
  no_governor_val="no"
else
  cpu_governor_val="unknown"
  no_governor_val="yes"
fi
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
topology_val="arch=$(tokenize_meta "$lscpu_arch_val");cpu_online=$(tokenize_meta "$cpu_online_val");threads_per_core=$(tokenize_meta "$lscpu_threads_val");cores_per_socket=$(tokenize_meta "$lscpu_cores_val");sockets=$(tokenize_meta "$lscpu_sockets_val");numa_nodes=$(tokenize_meta "$lscpu_numa_val");cpus_allowed=$(tokenize_meta "$cpus_allowed_val")"
lean_version_val="$(clean_meta "$(lean --version 2>&1 | head -n 1)")"
lean_commit_val="$(lean --version 2>&1 | sed -n 's/.*commit \([0-9a-f]\{7,40\}\).*/\1/p' | head -n 1)"
if ! [[ $lean_commit_val =~ ^[0-9a-f]{7,40}$ ]]; then lean_commit_val="unknown"; fi

if [ "$mode" = canonical ]; then
  selection_val="mode=canonical;arms=$arms_effective_csv;workloads=$workloads_effective_csv;rounds=$rounds;warmup_seconds=$warmup_seconds;measure_seconds=$measure_seconds;server_cpus=${server_cpus:-none};client_cpus=${client_cpus:-none};no_build=$no_build;base_rev=$base_commit"
  execution_val="interpreted"
elif [ "$mode" = timing ]; then
  selection_val="mode=timing;arm=$arm;protocol=$protocol;workload=$workload;handshake=$handshake_val;concurrency=$concurrency;max_connections=$max_conn_label;m=$m_val;clients=$clients_val;pending_limit=$pending_val;warmup_seconds=$warmup_seconds;measure_seconds=$measure_seconds;rounds=$rounds;server_cpus=${server_cpus:-none};client_cpus=${client_cpus:-none};no_build=$no_build;base_rev=$base_commit"
  execution_val="native"
else
  selection_val="mode=profile;arm=$arm;protocol=$protocol;workload=$workload;handshake=$handshake_val;concurrency=$concurrency;max_connections=$max_conn_label;m=$m_val;clients=$clients_val;pending_limit=$pending_val;requests=$requests;warmup_requests=$warmup_requests;rounds=$rounds;server_cpus=${server_cpus:-none};client_cpus=${client_cpus:-none};no_build=$no_build;base_rev=$base_commit"
  execution_val="native"
fi
construction_val="base=git-archive;optimized=worktree;base_rev=$base_commit;build=sequential-timeout-bound;run_order=alternating-per-round;pair=base_vs_optimized_by_selection;row=pair_per_metric;ratio=optimized_over_base;units=row-local;binary_sha256=$bin_target;raw=under-out"
caveat_val="same-host loopback client and peer; base archive vs optimized worktree measured in one session with alternating order; workstation development-loop measurements, not canonical reference-instance figures; #211 duplex receive-cancellation race unchanged and n4/n8 duplex refused; stable duplex arms carry no headline performance claim; callgrind Ir is instruction attribution, not wall-clock timing"

declare -A meta_vals=()
meta_vals[timestamp]="$run_timestamp"
meta_vals[host]="$host_val"
meta_vals[kernel]="$kernel_val"
meta_vals[arch]="$arch_val"
meta_vals[nproc]="$nproc_val"
meta_vals[nproc_all]="$nproc_all_val"
meta_vals[cpu_model]="$cpu_model_val"
meta_vals[cpu_governor]="$cpu_governor_val"
meta_vals[no_governor]="$no_governor_val"
meta_vals[topology]="$topology_val"
meta_vals[lean_version]="$lean_version_val"
meta_vals[lean_commit]="$lean_commit_val"
meta_vals[leanin_pin]="$LEANIN_PIN"
meta_vals[leanin_rev]="$LEANIN_REV"
meta_vals[sc_tls_pin]="$SC_TLS_PIN"
meta_vals[sc_tls_rev]="$SC_TLS_REV"
meta_vals[git_head_base]="$base_commit"
meta_vals[git_head_optimized]="$optimized_head"
meta_vals[mode]="$mode"
meta_vals[execution]="$execution_val"
meta_vals[native_provenance_base]="$NATIVE_PROV_BASE"
meta_vals[native_provenance_optimized]="$NATIVE_PROV_OPTIMIZED"
meta_vals[binary_sha256_base]="$binary_sha256_base_val"
meta_vals[binary_sha256_optimized]="$binary_sha256_optimized_val"
meta_vals[pinning]="$pin_val"
meta_vals[server_cpus]="${server_cpus:-none}"
meta_vals[client_cpus]="${client_cpus:-none}"
meta_vals[load_before]="$load_before"
meta_vals[load_after]="$load_after"
meta_vals[base_rev]="$base_commit"
meta_vals[out_dir]="$out_dir_abs"
meta_vals[selection]="$selection_val"
meta_vals[construction]="$construction_val"
meta_vals[caveat]="$caveat_val"

meta_keys=(timestamp host kernel arch nproc nproc_all cpu_model cpu_governor no_governor
  topology lean_version lean_commit leanin_pin leanin_rev sc_tls_pin sc_tls_rev git_head_base
  git_head_optimized mode execution native_provenance_base native_provenance_optimized
  binary_sha256_base binary_sha256_optimized pinning server_cpus client_cpus load_before
  load_after base_rev out_dir selection construction caveat)
meta_lines=()
for key in "${meta_keys[@]}"; do
  value="${meta_vals[$key]:-}"
  [ -n "$value" ] || fail "metadata value for $key is empty"
  meta_lines+=("cfab-meta $key=$value")
done

metadata_file="$out_dir_abs/metadata.txt"
{
  for line in "${meta_lines[@]}"; do printf '%s\n' "$line"; done
  printf '# raw topology\n'
  printf '# lscpu\n'
  printf '%s\n' "$lscpu_txt"
  printf '# cpu_online\n'
  cat /sys/devices/system/cpu/online 2>/dev/null || true
  printf '\n# affinity\n'
  grep -E '^(Cpus_allowed_list|Mems_allowed_list):' /proc/self/status 2>/dev/null || true
  printf '# loadavg\n'
  cat /proc/loadavg 2>/dev/null || true
  printf '# uname\n'
  uname -a
  printf '# toolchain\n'
  printf 'lean_version=%s\n' "$lean_version_val"
  printf 'lean_commit=%s\n' "$lean_commit_val"
  printf 'git_head_base=%s\n' "$base_commit"
  printf 'git_head_optimized=%s\n' "$optimized_head"
  printf 'leanin_pin=%s\n' "$LEANIN_PIN"
  printf 'leanin_rev=%s\n' "$LEANIN_REV"
  printf 'sc_tls_pin=%s\n' "$SC_TLS_PIN"
  printf 'sc_tls_rev=%s\n' "$SC_TLS_REV"
  printf 'pinning=%s\n' "$pin_val"
  printf 'execution=%s\n' "$execution_val"
  printf 'native_provenance_base=%s\n' "$NATIVE_PROV_BASE"
  printf 'native_provenance_optimized=%s\n' "$NATIVE_PROV_OPTIMIZED"
  printf 'binary_sha256_base=%s\n' "$binary_sha256_base_val"
  printf 'binary_sha256_optimized=%s\n' "$binary_sha256_optimized_val"
  printf '# events\n'
  for line in "${event_lines[@]}"; do printf '%s\n' "$line"; done
} >"$metadata_file" || fail "could not write $metadata_file"

for line in "${meta_lines[@]}"; do printf '%s\n' "$line"; done
for line in "${event_lines[@]}"; do printf '%s\n' "$line"; done
for line in "${pair_lines[@]}"; do printf '%s\n' "$line"; done

exit 0

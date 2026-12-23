#!/usr/bin/env bash
# shellcheck disable=SC2016
# shellcheck disable=SC2329
# Contract: the paired client fast-path A/B harness exposes a bounded external CLI,
# refusal surface, fixed-order cfab-meta/cfab-event/cfab-pair grammar, subprocess
# invocation argv and raw output layout under bench/scripts/run-client-fastpath-ab.sh.
# The wrapper accepts both the legacy inline rows (28/30-key cperf, 44-key
# cinv-timing) and the standardized inline rows (40/42-key cperf with the
# construction tail, 50-key cinv-timing with the six-key sampler tail before
# server_cpu_s), pairs across legacy base and standardized optimized runs, and
# rejects malformed, reordered, unknown and misplaced tail/suffix keys with named
# diagnostics. Fixture stubs exercise legacy, standardized and mixed-schema rows;
# headroom rows stay raw-log-only; completed stays strictly positive; no measured
# performance value is asserted.
#
# Actor: a shell caller running the contract from the repository root inside the dev
# shell, invoking the real script CLI for help and validation/refusal probes and a
# contract-owned temporary synthetic repository fixture for paired-run end-to-end rows.
# Boundary: this script's CLI stdout/stderr/exit status, raw logs/rows and metadata.txt
# under --out, the public row grammar of the existing focused client harness scripts
# replaced by synthetic stub subprocesses in the fixture repository, temporary base-tree
# extraction and cleanup, and controlled PATH host tools. No client/server private
# state is named and no measured performance value is asserted.
# Outcome: --help exits 0 and lists modes, arms, workloads, options, output schema and
# ratio semantics without creating --out, a temp base tree or a peer; invalid options
# and unsupported selections refuse nonzero with a FAIL diagnostic, no cfab-* rows and
# no --out directory; missing profile/common/canonical host tools refuse at the profile
# gate (exit 2 callgrind-tooling-unavailable) or common gate before build/out; invalid
# or absent base revisions, missing repository/base files, dependency pin mismatches,
# missing/mismatched/dirty materialized and cached dependencies, and missing/stale
# --no-build inputs refuse with no --out; synthetic canonical runs emit 34 fixed-order
# cfab-meta keys, ordered cfab-event rows with per-round alternating base/optimized
# order, paired cfab-pair rows with row-local units/construction and ratio optimized/
# base (four decimals or na on zero base), exact subprocess argv, and raw/metadata
# outputs with the temp base tree removed and shared package .lake outputs untouched;
# synthetic timing/profile runs emit cinv-meta/cinv-timing or cinv-cg summary rows,
# stable 64-hex native provenance, paired timing/profile metric rows in fixed order,
# exact argv including --no-build only when requested, and clean shutdown; malformed,
# missing, duplicate, mismatched, provenance-changing and relation-violating synthetic
# subprocess rows are refused on the same parser with the same-run positive controls
# and emit no partial cfab-* rows. Run from the repository root inside the dev shell:
#   nix develop "path:$PWD" -c bash bench/contracts/client-fastpath-shape.sh
set -u

fail=0
tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/client-fastpath-shape.XXXXXX")" || {
  printf 'FAIL setup: could not create a temporary directory\n' >&2
  exit 1
}
cleanup() {
  rm -rf "$tmp_dir" 2>/dev/null || true
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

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

ROOT_ABS="$(pwd -P)"
BASH_BIN="$(command -v bash)"
TOOLS_BIN="$tmp_dir/tools-bin"
LAST_RC=0
LAST_STDOUT=""
LAST_STDERR=""
LAST_TMPDIR=""
PAIR_LINES=()
CFAB_STUB_SCHEMA_MODE=legacy

for required in bench/scripts/run-client-fastpath-ab.sh bench/lakefile.lean \
  packages/transport-leanin/lakefile.lean packages/transport-std/lakefile.lean; do
  if [ ! -e "$required" ]; then
    printf 'FAIL setup: required repository path missing: %s (run from the repository root)\n' "$required" >&2
    exit 1
  fi
done

# ---------------------------------------------------------------------------
# Host tools and helpers
# ---------------------------------------------------------------------------

make_exec() {
  local path="$1" content="$2"
  mkdir -p "$(dirname "$path")"
  printf '%s\n' "$content" >"$path"
  chmod +x "$path"
}

setup_tools_bin() {
  local tool path
  mkdir -p "$TOOLS_BIN"
  for tool in bash env git tar timeout mkfifo sed awk grep getconf nproc hostname date \
    uname sha256sum find sort cp rm mkdir mktemp head tail tr cat wc chmod ln diff cmp \
    dirname basename readlink; do
    path="$(command -v "$tool" 2>/dev/null || true)"
    if [ -z "$path" ]; then
      printf 'FAIL setup: host tool required by the contract is missing: %s\n' "$tool" >&2
      exit 1
    fi
    ln -s "$path" "$TOOLS_BIN/$tool"
  done
  make_exec "$TOOLS_BIN/lean" \
    "#!/bin/sh
printf 'Lean (version 4.35.0, commit 0123456789abcdef0123456789abcdef01234567, Release)\n'"
  make_exec "$TOOLS_BIN/cargo" \
    "#!/bin/sh
set -u
mkdir -p bench/anchor-hyper/target/release
head=\"\$(git rev-parse HEAD 2>/dev/null || printf '0000000000000000000000000000000000000000')\"
printf '#!/bin/sh\necho anchor-%s\n' \"\$head\" >bench/anchor-hyper/target/release/anchor-hyper
chmod +x bench/anchor-hyper/target/release/anchor-hyper
printf 'stub cargo %s\n' \"\$*\"
"
  make_exec "$TOOLS_BIN/lake" \
    "#!/bin/sh
set -u
target=\"\${2:-unknown}\"
head=\"\$(git rev-parse HEAD 2>/dev/null || printf '0000000000000000000000000000000000000000')\"
mkdir -p .lake/build/lib/lean
printf 'olean-%s %s\n' \"\$target\" \"\$head\" >\".lake/build/lib/lean/\$target.olean\"
printf 'stub lake %s\n' \"\$*\"
"
  for tool in rustc node valgrind callgrind_control taskset python3; do
    make_exec "$TOOLS_BIN/$tool" "#!/bin/sh
printf 'stub $tool\n'
exit 0"
  done
}

make_path_without() {
  local src="$1" name="$2" dst="$3"
  rm -rf "$dst"
  cp -a "$src" "$dst"
  rm -f "$dst/$name"
}

gate_dummy_dir() {
  local missing="$1" dir="$2" tool
  rm -rf "$dir"
  mkdir -p "$dir"
  for tool in valgrind callgrind_control taskset python3; do
    [ "$tool" = "$missing" ] && continue
    make_exec "$dir/$tool" "#!/bin/sh
exit 0"
  done
}

fgit() {
  env -u GIT_DIR -u GIT_WORK_TREE -u GIT_INDEX_FILE -u GIT_OBJECT_DIRECTORY \
    -u GIT_ALTERNATE_OBJECT_DIRECTORIES -u GIT_COMMON_DIR git "$@"
}

temp_commit() {
  local dir="$1" msg="$2"
  fgit -C "$dir" add -A
  fgit -C "$dir" -c user.name=client-fastpath-fixture \
    -c user.email=fixture@example.invalid -c commit.gpgsign=false commit -q -m "$msg"
}

run_script_with_env() {
  local label="$1" cwd="$2" tmo="$3" path_val="$4"
  shift 4
  local -a env_parts=()
  while [ "$#" -gt 0 ] && [ "$1" != "--" ]; do
    env_parts+=("$1")
    shift
  done
  shift
  LAST_STDOUT="$tmp_dir/out-$label.stdout"
  LAST_STDERR="$tmp_dir/out-$label.stderr"
  LAST_TMPDIR="$tmp_dir/run-tmp-$label"
  rm -rf "$LAST_TMPDIR"
  mkdir -p "$LAST_TMPDIR"
  LAST_RC=0
  local -a cmd=(timeout --kill-after=5s "${tmo}s" env -u GIT_DIR -u GIT_WORK_TREE
    -u GIT_INDEX_FILE -u GIT_OBJECT_DIRECTORY -u GIT_ALTERNATE_OBJECT_DIRECTORIES
    -u GIT_COMMON_DIR "PATH=$path_val" "TMPDIR=$LAST_TMPDIR" "${env_parts[@]}"
    "$BASH_BIN" bench/scripts/run-client-fastpath-ab.sh "$@")
  (cd "$cwd" && "${cmd[@]}") >"$LAST_STDOUT" 2>"$LAST_STDERR" || LAST_RC=$?
}

run_real() {
  local label="$1" tmo="$2" path_val="$3"
  shift 3
  run_script_with_env "$label" "$ROOT_ABS" "$tmo" "$path_val" -- "$@"
}

run_fixture() {
  local label="$1" fixture="$2" mutation="$3" tmo="$4"
  shift 4
  local opt_head
  opt_head="$(fgit -C "$fixture" rev-parse HEAD 2>/dev/null || true)"
  local -a env_args=("CFAB_STUB_OPT_HEAD=$opt_head" "CFAB_STUB_SCHEMA=$CFAB_STUB_SCHEMA_MODE")
  if [ -n "$mutation" ]; then
    env_args+=("CFAB_STUB_MUTATION=$mutation")
  fi
  run_script_with_env "$label" "$fixture" "$tmo" "$TOOLS_BIN" "${env_args[@]}" -- "$@"
}

check_tmpdir_clean() {
  local label="$1" entry ok=1
  for entry in "$LAST_TMPDIR"/* "$LAST_TMPDIR"/.[!.]* "$LAST_TMPDIR"/..?*; do
    [ -e "$entry" ] || continue
    log_fail "$label cleanup: temporary directory entry left under TMPDIR: $entry"
    ok=0
  done
  return $((1 - ok))
}

check_out_absent() {
  local label="$1" out_dir="$2"
  if [ -n "$out_dir" ] && [ -e "$out_dir" ]; then
    log_fail "$label: refusal created --out directory: $out_dir"
    return 1
  fi
  return 0
}

check_no_cfab_rows() {
  local label="$1"
  if grep -q '^cfab-' "$LAST_STDOUT" "$LAST_STDERR" 2>/dev/null; then
    log_fail "$label: emitted cfab-* row on refusal"
    return 1
  fi
  return 0
}

check_refusal() {
  local label="$1" expect="$2" out_dir="$3" ok=1
  if [ "$LAST_RC" -eq 0 ]; then
    log_fail "$label: exited 0, expected nonzero refusal"
    ok=0
  fi
  if ! grep -Fq 'FAIL run-client-fastpath-ab:' "$LAST_STDERR"; then
    log_fail "$label: stderr missing 'FAIL run-client-fastpath-ab:' diagnostic"
    ok=0
  fi
  if [ -n "$expect" ] && ! grep -Fq -- "$expect" "$LAST_STDERR"; then
    log_fail "$label: stderr missing expected diagnostic '$expect'"
    ok=0
  fi
  check_no_cfab_rows "$label" || ok=0
  check_out_absent "$label" "$out_dir" || ok=0
  check_tmpdir_clean "$label" || ok=0
  return $((1 - ok))
}

check_gate_refusal() {
  local label="$1" tool="$2" out_dir="$3" ok=1
  if [ "$LAST_RC" -ne 2 ]; then
    log_fail "$label: exited $LAST_RC, expected profile gate exit 2"
    ok=0
  fi
  if ! grep -Fq "FAIL callgrind-tooling-unavailable: $tool not found" "$LAST_STDERR"; then
    log_fail "$label: stderr missing callgrind-tooling-unavailable diagnostic for $tool"
    ok=0
  fi
  check_no_cfab_rows "$label" || ok=0
  check_out_absent "$label" "$out_dir" || ok=0
  check_tmpdir_clean "$label" || ok=0
  return $((1 - ok))
}

check_parser_refusal() {
  local label="$1" expect="$2" ok=1
  if [ "$LAST_RC" -eq 0 ]; then
    log_fail "$label: exited 0, expected parser refusal"
    ok=0
  fi
  if ! grep -Fq 'FAIL run-client-fastpath-ab:' "$LAST_STDERR"; then
    log_fail "$label: stderr missing FAIL run-client-fastpath-ab diagnostic"
    ok=0
  fi
  if [ -n "$expect" ] && ! grep -Fq -- "$expect" "$LAST_STDERR"; then
    log_fail "$label: stderr missing expected parser diagnostic '$expect'"
    ok=0
  fi
  check_no_cfab_rows "$label" || ok=0
  check_tmpdir_clean "$label" || ok=0
  return $((1 - ok))
}

# ---------------------------------------------------------------------------
# Fixture stubs
# ---------------------------------------------------------------------------

write_canonical_stub() {
  local path="$1"
  cat >"$path" <<'STUB_CANON'
#!/usr/bin/env bash
set -u
orig=("$@")
out_dir=""
arms=""
workloads=""
warmup_seconds="2"
measure_seconds="5"
rounds="1"
server_cpus=""
client_cpus=""
while [ "$#" -gt 0 ]; do
  case "$1" in
  --rounds) rounds="$2"; shift 2 ;;
  --warmup-seconds) warmup_seconds="$2"; shift 2 ;;
  --measure-seconds) measure_seconds="$2"; shift 2 ;;
  --out) out_dir="$2"; shift 2 ;;
  --arms) arms="$2"; shift 2 ;;
  --workloads) workloads="$2"; shift 2 ;;
  --server-cpus) server_cpus="$2"; shift 2 ;;
  --client-cpus) client_cpus="$2"; shift 2 ;;
  *) shift ;;
  esac
done
mkdir -p "$out_dir"
printf '%s\n' "$0" "${orig[@]}" >"$out_dir/argv.txt"
head="$(git rev-parse HEAD 2>/dev/null || printf '0000000000000000000000000000000000000000')"
variant="base"
if [ -n "${CFAB_STUB_OPT_HEAD:-}" ] && [ "$head" = "$CFAB_STUB_OPT_HEAD" ]; then
  variant="optimized"
fi
mutation="${CFAB_STUB_MUTATION:-}"
schema_mode="${CFAB_STUB_SCHEMA:-legacy}"
row_schema="$schema_mode"
if [ "$schema_mode" = "base-legacy-opt-new" ]; then
  if [ "$variant" = "optimized" ]; then row_schema="new"; else row_schema="legacy"; fi
fi
if [ "$row_schema" != "new" ]; then row_schema="legacy"; fi
lines=()

replace_kv() {
  local line="$1" key="$2" val="$3" tok out=""
  local -a toks
  read -r -a toks <<<"$line"
  for tok in "${toks[@]}"; do
    if [ "${tok%%=*}" = "$key" ]; then
      tok="$key=$val"
    fi
    out="${out:+$out }$tok"
  done
  printf '%s' "$out"
}

drop_kv() {
  local line="$1" key="$2" tok out=""
  local -a toks
  read -r -a toks <<<"$line"
  for tok in "${toks[@]}"; do
    if [ "${tok%%=*}" = "$key" ]; then
      continue
    fi
    out="${out:+$out }$tok"
  done
  printf '%s' "$out"
}

git_val="$head"
arms_val="$arms"
workloads_val="$workloads"
rounds_val="1"
case "$mutation" in
wrong-meta-git) git_val="0000000000000000000000000000000000000000" ;;
empty-meta-git) git_val="" ;;
wrong-meta-arms) arms_val="bogus" ;;
wrong-meta-workloads) workloads_val="bogus" ;;
wrong-meta-rounds) rounds_val="2" ;;
empty-meta-rounds) rounds_val="" ;;
esac
if [ "$mutation" != "missing-meta-git" ]; then
  lines+=("cperf-meta git_head=$git_val")
  if [ "$mutation" = "duplicate-meta-git-conflict" ]; then
    lines+=("cperf-meta git_head=0000000000000000000000000000000000000000")
  fi
fi
if [ "$mutation" != "missing-meta-arms" ]; then
  lines+=("cperf-meta arms=$arms_val")
  if [ "$mutation" = "duplicate-meta-arms-conflict" ]; then
    lines+=("cperf-meta arms=bogus")
  fi
fi
if [ "$mutation" != "missing-meta-workloads" ]; then
  lines+=("cperf-meta workloads=$workloads_val")
fi
if [ "$mutation" != "missing-meta-rounds" ]; then
  lines+=("cperf-meta rounds=$rounds_val")
fi

IFS=',' read -r -a arm_list <<<"$arms"
IFS=',' read -r -a wl_list <<<"$workloads"
total=$(( ${#arm_list[@]} * ${#wl_list[@]} ))
printf -v warmup3 '%.3f' "$warmup_seconds"
printf -v measure3 '%.3f' "$measure_seconds"
row_idx=0
for arm in "${arm_list[@]}"; do
  for wl in "${wl_list[@]}"; do
    row_idx=$((row_idx + 1))
    if [ "$mutation" = "no-base-rows" ] && [ "$variant" = "base" ]; then
      continue
    fi
    if [ "$mutation" = "row-count-mismatch" ] && [ "$variant" = "optimized" ] &&
      [ "$row_idx" -eq "$total" ]; then
      continue
    fi
    row_wl="$wl"
    if [ "$mutation" = "unmatched-opt-row" ] && [ "$variant" = "optimized" ] &&
      [ "$row_idx" -eq "$total" ]; then
      row_wl="small"
    fi
    case "$arm" in
    lean-client-n1) workers=1 ;;
    lean-client-n2) workers=2 ;;
    lean-client-n4) workers=4 ;;
    lean-client-n8) workers=8 ;;
    hyper-h1-multi | hyper-h2-multi) workers=4 ;;
    *) workers=1 ;;
    esac
    case "$arm" in
    std-standalone) client="std"; runtime="std" ;;
    lean-*) client="leanin"; runtime="leanin" ;;
    hyper-*) client="hyper"; runtime="multi" ;;
    node-*) client="node"; runtime="single" ;;
    *) client="single"; runtime="single" ;;
    esac
    case "$arm" in
    hyper-h2-single | hyper-h2-multi | node-h2) proto="h2" ;;
    hyper-h1-single | hyper-h1-multi | node-h1) proto="h1" ;;
    lean-*)
      case "$row_wl" in
      streaming | duplex | subscription | backpressure) proto="h2" ;;
      *) proto="h1" ;;
      esac
      ;;
    *) proto="h1" ;;
    esac
    clients=1
    [ "$arm" = "lean-originpool" ] && clients=2
    connections="$workers"
    mc="default"
    mval=1
    [ "$proto" = "h2" ] && mval=8
    conc=1
    pl=64
    hs="none"
    [ "$row_wl" = "handshake" ] && hs="cold"
    if [ "$variant" = "optimized" ]; then
      if [ "$wl" = "backpressure" ]; then
        req="5.000"; p50=10; p99=20; ccpu="0.250"; scpu="0.300"
      else
        req="110.000"; p50=900; p99=1800; ccpu="0.450"; scpu="0.550"
      fi
    else
      if [ "$wl" = "backpressure" ]; then
        req="0.000"; p50=0; p99=0; ccpu="0.000"; scpu="0.000"
      else
        req="100.000"; p50=1000; p99=2000; ccpu="0.500"; scpu="0.600"
      fi
    fi
    local_pmodel=""
    case "$client" in
    std) local_pmodel=single-process-client-facade ;;
    leanin) local_pmodel=single-process-carrier-threads ;;
    node) local_pmodel=single-process-event-loop ;;
    hyper)
      if [ "$runtime" = multi ]; then local_pmodel=single-process-multi-thread-tokio-runtime; else local_pmodel=single-process-current-thread-runtime; fi
      ;;
    esac
    local_srv_wl="$row_wl"
    [ "$row_wl" = handshake ] && local_srv_wl=bodyless
    local_max_streams=0
    [ "$proto" = h2 ] && local_max_streams="$mval"
    local_cpu_construct=client-window-self
    [ "$client" = std ] && local_cpu_construct=std-invocation-proc-tree
    core_line="cperf round=1 arm=$arm client=$client runtime=$runtime protocol=$proto workload=$row_wl workers=$workers clients=$clients connections=$connections max_connections=$mc m=$mval concurrency=$conc pending_limit=$pl handshake=$hs warmup_s=$warmup3 measure_s=$measure3 wall_s=0.250 completed=10 failed=0 busy=0 req_s=$req p50_ns=$p50 p99_ns=$p99 client_cpu_s=$ccpu server_cpu_s=$scpu load_before=0.100 load_after=0.120 peer_port=40000"
    if [ "$row_schema" = new ]; then
      line="$core_line total_wall_s=0.500 window_cpu_s=$ccpu pre_window_cpu_s=0.000 total_cpu_s=0.600 client_process_model=$local_pmodel client_role=client-vs-anchor server_construction=anchor-hyper;runtime=single;workers=1;declared_workers=1;workload=$local_srv_wl;max_streams=$local_max_streams server_cpu_construction=peer-proc-tree-invocation match_class=diagnostic-only matched_against=none diagnostic_reason=focused-client-harness cpu_construction=$local_cpu_construct"
    else
      line="$core_line"
    fi
    if [ "$wl" = "backpressure" ] && [[ $arm == lean-* ]]; then
      line="$line backpressure_prefix_bytes=98304 backpressure_cancel=true"
    fi
    if [ "$mutation" = "identity-mismatch-opt" ] && [ "$variant" = "optimized" ] &&
      [ "$row_idx" -eq "$total" ]; then
      line="$(replace_kv "$line" m 2)"
    fi
    case "$mutation" in
    p50-gt-p99) line="$(replace_kv "$line" p50_ns 999999)" ;;
    nonzero-failed) line="$(replace_kv "$line" failed 1)" ;;
    nonzero-busy) line="$(replace_kv "$line" busy 1)" ;;
    bad-three-decimal) line="$(replace_kv "$line" req_s 1.2)" ;;
    nonnumeric-ns) line="$(replace_kv "$line" p50_ns abc)" ;;
    empty-value) line="$(replace_kv "$line" req_s "")" ;;
    malformed-token) line="${line/ busy=0/ busy}" ;;
    wrong-round) line="$(replace_kv "$line" round 2)" ;;
    bogus-handshake) line="$(replace_kv "$line" handshake bogus)" ;;
    unknown-arm-row) line="$(replace_kv "$line" arm bogus)" ;;
    wrong-workload-row) line="$(replace_kv "$line" workload bogus)" ;;
    whitespace-lead) line=" $line" ;;
    whitespace-trail) line="$line " ;;
    whitespace-double) line="${line/ /  }" ;;
    duplicate-key) line="$line round=1" ;;
    unknown-key) line="$line bogus=1" ;;
    missing-key) line="$(drop_kv "$line" peer_port)" ;;
    new-missing-tail-key) line="$(drop_kv "$line" total_wall_s)" ;;
    new-reorder-tail) line="${line/ total_wall_s=0.500 window_cpu_s=$ccpu/ window_cpu_s=$ccpu total_wall_s=0.500}" ;;
    new-unknown-tail-key) line="${line/ total_wall_s=/ bogus_tail=}" ;;
    new-extra-token) line="$line bogus=1" ;;
    new-suffix-before-tail)
      line="${line% backpressure_prefix_bytes=98304 backpressure_cancel=true}"
      line="${line/ total_wall_s=/ backpressure_prefix_bytes=98304 backpressure_cancel=true total_wall_s=}"
      ;;
    new-suffix-wrong-key) line="${line/ backpressure_prefix_bytes=/ backpressure_prefix=}" ;;
    new-suffix-bad-value) line="${line/ backpressure_prefix_bytes=98304/ backpressure_prefix_bytes=4096}" ;;
    new-suffix-reorder) line="${line/ backpressure_prefix_bytes=98304 backpressure_cancel=true/ backpressure_cancel=true backpressure_prefix_bytes=98304}" ;;
    new-bad-total-wall) line="$(replace_kv "$line" total_wall_s 0.5)" ;;
    new-cpu-mismatch) line="$(replace_kv "$line" window_cpu_s 9.999)" ;;
    new-wrong-process-model) line="$(replace_kv "$line" client_process_model bogus)" ;;
    new-wrong-role) line="$(replace_kv "$line" client_role bogus)" ;;
    new-wrong-server-construction) line="$(replace_kv "$line" server_construction bogus)" ;;
    new-wrong-server-cpu) line="$(replace_kv "$line" server_cpu_construction bogus)" ;;
    new-wrong-match-class) line="$(replace_kv "$line" match_class bogus)" ;;
    new-wrong-matched-against) line="$(replace_kv "$line" matched_against bogus)" ;;
    new-wrong-diagnostic-reason) line="$(replace_kv "$line" diagnostic_reason bogus)" ;;
    new-wrong-cpu-construction) line="$(replace_kv "$line" cpu_construction bogus)" ;;
    new-zero-completed) line="$(replace_kv "$line" completed 0)" ;;
    esac
    lines+=("$line")
    if [ "$arm" = "hyper-h1-multi" ] || [ "$arm" = "hyper-h2-multi" ]; then
      lines+=("cperf-headroom ${line#cperf } source_arm=$arm")
    fi
    if [ "$mutation" = "duplicate-row" ] && [ "$variant" = "base" ] && [ "$row_idx" -eq 1 ]; then
      lines+=("$line")
    fi
  done
done
printf '%s\n' "${lines[@]}" >"$out_dir/rows.txt"
printf '%s\n' "${lines[@]}"
STUB_CANON
  chmod +x "$path"
}

write_investigation_stub() {
  local path="$1"
  cat >"$path" <<'STUB_INV'
#!/usr/bin/env bash
set -u
orig=("$@")
mode="${1:-}"
if [ "$#" -gt 0 ]; then shift; fi
arm="lean-standalone"
protocol="h1"
workload="bodyless"
handshake="none"
concurrency="1"
max_connections="default"
m_arg="1"
clients_arg="1"
pending_arg="64"
requests_arg="20"
warmup_requests_arg="10"
warmup_seconds="2"
measure_seconds="5"
rounds_arg="1"
out_dir=""
server_cpus=""
client_cpus=""
native=0
no_build=0
while [ "$#" -gt 0 ]; do
  case "$1" in
  --native) native=1; shift ;;
  --no-build) no_build=1; shift ;;
  --arm) arm="$2"; shift 2 ;;
  --protocol) protocol="$2"; shift 2 ;;
  --workload) workload="$2"; shift 2 ;;
  --handshake) handshake="$2"; shift 2 ;;
  --concurrency) concurrency="$2"; shift 2 ;;
  --max-connections) max_connections="$2"; shift 2 ;;
  --m) m_arg="$2"; shift 2 ;;
  --clients) clients_arg="$2"; shift 2 ;;
  --pending-limit) pending_arg="$2"; shift 2 ;;
  --warmup-seconds) warmup_seconds="$2"; shift 2 ;;
  --measure-seconds) measure_seconds="$2"; shift 2 ;;
  --requests) requests_arg="$2"; shift 2 ;;
  --warmup-requests) warmup_requests_arg="$2"; shift 2 ;;
  --rounds) rounds_arg="$2"; shift 2 ;;
  --out) out_dir="$2"; shift 2 ;;
  --server-cpus) server_cpus="$2"; shift 2 ;;
  --client-cpus) client_cpus="$2"; shift 2 ;;
  *) shift ;;
  esac
done
mkdir -p "$out_dir"
printf '%s\n' "$0" "${orig[@]}" >"$out_dir/argv.txt"
head="$(git rev-parse HEAD 2>/dev/null || printf '0000000000000000000000000000000000000000')"
variant="base"
if [ -n "${CFAB_STUB_OPT_HEAD:-}" ] && [ "$head" = "$CFAB_STUB_OPT_HEAD" ]; then
  variant="optimized"
fi
mutation="${CFAB_STUB_MUTATION:-}"
schema_mode="${CFAB_STUB_SCHEMA:-legacy}"
row_schema="$schema_mode"
if [ "$schema_mode" = "base-legacy-opt-new" ]; then
  if [ "$variant" = "optimized" ]; then row_schema="new"; else row_schema="legacy"; fi
fi
if [ "$row_schema" != "new" ]; then row_schema="legacy"; fi
lines=()

replace_kv() {
  local line="$1" key="$2" val="$3" tok out=""
  local -a toks
  read -r -a toks <<<"$line"
  for tok in "${toks[@]}"; do
    if [ "${tok%%=*}" = "$key" ]; then
      tok="$key=$val"
    fi
    out="${out:+$out }$tok"
  done
  printf '%s' "$out"
}

drop_kv() {
  local line="$1" key="$2" tok out=""
  local -a toks
  read -r -a toks <<<"$line"
  for tok in "${toks[@]}"; do
    if [ "${tok%%=*}" = "$key" ]; then
      continue
    fi
    out="${out:+$out }$tok"
  done
  printf '%s' "$out"
}

case "$arm" in
lean-client-n1) workers=1 ;;
lean-client-n2) workers=2 ;;
lean-client-n4) workers=4 ;;
lean-client-n8) workers=8 ;;
*) workers=1 ;;
esac
if [ "$arm" = "std-standalone" ]; then
  client="std"; runtime="std"
else
  client="leanin"; runtime="leanin"
fi
mc_eff=1
if [ "$max_connections" != "default" ]; then
  mc_eff="$max_connections"
fi
if [ "$protocol" = "h1" ] || [ "$arm" = "std-standalone" ]; then
  case "$arm" in
  lean-standalone | lean-originpool | std-standalone) conns="$mc_eff" ;;
  *) conns=$((workers * mc_eff)) ;;
  esac
else
  case "$arm" in
  lean-standalone | lean-originpool) conns=1 ;;
  *) conns="$workers" ;;
  esac
fi
if [ "$arm" = "std-standalone" ]; then conns=1; fi
if [ -z "$server_cpus" ] && [ -z "$client_cpus" ]; then
  pin_val="none"
else
  pin_val="server=${server_cpus:-none};client=${client_cpus:-none}"
fi
leanin_pin="$(awk -v want=leanin 'BEGIN { RS = "}" } $0 ~ "\"name\"[[:space:]]*:[[:space:]]*\"" want "\"" {
  if (match($0, "\"inputRev\"[[:space:]]*:[[:space:]]*\"[^\"]*\"")) {
    v = substr($0, RSTART, RLENGTH)
    sub(/^.*:[[:space:]]*"/, "", v)
    sub(/"$/, "", v)
    print v
    exit
  }
}' packages/transport-leanin/lake-manifest.json 2>/dev/null || true)"
[ -n "$leanin_pin" ] || leanin_pin="unknown"
prov="${head}${head:0:24}"
if [ "${prov:0:1}" = "0" ]; then prov_changed="1${prov:1}"; else prov_changed="0${prov:1}"; fi

emit_meta() {
  local k="$1" v="$2"
  case "$mutation" in
  "missing-meta-$k") return 0 ;;
  "wrong-meta-$k") v="WRONG" ;;
  "empty-meta-$k") v="" ;;
  esac
  if [ "$mutation" = "duplicate-meta-key" ] && [ "$k" = "leanin_pin" ]; then
    lines+=("cinv-meta $k=$v")
  fi
  if [ "$mutation" = "missing-provenance" ] && [ "$k" = "native_provenance" ]; then
    return 0
  fi
  if [ "$mutation" = "malformed-provenance" ] && [ "$k" = "native_provenance" ]; then
    v="${v:0:63}"
  fi
  if [ "$mutation" = "changed-provenance-round2" ] && [ "$k" = "native_provenance" ]; then
    case "$out_dir" in
    */r2/*) v="$prov_changed" ;;
    esac
  fi
  lines+=("cinv-meta $k=$v")
}

emit_meta timestamp 2026-01-01T00:00:00Z
emit_meta host fixture-host
emit_meta kernel 6.0.0-fixture
emit_meta arch x86_64
emit_meta nproc 8
emit_meta nproc_all 8
emit_meta cpu_model Fixture-CPU
emit_meta cpu_governor unknown
emit_meta topology arch=x86_64
emit_meta lean_version "Lean (version 4.35.0, fixture)"
emit_meta lean_commit 0123456789abcdef0123456789abcdef01234567
emit_meta git_head "$head"
emit_meta leanin_pin "$leanin_pin"
emit_meta pinning "$pin_val"
emit_meta server_cpus "${server_cpus:-none}"
emit_meta client_cpus "${client_cpus:-none}"
emit_meta load_before 0.100
emit_meta load_after 0.100
emit_meta mode "$mode"
emit_meta execution native
emit_meta native_provenance "$prov"
emit_meta arm "$arm"
emit_meta protocol "$protocol"
emit_meta workload "$workload"
emit_meta handshake "$handshake"
emit_meta concurrency "$concurrency"
emit_meta max_connections "$max_connections"
emit_meta m "$m_arg"
emit_meta clients "$clients_arg"
emit_meta requests "$requests_arg"
emit_meta warmup_requests "$warmup_requests_arg"
emit_meta warmup_seconds "$warmup_seconds"
emit_meta measure_seconds "$measure_seconds"
emit_meta out_dir "$out_dir"
emit_meta caveat fixture-caveat

if [ "$mode" = "timing" ]; then
  printf -v warmup3 '%.3f' "$warmup_seconds"
  printf -v measure3 '%.3f' "$measure_seconds"
  if [ "$variant" = "optimized" ]; then
    req="110.000"; p50=900; p99=1800; wcpu="0.090"; pre="0.009"; tcpu="0.180"
    hop="90"; htot="900"; hpull="180"; hptot="1800"; rp="450"; rtot="4500"
    soc="1"; snc="3"; son="10"; snn="30"; scpu="0.045"
  else
    req="100.000"; p50=1000; p99=2000; wcpu="0.100"; pre="0.010"; tcpu="0.200"
    hop="100"; htot="1000"; hpull="200"; hptot="2000"; rp="500"; rtot="5000"
    soc="0"; snc="2"; son="0"; snn="20"; scpu="0.050"
  fi
  tline="cinv-timing round=1 arm=$arm client=$client mode=timing execution=native protocol=$protocol workload=$workload runtime=$runtime workers=$workers declared_workers=$workers connections=$conns max_connections=$max_connections m=$m_arg concurrency=$concurrency pending_limit=$pending_arg handshake=$handshake warmup_s=$warmup3 measure_s=$measure3 requests=20 wall_s=0.250 completed=20 failed=0 busy=0 req_s=$req p50_ns=$p50 p99_ns=$p99 window_cpu_s=$wcpu pre_window_cpu_s=$pre total_cpu_s=$tcpu h2_open_p50_ns=$hop h2_open_total_ns=$htot h2_pull_p50_ns=$hpull h2_pull_total_ns=$hptot run_p50_ns=$rp run_total_ns=$rtot source_open_calls=$soc source_next_calls=$snc source_open_ns=$son source_next_ns=$snn server_cpu_s=$scpu load_before=0.100 load_after=0.120 peer_port=40000 pinning=$pin_val"
  new_max_ns=$((p99 + 1000))
  new_tail="total_wall_s=0.350 max_ns=$new_max_ns sampler_kind=bounded-log-histogram sampler_buckets=514 task_count=$concurrency lane_loops=0:$concurrency"
  if [ "$row_schema" = new ]; then
    tline="${tline/ server_cpu_s=/ $new_tail server_cpu_s=}"
  fi
  case "$mutation" in
  missing-timing-row) tline="" ;;
  whitespace-lead) tline=" $tline" ;;
  whitespace-trail) tline="$tline " ;;
  whitespace-double) tline="${tline/ /  }" ;;
  malformed-token) tline="${tline/ busy=0/ busy}" ;;
  empty-value) tline="$(replace_kv "$tline" req_s "")" ;;
  duplicate-row-key) tline="$tline round=1" ;;
  unknown-row-key) tline="$tline bogus=1" ;;
  missing-row-key) tline="$(drop_kv "$tline" peer_port)" ;;
  wrong-round-row) tline="$(replace_kv "$tline" round 2)" ;;
  wrong-mode-row) tline="$(replace_kv "$tline" mode profile)" ;;
  wrong-execution-row) tline="$(replace_kv "$tline" execution interpreted)" ;;
  wrong-client-row) tline="$(replace_kv "$tline" client WRONG)" ;;
  wrong-runtime-row) tline="$(replace_kv "$tline" runtime WRONG)" ;;
  wrong-arm-row) tline="$(replace_kv "$tline" arm WRONG)" ;;
  wrong-protocol-row) tline="$(replace_kv "$tline" protocol WRONG)" ;;
  wrong-workload-row) tline="$(replace_kv "$tline" workload WRONG)" ;;
  wrong-handshake-row) tline="$(replace_kv "$tline" handshake WRONG)" ;;
  wrong-workers-row) tline="$(replace_kv "$tline" workers 999)" ;;
  wrong-declared-workers-row) tline="$(replace_kv "$tline" declared_workers 999)" ;;
  wrong-connections-row) tline="$(replace_kv "$tline" connections 999)" ;;
  wrong-maxconn-row) tline="$(replace_kv "$tline" max_connections WRONG)" ;;
  wrong-m-row) tline="$(replace_kv "$tline" m 999)" ;;
  wrong-concurrency-row) tline="$(replace_kv "$tline" concurrency 999)" ;;
  wrong-pending-row) tline="$(replace_kv "$tline" pending_limit 999)" ;;
  wrong-warmup-echo) tline="$(replace_kv "$tline" warmup_s 9.999)" ;;
  wrong-measure-echo) tline="$(replace_kv "$tline" measure_s 9.999)" ;;
  wrong-pinning-row) tline="$(replace_kv "$tline" pinning WRONG)" ;;
  requests-mismatch) tline="$(replace_kv "$tline" completed 19)" ;;
  nonzero-failed) tline="$(replace_kv "$tline" failed 1)" ;;
  nonzero-busy) tline="$(replace_kv "$tline" busy 1)" ;;
  p50-gt-p99) tline="$(replace_kv "$tline" p50_ns 999999)" ;;
  bad-three-decimal) tline="$(replace_kv "$tline" req_s 1.2)" ;;
  nonnumeric-ns) tline="$(replace_kv "$tline" p50_ns abc)" ;;
  new-timing-missing-tail) tline="$(drop_kv "$tline" total_wall_s)" ;;
  new-timing-reorder-tail) tline="${tline/ total_wall_s=0.350 max_ns=$new_max_ns/ max_ns=$new_max_ns total_wall_s=0.350}" ;;
  new-timing-unknown-tail) tline="${tline/ total_wall_s=/ bogus_tail=}" ;;
  new-timing-extra-tail) tline="$tline bogus=1" ;;
  new-timing-tail-after-trailer)
    tline="${tline/ $new_tail/}"
    tline="$tline $new_tail"
    ;;
  new-timing-bad-total-wall) tline="$(replace_kv "$tline" total_wall_s 0.5)" ;;
  new-timing-bad-sampler-kind) tline="$(replace_kv "$tline" sampler_kind array)" ;;
  new-timing-wrong-buckets) tline="$(replace_kv "$tline" sampler_buckets 513)" ;;
  new-timing-task-count-zero) tline="$(replace_kv "$tline" task_count 0)" ;;
  new-timing-malformed-lane-loops) tline="$(replace_kv "$tline" lane_loops 0-1)" ;;
  new-timing-lane-sum) tline="$(replace_kv "$tline" lane_loops 0:2)" ;;
  new-timing-max-lt-p99) tline="$(replace_kv "$tline" max_ns 1000)" ;;
  new-timing-zero-completed) tline="$(replace_kv "$tline" completed 0)" ;;
  esac
  if [ -n "$tline" ]; then
    lines+=("$tline")
    if [ "$mutation" = "duplicate-timing-row" ]; then
      lines+=("$tline")
    fi
  fi
else
  if [ "$variant" = "optimized" ]; then
    ir_total=9000; ir_per=900.0; acalls=90; air=1800; aper=20.0
    blk_calls=5; blk_ir=500
    cat_vals=(3500 1800 900 900 1900)
    cat_shares=(39.0 20.0 10.0 10.0 21.0)
  else
    ir_total=10000; ir_per=1000.0; acalls=100; air=2000; aper=20.0
    blk_calls=0; blk_ir=0
    cat_vals=(4000 2000 1000 1000 2000)
    cat_shares=(40.0 20.0 10.0 10.0 20.0)
  fi
  pline="cinv-cg profile execution=native Ir_total=$ir_total requests=$requests_arg ir_per_req=$ir_per"
  case "$mutation" in
  whitespace-lead) pline=" $pline" ;;
  whitespace-trail) pline="$pline " ;;
  whitespace-double) pline="${pline/ /  }" ;;
  malformed-token) pline="${pline/ execution=native/ execution}" ;;
  duplicate-row-key) pline="$pline execution=native" ;;
  unknown-row-key) pline="$pline bogus=1" ;;
  missing-row-key) pline="$(drop_kv "$pline" requests)" ;;
  wrong-requests-row) pline="$(replace_kv "$pline" requests WRONG)" ;;
  wrong-execution-row) pline="$(replace_kv "$pline" execution interpreted)" ;;
  nonnumeric-profile-ir) pline="$(replace_kv "$pline" Ir_total abc)" ;;
  esac
  if [ "$mutation" != "missing-profile-row" ] && [ -n "$pline" ]; then
    lines+=("$pline")
    if [ "$mutation" = "duplicate-profile-row" ]; then
      lines+=("$pline")
    fi
  fi
  aline="cinv-cg alloc calls=$acalls ir=$air ir_per_req=$aper"
  case "$mutation" in
  nonnumeric-alloc-calls) aline="$(replace_kv "$aline" calls abc)" ;;
  esac
  if [ "$mutation" != "missing-alloc-row" ]; then
    lines+=("$aline")
    if [ "$mutation" = "duplicate-alloc-row" ]; then
      lines+=("$aline")
    fi
  fi
  cat_names=(alloc system http runtime other)
  for i in 0 1 2 3 4; do
    cname="${cat_names[$i]}"
    cir="${cat_vals[$i]}"
    cshare="${cat_shares[$i]}"
    case "$mutation" in
    unknown-category-row) [ "$i" -eq 0 ] && cname="bogus" ;;
    nonnumeric-category) [ "$i" -eq 0 ] && cshare="abc" ;;
    missing-category-key) ;;
    esac
    cline="cinv-cg category $cname ir=$cir share_pct=$cshare"
    if [ "$mutation" = "missing-category-key" ] && [ "$i" -eq 0 ]; then
      cline="$(drop_kv "$cline" share_pct)"
    fi
    if [ "$mutation" = "missing-category-row" ] && [ "$i" -eq 4 ]; then
      continue
    fi
    lines+=("$cline")
    if [ "$mutation" = "duplicate-category-row" ] && [ "$i" -eq 0 ]; then
      lines+=("$cline")
    fi
  done
  bucket_names=(awaited-send-recv pinned-entry-stop-item io-ref-latch refcount-mark alloc
    body-source-reader machine-cell-join stream-dispatch h1-pool-queue driver-schedule-wait
    http-protocol runtime-other system other)
  for i in "${!bucket_names[@]}"; do
    bname="${bucket_names[$i]}"
    if [ "$variant" = "optimized" ]; then
      bucket_ir=$(((i + 1) * 90)); bucket_calls=$(((i + 1) * 1))
    else
      bucket_ir=$(((i + 1) * 100)); bucket_calls=$(((i + 1) * 1))
    fi
    case "$mutation" in
    unknown-bucket-row) [ "$i" -eq 0 ] && bname="bogus" ;;
    nonnumeric-bucket-calls) [ "$i" -eq 0 ] && bucket_calls="abc" ;;
    esac
    bline="cinv-cg bucket $bname ir=$bucket_ir calls=$bucket_calls"
    if [ "$mutation" = "missing-bucket-key" ] && [ "$i" -eq 0 ]; then
      bline="$(drop_kv "$bline" calls)"
    fi
    if [ "$mutation" = "missing-bucket-row" ] && [ "$i" -eq 13 ]; then
      continue
    fi
    lines+=("$bline")
    if [ "$mutation" = "duplicate-bucket-row" ] && [ "$i" -eq 0 ]; then
      lines+=("$bline")
    fi
  done
  bline="cinv-cg blocking-pool calls=$blk_calls ir=$blk_ir"
  if [ "$mutation" = "nonnumeric-blocking-ir" ]; then
    bline="$(replace_kv "$bline" ir abc)"
  fi
  if [ "$mutation" != "missing-blocking-row" ]; then
    lines+=("$bline")
    if [ "$mutation" = "duplicate-blocking-row" ]; then
      lines+=("$bline")
    fi
  fi
  if [ "$mutation" = "unknown-cg-kind" ]; then
    lines+=("cinv-cg bogus x=1")
  fi
fi
printf '%s\n' "${lines[@]}" >"$out_dir/rows.txt"
printf '%s\n' "${lines[@]}"
STUB_INV
  chmod +x "$path"
}

# ---------------------------------------------------------------------------
# Fixture builder
# ---------------------------------------------------------------------------

MF_ROOT=""
MF_BASE=""
MF_HEAD=""
MF_EMPTY_BASE=""
MF_LEANIN_REV=""
MF_SC_TLS_REV=""
MF_LEANIN_DEP=""

write_leanin_manifest() {
  local file="$1" leanin_rev="$2" leanin_pin="$3" sc_rev="$4" sc_pin="$5"
  cat >"$file" <<EOF
{"version":"1.3.0","packages":[
 {"name":"sc_tls","rev":"$sc_rev","inputRev":"$sc_pin"},
 {"name":"leanin","rev":"$leanin_rev","inputRev":"$leanin_pin"}
]}
EOF
}

write_std_manifest() {
  local file="$1" sc_rev="$2" sc_pin="$3"
  cat >"$file" <<EOF
{"version":"1.3.0","packages":[
 {"name":"sc_tls","rev":"$sc_rev","inputRev":"$sc_pin"}
]}
EOF
}

make_fixture() {
  local name="$1" with_artifacts="$2" alt_base_pin="$3"
  local root="$tmp_dir/fixtures/$name"
  local deps="$tmp_dir/fixtures/$name-deps"
  local leanin_dep="$deps/leanin"
  local sc_dep="$deps/sc_tls"
  rm -rf "$root" "$deps"
  mkdir -p "$root" "$deps" "$leanin_dep" "$sc_dep"
  fgit -C "$leanin_dep" init -q
  printf 'fixture leanin dependency\n' >"$leanin_dep/dep.txt"
  temp_commit "$leanin_dep" "fixture leanin dependency"
  local leanin_rev
  leanin_rev="$(fgit -C "$leanin_dep" rev-parse HEAD)"
  fgit -C "$sc_dep" init -q
  printf 'fixture sc_tls dependency\n' >"$sc_dep/dep.txt"
  temp_commit "$sc_dep" "fixture sc_tls dependency"
  local sc_rev
  sc_rev="$(fgit -C "$sc_dep" rev-parse HEAD)"

  mkdir -p "$root/bench/scripts" "$root/bench/anchor-hyper" "$root/bench/anchor-node" \
    "$root/packages/transport-leanin" "$root/packages/transport-std"
  printf 'fixture\n' >"$root/README.md"
  cat >"$root/.gitignore" <<'EOF'
packages/transport-leanin/.lake/packages/
packages/transport-std/.lake/packages/
EOF
  fgit -C "$root" init -q
  fgit -C "$root" add README.md .gitignore
  fgit -C "$root" -c user.name=client-fastpath-fixture \
    -c user.email=fixture@example.invalid -c commit.gpgsign=false commit -q -m "fixture empty base"
  MF_EMPTY_BASE="$(fgit -C "$root" rev-parse HEAD)"

  printf 'fixture lakefile\n' >"$root/lakefile.lean"
  printf '{}\n' >"$root/lake-manifest.json"
  printf 'leanprover/lean4:v4.35.0\n' >"$root/lean-toolchain"
  printf 'fixture bench lakefile\n' >"$root/bench/lakefile.lean"
  printf '[package]\nname = "anchor-hyper"\n' >"$root/bench/anchor-hyper/Cargo.toml"
  printf 'fixture leanin lakefile\n' >"$root/packages/transport-leanin/lakefile.lean"
  printf 'fixture std lakefile\n' >"$root/packages/transport-std/lakefile.lean"
  cp "$ROOT_ABS/bench/scripts/run-client-fastpath-ab.sh" \
    "$root/bench/scripts/run-client-fastpath-ab.sh"
  write_canonical_stub "$root/bench/scripts/run-client-perf.sh"
  write_investigation_stub "$root/bench/scripts/run-client-investigation.sh"
  printf 'fixture leanin perf driver\n' >"$root/bench/scripts/client-perf-leanin-driver.lean"
  printf 'fixture std perf driver\n' >"$root/bench/scripts/client-perf-std-driver.lean"
  printf '// fixture node client\n' >"$root/bench/anchor-node/client.mjs"
  printf 'fixture leanin investigation driver\n' >"$root/bench/scripts/client-investigation-leanin-driver.lean"
  printf 'fixture std investigation driver\n' >"$root/bench/scripts/client-investigation-std-driver.lean"
  printf '#!/usr/bin/env python3\n' >"$root/bench/scripts/client-callgrind-summarize.py"

  local actual_leanin_rev="$leanin_rev"
  if [ "$alt_base_pin" -eq 1 ]; then
    actual_leanin_rev="$leanin_rev"
    write_leanin_manifest "$root/packages/transport-leanin/lake-manifest.json" \
      "1111111111111111111111111111111111111111" "v0.26.1" "$sc_rev" "v0.8.0"
  else
    write_leanin_manifest "$root/packages/transport-leanin/lake-manifest.json" \
      "$actual_leanin_rev" "v0.26.1" "$sc_rev" "v0.8.0"
  fi
  write_std_manifest "$root/packages/transport-std/lake-manifest.json" "$sc_rev" "v0.8.0"

  mkdir -p "$root/packages/transport-leanin/.lake/packages" \
    "$root/packages/transport-std/.lake/packages"
  ln -s "$leanin_dep" "$root/packages/transport-leanin/.lake/packages/leanin"
  ln -s "$sc_dep" "$root/packages/transport-leanin/.lake/packages/sc_tls"
  ln -s "$sc_dep" "$root/packages/transport-std/.lake/packages/sc_tls"

  if [ "$with_artifacts" -eq 1 ]; then
    mkdir -p "$root/bench/anchor-hyper/target/release"
    make_exec "$root/bench/anchor-hyper/target/release/anchor-hyper" \
      "#!/bin/sh
echo anchor-fixture"
    mkdir -p "$root/packages/transport-leanin/.lake/build/lib/lean" \
      "$root/packages/transport-std/.lake/build/lib/lean"
    printf 'olean-leanin-fixture\n' >"$root/packages/transport-leanin/.lake/build/lib/lean/TransportLeanin.olean"
    printf 'olean-std-fixture\n' >"$root/packages/transport-std/.lake/build/lib/lean/TransportStd.olean"
    mkdir -p "$root/bench/results/client-investigation/native-build/leanin/.lake/build/bin" \
      "$root/bench/results/client-investigation/native-build/leanin/.lake/packages" \
      "$root/bench/results/client-investigation/native-build/std/.lake/build/bin" \
      "$root/bench/results/client-investigation/native-build/std/.lake/packages"
    make_exec "$root/bench/results/client-investigation/native-build/leanin/.lake/build/bin/cinv_driver" \
      "#!/bin/sh
echo cinv-driver-leanin-fixture"
    make_exec "$root/bench/results/client-investigation/native-build/std/.lake/build/bin/cinv_driver" \
      "#!/bin/sh
echo cinv-driver-std-fixture"
    printf 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n' \
      >"$root/bench/results/client-investigation/native-build/leanin/.lake/cinv-provenance"
    printf 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n' \
      >"$root/bench/results/client-investigation/native-build/std/.lake/cinv-provenance"
    ln -s "$leanin_dep" \
      "$root/bench/results/client-investigation/native-build/leanin/.lake/packages/leanin"
    ln -s "$sc_dep" \
      "$root/bench/results/client-investigation/native-build/leanin/.lake/packages/sc_tls"
    ln -s "$sc_dep" \
      "$root/bench/results/client-investigation/native-build/std/.lake/packages/sc_tls"
  fi

  if [ "$alt_base_pin" -eq 1 ]; then
    fgit -C "$root" add -A
    fgit -C "$root" -c user.name=client-fastpath-fixture \
      -c user.email=fixture@example.invalid -c commit.gpgsign=false commit -q -m "fixture base with alternate pin"
    MF_BASE="$(fgit -C "$root" rev-parse HEAD)"
    write_leanin_manifest "$root/packages/transport-leanin/lake-manifest.json" \
      "$leanin_rev" "v0.26.1" "$sc_rev" "v0.8.0"
    write_std_manifest "$root/packages/transport-std/lake-manifest.json" "$sc_rev" "v0.8.0"
    fgit -C "$root" add -A
    fgit -C "$root" -c user.name=client-fastpath-fixture \
      -c user.email=fixture@example.invalid -c commit.gpgsign=false commit -q -m "fixture optimized pin"
  else
    fgit -C "$root" add -A
    fgit -C "$root" -c user.name=client-fastpath-fixture \
      -c user.email=fixture@example.invalid -c commit.gpgsign=false commit -q -m "fixture base"
    MF_BASE="$(fgit -C "$root" rev-parse HEAD)"
    printf 'optimized marker\n' >"$root/OPTIMIZED_MARKER"
    fgit -C "$root" add OPTIMIZED_MARKER
    fgit -C "$root" -c user.name=client-fastpath-fixture \
      -c user.email=fixture@example.invalid -c commit.gpgsign=false commit -q -m "fixture optimized"
  fi
  MF_ROOT="$root"
  MF_HEAD="$(fgit -C "$root" rev-parse HEAD)"
  MF_LEANIN_REV="$leanin_rev"
  MF_SC_TLS_REV="$sc_rev"
  MF_LEANIN_DEP="$leanin_dep"
  if [ "$with_artifacts" -eq 1 ]; then
    touch "$root/bench/results/client-investigation/native-build/leanin/.lake/cinv-provenance" \
      "$root/bench/results/client-investigation/native-build/std/.lake/cinv-provenance"
  fi
  printf 'fixture sentinel\n' >"$root/packages/transport-leanin/.lake/keep.sentinel"
  printf 'fixture sentinel\n' >"$root/packages/transport-std/.lake/keep.sentinel"
}

# ---------------------------------------------------------------------------
# Output grammar checks
# ---------------------------------------------------------------------------

CFAB_META_KEYS=(timestamp host kernel arch nproc nproc_all cpu_model cpu_governor no_governor
  topology lean_version lean_commit leanin_pin leanin_rev sc_tls_pin sc_tls_rev
  git_head_base git_head_optimized mode execution native_provenance_base
  native_provenance_optimized binary_sha256_base binary_sha256_optimized pinning
  server_cpus client_cpus load_before load_after base_rev out_dir selection
  construction caveat)
CANON_METRICS=(req_s p50_ns p99_ns client_cpu_s server_cpu_s)
TIMING_METRICS=(req_s p50_ns p99_ns window_cpu_s total_cpu_s server_cpu_s run_p50_ns
  h2_open_p50_ns h2_pull_p50_ns source_open_calls source_open_ns source_next_calls
  source_next_ns)
TIMING_UNITS=(requests_per_second ns ns s s s ns ns ns calls ns calls ns)
PROFILE_CATEGORIES=(alloc system http runtime other)
PROFILE_BUCKETS=(awaited-send-recv pinned-entry-stop-item io-ref-latch refcount-mark alloc
  body-source-reader machine-cell-join stream-dispatch h1-pool-queue driver-schedule-wait
  http-protocol runtime-other system other)

meta_of() {
  local file="$1" key="$2" line
  line="$(grep -m1 "^cfab-meta $key=" "$file" 2>/dev/null || true)"
  printf '%s' "${line#"cfab-meta $key="}"
}

assert_eq() {
  local label="$1" actual="$2" expected="$3"
  if [ "$actual" != "$expected" ]; then
    log_fail "$label: got '$actual', expected '$expected'"
    return 1
  fi
  return 0
}

assert_meta_eq() {
  local label="$1" key="$2" expected="$3" actual
  actual="$(meta_of "$LAST_STDOUT" "$key")"
  assert_eq "$label meta $key" "$actual" "$expected"
}

assert_meta_contains() {
  local label="$1" key="$2" needle="$3" actual
  actual="$(meta_of "$LAST_STDOUT" "$key")"
  if [[ $actual != *"$needle"* ]]; then
    log_fail "$label: meta $key missing '$needle' (got '$actual')"
    return 1
  fi
  return 0
}

verify_output_order() {
  local label="$1" stdout="$2"
  local out_file="$tmp_dir/order-$label.txt"
  awk '
    /^cfab-meta / { if (state > 0) { print "meta row after non-meta at line " NR; exit 1 } next }
    /^cfab-event / { if (state > 1) { print "event row after pair at line " NR; exit 1 } state = 1; next }
    /^cfab-pair / { if (state < 1) { print "pair row before event at line " NR; exit 1 } state = 2; next }
    { print "unexpected stdout line " NR ": " $0; exit 1 }
  ' "$stdout" >"$out_file" 2>&1
  if [ -s "$out_file" ]; then
    log_fail "$label: stdout order/schema violation: $(head -n 1 "$out_file")"
    return 1
  fi
  return 0
}

check_meta_block() {
  local label="$1" stdout="$2" out_dir="$3" ok=1 i key prefix line value
  local -a observed=()
  mapfile -t observed < <(grep '^cfab-meta ' "$stdout")
  if [ "${#observed[@]}" -ne "${#CFAB_META_KEYS[@]}" ]; then
    log_fail "$label: expected ${#CFAB_META_KEYS[@]} cfab-meta rows, got ${#observed[@]}"
    ok=0
  fi
  for i in "${!CFAB_META_KEYS[@]}"; do
    key="${CFAB_META_KEYS[$i]}"
    prefix="cfab-meta $key="
    line="${observed[$i]:-}"
    if [[ $line != "$prefix"* ]]; then
      log_fail "$label: cfab-meta row $((i + 1)) should start with '$prefix', got '$line'"
      ok=0
      continue
    fi
    value="${line#"$prefix"}"
    if [ -z "$value" ]; then
      log_fail "$label: cfab-meta $key has empty value"
      ok=0
    fi
  done
  if [ ! -f "$out_dir/metadata.txt" ]; then
    log_fail "$label: metadata.txt missing under $out_dir"
    return 1
  fi
  printf '%s\n' "${observed[@]}" >"$tmp_dir/meta-stdout-$label"
  head -n "${#CFAB_META_KEYS[@]}" "$out_dir/metadata.txt" >"$tmp_dir/meta-head-$label"
  if ! cmp -s "$tmp_dir/meta-stdout-$label" "$tmp_dir/meta-head-$label"; then
    log_fail "$label: metadata.txt leading meta block does not match stdout cfab-meta rows"
    ok=0
  fi
  for line in '# raw topology' '# toolchain' '# events'; do
    if ! grep -Fxq -- "$line" "$out_dir/metadata.txt"; then
      log_fail "$label: metadata.txt missing section '$line'"
      ok=0
    fi
  done
  if [ "${#observed[@]}" -gt 0 ]; then
    if [ "$(head -n 1 "$stdout")" != "${observed[0]}" ]; then
      log_fail "$label: stdout does not start with cfab-meta block"
      ok=0
    fi
  fi
  return $((1 - ok))
}

check_event_block() {
  local label="$1" stdout="$2" out_dir="$3" mode="$4" rounds="$5" no_build="$6"
  local -a expected=()
  local seq=0 r variant name line
  local -a order=()
  add_event() {
    seq=$((seq + 1))
    expected+=("cfab-event seq=$seq name=$1 variant=$2 round=$3")
  }
  add_event archive_extracted both 0
  add_event deps_validated both 0
  if [ "$no_build" = 1 ]; then
    add_event build_skipped base 0
    add_event build_skipped optimized 0
  else
    add_event build_start base 0
    add_event build_done base 0
    add_event build_start optimized 0
    add_event build_done optimized 0
  fi
  for ((r = 1; r <= rounds; r++)); do
    if [ $((r % 2)) -eq 1 ]; then order=(base optimized); else order=(optimized base); fi
    for variant in "${order[@]}"; do
      add_event run_start "$variant" "$r"
      add_event run_done "$variant" "$r"
    done
    add_event pairs_emitted both "$r"
  done
  local -a observed=()
  mapfile -t observed < <(grep '^cfab-event ' "$stdout")
  if [ "${#observed[@]}" -ne "${#expected[@]}" ]; then
    log_fail "$label: expected ${#expected[@]} cfab-event rows, got ${#observed[@]}"
    return 1
  fi
  for r in "${!expected[@]}"; do
    if [ "${observed[$r]}" != "${expected[$r]}" ]; then
      log_fail "$label: cfab-event row $((r + 1)) got '${observed[$r]}', expected '${expected[$r]}'"
      return 1
    fi
  done
  mapfile -t observed < <(awk 'f { print } $0 == "# events" { f = 1 }' "$out_dir/metadata.txt" |
    grep '^cfab-event ')
  if [ "${#observed[@]}" -ne "${#expected[@]}" ]; then
    log_fail "$label: metadata.txt events section has ${#observed[@]} rows, expected ${#expected[@]}"
    return 1
  fi
  for r in "${!expected[@]}"; do
    if [ "${observed[$r]}" != "${expected[$r]}" ]; then
      log_fail "$label: metadata.txt event row $((r + 1)) mismatch"
      return 1
    fi
  done
  return 0
}

unit_for_metric() {
  local mode="$1" metric="$2"
  case "$mode" in
  canonical)
    case "$metric" in
    req_s) printf '%s' requests_per_second ;;
    p50_ns | p99_ns) printf '%s' ns ;;
    client_cpu_s | server_cpu_s) printf '%s' s ;;
    *) return 1 ;;
    esac
    ;;
  timing)
    local i
    for i in "${!TIMING_METRICS[@]}"; do
      if [ "${TIMING_METRICS[$i]}" = "$metric" ]; then
        printf '%s' "${TIMING_UNITS[$i]}"
        return 0
      fi
    done
    return 1
    ;;
  profile)
    case "$metric" in
    Ir_total | alloc_ir | blocking_pool_ir) printf '%s' instructions ;;
    ir_per_req | alloc_ir_per_req) printf '%s' instructions_per_request ;;
    alloc_calls | blocking_pool_calls) printf '%s' calls ;;
    category_*_ir) printf '%s' instructions ;;
    bucket_*_ir) printf '%s' instructions ;;
    bucket_*_calls) printf '%s' calls ;;
    *) return 1 ;;
    esac
    ;;
  *) return 1 ;;
  esac
}

validate_pairs_common() {
  local label="$1" mode="$2" stdout="$3" ok=1
  local -a raw=() t
  local idx=0 line joined round variant metric unit base opt ratio construction
  local prefix expected_unit expected_construction expected_ratio idkey j
  local -a idkeys=()
  mapfile -t raw < <(grep '^cfab-pair ' "$stdout")
  PAIR_LINES=("${raw[@]}")
  case "$mode" in
  canonical)
    idkeys=(arm client runtime protocol workload workers clients connections max_connections
      m concurrency pending_limit handshake)
    prefix="cperf"
    ;;
  timing)
    idkeys=(arm client runtime protocol workload workers clients connections max_connections
      m concurrency pending_limit handshake execution)
    prefix="cinv_timing"
    ;;
  profile)
    idkeys=(arm client runtime protocol workload workers clients connections max_connections
      m concurrency pending_limit handshake requests warmup_requests execution)
    prefix="cinv_cg"
    ;;
  esac
  for line in "${raw[@]}"; do
    idx=$((idx + 1))
    read -r -a t <<<"$line"
    joined="${t[*]}"
    if [ "$line" != "$joined" ]; then
      log_fail "$label pair $idx: leading, trailing or repeated whitespace"
      ok=0
      continue
    fi
    if [ "${t[0]:-}" != "cfab-pair" ]; then
      log_fail "$label pair $idx: does not start with cfab-pair"
      ok=0
      continue
    fi
    if [ "${#t[@]}" -ne $((10 + ${#idkeys[@]})) ]; then
      log_fail "$label pair $idx: expected $((${#idkeys[@]} + 10)) tokens, got ${#t[@]}"
      ok=0
      continue
    fi
    if [[ ${t[1]:-} != round=* ]]; then
      log_fail "$label pair $idx: missing round token"
      ok=0
      continue
    fi
    round="${t[1]#round=}"
    [[ $round =~ ^[1-9][0-9]*$ ]] || {
      log_fail "$label pair $idx: invalid round '$round'"
      ok=0
    }
    if [ "${t[2]:-}" != "mode=$mode" ]; then
      log_fail "$label pair $idx: mode token '${t[2]:-}' expected mode=$mode"
      ok=0
    fi
    if [[ ${t[3]:-} != variant=* ]] || [ -z "${t[3]#variant=}" ]; then
      log_fail "$label pair $idx: missing or empty variant token"
      ok=0
    fi
    variant="${t[3]#variant=}"
    if [[ ${t[4]:-} != metric=* ]]; then
      log_fail "$label pair $idx: missing metric token"
      ok=0
      continue
    fi
    metric="${t[4]#metric=}"
    if [[ ${t[5]:-} != unit=* ]]; then
      log_fail "$label pair $idx: missing unit token"
      ok=0
      continue
    fi
    unit="${t[5]#unit=}"
    if [[ ${t[6]:-} != base=* ]]; then
      log_fail "$label pair $idx: missing base token"
      ok=0
      continue
    fi
    base="${t[6]#base=}"
    if [[ ${t[7]:-} != optimized=* ]]; then
      log_fail "$label pair $idx: missing optimized token"
      ok=0
      continue
    fi
    opt="${t[7]#optimized=}"
    if [[ ${t[8]:-} != ratio_opt_over_base=* ]]; then
      log_fail "$label pair $idx: missing ratio token"
      ok=0
      continue
    fi
    ratio="${t[8]#ratio_opt_over_base=}"
    if [[ ${t[9]:-} != construction=* ]]; then
      log_fail "$label pair $idx: missing construction token"
      ok=0
      continue
    fi
    construction="${t[9]#construction=}"
    if ! [[ $base =~ ^[0-9]+([.][0-9]+)?$ ]]; then
      log_fail "$label pair $idx: malformed base value '$base'"
      ok=0
      continue
    fi
    if ! [[ $opt =~ ^[0-9]+([.][0-9]+)?$ ]]; then
      log_fail "$label pair $idx: malformed optimized value '$opt'"
      ok=0
      continue
    fi
    expected_ratio="$(awk -v b="$base" -v o="$opt" 'BEGIN {
      if ((b + 0) == 0) { print "na"; exit }
      printf "%.4f\n", (o + 0) / (b + 0)
    }')"
    if [ "$ratio" != "$expected_ratio" ]; then
      log_fail "$label pair $idx: ratio '$ratio' does not match optimized/base expected '$expected_ratio' (base=$base optimized=$opt)"
      ok=0
    fi
    if ! [[ $ratio =~ ^([0-9]+\.[0-9]{4}|na)$ ]]; then
      log_fail "$label pair $idx: malformed ratio '$ratio'"
      ok=0
    fi
    if ! expected_unit="$(unit_for_metric "$mode" "$metric")"; then
      log_fail "$label pair $idx: unknown metric '$metric'"
      ok=0
    elif [ "$unit" != "$expected_unit" ]; then
      log_fail "$label pair $idx: metric $metric unit '$unit' expected '$expected_unit'"
      ok=0
    fi
    expected_construction="${prefix}_${metric}_base_archive_vs_worktree"
    if [ "$construction" != "$expected_construction" ]; then
      log_fail "$label pair $idx: construction '$construction' expected '$expected_construction'"
      ok=0
    fi
    for j in "${!idkeys[@]}"; do
      idkey="${idkeys[$j]}"
      if [[ ${t[$((10 + j))]:-} != "$idkey="* ]] || [ -z "${t[$((10 + j))]#"$idkey="}" ]; then
        log_fail "$label pair $idx: identity token $((10 + j + 1)) expected $idkey=<value>, got '${t[$((10 + j))]:-}'"
        ok=0
      fi
    done
  done
  return $((1 - ok))
}

pair_value_at() {
  local line="$1" index="$2"
  local -a t
  read -r -a t <<<"$line"
  printf '%s' "${t[$index]#*=}"
}

pair_identity() {
  local line="$1"
  local -a t
  read -r -a t <<<"$line"
  printf '%s' "${t[*]:10}"
}

check_run_artifacts() {
  local label="$1" out_dir="$2" mode="$3" rounds="$4" no_build="$5" ok=1
  local r variant logdir rawdir
  logdir="$out_dir/logs"
  rawdir="$out_dir/raw/$mode"
  if [ "$no_build" = 1 ]; then
    for variant in base optimized; do
      for logdir in anchor leanin std; do
        if [ -e "$out_dir/logs/build-$variant-$logdir.log" ]; then
          log_fail "$label: --no-build created build log build-$variant-$logdir.log"
          ok=0
        fi
      done
    done
  else
    for variant in base optimized; do
      for logdir in anchor leanin std; do
        if [ ! -s "$out_dir/logs/build-$variant-$logdir.log" ]; then
          log_fail "$label: missing or empty build log logs/build-$variant-$logdir.log"
          ok=0
        fi
      done
    done
  fi
  for ((r = 1; r <= rounds; r++)); do
    for variant in base optimized; do
      if [ ! -f "$out_dir/logs/${mode}-r${r}-${variant}.out" ]; then
        log_fail "$label: missing subprocess stdout log logs/${mode}-r${r}-${variant}.out"
        ok=0
      fi
      if [ ! -f "$out_dir/logs/${mode}-r${r}-${variant}.err" ]; then
        log_fail "$label: missing subprocess stderr log logs/${mode}-r${r}-${variant}.err"
        ok=0
      fi
      if [ ! -d "$rawdir/r${r}/${variant}" ]; then
        log_fail "$label: missing raw directory raw/$mode/r${r}/${variant}"
        ok=0
      else
        if [ ! -f "$rawdir/r${r}/${variant}/argv.txt" ]; then
          log_fail "$label: missing stub argv.txt under raw/$mode/r${r}/${variant}"
          ok=0
        fi
        if [ ! -f "$rawdir/r${r}/${variant}/rows.txt" ]; then
          log_fail "$label: missing stub rows.txt under raw/$mode/r${r}/${variant}"
          ok=0
        fi
      fi
    done
  done
  return $((1 - ok))
}

check_argv_file() {
  local label="$1" file="$2"
  shift 2
  local expected_file="$tmp_dir/argv-expected-$label"
  printf '%s\n' "$@" >"$expected_file"
  if [ ! -f "$file" ]; then
    log_fail "$label: argv file missing: $file"
    return 1
  fi
  if ! cmp -s "$expected_file" "$file"; then
    log_fail "$label: subprocess argv mismatch in $file"
    diff -u "$expected_file" "$file" >&2 2>/dev/null || true
    return 1
  fi
  return 0
}

check_has_ratio_na_and_numeric() {
  local label="$1" stdout="$2"
  if ! grep -q 'ratio_opt_over_base=na ' "$stdout"; then
    log_fail "$label: expected at least one zero-base pair with ratio na"
    return 1
  fi
  if ! grep -Eq 'ratio_opt_over_base=[0-9]+\.[0-9]{4} ' "$stdout"; then
    log_fail "$label: expected at least one numeric optimized/base ratio"
    return 1
  fi
  return 0
}

check_sentinel_untouched() {
  local label="$1" root="$2" ok=1 path
  for path in "$root/packages/transport-leanin/.lake/keep.sentinel" \
    "$root/packages/transport-std/.lake/keep.sentinel"; do
    if [ ! -f "$path" ] || [ "$(cat "$path")" != "fixture sentinel" ]; then
      log_fail "$label: shared package .lake sentinel changed or missing: $path"
      ok=0
    fi
  done
  return $((1 - ok))
}

check_positive_common() {
  local label="$1" out_dir="$2" mode="$3" rounds="$4" no_build="$5"
  local ok=1
  if [ "$LAST_RC" -ne 0 ]; then
    log_fail "$label: exited $LAST_RC, expected 0 (stderr: $(head -n 3 "$LAST_STDERR" | tr '\n' ' '))"
    return 1
  fi
  if [ ! -d "$out_dir" ]; then
    log_fail "$label: --out directory missing: $out_dir"
    return 1
  fi
  verify_output_order "$label" "$LAST_STDOUT" "$LAST_STDOUT.order" || ok=0
  check_meta_block "$label" "$LAST_STDOUT" "$out_dir" || ok=0
  check_event_block "$label" "$LAST_STDOUT" "$out_dir" "$mode" "$rounds" "$no_build" || ok=0
  validate_pairs_common "$label" "$mode" "$LAST_STDOUT" || ok=0
  check_run_artifacts "$label" "$out_dir" "$mode" "$rounds" "$no_build" || ok=0
  check_tmpdir_clean "$label" || ok=0
  return $((1 - ok))
}

# ---------------------------------------------------------------------------
# Fixture positive checks
# ---------------------------------------------------------------------------

canonical_expected_values() {
  # sets ROW_IDENTITY and ROW_VARIANT for arm and workload
  local arm="$1" wl="$2" workers client runtime proto clients conns mc mval conc pl hs
  case "$arm" in
  lean-client-n1) workers=1 ;;
  lean-client-n2) workers=2 ;;
  lean-client-n4) workers=4 ;;
  lean-client-n8) workers=8 ;;
  hyper-h1-multi | hyper-h2-multi) workers=4 ;;
  *) workers=1 ;;
  esac
  case "$arm" in
  std-standalone)
    client="std"
    runtime="std"
    ;;
  lean-*)
    client="leanin"
    runtime="leanin"
    ;;
  hyper-*)
    client="hyper"
    runtime="multi"
    ;;
  node-*)
    client="node"
    runtime="single"
    ;;
  *)
    client="single"
    runtime="single"
    ;;
  esac
  case "$arm" in
  hyper-h2-single | hyper-h2-multi | node-h2) proto="h2" ;;
  hyper-h1-single | hyper-h1-multi | node-h1) proto="h1" ;;
  lean-*)
    case "$wl" in
    streaming | duplex | subscription | backpressure) proto="h2" ;;
    *) proto="h1" ;;
    esac
    ;;
  *) proto="h1" ;;
  esac
  clients=1
  [ "$arm" = "lean-originpool" ] && clients=2
  conns="$workers"
  mc="default"
  mval=1
  [ "$proto" = "h2" ] && mval=8
  conc=1
  pl=64
  hs="none"
  [ "$wl" = "handshake" ] && hs="cold"
  ROW_IDENTITY="arm=$arm client=$client runtime=$runtime protocol=$proto workload=$wl workers=$workers clients=$clients connections=$conns max_connections=$mc m=$mval concurrency=$conc pending_limit=$pl handshake=$hs"
  ROW_VARIANT="$arm/$proto/$wl/mc$mc/m$mval/c$conc/$hs"
}

check_canonical_positive() {
  local label="$1" out_dir="$2" rounds="$3" no_build="$4" fixture="$5"
  local base="$6" head="$7" ok=1
  local arms_eff="lean-client-n1,std-standalone,hyper-h1-multi"
  local wl_eff="bodyless,backpressure"
  local -a arm_list wl_list ident_list variant_list
  local arm wl i line r metric ident variant exp_round within row_idx metric_idx
  local -a metrics=("${CANON_METRICS[@]}")
  check_positive_common "$label" "$out_dir" canonical "$rounds" "$no_build" || ok=0
  assert_meta_eq "$label" mode canonical || ok=0
  assert_meta_eq "$label" execution interpreted || ok=0
  assert_meta_eq "$label" git_head_base "$base" || ok=0
  assert_meta_eq "$label" git_head_optimized "$head" || ok=0
  assert_meta_eq "$label" base_rev "$base" || ok=0
  assert_meta_eq "$label" out_dir "$out_dir" || ok=0
  assert_meta_eq "$label" leanin_pin v0.26.1 || ok=0
  assert_meta_eq "$label" leanin_rev "$POS_LEANIN_REV" || ok=0
  assert_meta_eq "$label" sc_tls_pin v0.8.0 || ok=0
  assert_meta_eq "$label" sc_tls_rev "$POS_SC_TLS_REV" || ok=0
  assert_meta_contains "$label" selection "mode=canonical;arms=$arms_eff;workloads=$wl_eff;rounds=$rounds" || ok=0
  assert_meta_contains "$label" selection "no_build=$no_build;" || ok=0
  assert_meta_contains "$label" construction "ratio=optimized_over_base" || ok=0
  assert_meta_contains "$label" caveat "#211" || ok=0
  if [ "$no_build" = 1 ]; then
    assert_meta_eq "$label" native_provenance_base none || ok=0
    assert_meta_eq "$label" native_provenance_optimized none || ok=0
  fi
  local sha
  sha="$(meta_of "$LAST_STDOUT" binary_sha256_optimized)"
  [[ $sha =~ ^[0-9a-f]{64}$ ]] || {
    log_fail "$label: binary_sha256_optimized not 64-hex: '$sha'"
    ok=0
  }
  local actual_sha
  actual_sha="$(sha256sum "$fixture/bench/anchor-hyper/target/release/anchor-hyper" | awk '{print $1}')"
  assert_eq "$label optimized anchor sha" "$sha" "$actual_sha" || ok=0
  local base_sha
  base_sha="$(meta_of "$LAST_STDOUT" binary_sha256_base)"
  [[ $base_sha =~ ^[0-9a-f]{64}$ ]] || {
    log_fail "$label: binary_sha256_base not 64-hex"
    ok=0
  }

  IFS=',' read -r -a arm_list <<<"$arms_eff"
  IFS=',' read -r -a wl_list <<<"$wl_eff"
  ident_list=()
  variant_list=()
  for arm in "${arm_list[@]}"; do
    for wl in "${wl_list[@]}"; do
      canonical_expected_values "$arm" "$wl"
      ident_list+=("$ROW_IDENTITY")
      variant_list+=("$ROW_VARIANT")
    done
  done
  local expected_pair_count=$((${#ident_list[@]} * ${#metrics[@]} * rounds))
  if [ "${#PAIR_LINES[@]}" -ne "$expected_pair_count" ]; then
    log_fail "$label: expected $expected_pair_count cfab-pair rows, got ${#PAIR_LINES[@]}"
    ok=0
  fi
  i=0
  for line in "${PAIR_LINES[@]}"; do
    exp_round=$((i / (${#ident_list[@]} * ${#metrics[@]}) + 1))
    within=$((i % (${#ident_list[@]} * ${#metrics[@]})))
    row_idx=$((within / ${#metrics[@]}))
    metric_idx=$((within % ${#metrics[@]}))
    r="$(pair_value_at "$line" 1)"
    variant="$(pair_value_at "$line" 3)"
    metric="$(pair_value_at "$line" 4)"
    ident="$(pair_identity "$line")"
    assert_eq "$label pair $((i + 1)) round" "$r" "$exp_round" || ok=0
    assert_eq "$label pair $((i + 1)) variant" "$variant" "${variant_list[$row_idx]}" || ok=0
    assert_eq "$label pair $((i + 1)) metric" "$metric" "${metrics[$metric_idx]}" || ok=0
    assert_eq "$label pair $((i + 1)) identity" "$ident" "${ident_list[$row_idx]}" || ok=0
    i=$((i + 1))
  done
  check_has_ratio_na_and_numeric "$label" "$LAST_STDOUT" || ok=0
  # raw cperf rows, suffix rows and headroom rows stay out of paired output
  local variant_loop log_file cperf_count headroom_count suffix_count
  for ((r = 1; r <= rounds; r++)); do
    for variant_loop in base optimized; do
      log_file="$out_dir/logs/canonical-r${r}-${variant_loop}.out"
      cperf_count="$(grep -c '^cperf ' "$log_file" || true)"
      headroom_count="$(grep -c '^cperf-headroom ' "$log_file" || true)"
      suffix_count="$(grep -c 'backpressure_prefix_bytes=98304 backpressure_cancel=true' "$log_file" || true)"
      if [ "$cperf_count" -ne "${#ident_list[@]}" ]; then
        log_fail "$label: raw canonical log r$r $variant_loop has $cperf_count cperf rows, expected ${#ident_list[@]}"
        ok=0
      fi
      if [ "$headroom_count" -ne 2 ]; then
        log_fail "$label: raw canonical log r$r $variant_loop has $headroom_count cperf-headroom rows, expected 2"
        ok=0
      fi
      if [ "$suffix_count" -ne 1 ]; then
        log_fail "$label: raw canonical log r$r $variant_loop has $suffix_count backpressure suffix rows, expected 1"
        ok=0
      fi
    done
  done
  if grep -q 'source_arm=' "$LAST_STDOUT"; then
    log_fail "$label: cperf-headroom row leaked into paired stdout"
    ok=0
  fi
  if grep -q 'backpressure_prefix_bytes' "$LAST_STDOUT"; then
    log_fail "$label: backpressure suffix row leaked into paired stdout"
    ok=0
  fi
  # exact subprocess argv
  local raw_dir
  for ((r = 1; r <= rounds; r++)); do
    for variant_loop in base optimized; do
      raw_dir="$out_dir/raw/canonical/r${r}/${variant_loop}"
      check_argv_file "$label-r${r}-${variant_loop}" "$raw_dir/argv.txt" \
        bench/scripts/run-client-perf.sh --rounds 1 --warmup-seconds 0.2 \
        --measure-seconds 0.5 --out "$raw_dir" --arms "$arms_eff" --workloads "$wl_eff" || ok=0
    done
  done
  return $((1 - ok))
}

check_canonical_raw_log_schema() {
  local label="$1" log_file="$2" schema_kind="$3"
  local -a core_keys=(round arm client runtime protocol workload workers clients
    connections max_connections m concurrency pending_limit handshake warmup_s measure_s
    wall_s completed failed busy req_s p50_ns p99_ns client_cpu_s server_cpu_s
    load_before load_after peer_port)
  local -a tail_keys=(total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s
    client_process_model client_role server_construction server_cpu_construction
    match_class matched_against diagnostic_reason cpu_construction)
  local -a suffix_keys=(backpressure_prefix_bytes backpressure_cancel)
  local line prefix_count=0
  local -a lines=()
  mapfile -t lines <"$log_file" || {
    log_fail "$label: could not read raw log $log_file"
    return 1
  }
  for line in "${lines[@]}"; do
    case "$line" in
    cperf\ *)
      prefix_count=$((prefix_count + 1))
      local -a toks=()
      read -r -a toks <<<"$line"
      local -a expected=("${core_keys[@]}")
      if [ "$schema_kind" = new ]; then
        expected+=("${tail_keys[@]}")
        local nkeys=$((${#toks[@]} - 1))
        if [ "$nkeys" -eq 42 ]; then
          expected+=("${suffix_keys[@]}")
        elif [ "$nkeys" -ne 40 ]; then
          log_fail "$label: new cperf row has $nkeys key tokens, expected 40 or 42"
        fi
      else
        local nkeys=$((${#toks[@]} - 1))
        if [ "$nkeys" -eq 30 ]; then
          expected+=("${suffix_keys[@]}")
        elif [ "$nkeys" -ne 28 ]; then
          log_fail "$label: legacy cperf row has $nkeys key tokens, expected 28 or 30"
        fi
      fi
      if [ "${#toks[@]}" -ne "$((${#expected[@]} + 1))" ]; then
        log_fail "$label: cperf row token count ${#toks[@]} does not match expected $((${#expected[@]} + 1))"
        continue
      fi
      local i key
      for ((i = 0; i < ${#expected[@]}; i++)); do
        key="${expected[$i]}"
        if [[ ${toks[$((i + 1))]} != "$key="* ]]; then
          log_fail "$label: cperf token $((i + 2)) expected $key=<value>, got ${toks[$((i + 1))]}"
          break
        fi
      done
      ;;
    cperf-headroom\ *)
      local -a htoks=()
      read -r -a htoks <<<"$line"
      local -a hexpected=("${core_keys[@]}")
      if [ "$schema_kind" = new ]; then hexpected+=("${tail_keys[@]}"); fi
      hexpected+=(source_arm)
      if [ "${#htoks[@]}" -ne "$((${#hexpected[@]} + 1))" ]; then
        log_fail "$label: headroom row has ${#htoks[@]} tokens, expected $((${#hexpected[@]} + 1))"
        continue
      fi
      local hi hkey
      for ((hi = 0; hi < ${#hexpected[@]}; hi++)); do
        hkey="${hexpected[$hi]}"
        if [[ ${htoks[$((hi + 1))]} != "$hkey="* ]]; then
          log_fail "$label: headroom token $((hi + 2)) expected $hkey=<value>, got ${htoks[$((hi + 1))]}"
          break
        fi
      done
      ;;
    esac
  done
  if [ "$prefix_count" -eq 0 ]; then
    log_fail "$label: no raw cperf rows found in $log_file"
    return 1
  fi
  return 0
}

check_timing_raw_log_schema() {
  local label="$1" log_file="$2" schema_kind="$3"
  local -a core_keys=(round arm client mode execution protocol workload runtime workers
    declared_workers connections max_connections m concurrency pending_limit handshake
    warmup_s measure_s requests wall_s completed failed busy req_s p50_ns p99_ns
    window_cpu_s pre_window_cpu_s total_cpu_s h2_open_p50_ns h2_open_total_ns
    h2_pull_p50_ns h2_pull_total_ns run_p50_ns run_total_ns source_open_calls
    source_next_calls source_open_ns source_next_ns)
  local -a tail_keys=(total_wall_s max_ns sampler_kind sampler_buckets task_count lane_loops)
  local -a trailer_keys=(server_cpu_s load_before load_after peer_port pinning)
  local -a expected=("${core_keys[@]}")
  if [ "$schema_kind" = new ]; then expected+=("${tail_keys[@]}"); fi
  expected+=("${trailer_keys[@]}")
  local line count=0
  local -a lines=()
  mapfile -t lines <"$log_file" || {
    log_fail "$label: could not read raw log $log_file"
    return 1
  }
  for line in "${lines[@]}"; do
    case "$line" in
    cinv-timing\ *)
      count=$((count + 1))
      local -a toks=()
      read -r -a toks <<<"$line"
      if [ "${#toks[@]}" -ne "$((${#expected[@]} + 1))" ]; then
        log_fail "$label: cinv-timing row has ${#toks[@]} tokens, expected $((${#expected[@]} + 1))"
        continue
      fi
      local i key
      for ((i = 0; i < ${#expected[@]}; i++)); do
        key="${expected[$i]}"
        if [[ ${toks[$((i + 1))]} != "$key="* ]]; then
          log_fail "$label: cinv-timing token $((i + 2)) expected $key=<value>, got ${toks[$((i + 1))]}"
          break
        fi
      done
      ;;
    esac
  done
  if [ "$count" -ne 1 ]; then
    log_fail "$label: expected 1 raw cinv-timing row in $log_file, got $count"
    return 1
  fi
  return 0
}

timing_expect_values() {
  local arm="$1" proto="$2" wl="$3" hs="$4" conc="$5" mc="$6" mval="$7" pl="$8"
  local workers client runtime conns mc_eff
  case "$arm" in
  lean-client-n1) workers=1 ;;
  lean-client-n2) workers=2 ;;
  lean-client-n4) workers=4 ;;
  lean-client-n8) workers=8 ;;
  *) workers=1 ;;
  esac
  if [ "$arm" = "std-standalone" ]; then
    client="std"
    runtime="std"
  else
    client="leanin"
    runtime="leanin"
  fi
  mc_eff=1
  [ "$mc" != "default" ] && mc_eff="$mc"
  if [ "$proto" = "h1" ] || [ "$arm" = "std-standalone" ]; then
    case "$arm" in
    lean-standalone | lean-originpool | std-standalone) conns="$mc_eff" ;;
    *) conns=$((workers * mc_eff)) ;;
    esac
  else
    case "$arm" in
    lean-standalone | lean-originpool) conns=1 ;;
    *) conns="$workers" ;;
    esac
  fi
  [ "$arm" = "std-standalone" ] && conns=1
  base_identity="arm=$arm client=$client runtime=$runtime protocol=$proto workload=$wl workers=$workers clients=1 connections=$conns max_connections=$mc m=$mval concurrency=$conc pending_limit=$pl handshake=$hs execution=native"
  base_variant="$arm/$proto/$wl/$hs/c$conc/mc$mc/m$mval"
}

check_timing_sequence() {
  local label="$1" out_dir="$2" rounds="$3" expected_identity="$4" expected_variant="$5"
  local i line r variant metric ident exp_round metric_idx ok=1
  local metrics=("${TIMING_METRICS[@]}")
  local expected_count=$((${#metrics[@]} * rounds))
  if [ "${#PAIR_LINES[@]}" -ne "$expected_count" ]; then
    log_fail "$label: expected $expected_count timing pair rows, got ${#PAIR_LINES[@]}"
    return 1
  fi
  i=0
  for line in "${PAIR_LINES[@]}"; do
    exp_round=$((i / ${#metrics[@]} + 1))
    metric_idx=$((i % ${#metrics[@]}))
    r="$(pair_value_at "$line" 1)"
    variant="$(pair_value_at "$line" 3)"
    metric="$(pair_value_at "$line" 4)"
    ident="$(pair_identity "$line")"
    assert_eq "$label pair $((i + 1)) round" "$r" "$exp_round" || ok=0
    assert_eq "$label pair $((i + 1)) variant" "$variant" "$expected_variant" || ok=0
    assert_eq "$label pair $((i + 1)) metric" "$metric" "${metrics[$metric_idx]}" || ok=0
    assert_eq "$label pair $((i + 1)) identity" "$ident" "$expected_identity" || ok=0
    i=$((i + 1))
  done
  return $((1 - ok))
}

profile_expected_metrics() {
  local cname bname
  PROFILE_METRICS_ORDER=()
  PROFILE_METRICS_ORDER=(Ir_total ir_per_req alloc_calls alloc_ir alloc_ir_per_req
    blocking_pool_calls blocking_pool_ir)
  for cname in "${PROFILE_CATEGORIES[@]}"; do
    PROFILE_METRICS_ORDER+=("category_${cname}_ir")
  done
  for bname in "${PROFILE_BUCKETS[@]}"; do
    PROFILE_METRICS_ORDER+=("bucket_${bname}_ir" "bucket_${bname}_calls")
  done
}

check_profile_sequence() {
  local label="$1" expected_identity="$2" expected_variant="$3" rounds="$4"
  local i line r variant metric ident exp_round metric_idx ok=1
  local -a metrics=()
  profile_expected_metrics
  metrics=("${PROFILE_METRICS_ORDER[@]}")
  local expected_count=$((${#metrics[@]} * rounds))
  if [ "${#PAIR_LINES[@]}" -ne "$expected_count" ]; then
    log_fail "$label: expected $expected_count profile pair rows, got ${#PAIR_LINES[@]}"
    return 1
  fi
  i=0
  for line in "${PAIR_LINES[@]}"; do
    exp_round=$((i / ${#metrics[@]} + 1))
    metric_idx=$((i % ${#metrics[@]}))
    r="$(pair_value_at "$line" 1)"
    variant="$(pair_value_at "$line" 3)"
    metric="$(pair_value_at "$line" 4)"
    ident="$(pair_identity "$line")"
    assert_eq "$label pair $((i + 1)) round" "$r" "$exp_round" || ok=0
    assert_eq "$label pair $((i + 1)) variant" "$variant" "$expected_variant" || ok=0
    assert_eq "$label pair $((i + 1)) metric" "$metric" "${metrics[$metric_idx]}" || ok=0
    assert_eq "$label pair $((i + 1)) identity" "$ident" "$expected_identity" || ok=0
    i=$((i + 1))
  done
  return $((1 - ok))
}

# ---------------------------------------------------------------------------
# Phase 0: tools and repository prerequisites
# ---------------------------------------------------------------------------

setup_tools_bin

# ---------------------------------------------------------------------------
# Phase 1: help and no side effects
# ---------------------------------------------------------------------------

before="$fail"
for label in help help-h help-mode help-sub; do
  case "$label" in
  help) args=(--help) ;;
  help-h) args=(-h) ;;
  help-mode) args=(--mode timing --help) ;;
  help-sub) args=(profile --help) ;;
  esac
  out="$tmp_dir/out-$label"
  run_real "$label" 20 "$TOOLS_BIN" "${args[@]}" --out "$out"
  if [ "$LAST_RC" -ne 0 ]; then
    log_fail "$label: --help exited $LAST_RC, expected 0"
  fi
  for needle in "usage: bash bench/scripts/run-client-fastpath-ab.sh <canonical|timing|profile>" \
    "canonical|timing|profile" "lean-client-n1" "hyper-h2-multi" "backpressure" \
    "--base-rev" "--out" "--rounds" "--no-build" "--arms" "--workloads" \
    "--warmup-seconds" "--measure-seconds" "--arm ARM" "--protocol <h1|h2>" \
    "--handshake <cold|reuse>" "--concurrency N" "--max-connections" "--m N" \
    "--clients N" "--pending-limit N" "--requests N" "--warmup-requests N" \
    "cfab-meta" "cfab-event" "cfab-pair" "ratio_opt_over_base=optimized/base" \
    "na when base is 0" "FAIL callgrind-tooling-unavailable"; do
    if ! grep -Fq -- "$needle" "$LAST_STDOUT"; then
      log_fail "$label: help output missing '$needle'"
    fi
  done
  if [ -s "$LAST_STDERR" ]; then
    log_fail "$label: help wrote stderr: $(head -n 1 "$LAST_STDERR")"
  fi
  check_no_cfab_rows "$label" || true
  check_out_absent "$label" "$out" || true
  check_tmpdir_clean "$label" || true
done
phase_clean "$before" "help: --help/-h/--mode --help/subcommand --help exit 0 with modes/arms/workloads/options/schema and no --out/temp/build side effects"

# ---------------------------------------------------------------------------
# Phase 2: validation and selection refusals on the real script
# ---------------------------------------------------------------------------

before="$fail"

run_real "refuse-noargs" 20 "$TOOLS_BIN"
check_refusal "refuse-noargs" "expected mode canonical|timing|profile" "" || true

run_real "refuse-unknown-subcommand" 20 "$TOOLS_BIN" bogus --out "$tmp_dir/out-refuse-unknown-subcommand"
check_refusal "refuse-unknown-subcommand" "expected mode canonical|timing|profile, got 'bogus'" "$tmp_dir/out-refuse-unknown-subcommand" || true

run_real "refuse-unknown-mode" 20 "$TOOLS_BIN" --mode bogus --out "$tmp_dir/out-refuse-unknown-mode"
check_refusal "refuse-unknown-mode" "unknown mode: 'bogus'" "$tmp_dir/out-refuse-unknown-mode" || true

run_real "refuse-unknown-option" 20 "$TOOLS_BIN" canonical --bogus --out "$tmp_dir/out-refuse-unknown-option"
check_refusal "refuse-unknown-option" "unknown argument --bogus" "$tmp_dir/out-refuse-unknown-option" || true

out="$tmp_dir/out-refuse-missing-base-rev"
run_real "refuse-missing-base-rev" 20 "$TOOLS_BIN" canonical --out "$out" --base-rev
check_refusal "refuse-missing-base-rev" "--base-rev expects a value" "$out" || true

run_real "refuse-missing-out" 20 "$TOOLS_BIN" canonical --out
check_refusal "refuse-missing-out" "--out expects a directory" "" || true

out="$tmp_dir/out-refuse-missing-rounds"
run_real "refuse-missing-rounds" 20 "$TOOLS_BIN" canonical --out "$out" --rounds
check_refusal "refuse-missing-rounds" "--rounds expects a value" "$out" || true

refuse_real() {
  local label="$1" expect="$2"
  shift 2
  local out="$tmp_dir/out-refuse-$label"
  run_real "$label" 20 "$TOOLS_BIN" "$@" --out "$out"
  check_refusal "$label" "$expect" "$out" || true
}

refuse_real refuse-empty-base-rev "--base-rev expects a non-empty revision" canonical --base-rev ""
run_real "refuse-empty-out" 20 "$TOOLS_BIN" canonical --out ""
check_refusal "refuse-empty-out" "--out expects a non-empty directory" "" || true
refuse_real refuse-rounds-zero "must be at least 1" canonical --rounds 0
refuse_real refuse-rounds-abc "expects a positive integer" canonical --rounds abc
refuse_real refuse-arms-empty "arm list must not be empty" canonical --arms ""
refuse_real refuse-arms-emptyentry "contains an empty entry" canonical --arms "lean-standalone,,std-standalone"
refuse_real refuse-arms-unknown "unknown arm entry: bogus" canonical --arms bogus
refuse_real refuse-workloads-empty "workload list must not be empty" canonical --workloads ""
refuse_real refuse-workloads-unknown "unknown workload entry: bogus" canonical --workloads bogus
refuse_real refuse-canonical-arm "--arm is not supported in canonical mode" canonical --arm lean-standalone
refuse_real refuse-canonical-protocol "--protocol is not supported in canonical mode" canonical --protocol h1
refuse_real refuse-canonical-workload "--workload is not supported in canonical mode" canonical --workload bodyless
refuse_real refuse-canonical-handshake "--handshake is not supported in canonical mode" canonical --handshake cold
refuse_real refuse-canonical-concurrency "--concurrency is not supported in canonical mode" canonical --concurrency 1
refuse_real refuse-canonical-maxconn "--max-connections is not supported in canonical mode" canonical --max-connections 1
refuse_real refuse-canonical-m "--m is not supported in canonical mode" canonical --m 1
refuse_real refuse-canonical-clients "--clients is not supported in canonical mode" canonical --clients 1
refuse_real refuse-canonical-pending "--pending-limit is not supported in canonical mode" canonical --pending-limit 64
refuse_real refuse-canonical-requests "--requests is not supported in canonical mode" canonical --requests 1
refuse_real refuse-canonical-warmup-requests "--warmup-requests is not supported in canonical mode" canonical --warmup-requests 0
refuse_real refuse-timing-requests "--requests is not supported in timing mode" timing --requests 1
refuse_real refuse-timing-warmup-requests "--warmup-requests is not supported in timing mode" timing --warmup-requests 0
refuse_real refuse-timing-arms "--arms is not supported in timing mode" timing --arms lean-standalone
refuse_real refuse-timing-workloads "--workloads is not supported in timing mode" timing --workloads bodyless
refuse_real refuse-profile-warmup-seconds "--warmup-seconds is not supported in profile mode" profile --warmup-seconds 1
refuse_real refuse-profile-measure-seconds "--measure-seconds is not supported in profile mode" profile --measure-seconds 1
refuse_real refuse-profile-workloads "--workloads is not supported in profile mode" profile --workloads bodyless
refuse_real refuse-std-h2 "std-standalone plans HTTP/1.1 only" timing --arm std-standalone --protocol h2 --workload bodyless
refuse_real refuse-std-streaming "not applicable to std-standalone" timing --arm std-standalone --protocol h1 --workload streaming
refuse_real refuse-std-duplex "not applicable to std-standalone" timing --arm std-standalone --protocol h1 --workload duplex
refuse_real refuse-std-subscription "not applicable to std-standalone" timing --arm std-standalone --protocol h1 --workload subscription
refuse_real refuse-std-maxconn "std-standalone is fixed at --max-connections 1" timing --arm std-standalone --protocol h1 --workload bodyless --max-connections 2
refuse_real refuse-h1-duplex "requires --protocol h2" timing --arm lean-standalone --protocol h1 --workload duplex
refuse_real refuse-h1-subscription "requires --protocol h2" timing --arm lean-standalone --protocol h1 --workload subscription
refuse_real refuse-h1-m "--m for h1/std-standalone must be 1" timing --arm lean-standalone --protocol h1 --workload bodyless --m 2
refuse_real refuse-std-m "--m for h1/std-standalone must be 1" timing --arm std-standalone --protocol h1 --workload bodyless --m 2
refuse_real refuse-originpool-clients "--clients for lean-originpool must be 2" timing --arm lean-originpool --protocol h1 --workload bodyless --clients 1
refuse_real refuse-lean-clients "--clients for arm lean-standalone must be 1" timing --arm lean-standalone --protocol h1 --workload bodyless --clients 2
refuse_real refuse-pending-below "is below offered concurrency" timing --arm lean-standalone --protocol h1 --workload bodyless --concurrency 4 --pending-limit 2
refuse_real refuse-concurrency-zero "must be at least 1" timing --arm lean-standalone --concurrency 0
refuse_real refuse-requests-zero "must be at least 1" profile --arm lean-standalone --protocol h1 --workload bodyless --requests 0
refuse_real refuse-measure-zero "--measure-seconds must be positive" timing --arm lean-standalone --measure-seconds 0
refuse_real refuse-measure-malformed "--measure-seconds expects seconds" timing --arm lean-standalone --measure-seconds abc
refuse_real refuse-warmup-malformed "--warmup-seconds expects seconds" timing --arm lean-standalone --warmup-seconds abc
refuse_real refuse-handshake-nonhandshake "applies only to --workload handshake" timing --arm lean-standalone --workload bodyless --handshake cold
refuse_real refuse-handshake-invalid "requires --handshake cold|reuse" timing --arm lean-standalone --workload handshake --handshake bogus
refuse_real refuse-timing-backpressure "not supported by the client investigation harness" timing --arm lean-standalone --workload backpressure
refuse_real refuse-profile-backpressure "not supported by the client investigation harness" profile --arm lean-standalone --workload backpressure
refuse_real refuse-server-cpus-invalid "expects a CPU list" timing --arm lean-standalone --server-cpus abc
refuse_real refuse-client-cpus-invalid "expects a CPU list" timing --arm lean-standalone --client-cpus 0-
refuse_real refuse-maxconn-invalid "must be at least 1" timing --arm lean-standalone --max-connections 0
refuse_real refuse-m-invalid "--m expects a nonnegative integer" timing --arm lean-standalone --protocol h2 --m abc
refuse_real refuse-canonical-duplex-n4 "#211" canonical --arms lean-client-n4,lean-standalone --workloads duplex,bodyless
refuse_real refuse-canonical-duplex-n8 "#211" canonical --arms lean-client-n8,lean-standalone --workloads bodyless,duplex
refuse_real refuse-timing-duplex-n4 "#211" timing --arm lean-client-n4 --protocol h2 --workload duplex
refuse_real refuse-timing-duplex-n8 "#211" timing --arm lean-client-n8 --protocol h2 --workload duplex
refuse_real refuse-invalid-base-rev "base revision is invalid or missing" canonical --base-rev 0000000000000000000000000000000000000000

# Stable duplex arms pass selection validation and reach the profile host gate.
gate_missing_valgrind="$tmp_dir/gate-missing-valgrind"
gate_dummy_dir valgrind "$gate_missing_valgrind"
for arm in lean-standalone lean-client-n1 lean-client-n2 lean-originpool; do
  label="accept-duplex-$arm"
  out="$tmp_dir/out-$label"
  run_real "$label" 20 "$gate_missing_valgrind" profile --arm "$arm" --protocol h2 --workload duplex --out "$out"
  check_gate_refusal "$label" valgrind "$out" || true
  if grep -Fq "#211" "$LAST_STDERR"; then
    log_fail "$label: stable duplex arm was refused with #211 diagnostic"
  fi
done
# Canonical stable duplex arm also passes selection validation before the node host check.
path_missing_node="$tmp_dir/path-missing-node"
make_path_without "$TOOLS_BIN" node "$path_missing_node"
out="$tmp_dir/out-accept-canonical-duplex"
run_real "accept-canonical-duplex" 20 "$path_missing_node" canonical --arms lean-standalone --workloads duplex --out "$out"
check_refusal "accept-canonical-duplex" "required tool not found: node" "$out" || true

phase_clean "$before" "refusal-validation: invalid options/values/wrong-mode options/std-h1/protocol/workload/concurrency/pending/m/clients/seconds/handshake/backpressure/CPU lists/base-rev and #211 duplex n4/n8 refuse without rows or --out, stable duplex arms accepted past selection"

# ---------------------------------------------------------------------------
# Phase 3: host tool gates
# ---------------------------------------------------------------------------

before="$fail"
for tool in valgrind callgrind_control taskset python3; do
  label="gate-missing-$tool"
  gate_dir="$tmp_dir/gate-$tool"
  gate_dummy_dir "$tool" "$gate_dir"
  out="$tmp_dir/out-$label"
  run_real "$label" 20 "$gate_dir" profile --arm lean-standalone --protocol h1 --workload bodyless --out "$out"
  check_gate_refusal "$label" "$tool" "$out" || true
done
for tool in tar node cargo rustc; do
  label="gate-tool-missing-$tool"
  path_dir="$tmp_dir/path-missing-$tool"
  make_path_without "$TOOLS_BIN" "$tool" "$path_dir"
  out="$tmp_dir/out-$label"
  run_real "$label" 20 "$path_dir" canonical --out "$out"
  check_refusal "$label" "required tool not found: $tool" "$out" || true
done
# Profile gate missing tools must fail before common tool checks as well.
path_dir="$tmp_dir/gate-minimal"
gate_dummy_dir valgrind "$path_dir"
run_real "gate-minimal-missing-valgrind" 20 "$path_dir" profile --arm lean-standalone --protocol h1 --workload bodyless --out "$tmp_dir/out-gate-minimal"
check_gate_refusal "gate-minimal-missing-valgrind" valgrind "$tmp_dir/out-gate-minimal" || true
phase_clean "$before" "host-gates: profile exits 2 with callgrind-tooling-unavailable before build/out for each missing profile tool; missing tar/node/cargo/rustc refused before build/out/rows"

# ---------------------------------------------------------------------------
# Phase 4: fixtures, canonical positive end-to-end and parser negative controls
# ---------------------------------------------------------------------------

before="$fail"
make_fixture POS 1 0
POS_FIXTURE="$MF_ROOT"
POS_BASE="$MF_BASE"
POS_HEAD="$MF_HEAD"
POS_LEANIN_REV="$MF_LEANIN_REV"
POS_SC_TLS_REV="$MF_SC_TLS_REV"
POS_LEANIN_DEP="$MF_LEANIN_DEP"

make_fixture NOART 0 0
NOART_FIXTURE="$MF_ROOT"
NOART_BASE="$MF_BASE"
NOART_EMPTY_BASE="$MF_EMPTY_BASE"
NOART_LEANIN_DEP="$MF_LEANIN_DEP"

make_fixture ALT 0 1
ALT_FIXTURE="$MF_ROOT"
ALT_BASE="$MF_BASE"

canon_arms_input="hyper-h1-multi,std-standalone,lean-client-n1"
canon_wl_input="backpressure,bodyless"

out="$tmp_dir/out-canonical-r1"
run_fixture "canonical-r1" "$POS_FIXTURE" "" 30 canonical --base-rev "$POS_BASE" \
  --arms "$canon_arms_input" --workloads "$canon_wl_input" --rounds 1 \
  --warmup-seconds 0.2 --measure-seconds 0.5 --out "$out"
check_canonical_positive "canonical-r1" "$out" 1 0 "$POS_FIXTURE" "$POS_BASE" "$POS_HEAD" || true
check_sentinel_untouched "canonical-r1" "$POS_FIXTURE" || true

out="$tmp_dir/out-canonical-r2"
run_fixture "canonical-r2" "$POS_FIXTURE" "" 30 canonical --base-rev "$POS_BASE" \
  --arms "$canon_arms_input" --workloads "$canon_wl_input" --rounds 2 \
  --warmup-seconds 0.2 --measure-seconds 0.5 --out "$out"
check_canonical_positive "canonical-r2" "$out" 2 0 "$POS_FIXTURE" "$POS_BASE" "$POS_HEAD" || true

out="$tmp_dir/out-canonical-nobuild"
run_fixture "canonical-nobuild" "$POS_FIXTURE" "" 30 canonical --base-rev "$POS_BASE" \
  --arms "$canon_arms_input" --workloads "$canon_wl_input" --rounds 1 \
  --warmup-seconds 0.2 --measure-seconds 0.5 --no-build --out "$out"
check_canonical_positive "canonical-nobuild" "$out" 1 1 "$POS_FIXTURE" "$POS_BASE" "$POS_HEAD" || true

phase_clean "$before" "canonical-e2e: 34 cfab-meta keys, alternating ordered cfab-events, paired cperf rows with unit/construction/ratio (numeric and na), cperf-headroom/backpressure rows raw-only, exact argv, raw/metadata artifacts, temp cleanup, sentinel preserved, rounds 1/2 and --no-build"

before="$fail"
CFAB_STUB_SCHEMA_MODE=new
out="$tmp_dir/out-canonical-new-r1"
run_fixture "canonical-new-r1" "$POS_FIXTURE" "" 30 canonical --base-rev "$POS_BASE" \
  --arms "$canon_arms_input" --workloads "$canon_wl_input" --rounds 1 \
  --warmup-seconds 0.2 --measure-seconds 0.5 --out "$out"
check_canonical_positive "canonical-new-r1" "$out" 1 0 "$POS_FIXTURE" "$POS_BASE" "$POS_HEAD" || true
for variant in base optimized; do
  check_canonical_raw_log_schema "canonical-new-r1-$variant" \
    "$out/logs/canonical-r1-$variant.out" new || true
done
check_sentinel_untouched "canonical-new-r1" "$POS_FIXTURE" || true

CFAB_STUB_SCHEMA_MODE=base-legacy-opt-new
out="$tmp_dir/out-canonical-mixed-r1"
run_fixture "canonical-mixed-r1" "$POS_FIXTURE" "" 30 canonical --base-rev "$POS_BASE" \
  --arms "$canon_arms_input" --workloads "$canon_wl_input" --rounds 1 \
  --warmup-seconds 0.2 --measure-seconds 0.5 --out "$out"
check_canonical_positive "canonical-mixed-r1" "$out" 1 0 "$POS_FIXTURE" "$POS_BASE" "$POS_HEAD" || true
check_canonical_raw_log_schema "canonical-mixed-r1-base" \
  "$out/logs/canonical-r1-base.out" legacy || true
check_canonical_raw_log_schema "canonical-mixed-r1-optimized" \
  "$out/logs/canonical-r1-optimized.out" new || true
check_sentinel_untouched "canonical-mixed-r1" "$POS_FIXTURE" || true
CFAB_STUB_SCHEMA_MODE=legacy
phase_clean "$before" "canonical-standardized-e2e: standardized 40/42-key cperf rows and mixed legacy-base/standardized-optimized runs pair with identical identities/metrics/ratios, raw token order verified, headroom raw-only, cleanup"

before="$fail"
canon_negatives=(
  "whitespace-lead|base tree emitted no cperf rows"
  "whitespace-trail|leading, trailing or repeated whitespace"
  "whitespace-double|leading, trailing or repeated whitespace"
  "malformed-token|malformed key=value token"
  "empty-value|malformed key=value token"
  "duplicate-key|duplicate key"
  "unknown-key|cperf row has 29 key tokens"
  "missing-key|cperf row has 27 key tokens"
  "p50-gt-p99|p50_ns > p99_ns"
  "nonzero-failed|failed must be 0"
  "nonzero-busy|busy must be 0"
  "bad-three-decimal|three-decimal"
  "nonnumeric-ns|unsigned integer"
  "wrong-round|round=2 but each subprocess invocation uses --rounds 1"
  "bogus-handshake|invalid handshake"
  "unknown-arm-row|unknown arm"
  "wrong-workload-row|unknown workload"
  "wrong-meta-git|does not match"
  "wrong-meta-arms|does not match selected arms"
  "wrong-meta-workloads|does not match selected workloads"
  "wrong-meta-rounds|expected 1"
  "missing-meta-git|missing cperf-meta git_head"
  "missing-meta-arms|missing cperf-meta arms"
  "missing-meta-workloads|missing cperf-meta workloads"
  "missing-meta-rounds|missing cperf-meta rounds"
  "empty-meta-git|missing cperf-meta git_head"
  "empty-meta-rounds|missing cperf-meta rounds"
  "duplicate-meta-git-conflict|does not match"
  "duplicate-meta-arms-conflict|does not match selected arms"
  "duplicate-row|duplicate cperf selection row"
  "no-base-rows|base tree emitted no cperf rows"
  "row-count-mismatch|canonical round 1: base emitted"
  "unmatched-opt-row|no matching base row"
  "identity-mismatch-opt|no matching base row"
)
for entry in "${canon_negatives[@]}"; do
  mutation="${entry%%|*}"
  expect="${entry#*|}"
  label="canon-neg-$mutation"
  out="$tmp_dir/out-$label"
  run_fixture "$label" "$POS_FIXTURE" "$mutation" 30 canonical --base-rev "$POS_BASE" \
    --arms "$canon_arms_input" --workloads "$canon_wl_input" --rounds 1 \
    --warmup-seconds 0.2 --measure-seconds 0.5 --no-build --out "$out"
  check_parser_refusal "$label" "$expect" || true
done
phase_clean "$before" "canonical-parser-controls: malformed/missing/duplicate/mismatched/relation-violating cperf rows and meta refuse with same-run positive controls and no partial cfab rows"

before="$fail"
canon_new_negatives=(
  "new-missing-tail-key|cperf row has 39 key tokens"
  "new-reorder-tail|cperf token 30 expected key 'total_wall_s', got 'window_cpu_s'"
  "new-unknown-tail-key|cperf token 30 expected key 'total_wall_s', got 'bogus_tail'"
  "new-extra-token|cperf row has 41 key tokens"
  "new-suffix-before-tail|cperf token 30 expected key 'total_wall_s', got 'backpressure_prefix_bytes'"
  "new-suffix-wrong-key|backpressure_prefix_bytes must be the penultimate key"
  "new-suffix-bad-value|backpressure_prefix_bytes must be 98304"
  "new-suffix-reorder|backpressure_prefix_bytes must be the penultimate key"
  "new-bad-total-wall|total_wall_s is not a three-decimal number"
  "new-cpu-mismatch|!= window_cpu_s=9.999"
  "new-wrong-process-model|client_process_model='bogus' expected"
  "new-wrong-role|client_role='bogus' expected 'client-vs-anchor'"
  "new-wrong-server-construction|server_construction invalid: 'bogus'"
  "new-wrong-server-cpu|server_cpu_construction='bogus' expected 'peer-proc-tree-invocation'"
  "new-wrong-match-class|match_class='bogus' expected 'diagnostic-only'"
  "new-wrong-matched-against|matched_against='bogus' expected 'none'"
  "new-wrong-diagnostic-reason|diagnostic_reason='bogus' expected 'focused-client-harness'"
  "new-wrong-cpu-construction|cpu_construction='bogus' expected"
  "new-zero-completed|completed must be positive"
)
CFAB_STUB_SCHEMA_MODE=new
for entry in "${canon_new_negatives[@]}"; do
  mutation="${entry%%|*}"
  expect="${entry#*|}"
  label="canon-new-neg-$mutation"
  out="$tmp_dir/out-$label"
  run_fixture "$label" "$POS_FIXTURE" "$mutation" 30 canonical --base-rev "$POS_BASE" \
    --arms "$canon_arms_input" --workloads "$canon_wl_input" --rounds 1 \
    --warmup-seconds 0.2 --measure-seconds 0.5 --no-build --out "$out"
  check_parser_refusal "$label" "$expect" || true
done
CFAB_STUB_SCHEMA_MODE=legacy
phase_clean "$before" "canonical-standardized-parser-controls: malformed/reordered/unknown/extra tail keys, misplaced/wrong suffix, bad decimals, CPU mismatch, wrong labels/construction and zero completed refuse with named diagnostics and no partial cfab rows"

# ---------------------------------------------------------------------------
# Phase 5: timing positive end-to-end and parser negative controls
# ---------------------------------------------------------------------------

before="$fail"
out="$tmp_dir/out-timing-default"
run_fixture "timing-default" "$POS_FIXTURE" "" 30 timing --base-rev "$POS_BASE" \
  --arm lean-standalone --protocol h1 --workload bodyless \
  --warmup-seconds 0.1 --measure-seconds 0.2 --out "$out"
timing_expect_values lean-standalone h1 bodyless none 1 default 1 64
T_IDENTITY="$base_identity"
T_VARIANT="$base_variant"
check_positive_common "timing-default" "$out" timing 1 0 || true
assert_meta_eq "timing-default" mode timing || true
assert_meta_eq "timing-default" execution native || true
assert_meta_eq "timing-default" git_head_base "$POS_BASE" || true
assert_meta_eq "timing-default" git_head_optimized "$POS_HEAD" || true
assert_meta_eq "timing-default" base_rev "$POS_BASE" || true
assert_meta_eq "timing-default" out_dir "$out" || true
assert_meta_eq "timing-default" leanin_pin v0.26.1 || true
assert_meta_eq "timing-default" pinning none || true
assert_meta_eq "timing-default" server_cpus none || true
assert_meta_eq "timing-default" client_cpus none || true
assert_meta_eq "timing-default" native_provenance_base "${POS_BASE}${POS_BASE:0:24}" || true
assert_meta_eq "timing-default" native_provenance_optimized "${POS_HEAD}${POS_HEAD:0:24}" || true
assert_meta_contains "timing-default" selection "mode=timing;arm=lean-standalone;protocol=h1;workload=bodyless;handshake=none;concurrency=1;max_connections=default;m=1;clients=1;pending_limit=64" || true
check_timing_sequence "timing-default" "$out" 1 "$T_IDENTITY" "$T_VARIANT" || true
check_has_ratio_na_and_numeric "timing-default" "$LAST_STDOUT" || true
for variant in base optimized; do
  raw_dir="$out/raw/timing/r1/$variant"
  check_argv_file "timing-default-$variant" "$raw_dir/argv.txt" \
    bench/scripts/run-client-investigation.sh timing --native \
    --arm lean-standalone --protocol h1 --workload bodyless --handshake none \
    --concurrency 1 --max-connections default --m 1 --clients 1 --pending-limit 64 \
    --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 --out "$raw_dir" || true
done
check_sentinel_untouched "timing-default" "$POS_FIXTURE" || true

out="$tmp_dir/out-timing-pinned"
run_fixture "timing-pinned" "$POS_FIXTURE" "" 30 timing --base-rev "$POS_BASE" \
  --arm lean-standalone --protocol h2 --workload handshake --handshake reuse \
  --concurrency 2 --max-connections default --m 3 --clients 1 --pending-limit 8 \
  --server-cpus 0 --client-cpus 1 --warmup-seconds 0.1 --measure-seconds 0.2 \
  --rounds 2 --out "$out"
timing_expect_values lean-standalone h2 handshake reuse 2 default 3 8
T_IDENTITY="$base_identity"
T_VARIANT="$base_variant"
check_positive_common "timing-pinned" "$out" timing 2 0 || true
assert_meta_eq "timing-pinned" pinning "server=0;client=1" || true
assert_meta_eq "timing-pinned" server_cpus 0 || true
assert_meta_eq "timing-pinned" client_cpus 1 || true
assert_meta_eq "timing-pinned" native_provenance_base "${POS_BASE}${POS_BASE:0:24}" || true
assert_meta_eq "timing-pinned" native_provenance_optimized "${POS_HEAD}${POS_HEAD:0:24}" || true
check_timing_sequence "timing-pinned" "$out" 2 "$T_IDENTITY" "$T_VARIANT" || true
for ((r = 1; r <= 2; r++)); do
  for variant in base optimized; do
    raw_dir="$out/raw/timing/r$r/$variant"
    check_argv_file "timing-pinned-r${r}-${variant}" "$raw_dir/argv.txt" \
      bench/scripts/run-client-investigation.sh timing --native \
      --arm lean-standalone --protocol h2 --workload handshake --handshake reuse \
      --concurrency 2 --max-connections default --m 3 --clients 1 --pending-limit 8 \
      --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 --out "$raw_dir" \
      --server-cpus 0 --client-cpus 1 || true
  done
done

out="$tmp_dir/out-timing-nobuild"
run_fixture "timing-nobuild" "$POS_FIXTURE" "" 30 timing --base-rev "$POS_BASE" \
  --arm lean-standalone --protocol h1 --workload bodyless \
  --warmup-seconds 0.1 --measure-seconds 0.2 --no-build --out "$out"
timing_expect_values lean-standalone h1 bodyless none 1 default 1 64
T_IDENTITY="$base_identity"
T_VARIANT="$base_variant"
check_positive_common "timing-nobuild" "$out" timing 1 1 || true
assert_meta_eq "timing-nobuild" native_provenance_base "${POS_BASE}${POS_BASE:0:24}" || true
assert_meta_eq "timing-nobuild" native_provenance_optimized "${POS_HEAD}${POS_HEAD:0:24}" || true
assert_meta_contains "timing-nobuild" selection "no_build=1;" || true
check_timing_sequence "timing-nobuild" "$out" 1 "$T_IDENTITY" "$T_VARIANT" || true
for variant in base optimized; do
  raw_dir="$out/raw/timing/r1/$variant"
  check_argv_file "timing-nobuild-$variant" "$raw_dir/argv.txt" \
    bench/scripts/run-client-investigation.sh timing --native \
    --arm lean-standalone --protocol h1 --workload bodyless --handshake none \
    --concurrency 1 --max-connections default --m 1 --clients 1 --pending-limit 64 \
    --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 --out "$raw_dir" --no-build || true
done
phase_clean "$before" "timing-e2e: cinv-meta/cinv-timing rows paired in fixed metric order, native provenance stable 64-hex, selection/pinning echoes, exact argv including --no-build only when requested, cleanup"

before="$fail"
CFAB_STUB_SCHEMA_MODE=new
out="$tmp_dir/out-timing-new-default"
run_fixture "timing-new-default" "$POS_FIXTURE" "" 30 timing --base-rev "$POS_BASE" \
  --arm lean-standalone --protocol h1 --workload bodyless \
  --warmup-seconds 0.1 --measure-seconds 0.2 --out "$out"
timing_expect_values lean-standalone h1 bodyless none 1 default 1 64
T_IDENTITY="$base_identity"
T_VARIANT="$base_variant"
check_positive_common "timing-new-default" "$out" timing 1 0 || true
assert_meta_eq "timing-new-default" mode timing || true
assert_meta_eq "timing-new-default" execution native || true
assert_meta_contains "timing-new-default" selection "mode=timing;arm=lean-standalone;protocol=h1;workload=bodyless;handshake=none;concurrency=1;max_connections=default;m=1;clients=1;pending_limit=64" || true
check_timing_sequence "timing-new-default" "$out" 1 "$T_IDENTITY" "$T_VARIANT" || true
check_has_ratio_na_and_numeric "timing-new-default" "$LAST_STDOUT" || true
for variant in base optimized; do
  raw_dir="$out/raw/timing/r1/$variant"
  check_argv_file "timing-new-default-$variant" "$raw_dir/argv.txt" \
    bench/scripts/run-client-investigation.sh timing --native \
    --arm lean-standalone --protocol h1 --workload bodyless --handshake none \
    --concurrency 1 --max-connections default --m 1 --clients 1 --pending-limit 64 \
    --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 --out "$raw_dir" || true
  check_timing_raw_log_schema "timing-new-default-$variant" \
    "$out/logs/timing-r1-$variant.out" new || true
done
check_sentinel_untouched "timing-new-default" "$POS_FIXTURE" || true

out="$tmp_dir/out-timing-new-pinned"
run_fixture "timing-new-pinned" "$POS_FIXTURE" "" 30 timing --base-rev "$POS_BASE" \
  --arm lean-standalone --protocol h2 --workload handshake --handshake reuse \
  --concurrency 2 --max-connections default --m 3 --clients 1 --pending-limit 8 \
  --server-cpus 0 --client-cpus 1 --warmup-seconds 0.1 --measure-seconds 0.2 \
  --rounds 1 --out "$out"
timing_expect_values lean-standalone h2 handshake reuse 2 default 3 8
T_IDENTITY="$base_identity"
T_VARIANT="$base_variant"
check_positive_common "timing-new-pinned" "$out" timing 1 0 || true
assert_meta_eq "timing-new-pinned" pinning "server=0;client=1" || true
assert_meta_eq "timing-new-pinned" server_cpus 0 || true
assert_meta_eq "timing-new-pinned" client_cpus 1 || true
check_timing_sequence "timing-new-pinned" "$out" 1 "$T_IDENTITY" "$T_VARIANT" || true
for variant in base optimized; do
  raw_dir="$out/raw/timing/r1/$variant"
  check_argv_file "timing-new-pinned-$variant" "$raw_dir/argv.txt" \
    bench/scripts/run-client-investigation.sh timing --native \
    --arm lean-standalone --protocol h2 --workload handshake --handshake reuse \
    --concurrency 2 --max-connections default --m 3 --clients 1 --pending-limit 8 \
    --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 1 --out "$raw_dir" \
    --server-cpus 0 --client-cpus 1 || true
  check_timing_raw_log_schema "timing-new-pinned-$variant" \
    "$out/logs/timing-r1-$variant.out" new || true
done

CFAB_STUB_SCHEMA_MODE=base-legacy-opt-new
out="$tmp_dir/out-timing-mixed-default"
run_fixture "timing-mixed-default" "$POS_FIXTURE" "" 30 timing --base-rev "$POS_BASE" \
  --arm lean-standalone --protocol h1 --workload bodyless \
  --warmup-seconds 0.1 --measure-seconds 0.2 --out "$out"
timing_expect_values lean-standalone h1 bodyless none 1 default 1 64
T_IDENTITY="$base_identity"
T_VARIANT="$base_variant"
check_positive_common "timing-mixed-default" "$out" timing 1 0 || true
check_timing_sequence "timing-mixed-default" "$out" 1 "$T_IDENTITY" "$T_VARIANT" || true
for variant in base optimized; do
  schema_kind=legacy
  if [ "$variant" = optimized ]; then schema_kind=new; fi
  check_timing_raw_log_schema "timing-mixed-default-$variant" \
    "$out/logs/timing-r1-$variant.out" "$schema_kind" || true
done
check_sentinel_untouched "timing-mixed-default" "$POS_FIXTURE" || true
CFAB_STUB_SCHEMA_MODE=legacy
phase_clean "$before" "timing-standardized-e2e: 50-key cinv-timing rows with sampler tail before server_cpu_s pair for default/pinned cases, mixed legacy-base/standardized-optimized pairs succeed, raw token order and argv verified, cleanup"

before="$fail"
timing_negatives=(
  "missing-timing-row|expected exactly one cinv-timing row, got 0"
  "duplicate-timing-row|multiple cinv-timing rows"
  "whitespace-lead|expected exactly one cinv-timing row, got 0"
  "whitespace-trail|leading, trailing or repeated whitespace"
  "whitespace-double|leading, trailing or repeated whitespace"
  "malformed-token|malformed key=value token"
  "empty-value|malformed key=value token"
  "duplicate-row-key|duplicate key"
  "unknown-row-key|cinv-timing row has 45 key tokens"
  "missing-row-key|cinv-timing row has 43 key tokens"
  "wrong-round-row|round=2 expected 1"
  "wrong-mode-row|mode=profile expected timing"
  "wrong-execution-row|execution=interpreted expected native"
  "wrong-client-row|client=WRONG expected leanin"
  "wrong-runtime-row|runtime=WRONG expected leanin"
  "wrong-arm-row|arm=WRONG expected lean-standalone"
  "wrong-protocol-row|protocol=WRONG expected h1"
  "wrong-workload-row|workload=WRONG expected bodyless"
  "wrong-handshake-row|handshake=WRONG expected none"
  "wrong-workers-row|workers=999 expected"
  "wrong-declared-workers-row|declared_workers=999 expected"
  "wrong-connections-row|connections=999 expected"
  "wrong-maxconn-row|max_connections=WRONG expected"
  "wrong-m-row|m=999 expected"
  "wrong-concurrency-row|concurrency=999 expected"
  "wrong-pending-row|pending_limit=999 expected"
  "wrong-warmup-echo|warmup_s=9.999 expected"
  "wrong-measure-echo|measure_s=9.999 expected"
  "wrong-pinning-row|pinning=WRONG expected"
  "requests-mismatch|!= completed+failed+busy"
  "nonzero-failed|failed must be 0"
  "nonzero-busy|!= completed+failed+busy"
  "p50-gt-p99|p50_ns > p99_ns"
  "bad-three-decimal|three-decimal"
  "nonnumeric-ns|unsigned integer"
  "missing-meta-git_head|cinv-meta git_head="
  "wrong-meta-git_head|cinv-meta git_head="
  "empty-meta-git_head|cinv-meta git_head="
  "wrong-meta-mode|cinv-meta mode="
  "wrong-meta-execution|cinv-meta execution="
  "missing-meta-leanin_pin|cinv-meta leanin_pin="
  "wrong-meta-leanin_pin|cinv-meta leanin_pin="
  "wrong-meta-pinning|cinv-meta pinning="
  "wrong-meta-server_cpus|cinv-meta server_cpus="
  "wrong-meta-client_cpus|cinv-meta client_cpus="
  "wrong-meta-arm|cinv-meta arm="
  "wrong-meta-protocol|cinv-meta protocol="
  "wrong-meta-workload|cinv-meta workload="
  "wrong-meta-handshake|cinv-meta handshake="
  "wrong-meta-concurrency|cinv-meta concurrency="
  "wrong-meta-max_connections|cinv-meta max_connections="
  "wrong-meta-m|cinv-meta m="
  "wrong-meta-clients|cinv-meta clients="
  "duplicate-meta-key|duplicate cinv-meta key"
  "missing-provenance|64 lowercase hex"
  "malformed-provenance|64 lowercase hex"
)
for entry in "${timing_negatives[@]}"; do
  mutation="${entry%%|*}"
  expect="${entry#*|}"
  label="timing-neg-$mutation"
  out="$tmp_dir/out-$label"
  run_fixture "$label" "$POS_FIXTURE" "$mutation" 30 timing --base-rev "$POS_BASE" \
    --arm lean-standalone --protocol h1 --workload bodyless \
    --warmup-seconds 0.1 --measure-seconds 0.2 --no-build --out "$out"
  check_parser_refusal "$label" "$expect" || true
done
label="timing-neg-changed-provenance-round2"
out="$tmp_dir/out-$label"
run_fixture "$label" "$POS_FIXTURE" "changed-provenance-round2" 30 timing \
  --base-rev "$POS_BASE" --arm lean-standalone --protocol h1 --workload bodyless \
  --warmup-seconds 0.1 --measure-seconds 0.2 --rounds 2 --no-build --out "$out"
check_parser_refusal "$label" "changed between rounds" || true
phase_clean "$before" "timing-parser-controls: malformed/missing/duplicate/mismatched/relation-violating cinv rows and meta plus malformed/missing/changed provenance refuse with no partial cfab rows"

before="$fail"
timing_new_negatives=(
  "new-timing-missing-tail|cinv-timing row has 49 key tokens"
  "new-timing-reorder-tail|expected key 'total_wall_s', got 'max_ns'"
  "new-timing-unknown-tail|expected key 'total_wall_s', got 'bogus_tail'"
  "new-timing-extra-tail|cinv-timing row has 51 key tokens"
  "new-timing-tail-after-trailer|expected key 'total_wall_s', got 'server_cpu_s'"
  "new-timing-bad-total-wall|total_wall_s is not a three-decimal number"
  "new-timing-bad-sampler-kind|sampler_kind='array' expected 'bounded-log-histogram'"
  "new-timing-wrong-buckets|sampler_buckets=513 expected 514"
  "new-timing-task-count-zero|task_count must be positive"
  "new-timing-malformed-lane-loops|lane_loops is malformed"
  "new-timing-lane-sum|lane_loops loop sum 2 != task_count 1"
  "new-timing-max-lt-p99|max_ns=1000 < p99_ns=2000"
  "new-timing-zero-completed|completed must be positive"
)
CFAB_STUB_SCHEMA_MODE=new
for entry in "${timing_new_negatives[@]}"; do
  mutation="${entry%%|*}"
  expect="${entry#*|}"
  label="timing-new-neg-$mutation"
  out="$tmp_dir/out-$label"
  run_fixture "$label" "$POS_FIXTURE" "$mutation" 30 timing --base-rev "$POS_BASE" \
    --arm lean-standalone --protocol h1 --workload bodyless \
    --warmup-seconds 0.1 --measure-seconds 0.2 --no-build --out "$out"
  check_parser_refusal "$label" "$expect" || true
done
CFAB_STUB_SCHEMA_MODE=legacy
phase_clean "$before" "timing-standardized-parser-controls: missing/reordered/unknown/extra tail, misplaced tail, bad decimals, sampler kind/buckets, task_count, lane_loops grammar/sum, max_ns<p99_ns and zero completed refuse with named diagnostics and no partial cfab rows"

# ---------------------------------------------------------------------------
# Phase 6: profile positive end-to-end and parser negative controls
# ---------------------------------------------------------------------------

before="$fail"
out="$tmp_dir/out-profile-r2"
run_fixture "profile-r2" "$POS_FIXTURE" "" 30 profile --base-rev "$POS_BASE" \
  --arm std-standalone --protocol h1 --workload bodyless --requests 3 \
  --warmup-requests 1 --rounds 2 --out "$out"
P_IDENTITY="arm=std-standalone client=std runtime=std protocol=h1 workload=bodyless workers=1 clients=1 connections=1 max_connections=1 m=1 concurrency=1 pending_limit=64 handshake=none requests=3 warmup_requests=1 execution=native"
P_VARIANT="std-standalone/h1/bodyless/none/c1/mc1/m1/req3/warm1"
check_positive_common "profile-r2" "$out" profile 2 0 || true
assert_meta_eq "profile-r2" mode profile || true
assert_meta_eq "profile-r2" execution native || true
assert_meta_eq "profile-r2" git_head_base "$POS_BASE" || true
assert_meta_eq "profile-r2" git_head_optimized "$POS_HEAD" || true
assert_meta_eq "profile-r2" base_rev "$POS_BASE" || true
assert_meta_eq "profile-r2" out_dir "$out" || true
assert_meta_eq "profile-r2" leanin_pin v0.26.1 || true
assert_meta_eq "profile-r2" native_provenance_base "${POS_BASE}${POS_BASE:0:24}" || true
assert_meta_eq "profile-r2" native_provenance_optimized "${POS_HEAD}${POS_HEAD:0:24}" || true
assert_meta_contains "profile-r2" selection "mode=profile;arm=std-standalone;protocol=h1;workload=bodyless;handshake=none;concurrency=1;max_connections=1;m=1;clients=1;pending_limit=64;requests=3;warmup_requests=1;rounds=2" || true
check_profile_sequence "profile-r2" "$P_IDENTITY" "$P_VARIANT" 2 || true
check_has_ratio_na_and_numeric "profile-r2" "$LAST_STDOUT" || true
for ((r = 1; r <= 2; r++)); do
  for variant in base optimized; do
    raw_dir="$out/raw/profile/r$r/$variant"
    check_argv_file "profile-r2-r${r}-${variant}" "$raw_dir/argv.txt" \
      bench/scripts/run-client-investigation.sh profile --native \
      --arm std-standalone --protocol h1 --workload bodyless --handshake none \
      --concurrency 1 --max-connections 1 --m 1 --clients 1 --pending-limit 64 \
      --requests 3 --warmup-requests 1 --out "$raw_dir" || true
  done
done
check_sentinel_untouched "profile-r2" "$POS_FIXTURE" || true

out="$tmp_dir/out-profile-nobuild"
run_fixture "profile-nobuild" "$POS_FIXTURE" "" 30 profile --base-rev "$POS_BASE" \
  --arm std-standalone --protocol h1 --workload bodyless --requests 2 \
  --warmup-requests 1 --no-build --out "$out"
P_IDENTITY="arm=std-standalone client=std runtime=std protocol=h1 workload=bodyless workers=1 clients=1 connections=1 max_connections=1 m=1 concurrency=1 pending_limit=64 handshake=none requests=2 warmup_requests=1 execution=native"
P_VARIANT="std-standalone/h1/bodyless/none/c1/mc1/m1/req2/warm1"
check_positive_common "profile-nobuild" "$out" profile 1 1 || true
assert_meta_contains "profile-nobuild" selection "no_build=1;" || true
check_profile_sequence "profile-nobuild" "$P_IDENTITY" "$P_VARIANT" 1 || true
for variant in base optimized; do
  raw_dir="$out/raw/profile/r1/$variant"
  check_argv_file "profile-nobuild-$variant" "$raw_dir/argv.txt" \
    bench/scripts/run-client-investigation.sh profile --native \
    --arm std-standalone --protocol h1 --workload bodyless --handshake none \
    --concurrency 1 --max-connections 1 --m 1 --clients 1 --pending-limit 64 \
    --requests 2 --warmup-requests 1 --out "$raw_dir" --no-build || true
done
phase_clean "$before" "profile-e2e: cinv-cg rows paired in fixed profile metric order with native provenance, selection echoes, exact argv including --no-build only when requested, cleanup"

before="$fail"
profile_negatives=(
  "missing-profile-row|expected exactly one cinv-cg profile row, got 0"
  "duplicate-profile-row|multiple cinv-cg profile rows"
  "missing-alloc-row|expected exactly one cinv-cg alloc row, got 0"
  "duplicate-alloc-row|multiple cinv-cg alloc rows"
  "missing-blocking-row|expected exactly one cinv-cg blocking-pool row, got 0"
  "duplicate-blocking-row|multiple cinv-cg blocking-pool rows"
  "unknown-category-row|unknown category"
  "duplicate-category-row|duplicate category"
  "missing-category-row|missing cinv-cg category row"
  "unknown-bucket-row|unknown bucket"
  "duplicate-bucket-row|duplicate bucket"
  "missing-bucket-row|missing cinv-cg bucket row"
  "unknown-cg-kind|unknown cinv-cg row kind"
  "whitespace-lead|expected exactly one cinv-cg profile row, got 0"
  "whitespace-trail|leading, trailing or repeated whitespace"
  "whitespace-double|leading, trailing or repeated whitespace"
  "malformed-token|malformed key=value token"
  "duplicate-row-key|duplicate key"
  "unknown-row-key|unexpected key"
  "missing-row-key|missing key"
  "wrong-requests-row|profile requests="
  "wrong-execution-row|profile execution="
  "nonnumeric-profile-ir|unsigned integer"
  "nonnumeric-alloc-calls|unsigned integer"
  "nonnumeric-category|not a number"
  "nonnumeric-bucket-calls|unsigned integer"
  "missing-category-key|missing key"
  "missing-bucket-key|missing key"
  "missing-meta-git_head|cinv-meta git_head="
  "wrong-meta-git_head|cinv-meta git_head="
  "wrong-meta-mode|cinv-meta mode="
  "wrong-meta-execution|cinv-meta execution="
  "wrong-meta-leanin_pin|cinv-meta leanin_pin="
  "wrong-meta-pinning|cinv-meta pinning="
  "wrong-meta-requests|cinv-meta requests="
  "wrong-meta-warmup_requests|cinv-meta warmup_requests="
  "wrong-meta-arm|cinv-meta arm="
  "wrong-meta-max_connections|cinv-meta max_connections="
  "duplicate-meta-key|duplicate cinv-meta key"
  "missing-provenance|64 lowercase hex"
  "malformed-provenance|64 lowercase hex"
)
for entry in "${profile_negatives[@]}"; do
  mutation="${entry%%|*}"
  expect="${entry#*|}"
  label="profile-neg-$mutation"
  out="$tmp_dir/out-$label"
  run_fixture "$label" "$POS_FIXTURE" "$mutation" 30 profile --base-rev "$POS_BASE" \
    --arm std-standalone --protocol h1 --workload bodyless --requests 3 \
    --warmup-requests 1 --no-build --out "$out"
  check_parser_refusal "$label" "$expect" || true
done
label="profile-neg-changed-provenance-round2"
out="$tmp_dir/out-$label"
run_fixture "$label" "$POS_FIXTURE" "changed-provenance-round2" 30 profile \
  --base-rev "$POS_BASE" --arm std-standalone --protocol h1 --workload bodyless \
  --requests 3 --warmup-requests 1 --rounds 2 --no-build --out "$out"
check_parser_refusal "$label" "changed between rounds" || true
phase_clean "$before" "profile-parser-controls: malformed/missing/duplicate/mismatched cinv-cg rows/meta and provenance controls refuse with no partial cfab rows"

# ---------------------------------------------------------------------------
# Phase 7: repository/base/dependency/no-build refusals on fixtures
# ---------------------------------------------------------------------------

before="$fail"
copy_fixture() {
  local src="$1" dst="$2"
  rm -rf "$dst"
  cp -a "$src" "$dst"
}

# Missing required repository/mode files.
copy="$tmp_dir/copy-missing-canonical-file"
copy_fixture "$NOART_FIXTURE" "$copy"
rm -f "$copy/bench/scripts/run-client-perf.sh"
out="$tmp_dir/out-missing-canonical-file"
run_fixture "missing-canonical-file" "$copy" "" 20 canonical --base-rev "$NOART_BASE" --out "$out"
check_refusal "missing-canonical-file" "run from the repository root: missing bench/scripts/run-client-perf.sh" "$out" || true

copy="$tmp_dir/copy-missing-timing-file"
copy_fixture "$NOART_FIXTURE" "$copy"
rm -f "$copy/bench/scripts/client-investigation-std-driver.lean"
out="$tmp_dir/out-missing-timing-file"
run_fixture "missing-timing-file" "$copy" "" 20 timing --base-rev "$NOART_BASE" --out "$out"
check_refusal "missing-timing-file" "run from the repository root: missing bench/scripts/client-investigation-std-driver.lean" "$out" || true

# Base revision missing a required file (empty base commit) and invalid revision.
out="$tmp_dir/out-base-missing-file"
run_fixture "base-missing-file" "$NOART_FIXTURE" "" 20 canonical --base-rev "$NOART_EMPTY_BASE" --out "$out"
check_refusal "base-missing-file" "is missing required file:" "$out" || true

out="$tmp_dir/out-fixture-invalid-base"
run_fixture "fixture-invalid-base" "$NOART_FIXTURE" "" 20 canonical \
  --base-rev 0000000000000000000000000000000000000000 --out "$out"
check_refusal "fixture-invalid-base" "base revision is invalid or missing" "$out" || true

# Base-vs-optimized dependency pin mismatch.
out="$tmp_dir/out-pin-mismatch"
run_fixture "pin-mismatch" "$ALT_FIXTURE" "" 20 canonical --base-rev "$ALT_BASE" --out "$out"
check_refusal "pin-mismatch" "dependency pins differ from optimized worktree pins" "$out" || true

# Materialized dependency missing / mismatched HEAD / dirty tracked files.
copy="$tmp_dir/copy-dep-missing"
copy_fixture "$NOART_FIXTURE" "$copy"
rm -f "$copy/packages/transport-leanin/.lake/packages/leanin"
out="$tmp_dir/out-dep-missing"
run_fixture "dep-missing" "$copy" "" 20 canonical --base-rev "$NOART_BASE" --out "$out"
check_refusal "dep-missing" "missing materialized dependency" "$out" || true

copy="$tmp_dir/copy-dep-mismatch"
copy_fixture "$NOART_FIXTURE" "$copy"
rm -f "$copy/packages/transport-leanin/.lake/packages/leanin"
cp -a "$NOART_LEANIN_DEP" "$copy/packages/transport-leanin/.lake/packages/leanin"
printf 'extra\n' >"$copy/packages/transport-leanin/.lake/packages/leanin/extra.txt"
temp_commit "$copy/packages/transport-leanin/.lake/packages/leanin" "fixture dep mismatch"
out="$tmp_dir/out-dep-mismatch"
run_fixture "dep-mismatch" "$copy" "" 20 canonical --base-rev "$NOART_BASE" --out "$out"
check_refusal "dep-mismatch" "does not match pinned revision" "$out" || true

copy="$tmp_dir/copy-dep-dirty"
copy_fixture "$NOART_FIXTURE" "$copy"
rm -f "$copy/packages/transport-leanin/.lake/packages/leanin"
cp -a "$NOART_LEANIN_DEP" "$copy/packages/transport-leanin/.lake/packages/leanin"
printf 'dirty\n' >>"$copy/packages/transport-leanin/.lake/packages/leanin/dep.txt"
out="$tmp_dir/out-dep-dirty"
run_fixture "dep-dirty" "$copy" "" 20 canonical --base-rev "$NOART_BASE" --out "$out"
check_refusal "dep-dirty" "has modified tracked files" "$out" || true

# Cached native-build dependency missing / mismatched HEAD / dirty tracked files.
copy="$tmp_dir/copy-cached-missing"
copy_fixture "$POS_FIXTURE" "$copy"
rm -rf "$copy/bench/results/client-investigation/native-build/leanin/.lake/packages"
out="$tmp_dir/out-cached-missing"
run_fixture "cached-missing" "$copy" "" 20 timing --base-rev "$POS_BASE" --out "$out"
check_refusal "cached-missing" "missing cached dependency directory for optimized leanin native build" "$out" || true

copy="$tmp_dir/copy-cached-mismatch"
copy_fixture "$POS_FIXTURE" "$copy"
rm -f "$copy/bench/results/client-investigation/native-build/leanin/.lake/packages/leanin"
cp -a "$POS_LEANIN_DEP" "$copy/bench/results/client-investigation/native-build/leanin/.lake/packages/leanin"
printf 'extra\n' >"$copy/bench/results/client-investigation/native-build/leanin/.lake/packages/leanin/extra.txt"
temp_commit "$copy/bench/results/client-investigation/native-build/leanin/.lake/packages/leanin" "fixture cached mismatch"
out="$tmp_dir/out-cached-mismatch"
run_fixture "cached-mismatch" "$copy" "" 20 timing --base-rev "$POS_BASE" --out "$out"
check_refusal "cached-mismatch" "cached optimized leanin-build" "$out" || true

copy="$tmp_dir/copy-cached-dirty"
copy_fixture "$POS_FIXTURE" "$copy"
rm -f "$copy/bench/results/client-investigation/native-build/leanin/.lake/packages/leanin"
cp -a "$POS_LEANIN_DEP" "$copy/bench/results/client-investigation/native-build/leanin/.lake/packages/leanin"
printf 'dirty\n' >>"$copy/bench/results/client-investigation/native-build/leanin/.lake/packages/leanin/dep.txt"
out="$tmp_dir/out-cached-dirty"
run_fixture "cached-dirty" "$copy" "" 20 timing --base-rev "$POS_BASE" --out "$out"
check_refusal "cached-dirty" "cached optimized leanin-build" "$out" || true
if ! grep -Fq "has modified tracked files" "$LAST_STDERR"; then
  log_fail "cached-dirty: stderr missing dirty tracked-file diagnostic"
fi

# --no-build refusals: fresh trees lacking artifacts, missing driver/provenance, stale provenance.
out="$tmp_dir/out-nobuild-canonical-missing"
run_fixture "nobuild-canonical-missing" "$NOART_FIXTURE" "" 20 canonical \
  --base-rev "$NOART_BASE" --no-build --out "$out"
check_refusal "nobuild-canonical-missing" "--no-build refuses" "$out" || true
for needle in "anchor-hyper binary missing" "TransportLeanin build output missing" "base anchor-hyper"; do
  if ! grep -Fq -- "$needle" "$LAST_STDERR"; then
    log_fail "nobuild-canonical-missing: diagnostic missing '$needle'"
  fi
done

out="$tmp_dir/out-nobuild-timing-missing"
run_fixture "nobuild-timing-missing" "$NOART_FIXTURE" "" 20 timing \
  --base-rev "$NOART_BASE" --arm lean-standalone --protocol h1 --workload bodyless \
  --warmup-seconds 0.1 --measure-seconds 0.2 --no-build --out "$out"
check_refusal "nobuild-timing-missing" "--no-build refuses" "$out" || true
for needle in "anchor-hyper binary missing" "native driver binary missing" "native provenance missing"; do
  if ! grep -Fq -- "$needle" "$LAST_STDERR"; then
    log_fail "nobuild-timing-missing: diagnostic missing '$needle'"
  fi
done

copy="$tmp_dir/copy-nobuild-missing-driver"
copy_fixture "$POS_FIXTURE" "$copy"
rm -f "$copy/bench/results/client-investigation/native-build/leanin/.lake/build/bin/cinv_driver"
out="$tmp_dir/out-nobuild-missing-driver"
run_fixture "nobuild-missing-driver" "$copy" "" 20 timing --base-rev "$POS_BASE" \
  --arm lean-standalone --protocol h1 --workload bodyless \
  --warmup-seconds 0.1 --measure-seconds 0.2 --no-build --out "$out"
check_refusal "nobuild-missing-driver" "optimized native driver binary missing" "$out" || true

copy="$tmp_dir/copy-nobuild-missing-prov"
copy_fixture "$POS_FIXTURE" "$copy"
rm -f "$copy/bench/results/client-investigation/native-build/leanin/.lake/cinv-provenance"
out="$tmp_dir/out-nobuild-missing-prov"
run_fixture "nobuild-missing-prov" "$copy" "" 20 timing --base-rev "$POS_BASE" \
  --arm lean-standalone --protocol h1 --workload bodyless \
  --warmup-seconds 0.1 --measure-seconds 0.2 --no-build --out "$out"
check_refusal "nobuild-missing-prov" "optimized native provenance missing" "$out" || true

copy="$tmp_dir/copy-nobuild-stale-prov"
copy_fixture "$POS_FIXTURE" "$copy"
touch "$copy/lakefile.lean"
out="$tmp_dir/out-nobuild-stale-prov"
run_fixture "nobuild-stale-prov" "$copy" "" 20 timing --base-rev "$POS_BASE" \
  --arm lean-standalone --protocol h1 --workload bodyless \
  --warmup-seconds 0.1 --measure-seconds 0.2 --no-build --out "$out"
check_refusal "nobuild-stale-prov" "native provenance stale" "$out" || true

phase_clean "$before" "repo-base-deps-nobuild-refusals: missing files, invalid/absent base files, pin mismatch, missing/mismatched/dirty materialized and cached deps, and missing/stale --no-build inputs refuse with named diagnostics, no --out and no cfab rows"

# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------

if [ "$fail" -ne 0 ]; then
  printf 'FAIL summary: %d assertion(s) failed\n' "$fail" >&2
  exit 1
fi
printf 'PASS summary: all client fast-path shape assertions passed\n'
exit 0

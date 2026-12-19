#!/usr/bin/env bash
# Contract: the focused H1/H2 scaling driver runs the seventeen fixed arms
# in declared order in alternating rounds over loopback and reports keyed
# structure only.
#
# Actor: a caller running bench/scripts/run-shared-scaling.sh from the
# repository root through the dev shell with --help, an invalid argument, and a
# bounded short-window invocation; a transparent PATH-prepended h2load wrapper
# records each non-`--version` invocation's exact argv and execs the real
# h2load unchanged.
# Boundary: the driver's stdout (`scaling-meta`, `scaling`, and
# `scaling-connection` lines), its stderr and exit status, the files under
# `--out` (`metadata.txt` and the per-arm/round raw h2load files), and each
# h2load process's argv observed through the transparent wrapper, plus the
# `--help` usage text. Nothing inside the driver or server internals is
# reached.
# Outcome: `--help` exits 0 and prints the fixed declared arm sequence, the
# h1-shared-n -> h1-shared-group -> serveSharedGroup (carrier-group / queued /
# buffered / h1), h1-pinned-buffered-n -> h1-pinned-buffered ->
# servePinnedBufferedGroup (carrier-group / pinned / buffered / h1),
# h1-single-queued-n -> h1-single-queued -> serveSingleQueuedBuffered
# (single / queued / buffered / h1), h1-single-pinned-1 -> h1-single-pinned ->
# serveSinglePinnedStreaming (single / pinned / streaming / h1), and
# h2-shared-n -> h2-shared -> serveH2Inline (carrier-group / pinned / streaming
# / h2) mappings, the count convention (carrier-group n workers = n carriers =
# n acceptors, one per carrier/worker; h1-single-queued-n is 1 dedicated
# acceptor on the caller-owned loop plus n queued pool workers;
# h1-single-pinned-1 is 1 acceptor on the caller-owned loop and worker 0 on
# that loop), the out-of-scope statement (the historical single shapes
# serveShared/serveH2Shared are not arms, with no owner-pinned carrier-group
# buffered h1 shape and no follow-on item names), and the option defaults,
# without invoking h2load or a server; an invalid `--rounds 0` exits nonzero
# with the validation message and no scaling output; a bounded two-round
# short-window run exits 0 and emits exactly 33 keyed `scaling-meta` lines, 34
# `scaling` rows in alternating declared/reverse round order, one or more
# sorted `scaling-connection` rows after each `scaling` row whose connections
# sum to the row's `server_connections`, 34 duration-mode h2load invocations
# through the wrapper with per-arm flags and target ports bound to the
# `scaling` rows, and the 35 expected non-empty output files (34 raw files plus
# `metadata.txt`).
# Throughput, latency, CPU, load, wall-time, and snapshot values are
# deliberately never asserted.
# Run from the repository root.
set -u

fail=0
out_dir="$(mktemp -d "${TMPDIR:-/tmp}/shared-scaling-out.XXXXXX")"
driver_log="$(mktemp "${TMPDIR:-/tmp}/shared-scaling-log.XXXXXX")"
driver_err="$(mktemp "${TMPDIR:-/tmp}/shared-scaling-err.XXXXXX")"
help_log="$(mktemp "${TMPDIR:-/tmp}/shared-scaling-help.XXXXXX")"
help_err="$(mktemp "${TMPDIR:-/tmp}/shared-scaling-help-err.XXXXXX")"
bad_out="$(mktemp "${TMPDIR:-/tmp}/shared-scaling-bad-out.XXXXXX")"
bad_err="$(mktemp "${TMPDIR:-/tmp}/shared-scaling-bad-err.XXXXXX")"
prebuild_log="$(mktemp "${TMPDIR:-/tmp}/shared-scaling-build.XXXXXX")"
shim_dir="$(mktemp -d "${TMPDIR:-/tmp}/shared-scaling-shim.XXXXXX")"
argv_log="$(mktemp "${TMPDIR:-/tmp}/shared-scaling-argv.XXXXXX")"
trap 'rm -rf "$out_dir" "$driver_log" "$driver_err" "$help_log" "$help_err" "$bad_out" "$bad_err" "$prebuild_log" "$shim_dir" "$argv_log"' EXIT

# Transparent h2load wrapper: records each non-`--version` invocation's exact
# argv, then execs the real h2load unchanged.
real_h2load="$(nix develop "path:$PWD" -c bash -c 'command -v h2load' 2>/dev/null | tail -n 1)" || real_h2load=""
if [ -z "$real_h2load" ] || [ ! -x "$real_h2load" ]; then
  printf 'FAIL setup: could not resolve an executable h2load inside the dev shell\n' >&2
  exit 1
fi
{
  printf '#!/usr/bin/env bash\n'
  printf 'set -u\n'
  printf 'real_h2load=%q\n' "$real_h2load"
  printf 'argv_log=%q\n' "$argv_log"
  printf 'if [ "${1:-}" = "--version" ]; then\n'
  printf '  exec "$real_h2load" "$@"\n'
  printf 'fi\n'
  printf 'line="argc=$#"\n'
  printf 'for arg in "$@"; do line="$line $arg"; done\n'
  printf 'printf "%%s\\n" "$line" >>"$argv_log"\n'
  printf 'exec "$real_h2load" "$@"\n'
} >"$shim_dir/h2load"
chmod +x "$shim_dir/h2load"

is_number() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]
}

is_integer() {
  [[ $1 =~ ^[0-9]+$ ]]
}

is_latency() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$ ]]
}

has_token() {
  # $1 = space-separated token list, $2 = expected exact token.
  local candidate
  for candidate in $1; do
    if [ "$candidate" = "$2" ]; then
      return 0
    fi
  done
  return 1
}

count_tokens() {
  local -a toks=()
  read -r -a toks <<< "$1"
  printf '%s\n' "${#toks[@]}"
}

has_csv_entry() {
  # $1 = comma-separated list, $2 = expected exact entry.
  local candidate
  local -a parts=()
  IFS=',' read -r -a parts <<< "$1"
  for candidate in "${parts[@]}"; do
    if [ "$candidate" = "$2" ]; then
      return 0
    fi
  done
  return 1
}

count_csv_entries() {
  local -a parts=()
  IFS=',' read -r -a parts <<< "$1"
  printf '%s\n' "${#parts[@]}"
}

argv_has() {
  # $1 = flag; remaining arguments = argv tokens.
  local needle="$1" token
  shift
  for token in "$@"; do
    if [ "$token" = "$needle" ]; then
      return 0
    fi
  done
  return 1
}

argv_has_pair() {
  # $1 = flag, $2 = value; remaining arguments = argv tokens.
  local flag="$1" value="$2" i
  shift 2
  local -a tokens=("$@")
  for ((i = 0; i + 1 < ${#tokens[@]}; i++)); do
    if [ "${tokens[$i]}" = "$flag" ] && [ "${tokens[$((i + 1))]}" = "$value" ]; then
      return 0
    fi
  done
  return 1
}

arm_expect() {
  # $1 = arm; prints "route mode topology placement handler_contract protocol workers acceptors".
  local arm="$1" n="${1##*-}"
  case "$arm" in
  h1-shared-*) printf 'serveSharedGroup h1-shared-group carrier-group queued buffered h1 %s %s\n' "$n" "$n" ;;
  h1-pinned-buffered-*) printf 'servePinnedBufferedGroup h1-pinned-buffered carrier-group pinned buffered h1 %s %s\n' "$n" "$n" ;;
  h1-single-queued-*) printf 'serveSingleQueuedBuffered h1-single-queued single queued buffered h1 %s 1\n' "$n" ;;
  h1-single-pinned-*) printf 'serveSinglePinnedStreaming h1-single-pinned single pinned streaming h1 1 1\n' ;;
  h2-shared-*) printf 'serveH2Inline h2-shared carrier-group pinned streaming h2 %s %s\n' "$n" "$n" ;;
  *) return 1 ;;
  esac
}

declared_arms=(h1-shared-1 h1-shared-2 h1-shared-4 h1-shared-8 h1-pinned-buffered-1 h1-pinned-buffered-2 h1-pinned-buffered-4 h1-pinned-buffered-8 h1-single-queued-1 h1-single-queued-2 h1-single-queued-4 h1-single-queued-8 h1-single-pinned-1 h2-shared-1 h2-shared-2 h2-shared-4 h2-shared-8)
expected_seq=()
for arm in "${declared_arms[@]}"; do
  expected_seq+=("1:$arm")
done
for ((i = ${#declared_arms[@]} - 1; i >= 0; i--)); do
  expected_seq+=("2:${declared_arms[$i]}")
done

# Phase: --help usage text and absence of any invocation.
phase_before=$fail
fail=0
help_rc=0
nix develop "path:$PWD" -c bash -c \
  'PATH="$1:$PATH"; shift; exec bash bench/scripts/run-shared-scaling.sh "$@"' \
  _ "$shim_dir" --help >"$help_log" 2>"$help_err" || help_rc=$?
if [ "$help_rc" -ne 0 ]; then
  printf 'FAIL help: exited %d, expected 0\n' "$help_rc" >&2
  fail=1
fi
if [ -s "$argv_log" ]; then
  printf 'FAIL help: h2load was invoked during --help\n' >&2
  fail=1
fi
help_flat="$(tr '\n' ' ' <"$help_log" | tr -s ' ')"
if ! printf '%s\n' "$help_flat" | grep -Fq 'h1-shared-1 h1-shared-2 h1-shared-4 h1-shared-8 h1-pinned-buffered-1 h1-pinned-buffered-2 h1-pinned-buffered-4 h1-pinned-buffered-8 h1-single-queued-1 h1-single-queued-2 h1-single-queued-4 h1-single-queued-8 h1-single-pinned-1 h2-shared-1 h2-shared-2 h2-shared-4 h2-shared-8'; then
  printf 'FAIL help: fixed declared arm sequence missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'h1-shared-n -> bench-serving --mode h1-shared-group --workers n -> route=serveSharedGroup topology=carrier-group placement=queued handler_contract=buffered protocol=h1'; then
  printf 'FAIL help: h1 arm mapping to h1-shared-group/serveSharedGroup with carrier-group/queued/buffered/h1 axes missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'h1-pinned-buffered-n -> bench-serving --mode h1-pinned-buffered --workers n -> route=servePinnedBufferedGroup topology=carrier-group placement=pinned handler_contract=buffered protocol=h1'; then
  printf 'FAIL help: h1-pinned-buffered arm mapping to h1-pinned-buffered/servePinnedBufferedGroup with carrier-group/pinned/buffered/h1 axes missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'h1-single-queued-n -> bench-serving --mode h1-single-queued --workers n -> route=serveSingleQueuedBuffered topology=single placement=queued handler_contract=buffered protocol=h1'; then
  printf 'FAIL help: h1-single-queued arm mapping to h1-single-queued/serveSingleQueuedBuffered with single/queued/buffered/h1 axes missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'h1-single-pinned-1 -> bench-serving --mode h1-single-pinned --workers 1 -> route=serveSinglePinnedStreaming topology=single placement=pinned handler_contract=streaming protocol=h1'; then
  printf 'FAIL help: h1-single-pinned arm mapping to h1-single-pinned/serveSinglePinnedStreaming with single/pinned/streaming/h1 axes missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'h2-shared-n -> bench-serving --mode h2-shared --workers n -> route=serveH2Inline topology=carrier-group placement=pinned handler_contract=streaming protocol=h2'; then
  printf 'FAIL help: h2 arm mapping to h2-shared/serveH2Inline with carrier-group/pinned/streaming/h2 axes missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'n workers = n carriers = n acceptors, one per carrier/worker'; then
  printf 'FAIL help: carrier-group count convention missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'h1-single-queued-n: 1 dedicated acceptor on the caller-owned loop + n queued pool workers'; then
  printf 'FAIL help: h1-single-queued dedicated-acceptor count convention missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'h1-single-pinned-1: 1 acceptor on the caller-owned loop and worker 0 on that loop'; then
  printf 'FAIL help: h1-single-pinned count convention missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'historical single shapes (serveShared, serveH2Shared) are not arms of this driver.'; then
  printf 'FAIL help: out-of-scope statement for historical single shapes missing\n' >&2
  fail=1
fi
if printf '%s\n' "$help_flat" | grep -Fq 'owner-pinned carrier-group buffered h1 shape are not arms'; then
  printf 'FAIL help: owner-pinned carrier-group buffered h1 shape phrase appears in usage text\n' >&2
  fail=1
fi
stale_scope_sample='the single shapes (serveShared, serveH2Shared) and an owner-pinned carrier-group buffered h1 shape are not arms of this driver.'
if ! printf '%s\n' "$stale_scope_sample" | grep -Fq 'owner-pinned carrier-group buffered h1 shape are not arms'; then
  printf 'FAIL help: stale-phrase absence detector control did not match a sample containing the phrase\n' >&2
  fail=1
fi
if printf '%s\n' "$help_flat" | grep -Eq '\bB[345]\b'; then
  printf 'FAIL help: follow-on item name appears in usage text\n' >&2
  fail=1
fi
for default_pair in \
  '--rounds N rounds to run (default: 5)' \
  '--warmup-seconds N same-process discard warmup seconds per run (default: 2)' \
  '--measure-seconds N measured window seconds per run (default: 10)' \
  '--clients N h2load client connections (default: 4)' \
  '--h2-streams N h2load concurrent streams per h2 client (default: 8)'; do
  if ! printf '%s\n' "$help_flat" | grep -Fq -- "$default_pair"; then
    printf 'FAIL help: option line/default missing: %s\n' "$default_pair" >&2
    fail=1
  fi
done
if [ "$fail" -eq 0 ]; then
  printf 'PASS help: exit 0, declared arms, mappings, count convention, out-of-scope statement, defaults, no invocation\n'
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

# Phase: invalid argument validation.
phase_before=$fail
fail=0
bad_rc=0
nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh --rounds 0 \
  >"$bad_out" 2>"$bad_err" || bad_rc=$?
if [ "$bad_rc" -eq 0 ]; then
  printf 'FAIL invalid: --rounds 0 exited 0, expected nonzero\n' >&2
  fail=1
fi
if ! grep -Fq "FAIL --rounds expects a positive integer, got '0'" "$bad_err"; then
  printf 'FAIL invalid: stderr lacks the --rounds positive-integer validation message\n' >&2
  fail=1
fi
if grep -Eq '^(scaling-meta|scaling) ' "$bad_out"; then
  printf 'FAIL invalid: stdout emitted scaling metadata or scaling rows\n' >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS invalid: nonzero exit, validation message, no scaling output\n'
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

# Phase: bounded short-window invocation.
phase_before=$fail
fail=0
prebuild_rc=0
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving' \
  >"$prebuild_log" 2>&1 || prebuild_rc=$?
if [ "$prebuild_rc" -ne 0 ]; then
  printf 'FAIL prebuild: bench-serving build exited %d\n' "$prebuild_rc" >&2
  tail -n 20 "$prebuild_log" >&2
  exit 1
fi
run_rc=0
timeout --kill-after=10s 360s \
  nix develop "path:$PWD" -c bash -c \
  'PATH="$1:$PATH"; shift; exec bash bench/scripts/run-shared-scaling.sh "$@"' \
  _ "$shim_dir" --rounds 2 --warmup-seconds 2 --measure-seconds 1 --clients 2 --h2-streams 4 \
  --out "$out_dir" >"$driver_log" 2>"$driver_err" || run_rc=$?
if [ "$run_rc" -ne 0 ]; then
  if [ "$run_rc" -eq 124 ] || [ "$run_rc" -eq 137 ]; then
    printf 'FAIL driver: timed out within the 360s bound\n' >&2
  else
    printf 'FAIL driver: exited %d within the 360s bound\n' "$run_rc" >&2
  fi
  tail -n 20 "$driver_err" >&2
  tail -n 20 "$driver_log" >&2
  exit 1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS driver: exit 0 within the 360s bound\n'
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

# Phase: metadata lines, keyed and bound.
phase_before=$fail
fail=0
declare -A meta=()
declare -a meta_keys_seen=()
meta_count=0
while IFS= read -r line; do
  case "$line" in
  'scaling-meta '*)
    entry="${line#scaling-meta }"
    case "$entry" in
    *=*) ;;
    *)
      printf 'FAIL meta: malformed scaling-meta line %s\n' "$line" >&2
      fail=1
      continue
      ;;
    esac
    key="${entry%%=*}"
    value="${entry#*=}"
    meta_count=$((meta_count + 1))
    if [ -z "$key" ]; then
      printf 'FAIL meta: empty key in %s\n' "$line" >&2
      fail=1
      continue
    fi
    if [ -n "${meta[$key]+x}" ]; then
      printf 'FAIL meta: key %s appears more than once\n' "$key" >&2
      fail=1
      continue
    fi
    if [ -z "$value" ]; then
      printf 'FAIL meta: key %s has an empty value\n' "$key" >&2
      fail=1
    fi
    meta[$key]="$value"
    meta_keys_seen+=("$key")
    ;;
  esac
done <"$driver_log"
expected_meta_keys=(timestamp h2load_version lean_version git_head uname out_dir arms rounds \
  warmup_seconds measure_seconds clients h2_streams alternation mode_mapping route_mapping \
  count_convention workers acceptors nproc nproc_all lscpu_architecture lscpu_cpus \
  lscpu_online_cpus lscpu_threads_per_core lscpu_cores_per_socket lscpu_sockets \
  lscpu_numa_nodes lscpu_model_name lscpu_cpu_max_mhz cpu_online cpus_allowed_list \
  OMP_NUM_THREADS LEAN_NUM_THREADS)
if [ "$meta_count" -ne 33 ]; then
  printf 'FAIL meta: %d scaling-meta lines, expected exactly 33\n' "$meta_count" >&2
  fail=1
fi
for key in "${expected_meta_keys[@]}"; do
  if [ -z "${meta[$key]+x}" ]; then
    printf 'FAIL meta: key %s missing\n' "$key" >&2
    fail=1
  elif [ -z "${meta[$key]}" ]; then
    printf 'FAIL meta: key %s has an empty value\n' "$key" >&2
    fail=1
  fi
done
for key in "${meta_keys_seen[@]}"; do
  known=0
  for expected_key in "${expected_meta_keys[@]}"; do
    if [ "$key" = "$expected_key" ]; then
      known=1
      break
    fi
  done
  if [ "$known" -eq 0 ]; then
    printf 'FAIL meta: unexpected key %s\n' "$key" >&2
    fail=1
  fi
done
if [ "${meta[out_dir]:-}" != "$out_dir" ]; then
  printf 'FAIL meta: out_dir=%s does not equal supplied --out %s\n' "${meta[out_dir]:-}" "$out_dir" >&2
  fail=1
fi
expected_arms='h1-shared-1 h1-shared-2 h1-shared-4 h1-shared-8 h1-pinned-buffered-1 h1-pinned-buffered-2 h1-pinned-buffered-4 h1-pinned-buffered-8 h1-single-queued-1 h1-single-queued-2 h1-single-queued-4 h1-single-queued-8 h1-single-pinned-1 h2-shared-1 h2-shared-2 h2-shared-4 h2-shared-8'
if [ "${meta[arms]:-}" != "$expected_arms" ]; then
  printf 'FAIL meta: arms=%s, expected the declared seventeen arms in order\n' "${meta[arms]:-}" >&2
  fail=1
fi
if [ "${meta[rounds]:-}" != 2 ] || [ "${meta[warmup_seconds]:-}" != 2 ] ||
  [ "${meta[measure_seconds]:-}" != 1 ] || [ "${meta[clients]:-}" != 2 ] ||
  [ "${meta[h2_streams]:-}" != 4 ]; then
  printf 'FAIL meta: override values not bound to rounds=2 warmup_seconds=2 measure_seconds=1 clients=2 h2_streams=4\n' >&2
  fail=1
fi
if ! printf '%s\n' "${meta[alternation]:-}" | grep -Fq 'odd rounds run the declared arm order' ||
  ! printf '%s\n' "${meta[alternation]:-}" | grep -Fq 'even rounds run the exact reverse order'; then
  printf 'FAIL meta: alternation wording missing declared/reverse order\n' >&2
  fail=1
fi
if ! printf '%s\n' "${meta[count_convention]:-}" | grep -Fq 'n workers = n carriers = n acceptors, one per carrier (one acceptor per carrier/worker)' ||
  ! printf '%s\n' "${meta[count_convention]:-}" | grep -Fq 'h1-single-queued-n: 1 dedicated acceptor on the caller-owned loop + n queued pool workers' ||
  ! printf '%s\n' "${meta[count_convention]:-}" | grep -Fq 'h1-single-pinned-1: 1 acceptor on the caller-owned loop and worker 0 on that loop' ||
  ! printf '%s\n' "${meta[count_convention]:-}" | grep -Fq 'historical single shapes (serveShared, serveH2Shared) are not arms of this driver'; then
  printf 'FAIL meta: count_convention missing carrier-group, h1-single-queued, h1-single-pinned, or historical single wording\n' >&2
  fail=1
fi
if [ "$(count_tokens "${meta[mode_mapping]:-}")" -ne 17 ]; then
  printf 'FAIL meta: mode_mapping does not carry exactly seventeen entries\n' >&2
  fail=1
fi
if [ "$(count_tokens "${meta[route_mapping]:-}")" -ne 17 ]; then
  printf 'FAIL meta: route_mapping does not carry exactly seventeen entries\n' >&2
  fail=1
fi
if [ "$(count_csv_entries "${meta[workers]:-}")" -ne 17 ]; then
  printf 'FAIL meta: workers does not carry exactly seventeen entries\n' >&2
  fail=1
fi
if [ "$(count_csv_entries "${meta[acceptors]:-}")" -ne 17 ]; then
  printf 'FAIL meta: acceptors does not carry exactly seventeen entries\n' >&2
  fail=1
fi
for arm in "${declared_arms[@]}"; do
  if ! exp="$(arm_expect "$arm")"; then
    printf 'FAIL meta: unknown arm %s in expected mapping\n' "$arm" >&2
    fail=1
    continue
  fi
  read -r exp_route exp_mode exp_topology exp_placement exp_hc exp_proto exp_workers exp_acceptors <<<"$exp"
  mode_entry="$arm=mode:$exp_mode,topology:$exp_topology,placement:$exp_placement,handler_contract:$exp_hc,protocol:$exp_proto,workers:$exp_workers,acceptors:$exp_acceptors"
  route_entry="$arm=route:$exp_route,topology:$exp_topology,placement:$exp_placement,handler_contract:$exp_hc,protocol:$exp_proto,workers:$exp_workers,acceptors:$exp_acceptors"
  if ! has_token "${meta[mode_mapping]:-}" "$mode_entry"; then
    printf 'FAIL meta: mode_mapping lacks exact entry %s\n' "$mode_entry" >&2
    fail=1
  fi
  if ! has_token "${meta[route_mapping]:-}" "$route_entry"; then
    printf 'FAIL meta: route_mapping lacks exact entry %s\n' "$route_entry" >&2
    fail=1
  fi
  if ! has_csv_entry "${meta[workers]:-}" "$arm:$exp_workers"; then
    printf 'FAIL meta: workers lacks entry %s:%s\n' "$arm" "$exp_workers" >&2
    fail=1
  fi
  if ! has_csv_entry "${meta[acceptors]:-}" "$arm:$exp_acceptors"; then
    printf 'FAIL meta: acceptors lacks entry %s:%s\n' "$arm" "$exp_acceptors" >&2
    fail=1
  fi
done
env_obs="$(nix develop "path:$PWD" -c bash -c 'printf "nproc=%s\n" "$(nproc)"; printf "nproc_all=%s\n" "$(nproc --all)"; printf "omp=%s\n" "${OMP_NUM_THREADS:-unset}"; printf "lean=%s\n" "${LEAN_NUM_THREADS:-unset}"' 2>/dev/null)"
obs_nproc=""
obs_nproc_all=""
obs_omp=""
obs_lean=""
while IFS='=' read -r obs_key obs_value; do
  case "$obs_key" in
  nproc) obs_nproc="$obs_value" ;;
  nproc_all) obs_nproc_all="$obs_value" ;;
  omp) obs_omp="$obs_value" ;;
  lean) obs_lean="$obs_value" ;;
  esac
done <<<"$env_obs"
if ! is_integer "${meta[nproc]:-}" || [ "${meta[nproc]:-}" != "$obs_nproc" ]; then
  printf 'FAIL meta: nproc=%s does not match same-environment observed %s\n' "${meta[nproc]:-}" "$obs_nproc" >&2
  fail=1
fi
if ! is_integer "${meta[nproc_all]:-}" || [ "${meta[nproc_all]:-}" != "$obs_nproc_all" ]; then
  printf 'FAIL meta: nproc_all=%s does not match same-environment observed %s\n' "${meta[nproc_all]:-}" "$obs_nproc_all" >&2
  fail=1
fi
if [ -z "${meta[OMP_NUM_THREADS]:-}" ] || [ "${meta[OMP_NUM_THREADS]:-}" != "$obs_omp" ]; then
  printf 'FAIL meta: OMP_NUM_THREADS=%s does not match same-environment observed %s\n' "${meta[OMP_NUM_THREADS]:-}" "$obs_omp" >&2
  fail=1
fi
if [ -z "${meta[LEAN_NUM_THREADS]:-}" ] || [ "${meta[LEAN_NUM_THREADS]:-}" != "$obs_lean" ]; then
  printf 'FAIL meta: LEAN_NUM_THREADS=%s does not match same-environment observed %s\n' "${meta[LEAN_NUM_THREADS]:-}" "$obs_lean" >&2
  fail=1
fi
if ! [[ "${meta[timestamp]:-}" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]]; then
  printf 'FAIL meta: timestamp=%s is not RFC3339-like\n' "${meta[timestamp]:-}" >&2
  fail=1
fi
for key in h2load_version lean_version git_head uname; do
  if [ -z "${meta[$key]:-}" ]; then
    printf 'FAIL meta: %s is empty\n' "$key" >&2
    fail=1
  fi
done
meta_file="$out_dir/metadata.txt"
if [ ! -s "$meta_file" ]; then
  printf 'FAIL meta: %s missing or empty\n' "$meta_file" >&2
  fail=1
else
  if ! grep -Fxq "timestamp=${meta[timestamp]:-}" "$meta_file"; then
    printf 'FAIL meta: metadata.txt lacks the emitted timestamp line\n' >&2
    fail=1
  fi
  if ! grep -Fxq "uname=${meta[uname]:-}" "$meta_file"; then
    printf 'FAIL meta: metadata.txt lacks the emitted uname line\n' >&2
    fail=1
  fi
  if ! grep -Fxq "nproc=${meta[nproc]:-}" "$meta_file"; then
    printf 'FAIL meta: metadata.txt lacks the emitted nproc line\n' >&2
    fail=1
  fi
  if ! grep -Fq -- '--- lscpu ---' "$meta_file"; then
    printf 'FAIL meta: metadata.txt lacks the lscpu section\n' >&2
    fail=1
  fi
  if ! grep -q '^Cpus_allowed_list:' "$meta_file"; then
    printf 'FAIL meta: metadata.txt lacks the process affinity Cpus_allowed_list line\n' >&2
    fail=1
  fi
  if ! grep -Fxq "OMP_NUM_THREADS=${meta[OMP_NUM_THREADS]:-}" "$meta_file" ||
    ! grep -Fxq "LEAN_NUM_THREADS=${meta[LEAN_NUM_THREADS]:-}" "$meta_file"; then
    printf 'FAIL meta: metadata.txt lacks the emitted thread-env lines\n' >&2
    fail=1
  fi
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS meta: 33 keyed lines bound to overrides, mappings, environment, and metadata.txt\n'
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

# Phase: scaling rows — exact grammar, order, arm mapping, and relations.
phase_before=$fail
fail=0
declare -a scal_round=() scal_arm=() scal_port=() scal_server_conn=() scal_parsed=()
scaling_count=0
# The pattern is a fixed program constant, not an expression of this shell.
# shellcheck disable=SC2016
scaling_re='^scaling round=([0-9]+) arm=([^ ]+) route=([^ ]+) mode=([^ ]+) topology=([^ ]+) placement=([^ ]+) handler_contract=([^ ]+) protocol=([^ ]+) workers=([0-9]+) acceptors=([0-9]+) url_port=([0-9]+) req_s=([^ ]+) p50=([^ ]+) p99=([^ ]+) completed=([0-9]+) failed=([0-9]+) errored=([0-9]+) timeout=([0-9]+) wall_s=([^ ]+) h2load_finished_s=([^ ]+) warmup_s=([0-9]+) measure_s=([0-9]+) server_cpu_s=([^ ]+) client_cpu_s=([^ ]+) load_before=([^ ]+) load_after=([^ ]+) server_connections=([0-9]+) client_connections=([0-9]+)$'
check_number_field() {
  if ! is_number "$2"; then
    printf 'FAIL scaling rows: %s=%s is not a non-negative number\n' "$1" "$2" >&2
    fail=1
  fi
}
check_latency_field() {
  if ! is_latency "$2"; then
    printf 'FAIL scaling rows: %s=%s is not a latency with a unit\n' "$1" "$2" >&2
    fail=1
  fi
}
while IFS= read -r line; do
  case "$line" in
  'scaling '*)
    idx="$scaling_count"
    scaling_count=$((scaling_count + 1))
    if [[ "$line" =~ $scaling_re ]]; then
      s_round="${BASH_REMATCH[1]}"
      s_arm="${BASH_REMATCH[2]}"
      s_route="${BASH_REMATCH[3]}"
      s_mode="${BASH_REMATCH[4]}"
      s_topology="${BASH_REMATCH[5]}"
      s_placement="${BASH_REMATCH[6]}"
      s_hc="${BASH_REMATCH[7]}"
      s_proto="${BASH_REMATCH[8]}"
      s_workers="${BASH_REMATCH[9]}"
      s_acceptors="${BASH_REMATCH[10]}"
      s_port="${BASH_REMATCH[11]}"
      s_req_s="${BASH_REMATCH[12]}"
      s_p50="${BASH_REMATCH[13]}"
      s_p99="${BASH_REMATCH[14]}"
      s_completed="${BASH_REMATCH[15]}"
      s_failed="${BASH_REMATCH[16]}"
      s_errored="${BASH_REMATCH[17]}"
      s_timeout="${BASH_REMATCH[18]}"
      s_wall_s="${BASH_REMATCH[19]}"
      s_finished_s="${BASH_REMATCH[20]}"
      s_warmup_s="${BASH_REMATCH[21]}"
      s_measure_s="${BASH_REMATCH[22]}"
      s_server_cpu_s="${BASH_REMATCH[23]}"
      s_client_cpu_s="${BASH_REMATCH[24]}"
      s_load_before="${BASH_REMATCH[25]}"
      s_load_after="${BASH_REMATCH[26]}"
      s_server_connections="${BASH_REMATCH[27]}"
      s_client_connections="${BASH_REMATCH[28]}"
      scal_parsed[$idx]=1
      scal_round[$idx]="$s_round"
      scal_arm[$idx]="$s_arm"
      scal_port[$idx]="$s_port"
      scal_server_conn[$idx]="$s_server_connections"
      if [ "$idx" -lt "${#expected_seq[@]}" ]; then
        if [ "$s_round:$s_arm" != "${expected_seq[$idx]}" ]; then
          printf 'FAIL scaling rows: row %d is round=%s arm=%s, expected %s\n' \
            "$idx" "$s_round" "$s_arm" "${expected_seq[$idx]}" >&2
          fail=1
        fi
      else
        printf 'FAIL scaling rows: unexpected extra scaling row round=%s arm=%s\n' "$s_round" "$s_arm" >&2
        fail=1
      fi
      if ! exp="$(arm_expect "$s_arm")"; then
        printf 'FAIL scaling rows: unknown arm %s\n' "$s_arm" >&2
        fail=1
      else
        read -r exp_route exp_mode exp_topology exp_placement exp_hc exp_proto exp_workers exp_acceptors <<<"$exp"
        if [ "$s_route" != "$exp_route" ] || [ "$s_mode" != "$exp_mode" ] ||
          [ "$s_topology" != "$exp_topology" ] || [ "$s_placement" != "$exp_placement" ] ||
          [ "$s_hc" != "$exp_hc" ] || [ "$s_proto" != "$exp_proto" ] ||
          [ "$s_workers" != "$exp_workers" ] || [ "$s_acceptors" != "$exp_acceptors" ]; then
          printf 'FAIL scaling rows: round=%s arm=%s mapping mismatch (route=%s mode=%s topology=%s placement=%s handler_contract=%s protocol=%s workers=%s acceptors=%s)\n' \
            "$s_round" "$s_arm" "$s_route" "$s_mode" "$s_topology" "$s_placement" "$s_hc" \
            "$s_proto" "$s_workers" "$s_acceptors" >&2
          fail=1
        fi
      fi
      if [ "$s_port" -lt 1 ] || [ "$s_port" -gt 65535 ]; then
        printf 'FAIL scaling rows: url_port=%s out of port range\n' "$s_port" >&2
        fail=1
      fi
      check_number_field req_s "$s_req_s"
      check_latency_field p50 "$s_p50"
      check_latency_field p99 "$s_p99"
      if [ "$s_completed" -le 0 ]; then
        printf 'FAIL scaling rows: round=%s arm=%s completed=%s, expected positive completed requests\n' \
          "$s_round" "$s_arm" "$s_completed" >&2
        fail=1
      fi
      if [ "$s_failed" -ne 0 ] || [ "$s_errored" -ne 0 ] || [ "$s_timeout" -ne 0 ]; then
        printf 'FAIL scaling rows: round=%s arm=%s failed=%s errored=%s timeout=%s, expected zero\n' \
          "$s_round" "$s_arm" "$s_failed" "$s_errored" "$s_timeout" >&2
        fail=1
      fi
      check_number_field wall_s "$s_wall_s"
      check_number_field h2load_finished_s "$s_finished_s"
      if [ "$s_warmup_s" -ne 2 ] || [ "$s_measure_s" -ne 1 ]; then
        printf 'FAIL scaling rows: round=%s arm=%s warmup_s=%s measure_s=%s, expected 2 and 1\n' \
          "$s_round" "$s_arm" "$s_warmup_s" "$s_measure_s" >&2
        fail=1
      fi
      check_number_field server_cpu_s "$s_server_cpu_s"
      check_number_field client_cpu_s "$s_client_cpu_s"
      check_number_field load_before "$s_load_before"
      check_number_field load_after "$s_load_after"
      if [ "$s_server_connections" -le 0 ]; then
        printf 'FAIL scaling rows: round=%s arm=%s server_connections=%s, expected positive\n' \
          "$s_round" "$s_arm" "$s_server_connections" >&2
        fail=1
      fi
      if [ "$s_client_connections" -ne 2 ]; then
        printf 'FAIL scaling rows: round=%s arm=%s client_connections=%s, expected 2\n' \
          "$s_round" "$s_arm" "$s_client_connections" >&2
        fail=1
      fi
    else
      printf 'FAIL scaling rows: malformed scaling row %s\n' "$line" >&2
      fail=1
      scal_parsed[$idx]=0
      scal_round[$idx]=""
      scal_arm[$idx]=""
      scal_port[$idx]=""
      scal_server_conn[$idx]=""
    fi
    ;;
  esac
done <"$driver_log"
if [ "$scaling_count" -ne 34 ]; then
  printf 'FAIL scaling rows: %d scaling rows, expected exactly 34\n' "$scaling_count" >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS scaling: 34 rows in alternating order, grammar, mapping, numeric relations bound\n'
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

# Phase: scaling-connection rows grouped after each scaling row.
phase_before=$fail
fail=0
# The pattern is a fixed program constant, not an expression of this shell.
# shellcheck disable=SC2016
conn_re='^scaling-connection round=([0-9]+) arm=([^ ]+) accepted_loop=([0-9]+|none) connections=([0-9]+)$'
cur_idx=-1
cur_rows=0
cur_sum=0
cur_prev=-2
cur_expected=""
conn_total_rows=0
conn_before=0
finish_conn_block() {
  if [ "$cur_idx" -lt 0 ]; then
    return
  fi
  if [ "$cur_rows" -eq 0 ]; then
    printf 'FAIL scaling-connection: no row after scaling row %d\n' "$cur_idx" >&2
    fail=1
  fi
  if [ -n "$cur_expected" ] && [ "$cur_sum" -ne "$cur_expected" ]; then
    printf 'FAIL scaling-connection: block for round=%s arm=%s sums to %d, expected server_connections=%s\n' \
      "${scal_round[$cur_idx]:-}" "${scal_arm[$cur_idx]:-}" "$cur_sum" "$cur_expected" >&2
    fail=1
  fi
}
while IFS= read -r line; do
  [ -n "$line" ] || continue
  case "$line" in
  'scaling '*)
    finish_conn_block
    cur_idx=$((cur_idx + 1))
    cur_rows=0
    cur_sum=0
    cur_prev=-2
    if [ "$cur_idx" -lt "${#scal_server_conn[@]}" ] && [ -n "${scal_server_conn[$cur_idx]:-}" ]; then
      cur_expected="${scal_server_conn[$cur_idx]}"
    else
      cur_expected=""
    fi
    ;;
  'scaling-connection '*)
    conn_total_rows=$((conn_total_rows + 1))
    if [ "$cur_idx" -lt 0 ]; then
      conn_before=$((conn_before + 1))
      printf 'FAIL scaling-connection: row appears before the first scaling row: %s\n' "$line" >&2
      fail=1
      continue
    fi
    cur_rows=$((cur_rows + 1))
    if [[ "$line" =~ $conn_re ]]; then
      c_round="${BASH_REMATCH[1]}"
      c_arm="${BASH_REMATCH[2]}"
      c_loop="${BASH_REMATCH[3]}"
      c_conn="${BASH_REMATCH[4]}"
      c_expected_round="${scal_round[$cur_idx]:-}"
      c_expected_arm="${scal_arm[$cur_idx]:-}"
      if [ "$c_round" != "$c_expected_round" ] || [ "$c_arm" != "$c_expected_arm" ]; then
        printf 'FAIL scaling-connection: row round=%s arm=%s does not match preceding scaling row round=%s arm=%s\n' \
          "$c_round" "$c_arm" "$c_expected_round" "$c_expected_arm" >&2
        fail=1
      fi
      if [ "$c_conn" -lt 1 ]; then
        printf 'FAIL scaling-connection: connections=%s is not a positive integer\n' "$c_conn" >&2
        fail=1
      fi
      if [ "$c_loop" = none ]; then
        sortkey=-1
      else
        sortkey=$((10#$c_loop))
      fi
      if [ "$sortkey" -le "$cur_prev" ]; then
        printf 'FAIL scaling-connection: accepted_loop=%s is not sorted strictly after the previous loop key\n' "$c_loop" >&2
        fail=1
      fi
      cur_prev="$sortkey"
      cur_sum=$((cur_sum + c_conn))
    else
      printf 'FAIL scaling-connection: malformed scaling-connection row %s\n' "$line" >&2
      fail=1
    fi
    ;;
  'scaling-meta '*)
    if [ "$cur_idx" -ge 0 ]; then
      printf 'FAIL scaling-connection: scaling-meta line appears after a scaling row: %s\n' "$line" >&2
      fail=1
    fi
    ;;
  *)
    if [ "$cur_idx" -ge 0 ]; then
      printf 'FAIL scaling-connection: unexpected line between scaling rows: %s\n' "$line" >&2
      fail=1
    fi
    ;;
  esac
done <"$driver_log"
finish_conn_block
if [ "$conn_total_rows" -lt 34 ]; then
  printf 'FAIL scaling-connection: %d rows total, expected at least 34\n' "$conn_total_rows" >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS scaling-connection: %d rows grouped after each scaling row, sorted, block sums bound\n' "$conn_total_rows"
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

# Phase: h2load argv — 34 invocations in driver order, flags and target ports
# bound to the corresponding scaling rows.
phase_before=$fail
fail=0
declare -a argv_lines=()
while IFS= read -r line; do
  [ -n "$line" ] || continue
  argv_lines+=("$line")
done <"$argv_log"
if [ "${#argv_lines[@]}" -ne 34 ]; then
  printf 'FAIL argv: %d h2load invocations recorded, expected exactly 34\n' "${#argv_lines[@]}" >&2
  fail=1
fi
for idx in "${!argv_lines[@]}"; do
  line="${argv_lines[$idx]}"
  read -r -a toks <<<"$line"
  if [ "${#toks[@]}" -lt 1 ]; then
    printf 'FAIL argv: invocation %d has empty record\n' "$idx" >&2
    fail=1
    continue
  fi
  argc_token="${toks[0]}"
  if ! [[ "$argc_token" =~ ^argc=([0-9]+)$ ]]; then
    printf 'FAIL argv: invocation %d record has malformed argc prefix %s\n' "$idx" "$argc_token" >&2
    fail=1
    continue
  fi
  declared_argc="${BASH_REMATCH[1]}"
  args=("${toks[@]:1}")
  if [ "$declared_argc" -ne "${#args[@]}" ]; then
    printf 'FAIL argv: invocation %d argc=%s but recorded %d arguments\n' "$idx" "$declared_argc" "${#args[@]}" >&2
    fail=1
  fi
  if [ "$idx" -lt "${#expected_seq[@]}" ]; then
    seq="${expected_seq[$idx]}"
    rnd="${seq%%:*}"
    arm="${seq#*:}"
  else
    rnd=""
    arm=""
  fi
  if [ "$idx" -lt "${#scal_round[@]}" ] && [ "${scal_round[$idx]}" = "$rnd" ] &&
    [ "${scal_arm[$idx]}" = "$arm" ]; then
    :
  else
    printf 'FAIL argv: invocation %d does not bind to scaling row round=%s arm=%s\n' "$idx" "$rnd" "$arm" >&2
    fail=1
  fi
  case "$arm" in
  h1-shared-* | h1-pinned-buffered-* | h1-single-queued-* | h1-single-pinned-*)
    if ! argv_has "--h1" "${args[@]}"; then
      printf 'FAIL argv: invocation %d (%s) lacks --h1\n' "$idx" "$arm" >&2
      fail=1
    fi
    if ! argv_has_pair "-c" "2" "${args[@]}"; then
      printf 'FAIL argv: invocation %d (%s) lacks -c 2\n' "$idx" "$arm" >&2
      fail=1
    fi
    if ! argv_has_pair "-D" "1" "${args[@]}"; then
      printf 'FAIL argv: invocation %d (%s) lacks -D 1\n' "$idx" "$arm" >&2
      fail=1
    fi
    if ! argv_has "--warm-up-time=2" "${args[@]}"; then
      printf 'FAIL argv: invocation %d (%s) lacks --warm-up-time=2\n' "$idx" "$arm" >&2
      fail=1
    fi
    if argv_has "-p" "${args[@]}"; then
      printf 'FAIL argv: invocation %d (%s) carries -p\n' "$idx" "$arm" >&2
      fail=1
    fi
    if argv_has "-m" "${args[@]}"; then
      printf 'FAIL argv: invocation %d (%s) carries -m\n' "$idx" "$arm" >&2
      fail=1
    fi
    ;;
  h2-shared-*)
    if ! argv_has_pair "-p" "h2c" "${args[@]}"; then
      printf 'FAIL argv: invocation %d (%s) lacks -p h2c\n' "$idx" "$arm" >&2
      fail=1
    fi
    if ! argv_has_pair "-m" "4" "${args[@]}"; then
      printf 'FAIL argv: invocation %d (%s) lacks -m 4\n' "$idx" "$arm" >&2
      fail=1
    fi
    if ! argv_has_pair "-c" "2" "${args[@]}"; then
      printf 'FAIL argv: invocation %d (%s) lacks -c 2\n' "$idx" "$arm" >&2
      fail=1
    fi
    if ! argv_has_pair "-D" "1" "${args[@]}"; then
      printf 'FAIL argv: invocation %d (%s) lacks -D 1\n' "$idx" "$arm" >&2
      fail=1
    fi
    if ! argv_has "--warm-up-time=2" "${args[@]}"; then
      printf 'FAIL argv: invocation %d (%s) lacks --warm-up-time=2\n' "$idx" "$arm" >&2
      fail=1
    fi
    if argv_has "--h1" "${args[@]}"; then
      printf 'FAIL argv: invocation %d (%s) carries --h1\n' "$idx" "$arm" >&2
      fail=1
    fi
    ;;
  *)
    if [ -n "$arm" ]; then
      printf 'FAIL argv: invocation %d has unknown arm %s\n' "$idx" "$arm" >&2
      fail=1
    fi
    ;;
  esac
  url_count=0
  url_port=""
  for token in "${args[@]}"; do
    if [[ "$token" =~ ^http://127\.0\.0\.1:([0-9]+)/$ ]]; then
      url_count=$((url_count + 1))
      url_port="${BASH_REMATCH[1]}"
    fi
    case "$token" in
    -n | -n[0-9]*)
      printf 'FAIL argv: invocation %d (%s) carries request-count flag %s\n' "$idx" "$arm" "$token" >&2
      fail=1
      ;;
    esac
    case "$token" in
    h1-serve | node-h1 | h1-shared | hyper-h1 | h1-dispatched-1 | h1-dispatched-n | h1-dispatched-mailbox | h2-serve | h2-serve-m1 | h2-serve-4 | h2-inline | h2-inline-m1 | h2-inline-4 | h2-shared | h2-shared-m1 | h2-shared-4 | node-h2 | node-h2-m1 | hyper-h2 | hyper-h2-m1)
      printf 'FAIL argv: invocation %d (%s) carries old matrix arm/mode %s\n' "$idx" "$arm" "$token" >&2
      fail=1
      ;;
    esac
  done
  if [ "$url_count" -ne 1 ]; then
    printf 'FAIL argv: invocation %d (%s) has %d loopback target URLs, expected exactly 1\n' "$idx" "$arm" "$url_count" >&2
    fail=1
  elif [ "$idx" -lt "${#scal_port[@]}" ] && [ "${scal_port[$idx]}" = "$url_port" ]; then
    :
  else
    printf 'FAIL argv: invocation %d (%s) target port %s does not equal scaling row url_port %s\n' \
      "$idx" "$arm" "$url_port" "${scal_port[$idx]:-missing}" >&2
    fail=1
  fi
done
if [ "$fail" -eq 0 ]; then
  printf 'PASS argv: 34 invocations in alternating order, duration flags bound, target ports bound to scaling rows\n'
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

# Phase: raw/output files and fixed-arm exclusivity.
phase_before=$fail
fail=0
declare -a expected_files=()
for rnd in 1 2; do
  for arm in "${declared_arms[@]}"; do
    expected_files+=("$arm-r$rnd.txt")
  done
done
expected_files+=(metadata.txt)
declare -a actual_entries=()
mapfile -t actual_entries < <(find "$out_dir" -mindepth 1 -maxdepth 1 -printf '%f\n' | sort)
if [ "${#actual_entries[@]}" -ne 35 ]; then
  printf 'FAIL files: %d entries under --out, expected exactly 35\n' "${#actual_entries[@]}" >&2
  fail=1
fi
for name in "${expected_files[@]}"; do
  if [ ! -f "$out_dir/$name" ]; then
    printf 'FAIL files: expected file %s missing\n' "$name" >&2
    fail=1
  elif [ ! -s "$out_dir/$name" ]; then
    printf 'FAIL files: expected file %s is empty\n' "$name" >&2
    fail=1
  fi
done
for entry in "${actual_entries[@]}"; do
  known=0
  for name in "${expected_files[@]}"; do
    if [ "$entry" = "$name" ]; then
      known=1
      break
    fi
  done
  if [ "$known" -eq 0 ]; then
    printf 'FAIL files: unexpected entry %s under --out\n' "$entry" >&2
    fail=1
  fi
done
if [ "$fail" -eq 0 ]; then
  printf 'PASS files: exactly 35 non-empty files (34 raw h2load files plus metadata.txt)\n'
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

exit "$fail"

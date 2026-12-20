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
# h1-carrier-group-queued-buffered-n -> bench-serving --mode
# h1-carrier-group-queued-buffered -> serveH1CarrierGroupQueuedBuffered
# (carrier-group / queued / buffered / h1),
# h1-carrier-group-pinned-buffered-n -> bench-serving --mode
# h1-carrier-group-pinned-buffered -> serveH1CarrierGroupPinnedBuffered
# (carrier-group / pinned / buffered / h1),
# h1-single-queued-buffered-n -> bench-serving --mode
# h1-single-queued-buffered -> serveH1SingleQueuedBuffered
# (single / queued / buffered / h1), h1-single-pinned-streaming-1 ->
# bench-serving --mode h1-single-pinned-streaming ->
# serveH1SinglePinnedStreaming (single / pinned / streaming / h1), and
# h2-carrier-group-pinned-streaming-inline-n -> bench-serving --mode
# h2-carrier-group-pinned-streaming-inline ->
# serveH2CarrierGroupPinnedStreamingInline (carrier-group / pinned / streaming
# / h2) mappings, the count convention (carrier-group n workers = n carriers =
# n acceptors, one per carrier/worker; h1-single-queued-buffered-n is 1
# dedicated acceptor on the caller-owned loop plus n queued pool workers;
# h1-single-pinned-streaming-1 is 1 acceptor on the caller-owned loop and
# worker 0 on that loop), the out-of-scope statement (the historical single
# shapes serveH1SinglePinnedBuffered/serveH2SinglePinnedStreaming are not arms,
# with no owner-pinned carrier-group buffered h1 shape and no follow-on item
# names), and the option defaults,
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
  # shellcheck disable=SC2016 # generated shim line: single quotes are literal output
  printf 'if [ "${1:-}" = "--version" ]; then\n'
  # shellcheck disable=SC2016 # generated shim line: single quotes are literal output
  printf '  exec "$real_h2load" "$@"\n'
  printf 'fi\n'
  printf 'line="argc=$#"\n'
  # shellcheck disable=SC2016 # generated shim line: single quotes are literal output
  printf 'for arg in "$@"; do line="$line $arg"; done\n'
  # shellcheck disable=SC2016 # generated shim line: single quotes are literal output
  printf 'printf "%%s\\n" "$line" >>"$argv_log"\n'
  # shellcheck disable=SC2016 # generated shim line: single quotes are literal output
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
  read -r -a toks <<<"$1"
  printf '%s\n' "${#toks[@]}"
}

has_csv_entry() {
  # $1 = comma-separated list, $2 = expected exact entry.
  local candidate
  local -a parts=()
  IFS=',' read -r -a parts <<<"$1"
  for candidate in "${parts[@]}"; do
    if [ "$candidate" = "$2" ]; then
      return 0
    fi
  done
  return 1
}

count_csv_entries() {
  local -a parts=()
  IFS=',' read -r -a parts <<<"$1"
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
  h1-carrier-group-queued-buffered-*) printf 'serveH1CarrierGroupQueuedBuffered h1-carrier-group-queued-buffered carrier-group queued buffered h1 %s %s\n' "$n" "$n" ;;
  h1-carrier-group-pinned-buffered-*) printf 'serveH1CarrierGroupPinnedBuffered h1-carrier-group-pinned-buffered carrier-group pinned buffered h1 %s %s\n' "$n" "$n" ;;
  h1-single-queued-buffered-*) printf 'serveH1SingleQueuedBuffered h1-single-queued-buffered single queued buffered h1 %s 1\n' "$n" ;;
  h1-single-pinned-streaming-*) printf 'serveH1SinglePinnedStreaming h1-single-pinned-streaming single pinned streaming h1 1 1\n' ;;
  h2-carrier-group-pinned-streaming-inline-*) printf 'serveH2CarrierGroupPinnedStreamingInline h2-carrier-group-pinned-streaming-inline carrier-group pinned streaming h2 %s %s\n' "$n" "$n" ;;
  *) return 1 ;;
  esac
}

declared_arms=(h1-carrier-group-queued-buffered-1 h1-carrier-group-queued-buffered-2 h1-carrier-group-queued-buffered-4 h1-carrier-group-queued-buffered-8 h1-carrier-group-pinned-buffered-1 h1-carrier-group-pinned-buffered-2 h1-carrier-group-pinned-buffered-4 h1-carrier-group-pinned-buffered-8 h1-single-queued-buffered-1 h1-single-queued-buffered-2 h1-single-queued-buffered-4 h1-single-queued-buffered-8 h1-single-pinned-streaming-1 h2-carrier-group-pinned-streaming-inline-1 h2-carrier-group-pinned-streaming-inline-2 h2-carrier-group-pinned-streaming-inline-4 h2-carrier-group-pinned-streaming-inline-8)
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
# shellcheck disable=SC2016 # inner script is intentionally single-quoted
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
if ! printf '%s\n' "$help_flat" | grep -Fq 'h1-carrier-group-queued-buffered-1 h1-carrier-group-queued-buffered-2 h1-carrier-group-queued-buffered-4 h1-carrier-group-queued-buffered-8 h1-carrier-group-pinned-buffered-1 h1-carrier-group-pinned-buffered-2 h1-carrier-group-pinned-buffered-4 h1-carrier-group-pinned-buffered-8 h1-single-queued-buffered-1 h1-single-queued-buffered-2 h1-single-queued-buffered-4 h1-single-queued-buffered-8 h1-single-pinned-streaming-1 h2-carrier-group-pinned-streaming-inline-1 h2-carrier-group-pinned-streaming-inline-2 h2-carrier-group-pinned-streaming-inline-4 h2-carrier-group-pinned-streaming-inline-8'; then
  printf 'FAIL help: fixed declared arm sequence missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'h1-carrier-group-queued-buffered-n -> bench-serving --mode h1-carrier-group-queued-buffered --workers n -> route=serveH1CarrierGroupQueuedBuffered topology=carrier-group placement=queued handler_contract=buffered protocol=h1'; then
  printf 'FAIL help: h1 arm mapping to h1-carrier-group-queued-buffered/serveH1CarrierGroupQueuedBuffered with carrier-group/queued/buffered/h1 axes missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'h1-carrier-group-pinned-buffered-n -> bench-serving --mode h1-carrier-group-pinned-buffered --workers n -> route=serveH1CarrierGroupPinnedBuffered topology=carrier-group placement=pinned handler_contract=buffered protocol=h1'; then
  printf 'FAIL help: h1-carrier-group-pinned-buffered arm mapping to serveH1CarrierGroupPinnedBuffered with carrier-group/pinned/buffered/h1 axes missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'h1-single-queued-buffered-n -> bench-serving --mode h1-single-queued-buffered --workers n -> route=serveH1SingleQueuedBuffered topology=single placement=queued handler_contract=buffered protocol=h1'; then
  printf 'FAIL help: h1-single-queued-buffered arm mapping to serveH1SingleQueuedBuffered with single/queued/buffered/h1 axes missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'h1-single-pinned-streaming-1 -> bench-serving --mode h1-single-pinned-streaming --workers 1 -> route=serveH1SinglePinnedStreaming topology=single placement=pinned handler_contract=streaming protocol=h1'; then
  printf 'FAIL help: h1-single-pinned-streaming arm mapping to serveH1SinglePinnedStreaming with single/pinned/streaming/h1 axes missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'h2-carrier-group-pinned-streaming-inline-n -> bench-serving --mode h2-carrier-group-pinned-streaming-inline --workers n -> route=serveH2CarrierGroupPinnedStreamingInline topology=carrier-group placement=pinned handler_contract=streaming protocol=h2'; then
  printf 'FAIL help: h2 arm mapping to h2-carrier-group-pinned-streaming-inline/serveH2CarrierGroupPinnedStreamingInline with carrier-group/pinned/streaming/h2 axes missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'n workers = n carriers = n acceptors, one per carrier/worker'; then
  printf 'FAIL help: carrier-group count convention missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'h1-single-queued-buffered-n: 1 dedicated acceptor on the caller-owned loop + n queued pool workers'; then
  printf 'FAIL help: h1-single-queued-buffered dedicated-acceptor count convention missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'h1-single-pinned-streaming-1: 1 acceptor on the caller-owned loop and worker 0 on that loop'; then
  printf 'FAIL help: h1-single-pinned-streaming count convention missing\n' >&2
  fail=1
fi
if ! printf '%s\n' "$help_flat" | grep -Fq 'historical single shapes (serveH1SinglePinnedBuffered, serveH2SinglePinnedStreaming) are not arms of this driver.'; then
  printf 'FAIL help: out-of-scope statement for historical single shapes missing\n' >&2
  fail=1
fi
if printf '%s\n' "$help_flat" | grep -Fq 'owner-pinned carrier-group buffered h1 shape are not arms'; then
  printf 'FAIL help: owner-pinned carrier-group buffered h1 shape phrase appears in usage text\n' >&2
  fail=1
fi
stale_scope_sample='the single shapes (serveH1SinglePinnedBuffered, serveH2SinglePinnedStreaming) and an owner-pinned carrier-group buffered h1 shape are not arms of this driver.'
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
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving bench-h2-stage' \
  >"$prebuild_log" 2>&1 || prebuild_rc=$?
if [ "$prebuild_rc" -ne 0 ]; then
  printf 'FAIL prebuild: bench-serving and bench-h2-stage build exited %d\n' "$prebuild_rc" >&2
  tail -n 20 "$prebuild_log" >&2
  exit 1
fi
run_rc=0
# shellcheck disable=SC2016 # inner script is intentionally single-quoted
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
expected_meta_keys=(timestamp h2load_version lean_version git_head uname out_dir arms rounds
  warmup_seconds measure_seconds clients h2_streams alternation mode_mapping route_mapping
  count_convention workers acceptors nproc nproc_all lscpu_architecture lscpu_cpus
  lscpu_online_cpus lscpu_threads_per_core lscpu_cores_per_socket lscpu_sockets
  lscpu_numa_nodes lscpu_model_name lscpu_cpu_max_mhz cpu_online cpus_allowed_list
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
expected_arms='h1-carrier-group-queued-buffered-1 h1-carrier-group-queued-buffered-2 h1-carrier-group-queued-buffered-4 h1-carrier-group-queued-buffered-8 h1-carrier-group-pinned-buffered-1 h1-carrier-group-pinned-buffered-2 h1-carrier-group-pinned-buffered-4 h1-carrier-group-pinned-buffered-8 h1-single-queued-buffered-1 h1-single-queued-buffered-2 h1-single-queued-buffered-4 h1-single-queued-buffered-8 h1-single-pinned-streaming-1 h2-carrier-group-pinned-streaming-inline-1 h2-carrier-group-pinned-streaming-inline-2 h2-carrier-group-pinned-streaming-inline-4 h2-carrier-group-pinned-streaming-inline-8'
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
  ! printf '%s\n' "${meta[count_convention]:-}" | grep -Fq 'h1-single-queued-buffered-n: 1 dedicated acceptor on the caller-owned loop + n queued pool workers' ||
  ! printf '%s\n' "${meta[count_convention]:-}" | grep -Fq 'h1-single-pinned-streaming-1: 1 acceptor on the caller-owned loop and worker 0 on that loop' ||
  ! printf '%s\n' "${meta[count_convention]:-}" | grep -Fq 'historical single shapes (serveH1SinglePinnedBuffered, serveH2SinglePinnedStreaming) are not arms of this driver'; then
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
# shellcheck disable=SC2016 # inner script is intentionally single-quoted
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
if ! [[ ${meta[timestamp]:-} =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]]; then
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
declare -a scal_round=() scal_arm=() scal_port=() scal_server_conn=()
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
    if [[ $line =~ $scaling_re ]]; then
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
      scal_round[idx]="$s_round"
      scal_arm[idx]="$s_arm"
      scal_port[idx]="$s_port"
      scal_server_conn[idx]="$s_server_connections"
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
      scal_round[idx]=""
      scal_arm[idx]=""
      scal_port[idx]=""
      scal_server_conn[idx]=""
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
    if [[ $line =~ $conn_re ]]; then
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
  if ! [[ $argc_token =~ ^argc=([0-9]+)$ ]]; then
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
  h1-carrier-group-queued-buffered-* | h1-carrier-group-pinned-buffered-* | h1-single-queued-buffered-* | h1-single-pinned-streaming-*)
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
  h2-carrier-group-pinned-streaming-inline-*)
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
    if [[ $token =~ ^http://127\.0\.0\.1:([0-9]+)/$ ]]; then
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

# --- Additive paired-mode and stage-decomposition rows ---
# These phases exercise the paired focus scaling options, the stage-decomposition
# supplied-binary/revision options, and the retained default stage control. They
# observe only the scripts' CLI boundary, emitted keyed rows, files under --out,
# and transparent wrapper/refusal-shim observations; no measurement values are
# asserted.

extra_root="$(mktemp -d "${TMPDIR:-/tmp}/shared-scaling-extra.XXXXXX")" || {
  printf 'FAIL setup: could not create extra temp directory\n' >&2
  exit 1
}
trap 'rm -rf "$out_dir" "$driver_log" "$driver_err" "$help_log" "$help_err" "$bad_out" "$bad_err" "$prebuild_log" "$shim_dir" "$argv_log" "$extra_root"' EXIT

real_bench_serving="$PWD/bench/.lake/build/bin/bench-serving"
real_bench_stage="$PWD/bench/.lake/build/bin/bench-h2-stage"
if [ ! -x "$real_bench_serving" ]; then
  printf 'FAIL setup: built bench-serving missing or not executable at %s\n' "$real_bench_serving" >&2
  exit 1
fi
if [ ! -x "$real_bench_stage" ]; then
  printf 'FAIL setup: prebuilt bench-h2-stage missing or not executable at %s\n' "$real_bench_stage" >&2
  exit 1
fi

lake_shim_dir="$extra_root/lake-shim"
mkdir -p "$lake_shim_dir" || {
  printf 'FAIL setup: could not create lake shim directory\n' >&2
  exit 1
}
lake_log="$extra_root/lake-invocations.log"
: >"$lake_log"
{
  printf '#!/usr/bin/env bash\n'
  printf 'set -u\n'
  printf 'lake_log=%q\n' "$lake_log"
  printf 'line="argc=$#"\n'
  # shellcheck disable=SC2016 # generated shim line: single quotes are literal output
  printf 'for arg in "$@"; do line="$line $arg"; done\n'
  # shellcheck disable=SC2016 # generated shim line: single quotes are literal output
  printf 'printf "%%s\\n" "$line" >>"$lake_log"\n'
  printf 'exit 1\n'
} >"$lake_shim_dir/lake"
chmod +x "$lake_shim_dir/lake"

write_server_wrapper() {
  # $1 = wrapper path, $2 = side label, $3 = invocation log path.
  local path="$1" side="$2" log_path="$3"
  {
    printf '#!/usr/bin/env bash\n'
    printf 'set -u\n'
    printf 'real_server=%q\n' "$real_bench_serving"
    printf 'wrapper_log=%q\n' "$log_path"
    printf 'side=%q\n' "$side"
    printf 'pid=$$\n'
    # shellcheck disable=SC2016 # generated shim line: single quotes are literal output
    printf 'line="side=${side} pid=$pid argc=$#"\n'
    # shellcheck disable=SC2016 # generated shim line: single quotes are literal output
    printf 'for arg in "$@"; do line="$line $arg"; done\n'
    # shellcheck disable=SC2016 # generated shim line: single quotes are literal output
    printf 'printf "%%s\\n" "$line" >>"$wrapper_log"\n'
    # shellcheck disable=SC2016 # generated shim line: single quotes are literal output
    printf 'exec "$real_server" "$@"\n'
  } >"$path"
  chmod +x "$path"
}

pair_dirs="$extra_root/paired"
mkdir -p "$pair_dirs" || {
  printf 'FAIL setup: could not create paired wrapper directory\n' >&2
  exit 1
}
wrapper_a="$pair_dirs/server-a"
wrapper_b="$pair_dirs/server-b"
wrapper_log_paired="$pair_dirs/server-invocations.log"
: >"$wrapper_log_paired"
write_server_wrapper "$wrapper_a" "A" "$wrapper_log_paired"
write_server_wrapper "$wrapper_b" "B" "$wrapper_log_paired"

stage_wrapper="$pair_dirs/server-stage"
stage_wrapper_log="$pair_dirs/server-stage-invocations.log"
: >"$stage_wrapper_log"
write_server_wrapper "$stage_wrapper" "stage" "$stage_wrapper_log"

validation_bin_log="$extra_root/validation-bin-invocations.log"
: >"$validation_bin_log"
temp_bin_a="$pair_dirs/validation-bin-a"
temp_bin_b="$pair_dirs/validation-bin-b"
write_validation_bin() {
  # $1 = path, $2 = label written when invoked.
  local path="$1" label="$2"
  {
    printf '#!/usr/bin/env bash\n'
    printf 'printf "%%s\\n" %q >>%q\n' "$label" "$validation_bin_log"
    printf 'exit 0\n'
  } >"$path"
  chmod +x "$path"
}
write_validation_bin "$temp_bin_a" "validation-bin-a"
write_validation_bin "$temp_bin_b" "validation-bin-b"

pair_expected_round=(1 1 1 1 2 2 2 2)
pair_expected_sides=(A B A B B A B A)
pair_expected_arms=(h2-carrier-group-pinned-streaming-inline-1 h2-carrier-group-pinned-streaming-inline-1 h2-carrier-group-pinned-streaming-inline-2 h2-carrier-group-pinned-streaming-inline-2 h2-carrier-group-pinned-streaming-inline-2 h2-carrier-group-pinned-streaming-inline-2 h2-carrier-group-pinned-streaming-inline-1 h2-carrier-group-pinned-streaming-inline-1)

# Phase: paired-help (new surface).
phase_before=$fail
fail=0
: >"$lake_log"
pair_help_argv_mark="$(awk 'END { print NR }' "$argv_log")"
pair_help_log="$extra_root/pair-help.out"
pair_help_err="$extra_root/pair-help.err"
pair_help_rc=0
# shellcheck disable=SC2016 # inner script is intentionally single-quoted
timeout --kill-after=10s 120s nix develop "path:$PWD" -c bash -c \
  'PATH="$1:$2:$PATH"; shift 2; exec bash bench/scripts/run-shared-scaling.sh "$@"' \
  _ "$shim_dir" "$lake_shim_dir" --help >"$pair_help_log" 2>"$pair_help_err" || pair_help_rc=$?
if [ "$pair_help_rc" -ne 0 ]; then
  printf 'FAIL paired-help: exited %d, expected 0\n' "$pair_help_rc" >&2
  fail=1
fi
if [ -n "$(awk -v start="$pair_help_argv_mark" 'NR > start' "$argv_log")" ]; then
  printf 'FAIL paired-help: h2load was invoked during --help\n' >&2
  fail=1
fi
if [ -s "$lake_log" ]; then
  printf 'FAIL paired-help: lake was invoked during --help\n' >&2
  fail=1
fi
pair_help_flat="$(tr '\n' ' ' <"$pair_help_log" | tr -s ' ')"
for pair_help_fragment in \
  '--server-a PATH' 'server binary for side A' \
  '--server-b PATH' 'server binary for side B' \
  '--arms CSV' 'declared arm subset' \
  '--git-head-a REV' 'git revision recorded for side A' \
  '--git-head-b REV' 'git revision recorded for side B' \
  '--leanin-a REV' 'LeanIn revision recorded for side A' \
  '--leanin-b REV' 'LeanIn revision recorded for side B' \
  'scaling-pair' 'side=A|B' \
  '<out>/<arm>-<side>-r<round>.txt'; do
  if ! printf '%s\n' "$pair_help_flat" | grep -Fq -- "$pair_help_fragment"; then
    printf 'FAIL paired-help: usage lacks %s\n' "$pair_help_fragment" >&2
    fail=1
  fi
done
if [ "$fail" -eq 0 ]; then
  printf 'PASS paired-help: exit 0, paired options and semantics present, no invocation\n'
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

# Phase: paired-validation (new surface).
phase_before=$fail
fail=0
: >"$lake_log"
: >"$validation_bin_log"
pair_val_argv_mark="$(awk 'END { print NR }' "$argv_log")"
run_pair_validation() {
  # $1 = label, $2 = expected exit status, $3 = expected stderr fragment, rest = driver argv.
  local label="$1" expect_rc="$2" expect_msg="$3"
  shift 3
  local out_file="$extra_root/pair-val-$label.out"
  local err_file="$extra_root/pair-val-$label.err"
  local rc=0
  # shellcheck disable=SC2016 # inner script is intentionally single-quoted
  timeout --kill-after=5s 60s nix develop "path:$PWD" -c bash -c \
    'PATH="$1:$2:$PATH"; shift 2; exec bash bench/scripts/run-shared-scaling.sh "$@"' \
    _ "$shim_dir" "$lake_shim_dir" "$@" >"$out_file" 2>"$err_file" || rc=$?
  if [ "$rc" -ne "$expect_rc" ]; then
    printf 'FAIL paired-validation: %s exited %d, expected %d\n' "$label" "$rc" "$expect_rc" >&2
    fail=1
  fi
  if ! grep -Fq -- "$expect_msg" "$err_file"; then
    printf 'FAIL paired-validation: %s stderr lacks %s\n' "$label" "$expect_msg" >&2
    fail=1
  fi
  if grep -Eq '^(scaling-meta|scaling|scaling-pair|scaling-connection) ' "$out_file"; then
    printf 'FAIL paired-validation: %s emitted scaling output\n' "$label" >&2
    fail=1
  fi
  printf '%s\n' "$out_file"
}
run_pair_validation a 1 'FAIL paired mode requires both --server-a and --server-b' \
  --server-a "$temp_bin_a" >/dev/null
if ! grep -Fq 'usage: bash bench/scripts/run-shared-scaling.sh' "$extra_root/pair-val-a.err"; then
  printf 'FAIL paired-validation: a stderr lacks usage text\n' >&2
  fail=1
fi
run_pair_validation b 1 "FAIL --arms entry is not a declared arm: 'h2-carrier-group-pinned-streaming-inline-3'" \
  --server-a "$temp_bin_a" --server-b "$temp_bin_b" --arms h2-carrier-group-pinned-streaming-inline-3 >/dev/null
run_pair_validation c 1 "FAIL --arms contains duplicate arm: 'h2-carrier-group-pinned-streaming-inline-1'" \
  --server-a "$temp_bin_a" --server-b "$temp_bin_b" --arms h2-carrier-group-pinned-streaming-inline-1,h2-carrier-group-pinned-streaming-inline-1 >/dev/null
run_pair_validation e 1 'FAIL --arms contains duplicate arm:' \
  --server-a "$temp_bin_a" --server-b "$temp_bin_b" \
  --arms h1-shared-1,h1-pinned-buffered-1,h1-single-queued-1,h1-single-pinned-1,h2-shared-1,h2-shared-1 >/dev/null
missing_pair_server="$extra_root/pair-missing-server"
run_pair_validation d 1 "FAIL --server-a binary missing or not executable: $missing_pair_server" \
  --server-a "$missing_pair_server" --server-b "$temp_bin_b" >/dev/null
if [ -s "$validation_bin_log" ]; then
  printf 'FAIL paired-validation: a server binary was invoked during validation\n' >&2
  fail=1
fi
if [ -n "$(awk -v start="$pair_val_argv_mark" 'NR > start' "$argv_log")" ]; then
  printf 'FAIL paired-validation: h2load was invoked during validation\n' >&2
  fail=1
fi
if [ -s "$lake_log" ]; then
  printf 'FAIL paired-validation: lake was invoked during validation\n' >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS paired-validation: five refusals, expected messages, no scaling/server/h2load/lake invocation\n'
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

# Phase: paired-run (new surface).
phase_before=$fail
fail=0
: >"$lake_log"
: >"$wrapper_log_paired"
pair_run_argv_mark="$(awk 'END { print NR }' "$argv_log")"
pair_out="$extra_root/pair-out"
pair_run_log="$extra_root/pair-run.out"
pair_run_err="$extra_root/pair-run.err"
pair_rev_a="pair-head-a-7c1e9a"
pair_rev_b="pair-head-b-3f2d8b"
pair_leanin_a="pair-leanin-a-11aa22"
pair_leanin_b="pair-leanin-b-33cc44"
pair_run_rc=0
# The paired run supplies the legacy arm aliases as input and asserts that the
# driver maps them to canonical arm labels in meta, rows, wrapper argv and raw
# file names.
# shellcheck disable=SC2016 # inner script is intentionally single-quoted
timeout --kill-after=10s 180s nix develop "path:$PWD" -c bash -c \
  'PATH="$1:$2:$PATH"; shift 2; exec bash bench/scripts/run-shared-scaling.sh "$@"' \
  _ "$shim_dir" "$lake_shim_dir" \
  --arms h2-shared-1,h2-shared-2 --rounds 2 --warmup-seconds 1 --measure-seconds 1 \
  --clients 1 --h2-streams 2 \
  --server-a "$wrapper_a" --server-b "$wrapper_b" \
  --git-head-a "$pair_rev_a" --git-head-b "$pair_rev_b" \
  --leanin-a "$pair_leanin_a" --leanin-b "$pair_leanin_b" \
  --out "$pair_out" >"$pair_run_log" 2>"$pair_run_err" || pair_run_rc=$?
if [ "$pair_run_rc" -ne 0 ]; then
  printf 'FAIL paired-run: exited %d within the 180s bound, expected 0\n' "$pair_run_rc" >&2
  tail -n 20 "$pair_run_err" >&2
  tail -n 20 "$pair_run_log" >&2
  fail=1
fi
if [ -s "$lake_log" ]; then
  printf 'FAIL paired-run: lake refusal shim was invoked; paired mode must skip the build\n' >&2
  fail=1
fi

declare -a pair_wrapper_lines=()
if [ -f "$wrapper_log_paired" ]; then
  mapfile -t pair_wrapper_lines < <(grep -v '^$' "$wrapper_log_paired" || true)
fi
if [ "${#pair_wrapper_lines[@]}" -ne 8 ]; then
  printf 'FAIL paired-run: %d side-wrapper invocations logged, expected exactly 8\n' "${#pair_wrapper_lines[@]}" >&2
  fail=1
fi
declare -a pair_wrapper_pids=()
for idx in "${!pair_wrapper_lines[@]}"; do
  line="${pair_wrapper_lines[$idx]}"
  read -r -a toks <<<"$line"
  side_token="${toks[0]:-}"
  pid_token="${toks[1]:-}"
  argc_token="${toks[2]:-}"
  if [[ $pid_token =~ ^pid=([0-9]+)$ ]]; then
    pair_wrapper_pids+=("${BASH_REMATCH[1]}")
  else
    printf 'FAIL paired-run: invocation %d has malformed pid token %s\n' "$idx" "$pid_token" >&2
    fail=1
  fi
  if [ "$idx" -ge 8 ]; then
    printf 'FAIL paired-run: unexpected extra side-wrapper invocation %d: %s\n' "$idx" "$line" >&2
    fail=1
    continue
  fi
  expected_side="${pair_expected_sides[$idx]}"
  expected_arm="${pair_expected_arms[$idx]}"
  if [ "$side_token" != "side=$expected_side" ]; then
    printf 'FAIL paired-run: invocation %d side %s, expected side=%s\n' "$idx" "$side_token" "$expected_side" >&2
    fail=1
  fi
  if ! [[ $argc_token =~ ^argc=([0-9]+)$ ]]; then
    printf 'FAIL paired-run: invocation %d malformed argc token %s\n' "$idx" "$argc_token" >&2
    fail=1
  else
    declared_argc="${BASH_REMATCH[1]}"
    args=("${toks[@]:3}")
    if [ "$declared_argc" -ne "${#args[@]}" ]; then
      printf 'FAIL paired-run: invocation %d argc=%s but recorded %d arguments\n' "$idx" "$declared_argc" "${#args[@]}" >&2
      fail=1
    fi
    expected_workers="${expected_arm##*-}"
    if [ "${#args[@]}" -ne 4 ] || [ "${args[0]:-}" != "--mode" ] || [ "${args[1]:-}" != "h2-carrier-group-pinned-streaming-inline" ] ||
      [ "${args[2]:-}" != "--workers" ] || [ "${args[3]:-}" != "$expected_workers" ]; then
      printf 'FAIL paired-run: invocation %d argv is not exactly --mode h2-carrier-group-pinned-streaming-inline --workers %s (got %s)\n' \
        "$idx" "$expected_workers" "$line" >&2
      fail=1
    fi
  fi
done
for pid in "${pair_wrapper_pids[@]}"; do
  if kill -0 "$pid" 2>/dev/null; then
    printf 'FAIL paired-run: side-wrapper pid %s is still alive after driver exit\n' "$pid" >&2
    fail=1
  fi
done

declare -A pair_meta=()
declare -a pair_meta_keys_seen=()
pair_meta_count=0
while IFS= read -r line; do
  case "$line" in
  'scaling-meta '*)
    entry="${line#scaling-meta }"
    case "$entry" in
    *=*) ;;
    *)
      printf 'FAIL paired-run: malformed scaling-meta line %s\n' "$line" >&2
      fail=1
      continue
      ;;
    esac
    key="${entry%%=*}"
    value="${entry#*=}"
    pair_meta_count=$((pair_meta_count + 1))
    if [ -z "$key" ]; then
      printf 'FAIL paired-run: empty key in %s\n' "$line" >&2
      fail=1
      continue
    fi
    if [ -n "${pair_meta[$key]+x}" ]; then
      printf 'FAIL paired-run: meta key %s appears more than once\n' "$key" >&2
      fail=1
      continue
    fi
    if [ -z "$value" ]; then
      printf 'FAIL paired-run: meta key %s has an empty value\n' "$key" >&2
      fail=1
    fi
    pair_meta[$key]="$value"
    pair_meta_keys_seen+=("$key")
    ;;
  esac
done <"$pair_run_log"
pair_expected_meta_keys=("${expected_meta_keys[@]}" server_a server_b git_head_a git_head_b leanin_a leanin_b side_alternation)
if [ "$pair_meta_count" -ne 40 ]; then
  printf 'FAIL paired-run: %d scaling-meta lines, expected exactly 40\n' "$pair_meta_count" >&2
  fail=1
fi
for key in "${pair_expected_meta_keys[@]}"; do
  if [ -z "${pair_meta[$key]+x}" ]; then
    printf 'FAIL paired-run: meta key %s missing\n' "$key" >&2
    fail=1
  elif [ -z "${pair_meta[$key]:-}" ]; then
    printf 'FAIL paired-run: meta key %s has an empty value\n' "$key" >&2
    fail=1
  fi
done
for key in "${pair_meta_keys_seen[@]}"; do
  known=0
  for expected_key in "${pair_expected_meta_keys[@]}"; do
    if [ "$key" = "$expected_key" ]; then
      known=1
      break
    fi
  done
  if [ "$known" -eq 0 ]; then
    printf 'FAIL paired-run: unexpected meta key %s\n' "$key" >&2
    fail=1
  fi
done
if [ "${pair_meta[out_dir]:-}" != "$pair_out" ]; then
  printf 'FAIL paired-run: meta out_dir=%s does not equal supplied --out %s\n' "${pair_meta[out_dir]:-}" "$pair_out" >&2
  fail=1
fi
if [ "${pair_meta[server_a]:-}" != "$wrapper_a" ] || [ "${pair_meta[server_b]:-}" != "$wrapper_b" ]; then
  printf 'FAIL paired-run: meta server_a/server_b not bound to supplied wrappers\n' >&2
  fail=1
fi
if [ "${pair_meta[git_head_a]:-}" != "$pair_rev_a" ] || [ "${pair_meta[git_head_b]:-}" != "$pair_rev_b" ] ||
  [ "${pair_meta[leanin_a]:-}" != "$pair_leanin_a" ] || [ "${pair_meta[leanin_b]:-}" != "$pair_leanin_b" ]; then
  printf 'FAIL paired-run: meta git/LeanIn revisions not bound to supplied revisions\n' >&2
  fail=1
fi
if [ "${pair_meta[arms]:-}" != 'h2-carrier-group-pinned-streaming-inline-1 h2-carrier-group-pinned-streaming-inline-2' ]; then
  printf 'FAIL paired-run: meta arms=%s, expected h2-carrier-group-pinned-streaming-inline-1 h2-carrier-group-pinned-streaming-inline-2\n' "${pair_meta[arms]:-}" >&2
  fail=1
fi
if [ "${pair_meta[rounds]:-}" != 2 ] || [ "${pair_meta[warmup_seconds]:-}" != 1 ] ||
  [ "${pair_meta[measure_seconds]:-}" != 1 ] || [ "${pair_meta[clients]:-}" != 1 ] ||
  [ "${pair_meta[h2_streams]:-}" != 2 ]; then
  printf 'FAIL paired-run: meta override values not bound to rounds=2 warmup_seconds=1 measure_seconds=1 clients=1 h2_streams=2\n' >&2
  fail=1
fi
if [ "${pair_meta[alternation]:-}" != 'odd rounds run the declared arm order; even rounds run the exact reverse order' ]; then
  printf 'FAIL paired-run: meta alternation wording changed\n' >&2
  fail=1
fi
if ! printf '%s\n' "${pair_meta[side_alternation]:-}" | grep -Eq 'odd rounds run (server )?A then (server )?B' ||
  ! printf '%s\n' "${pair_meta[side_alternation]:-}" | grep -Eq 'even rounds run (server )?B then (server )?A'; then
  printf 'FAIL paired-run: meta side_alternation does not state odd A-then-B and even B-then-A\n' >&2
  fail=1
fi
if [ "$(count_tokens "${pair_meta[mode_mapping]:-}")" -ne 17 ]; then
  printf 'FAIL paired-run: meta mode_mapping lacks seventeen entries\n' >&2
  fail=1
fi
if [ "$(count_tokens "${pair_meta[route_mapping]:-}")" -ne 17 ]; then
  printf 'FAIL paired-run: meta route_mapping lacks seventeen entries\n' >&2
  fail=1
fi
if [ "$(count_csv_entries "${pair_meta[workers]:-}")" -ne 17 ]; then
  printf 'FAIL paired-run: meta workers lacks seventeen entries\n' >&2
  fail=1
fi
if [ "$(count_csv_entries "${pair_meta[acceptors]:-}")" -ne 17 ]; then
  printf 'FAIL paired-run: meta acceptors lacks seventeen entries\n' >&2
  fail=1
fi

# shellcheck disable=SC2016
pair_re='^scaling-pair round=([0-9]+) arm=([^ ]+) side=([^ ]+) route=([^ ]+) mode=([^ ]+) topology=([^ ]+) placement=([^ ]+) handler_contract=([^ ]+) protocol=([^ ]+) workers=([0-9]+) acceptors=([0-9]+) url_port=([0-9]+) req_s=([^ ]+) p50=([^ ]+) p99=([^ ]+) completed=([0-9]+) failed=([0-9]+) errored=([0-9]+) timeout=([0-9]+) wall_s=([^ ]+) h2load_finished_s=([^ ]+) warmup_s=([0-9]+) measure_s=([0-9]+) server_cpu_s=([^ ]+) client_cpu_s=([^ ]+) load_before=([^ ]+) load_after=([^ ]+) server_connections=([0-9]+) client_connections=([0-9]+)$'
check_pair_number() {
  if ! is_number "$2"; then
    printf 'FAIL paired-run: %s=%s is not a non-negative number\n' "$1" "$2" >&2
    fail=1
  fi
}
check_pair_latency() {
  if ! is_latency "$2"; then
    printf 'FAIL paired-run: %s=%s is not a latency with a unit\n' "$1" "$2" >&2
    fail=1
  fi
}
declare -a pair_rows_round=()
declare -a pair_rows_arm=()
declare -a pair_rows_side=()
declare -a pair_rows_port=()
declare -a pair_rows_server_conn=()
pair_row_count=0
while IFS= read -r line; do
  case "$line" in
  'scaling-pair '*)
    idx="$pair_row_count"
    pair_row_count=$((pair_row_count + 1))
    if [[ $line =~ $pair_re ]]; then
      p_round="${BASH_REMATCH[1]}"
      p_arm="${BASH_REMATCH[2]}"
      p_side="${BASH_REMATCH[3]}"
      p_route="${BASH_REMATCH[4]}"
      p_mode="${BASH_REMATCH[5]}"
      p_topology="${BASH_REMATCH[6]}"
      p_placement="${BASH_REMATCH[7]}"
      p_hc="${BASH_REMATCH[8]}"
      p_proto="${BASH_REMATCH[9]}"
      p_workers="${BASH_REMATCH[10]}"
      p_acceptors="${BASH_REMATCH[11]}"
      p_port="${BASH_REMATCH[12]}"
      p_req_s="${BASH_REMATCH[13]}"
      p_p50="${BASH_REMATCH[14]}"
      p_p99="${BASH_REMATCH[15]}"
      p_completed="${BASH_REMATCH[16]}"
      p_failed="${BASH_REMATCH[17]}"
      p_errored="${BASH_REMATCH[18]}"
      p_timeout="${BASH_REMATCH[19]}"
      p_wall_s="${BASH_REMATCH[20]}"
      p_finished_s="${BASH_REMATCH[21]}"
      p_warmup_s="${BASH_REMATCH[22]}"
      p_measure_s="${BASH_REMATCH[23]}"
      p_server_cpu_s="${BASH_REMATCH[24]}"
      p_client_cpu_s="${BASH_REMATCH[25]}"
      p_load_before="${BASH_REMATCH[26]}"
      p_load_after="${BASH_REMATCH[27]}"
      p_server_connections="${BASH_REMATCH[28]}"
      p_client_connections="${BASH_REMATCH[29]}"
      pair_rows_round[idx]="$p_round"
      pair_rows_arm[idx]="$p_arm"
      pair_rows_side[idx]="$p_side"
      pair_rows_port[idx]="$p_port"
      pair_rows_server_conn[idx]="$p_server_connections"
      if [ "$idx" -lt 8 ]; then
        if [ "$p_round" != "${pair_expected_round[$idx]}" ] || [ "$p_arm" != "${pair_expected_arms[$idx]}" ] ||
          [ "$p_side" != "${pair_expected_sides[$idx]}" ]; then
          printf 'FAIL paired-run: row %d is round=%s arm=%s side=%s, expected round=%s arm=%s side=%s\n' \
            "$idx" "$p_round" "$p_arm" "$p_side" "${pair_expected_round[$idx]}" \
            "${pair_expected_arms[$idx]}" "${pair_expected_sides[$idx]}" >&2
          fail=1
        fi
      else
        printf 'FAIL paired-run: unexpected extra scaling-pair row round=%s arm=%s side=%s\n' \
          "$p_round" "$p_arm" "$p_side" >&2
        fail=1
      fi
      if ! exp="$(arm_expect "$p_arm")"; then
        printf 'FAIL paired-run: unknown arm %s\n' "$p_arm" >&2
        fail=1
      else
        read -r exp_route exp_mode exp_topology exp_placement exp_hc exp_proto exp_workers exp_acceptors <<<"$exp"
        if [ "$p_route" != "$exp_route" ] || [ "$p_mode" != "$exp_mode" ] ||
          [ "$p_topology" != "$exp_topology" ] || [ "$p_placement" != "$exp_placement" ] ||
          [ "$p_hc" != "$exp_hc" ] || [ "$p_proto" != "$exp_proto" ] ||
          [ "$p_workers" != "$exp_workers" ] || [ "$p_acceptors" != "$exp_acceptors" ]; then
          printf 'FAIL paired-run: round=%s arm=%s side=%s mapping mismatch\n' "$p_round" "$p_arm" "$p_side" >&2
          fail=1
        fi
      fi
      if [ "$p_port" -lt 1 ] || [ "$p_port" -gt 65535 ]; then
        printf 'FAIL paired-run: url_port=%s out of port range\n' "$p_port" >&2
        fail=1
      fi
      check_pair_number req_s "$p_req_s"
      check_pair_latency p50 "$p_p50"
      check_pair_latency p99 "$p_p99"
      if [ "$p_completed" -le 0 ]; then
        printf 'FAIL paired-run: round=%s arm=%s side=%s completed=%s, expected positive\n' \
          "$p_round" "$p_arm" "$p_side" "$p_completed" >&2
        fail=1
      fi
      if [ "$p_failed" -ne 0 ] || [ "$p_errored" -ne 0 ] || [ "$p_timeout" -ne 0 ]; then
        printf 'FAIL paired-run: round=%s arm=%s side=%s failed=%s errored=%s timeout=%s, expected zero\n' \
          "$p_round" "$p_arm" "$p_side" "$p_failed" "$p_errored" "$p_timeout" >&2
        fail=1
      fi
      check_pair_number wall_s "$p_wall_s"
      check_pair_number h2load_finished_s "$p_finished_s"
      if [ "$p_warmup_s" -ne 1 ] || [ "$p_measure_s" -ne 1 ]; then
        printf 'FAIL paired-run: round=%s arm=%s side=%s warmup_s=%s measure_s=%s, expected 1 and 1\n' \
          "$p_round" "$p_arm" "$p_side" "$p_warmup_s" "$p_measure_s" >&2
        fail=1
      fi
      check_pair_number server_cpu_s "$p_server_cpu_s"
      check_pair_number client_cpu_s "$p_client_cpu_s"
      check_pair_number load_before "$p_load_before"
      check_pair_number load_after "$p_load_after"
      if [ "$p_server_connections" -le 0 ]; then
        printf 'FAIL paired-run: round=%s arm=%s side=%s server_connections=%s, expected positive\n' \
          "$p_round" "$p_arm" "$p_side" "$p_server_connections" >&2
        fail=1
      fi
      if [ "$p_client_connections" -ne 1 ]; then
        printf 'FAIL paired-run: round=%s arm=%s side=%s client_connections=%s, expected 1\n' \
          "$p_round" "$p_arm" "$p_side" "$p_client_connections" >&2
        fail=1
      fi
    else
      printf 'FAIL paired-run: malformed scaling-pair row %s\n' "$line" >&2
      fail=1
      pair_rows_round[idx]=""
      pair_rows_arm[idx]=""
      pair_rows_side[idx]=""
      pair_rows_port[idx]=""
      pair_rows_server_conn[idx]=""
    fi
    ;;
  esac
done <"$pair_run_log"
if [ "$pair_row_count" -ne 8 ]; then
  printf 'FAIL paired-run: %d scaling-pair rows, expected exactly 8\n' "$pair_row_count" >&2
  fail=1
fi

# shellcheck disable=SC2016
pair_conn_re='^scaling-connection round=([0-9]+) arm=([^ ]+) side=([^ ]+) accepted_loop=([0-9]+|none) connections=([0-9]+)$'
pair_cur_idx=-1
pair_cur_rows=0
pair_cur_sum=0
pair_cur_prev=-2
pair_cur_expected=""
pair_conn_total_rows=0
finish_pair_conn_block() {
  if [ "$pair_cur_idx" -lt 0 ]; then
    return
  fi
  if [ "$pair_cur_rows" -eq 0 ]; then
    printf 'FAIL paired-run: no scaling-connection row after scaling-pair row %d\n' "$pair_cur_idx" >&2
    fail=1
  fi
  if [ -n "$pair_cur_expected" ] && [ "$pair_cur_sum" -ne "$pair_cur_expected" ]; then
    printf 'FAIL paired-run: connection block for round=%s arm=%s side=%s sums to %d, expected server_connections=%s\n' \
      "${pair_rows_round[$pair_cur_idx]:-}" "${pair_rows_arm[$pair_cur_idx]:-}" \
      "${pair_rows_side[$pair_cur_idx]:-}" "$pair_cur_sum" "$pair_cur_expected" >&2
    fail=1
  fi
}
while IFS= read -r line; do
  [ -n "$line" ] || continue
  case "$line" in
  'scaling-pair '*)
    finish_pair_conn_block
    pair_cur_idx=$((pair_cur_idx + 1))
    pair_cur_rows=0
    pair_cur_sum=0
    pair_cur_prev=-2
    if [ "$pair_cur_idx" -lt "${#pair_rows_server_conn[@]}" ] && [ -n "${pair_rows_server_conn[$pair_cur_idx]:-}" ]; then
      pair_cur_expected="${pair_rows_server_conn[$pair_cur_idx]}"
    else
      pair_cur_expected=""
    fi
    ;;
  'scaling-connection '*)
    pair_conn_total_rows=$((pair_conn_total_rows + 1))
    if [ "$pair_cur_idx" -lt 0 ]; then
      printf 'FAIL paired-run: connection row appears before the first scaling-pair row: %s\n' "$line" >&2
      fail=1
      continue
    fi
    pair_cur_rows=$((pair_cur_rows + 1))
    if [[ $line =~ $pair_conn_re ]]; then
      c_round="${BASH_REMATCH[1]}"
      c_arm="${BASH_REMATCH[2]}"
      c_side="${BASH_REMATCH[3]}"
      c_loop="${BASH_REMATCH[4]}"
      c_conn="${BASH_REMATCH[5]}"
      if [ "$c_round" != "${pair_rows_round[$pair_cur_idx]:-}" ] ||
        [ "$c_arm" != "${pair_rows_arm[$pair_cur_idx]:-}" ] ||
        [ "$c_side" != "${pair_rows_side[$pair_cur_idx]:-}" ]; then
        printf 'FAIL paired-run: connection row round=%s arm=%s side=%s does not match preceding scaling-pair row\n' \
          "$c_round" "$c_arm" "$c_side" >&2
        fail=1
      fi
      if [ "$c_conn" -lt 1 ]; then
        printf 'FAIL paired-run: connection connections=%s is not positive\n' "$c_conn" >&2
        fail=1
      fi
      if [ "$c_loop" = none ]; then
        sortkey=-1
      else
        sortkey=$((10#$c_loop))
      fi
      if [ "$sortkey" -le "$pair_cur_prev" ]; then
        printf 'FAIL paired-run: connection accepted_loop=%s is not sorted strictly after the previous loop key\n' "$c_loop" >&2
        fail=1
      fi
      pair_cur_prev="$sortkey"
      pair_cur_sum=$((pair_cur_sum + c_conn))
    else
      printf 'FAIL paired-run: malformed scaling-connection row %s\n' "$line" >&2
      fail=1
    fi
    ;;
  'scaling-meta '*)
    if [ "$pair_cur_idx" -ge 0 ]; then
      printf 'FAIL paired-run: scaling-meta line appears after a scaling-pair row\n' >&2
      fail=1
    fi
    ;;
  *)
    if [ "$pair_cur_idx" -ge 0 ]; then
      printf 'FAIL paired-run: unexpected line in paired stdout: %s\n' "$line" >&2
      fail=1
    fi
    ;;
  esac
done <"$pair_run_log"
finish_pair_conn_block
if [ "$pair_conn_total_rows" -lt 8 ]; then
  printf 'FAIL paired-run: %d scaling-connection rows total, expected at least 8\n' "$pair_conn_total_rows" >&2
  fail=1
fi

declare -a pair_argv_lines=()
mapfile -t pair_argv_lines < <(awk -v start="$pair_run_argv_mark" 'NR > start' "$argv_log")
if [ "${#pair_argv_lines[@]}" -ne 8 ]; then
  printf 'FAIL paired-run: %d h2load invocations recorded, expected exactly 8\n' "${#pair_argv_lines[@]}" >&2
  fail=1
fi
for idx in "${!pair_argv_lines[@]}"; do
  line="${pair_argv_lines[$idx]}"
  read -r -a toks <<<"$line"
  if [ "${#toks[@]}" -lt 1 ] || ! [[ ${toks[0]} =~ ^argc=([0-9]+)$ ]]; then
    printf 'FAIL paired-run: h2load invocation %d has malformed record %s\n' "$idx" "$line" >&2
    fail=1
    continue
  fi
  declared_argc="${BASH_REMATCH[1]}"
  args=("${toks[@]:1}")
  if [ "$declared_argc" -ne "${#args[@]}" ]; then
    printf 'FAIL paired-run: h2load invocation %d argc=%s but recorded %d arguments\n' "$idx" "$declared_argc" "${#args[@]}" >&2
    fail=1
  fi
  url_count=0
  url_port=""
  for token in "${args[@]}"; do
    if [[ $token =~ ^http://127\.0\.0\.1:([0-9]+)/$ ]]; then
      url_count=$((url_count + 1))
      url_port="${BASH_REMATCH[1]}"
    fi
  done
  if [ "$url_count" -ne 1 ]; then
    printf 'FAIL paired-run: h2load invocation %d has %d loopback target URLs, expected exactly 1\n' "$idx" "$url_count" >&2
    fail=1
  elif [ "$idx" -lt "${#pair_rows_port[@]}" ] && [ "$url_port" = "${pair_rows_port[$idx]:-}" ]; then
    :
  else
    printf 'FAIL paired-run: h2load invocation %d port %s does not equal scaling-pair row url_port %s\n' \
      "$idx" "$url_port" "${pair_rows_port[$idx]:-missing}" >&2
    fail=1
  fi
done

declare -a pair_expected_files=()
for idx in 0 1 2 3 4 5 6 7; do
  pair_expected_files+=("${pair_expected_arms[$idx]}-${pair_expected_sides[$idx]}-r${pair_expected_round[$idx]}.txt")
done
pair_expected_files+=(metadata.txt)
declare -a pair_actual_entries=()
if [ ! -d "$pair_out" ]; then
  printf 'FAIL paired-run: output directory %s missing\n' "$pair_out" >&2
  fail=1
else
  mapfile -t pair_actual_entries < <(find "$pair_out" -mindepth 1 -maxdepth 1 -printf '%f\n' | sort)
  if [ "${#pair_actual_entries[@]}" -ne 9 ]; then
    printf 'FAIL paired-run: %d entries under --out, expected exactly 9\n' "${#pair_actual_entries[@]}" >&2
    fail=1
  fi
  for name in "${pair_expected_files[@]}"; do
    if [ ! -f "$pair_out/$name" ]; then
      printf 'FAIL paired-run: expected file %s missing\n' "$name" >&2
      fail=1
    elif [ ! -s "$pair_out/$name" ]; then
      printf 'FAIL paired-run: expected file %s is empty\n' "$name" >&2
      fail=1
    fi
  done
  for entry in "${pair_actual_entries[@]}"; do
    known=0
    for name in "${pair_expected_files[@]}"; do
      if [ "$entry" = "$name" ]; then
        known=1
        break
      fi
    done
    if [ "$known" -eq 0 ]; then
      printf 'FAIL paired-run: unexpected entry %s under --out\n' "$entry" >&2
      fail=1
    fi
  done
  pair_meta_file="$pair_out/metadata.txt"
  if [ ! -s "$pair_meta_file" ]; then
    printf 'FAIL paired-run: metadata.txt missing or empty\n' >&2
    fail=1
  else
    for key in server_a server_b git_head_a git_head_b leanin_a leanin_b arms side_alternation; do
      if ! grep -Fxq -- "$key=${pair_meta[$key]:-}" "$pair_meta_file"; then
        printf 'FAIL paired-run: metadata.txt lacks paired line %s=...\n' "$key" >&2
        fail=1
      fi
    done
    if ! grep -Fxq "timestamp=${pair_meta[timestamp]:-}" "$pair_meta_file"; then
      printf 'FAIL paired-run: metadata.txt lacks the emitted timestamp line\n' >&2
      fail=1
    fi
    if ! grep -Fxq "uname=${pair_meta[uname]:-}" "$pair_meta_file"; then
      printf 'FAIL paired-run: metadata.txt lacks the emitted uname line\n' >&2
      fail=1
    fi
    if ! grep -Fxq "nproc=${pair_meta[nproc]:-}" "$pair_meta_file"; then
      printf 'FAIL paired-run: metadata.txt lacks the emitted nproc line\n' >&2
      fail=1
    fi
    if ! grep -Fq -- '--- lscpu ---' "$pair_meta_file"; then
      printf 'FAIL paired-run: metadata.txt lacks the lscpu section\n' >&2
      fail=1
    fi
    if ! grep -q '^Cpus_allowed_list:' "$pair_meta_file"; then
      printf 'FAIL paired-run: metadata.txt lacks process affinity line\n' >&2
      fail=1
    fi
    if ! grep -Fxq "OMP_NUM_THREADS=${pair_meta[OMP_NUM_THREADS]:-}" "$pair_meta_file" ||
      ! grep -Fxq "LEAN_NUM_THREADS=${pair_meta[LEAN_NUM_THREADS]:-}" "$pair_meta_file"; then
      printf 'FAIL paired-run: metadata.txt lacks emitted thread-env lines\n' >&2
      fail=1
    fi
  fi
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS paired-run: exit 0, 40 meta keys, 8 alternating scaling-pair rows, grouped side connection rows, 8 bound h2load ports, 9 files\n'
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

# Phase: stage-help (new surface).
phase_before=$fail
fail=0
: >"$lake_log"
stage_help_argv_mark="$(awk 'END { print NR }' "$argv_log")"
run_stage_help_variant() {
  # $1 = option flag, $2 = label.
  local flag="$1" label="$2"
  local out_file="$extra_root/stage-help-$label.out"
  local err_file="$extra_root/stage-help-$label.err"
  local rc=0
  # shellcheck disable=SC2016 # inner script is intentionally single-quoted
  timeout --kill-after=10s 120s nix develop "path:$PWD" -c bash -c \
    'PATH="$1:$2:$PATH"; shift 2; exec bash bench/scripts/run-stage-decomposition.sh "$@"' \
    _ "$shim_dir" "$lake_shim_dir" "$flag" >"$out_file" 2>"$err_file" || rc=$?
  if [ "$rc" -ne 0 ]; then
    printf 'FAIL stage-help: %s exited %d, expected 0\n' "$flag" "$rc" >&2
    fail=1
  fi
  local flat
  flat="$(tr '\n' ' ' <"$err_file" | tr -s ' ')"
  for fragment in \
    'usage: bash bench/scripts/run-stage-decomposition.sh' \
    '--passes N' '--requests N' '--mode MODE' '--workers N' '--sample-rate N' '--out DIR' \
    '--server-bin PATH' '--no-build' '--git-head REV' \
    'defaults: --passes 2 --requests 800 --mode h2-carrier-group-pinned-streaming --workers 1 --sample-rate 1 --out bench/results/w2-stage (builds bench-serving and bench-h2-stage)'; do
    if ! printf '%s\n' "$flat" | grep -Fq -- "$fragment"; then
      printf 'FAIL stage-help: %s usage lacks %s\n' "$flag" "$fragment" >&2
      fail=1
    fi
  done
}
run_stage_help_variant -h short
run_stage_help_variant --help long
if [ -n "$(awk -v start="$stage_help_argv_mark" 'NR > start' "$argv_log")" ]; then
  printf 'FAIL stage-help: h2load was invoked during help\n' >&2
  fail=1
fi
if [ -s "$lake_log" ]; then
  printf 'FAIL stage-help: lake was invoked during help\n' >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS stage-help: -h/--help exit 0 on stderr with existing and new options/defaults, no build/server invocation\n'
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

# Phase: stage-validation (new surface).
phase_before=$fail
fail=0
: >"$lake_log"
: >"$stage_wrapper_log"
stage_val_argv_mark="$(awk 'END { print NR }' "$argv_log")"
run_stage_validation() {
  # $1 = label, $2 = expected exit status, $3 = expected stderr fragment, rest = driver argv.
  local label="$1" expect_rc="$2" expect_msg="$3"
  shift 3
  local out_file="$extra_root/stage-val-$label.out"
  local err_file="$extra_root/stage-val-$label.err"
  local rc=0
  # shellcheck disable=SC2016 # inner script is intentionally single-quoted
  timeout --kill-after=5s 60s nix develop "path:$PWD" -c bash -c \
    'PATH="$1:$2:$PATH"; shift 2; exec bash bench/scripts/run-stage-decomposition.sh "$@"' \
    _ "$shim_dir" "$lake_shim_dir" "$@" >"$out_file" 2>"$err_file" || rc=$?
  if [ "$rc" -ne "$expect_rc" ]; then
    printf 'FAIL stage-validation: %s exited %d, expected %d\n' "$label" "$rc" "$expect_rc" >&2
    fail=1
  fi
  if ! grep -Fq -- "$expect_msg" "$err_file"; then
    printf 'FAIL stage-validation: %s stderr lacks %s\n' "$label" "$expect_msg" >&2
    fail=1
  fi
  if grep -Eq '^stage-driver-meta ' "$out_file"; then
    printf 'FAIL stage-validation: %s emitted stage-driver-meta output\n' "$label" >&2
    fail=1
  fi
}
missing_stage_server="$extra_root/stage-missing-server"
stage_val_base_args=(--passes 1 --requests 10 --mode h2-carrier-group-pinned-streaming --workers 1 --sample-rate 1 --no-build)
run_stage_validation a 1 "FAIL missing or non-executable server binary: $missing_stage_server" \
  "${stage_val_base_args[@]}" --out "$extra_root/stage-val-out-a" --server-bin "$missing_stage_server"
run_stage_validation b 1 'FAIL --server-bin expects a non-empty path' \
  "${stage_val_base_args[@]}" --out "$extra_root/stage-val-out-b" --server-bin=
run_stage_validation c 2 'usage: bash bench/scripts/run-stage-decomposition.sh' \
  "${stage_val_base_args[@]}" --out "$extra_root/stage-val-out-c" --server-bin
run_stage_validation d 1 'FAIL --git-head expects a non-empty revision' \
  "${stage_val_base_args[@]}" --out "$extra_root/stage-val-out-d" --server-bin "$stage_wrapper" --git-head=
if [ -s "$stage_wrapper_log" ]; then
  printf 'FAIL stage-validation: a server wrapper was invoked during validation\n' >&2
  fail=1
fi
if [ -n "$(awk -v start="$stage_val_argv_mark" 'NR > start' "$argv_log")" ]; then
  printf 'FAIL stage-validation: h2load was invoked during validation\n' >&2
  fail=1
fi
if [ -s "$lake_log" ]; then
  printf 'FAIL stage-validation: lake was invoked during validation\n' >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS stage-validation: four refusals, expected messages/exits, no build/server/h2load invocation\n'
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

# Phase: stage-run (new surface).
phase_before=$fail
fail=0
: >"$lake_log"
: >"$stage_wrapper_log"
stage_run_out="$extra_root/stage-run-out"
stage_run_log="$extra_root/stage-run.out"
stage_run_err="$extra_root/stage-run.err"
stage_recorded_rev="stage-recorded-rev-4d5e6f"
stage_run_rc=0
# shellcheck disable=SC2016 # inner script is intentionally single-quoted
timeout --kill-after=10s 180s nix develop "path:$PWD" -c bash -c \
  'PATH="$1:$2:$PATH"; shift 2; exec bash bench/scripts/run-stage-decomposition.sh "$@"' \
  _ "$shim_dir" "$lake_shim_dir" \
  --passes 1 --requests 10 --mode h2-carrier-group-pinned-streaming --workers 1 --sample-rate 1 \
  --out "$stage_run_out" --server-bin "$stage_wrapper" --no-build \
  --git-head "$stage_recorded_rev" >"$stage_run_log" 2>"$stage_run_err" || stage_run_rc=$?
if [ "$stage_run_rc" -ne 0 ]; then
  printf 'FAIL stage-run: exited %d within the 180s bound, expected 0\n' "$stage_run_rc" >&2
  tail -n 20 "$stage_run_err" >&2
  tail -n 20 "$stage_run_log" >&2
  fail=1
fi
if [ -s "$lake_log" ]; then
  printf 'FAIL stage-run: lake refusal shim was invoked; --no-build must skip the build\n' >&2
  fail=1
fi
declare -a stage_wrapper_lines=()
if [ -f "$stage_wrapper_log" ]; then
  mapfile -t stage_wrapper_lines < <(grep -v '^$' "$stage_wrapper_log" || true)
fi
if [ "${#stage_wrapper_lines[@]}" -ne 1 ]; then
  printf 'FAIL stage-run: %d server wrapper invocations logged, expected exactly 1\n' "${#stage_wrapper_lines[@]}" >&2
  fail=1
fi
stage_server_pid=""
if [ "${#stage_wrapper_lines[@]}" -ge 1 ]; then
  line="${stage_wrapper_lines[0]}"
  read -r -a toks <<<"$line"
  side_token="${toks[0]:-}"
  pid_token="${toks[1]:-}"
  argc_token="${toks[2]:-}"
  if [ "$side_token" != "side=stage" ]; then
    printf 'FAIL stage-run: server wrapper log has unexpected side token %s\n' "$side_token" >&2
    fail=1
  fi
  if [[ $pid_token =~ ^pid=([0-9]+)$ ]]; then
    stage_server_pid="${BASH_REMATCH[1]}"
  else
    printf 'FAIL stage-run: server wrapper log has malformed pid token %s\n' "$pid_token" >&2
    fail=1
  fi
  if ! [[ $argc_token =~ ^argc=([0-9]+)$ ]]; then
    printf 'FAIL stage-run: server wrapper log has malformed argc token %s\n' "$argc_token" >&2
    fail=1
  else
    declared_argc="${BASH_REMATCH[1]}"
    args=("${toks[@]:3}")
    if [ "$declared_argc" -ne "${#args[@]}" ]; then
      printf 'FAIL stage-run: server wrapper argc=%s but recorded %d arguments\n' "$declared_argc" "${#args[@]}" >&2
      fail=1
    fi
    if [ "${#args[@]}" -ne 4 ] || [ "${args[0]:-}" != "--mode" ] || [ "${args[1]:-}" != "h2-carrier-group-pinned-streaming" ] ||
      [ "${args[2]:-}" != "--workers" ] || [ "${args[3]:-}" != "1" ]; then
      printf 'FAIL stage-run: server wrapper argv is not exactly --mode h2-carrier-group-pinned-streaming --workers 1 (got %s)\n' "$line" >&2
      fail=1
    fi
  fi
fi
if [ -n "$stage_server_pid" ] && kill -0 "$stage_server_pid" 2>/dev/null; then
  printf 'FAIL stage-run: server wrapper pid %s is still alive after driver exit\n' "$stage_server_pid" >&2
  fail=1
fi

stage_expected_meta_keys=(timestamp uname lean_version git_head loadavg governor cpu_model cpu_count pinning mode workers requests passes sample_rate instrument caveat)
declare -A stage_meta=()
declare -a stage_meta_keys_seen=()
stage_meta_count=0
parse_stage_meta() {
  local log="$1"
  local line entry key value
  stage_meta=()
  stage_meta_keys_seen=()
  stage_meta_count=0
  while IFS= read -r entry; do
    case "$entry" in
    'stage-driver-meta '*)
      entry="${entry#stage-driver-meta }"
      case "$entry" in
      *=*) ;;
      *)
        printf 'FAIL stage-meta: malformed stage-driver-meta line\n' >&2
        fail=1
        continue
        ;;
      esac
      key="${entry%%=*}"
      value="${entry#*=}"
      stage_meta_count=$((stage_meta_count + 1))
      if [ -z "$key" ]; then
        printf 'FAIL stage-meta: empty key in stage-driver-meta line\n' >&2
        fail=1
        continue
      fi
      if [ -n "${stage_meta[$key]+x}" ]; then
        printf 'FAIL stage-meta: key %s appears more than once\n' "$key" >&2
        fail=1
        continue
      fi
      if [ -z "$value" ]; then
        printf 'FAIL stage-meta: key %s has an empty value\n' "$key" >&2
        fail=1
      fi
      stage_meta[$key]="$value"
      stage_meta_keys_seen+=("$key")
      ;;
    esac
  done <"$log"
}
check_stage_meta() {
  local label="$1" expected_git_head="$2"
  local key known
  parse_stage_meta "$3"
  if [ "$stage_meta_count" -ne 16 ]; then
    printf 'FAIL %s: %d stage-driver-meta lines, expected exactly 16\n' "$label" "$stage_meta_count" >&2
    fail=1
  fi
  for key in "${stage_expected_meta_keys[@]}"; do
    if [ -z "${stage_meta[$key]+x}" ]; then
      printf 'FAIL %s: stage-driver-meta key %s missing\n' "$label" "$key" >&2
      fail=1
    elif [ -z "${stage_meta[$key]:-}" ]; then
      printf 'FAIL %s: stage-driver-meta key %s has an empty value\n' "$label" "$key" >&2
      fail=1
    fi
  done
  for key in "${stage_meta_keys_seen[@]}"; do
    known=0
    for expected_key in "${stage_expected_meta_keys[@]}"; do
      if [ "$key" = "$expected_key" ]; then
        known=1
        break
      fi
    done
    if [ "$known" -eq 0 ]; then
      printf 'FAIL %s: unexpected stage-driver-meta key %s\n' "$label" "$key" >&2
      fail=1
    fi
  done
  if [ "${stage_meta[git_head]:-}" != "$expected_git_head" ]; then
    printf 'FAIL %s: stage-driver-meta git_head=%s, expected %s\n' "$label" "${stage_meta[git_head]:-}" "$expected_git_head" >&2
    fail=1
  fi
  if [ "${stage_meta[mode]:-}" != h2-carrier-group-pinned-streaming ] || [ "${stage_meta[workers]:-}" != 1 ] ||
    [ "${stage_meta[requests]:-}" != 10 ] || [ "${stage_meta[passes]:-}" != 1 ] ||
    [ "${stage_meta[sample_rate]:-}" != 1 ]; then
    printf 'FAIL %s: stage-driver-meta option values not bound to mode=h2-carrier-group-pinned-streaming workers=1 requests=10 passes=1 sample_rate=1\n' "$label" >&2
    fail=1
  fi
  if [ "${stage_meta[instrument]:-}" != 'H2_STAGE_INSTRUMENT=<dump>|1' ]; then
    printf 'FAIL %s: stage-driver-meta instrument=%s not bound to sample_rate=1\n' "$label" "${stage_meta[instrument]:-}" >&2
    fail=1
  fi
  if ! printf '%s\n' "${stage_meta[caveat]:-}" | grep -Fq 'workstation development-loop baselines'; then
    printf 'FAIL %s: stage-driver-meta caveat lacks existing caveat wording\n' "$label" >&2
    fail=1
  fi
  if ! printf '%s\n' "${stage_meta[timestamp]:-}" | grep -Eq '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$'; then
    printf 'FAIL %s: stage-driver-meta timestamp=%s is not RFC3339-like\n' "$label" "${stage_meta[timestamp]:-}" >&2
    fail=1
  fi
}
check_stage_files() {
  local dir="$1" label="$2"
  local -a expected=(h2-carrier-group-pinned-streaming-pass1.dump h2-carrier-group-pinned-streaming-pass1.h2load h2-carrier-group-pinned-streaming-pass1.analysis.txt h2-carrier-group-pinned-streaming-pass1.server.txt)
  local -a actual=()
  local name entry known
  if [ ! -d "$dir" ]; then
    printf 'FAIL %s: output directory %s missing\n' "$label" "$dir" >&2
    fail=1
    return
  fi
  mapfile -t actual < <(find "$dir" -mindepth 1 -maxdepth 1 -printf '%f\n' | sort)
  if [ "${#actual[@]}" -ne 4 ]; then
    printf 'FAIL %s: %d entries under --out, expected exactly 4\n' "$label" "${#actual[@]}" >&2
    fail=1
  fi
  for name in "${expected[@]}"; do
    if [ ! -f "$dir/$name" ]; then
      printf 'FAIL %s: expected file %s missing\n' "$label" "$name" >&2
      fail=1
    elif [ ! -s "$dir/$name" ]; then
      printf 'FAIL %s: expected file %s is empty\n' "$label" "$name" >&2
      fail=1
    fi
  done
  for entry in "${actual[@]}"; do
    known=0
    for name in "${expected[@]}"; do
      if [ "$entry" = "$name" ]; then
        known=1
        break
      fi
    done
    if [ "$known" -eq 0 ]; then
      printf 'FAIL %s: unexpected entry %s under --out\n' "$label" "$entry" >&2
      fail=1
    fi
  done
}
check_stage_analyzer_output() {
  local log="$1" label="$2" analysis_file="${3:-}"
  local family first_line
  for family in 'stage-meta ' 'stage latency ' 'stage crossing ' 'stage client ' 'stage decomposition '; do
    if ! grep -q "^$family" "$log"; then
      printf 'FAIL %s: analyzer output line family %s missing from driver stdout\n' "$label" "$family" >&2
      fail=1
    fi
  done
  if [ -n "$analysis_file" ] && [ -s "$analysis_file" ]; then
    first_line="$(head -n 1 "$analysis_file")"
    if [ -z "$first_line" ] || ! grep -Fq -- "$first_line" "$log"; then
      printf 'FAIL %s: analyzer output from %s was not emitted on driver stdout\n' "$label" "$analysis_file" >&2
      fail=1
    fi
  fi
}
check_stage_meta stage-run "$stage_recorded_rev" "$stage_run_log"
check_stage_files "$stage_run_out" stage-run
if [ -s "$stage_run_out/h2-carrier-group-pinned-streaming-pass1.analysis.txt" ]; then
  check_stage_analyzer_output "$stage_run_log" stage-run "$stage_run_out/h2-carrier-group-pinned-streaming-pass1.analysis.txt"
else
  check_stage_analyzer_output "$stage_run_log" stage-run
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS stage-run: exit 0, no build, one server invocation exited, 16 meta lines with recorded git_head, four pass files, analyzer output\n'
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

# Phase: stage-default-control (retained control).
phase_before=$fail
fail=0
stage_ctl_out="$extra_root/stage-control-out"
stage_ctl_log="$extra_root/stage-control.out"
stage_ctl_err="$extra_root/stage-control.err"
stage_ctl_rc=0
timeout --kill-after=10s 180s nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh \
  --passes 1 --requests 10 --mode h2-carrier-group-pinned-streaming --workers 1 --sample-rate 1 --out "$stage_ctl_out" \
  >"$stage_ctl_log" 2>"$stage_ctl_err" || stage_ctl_rc=$?
if [ "$stage_ctl_rc" -ne 0 ]; then
  printf 'FAIL stage-default-control: exited %d within the 180s bound, expected 0\n' "$stage_ctl_rc" >&2
  tail -n 20 "$stage_ctl_err" >&2
  tail -n 20 "$stage_ctl_log" >&2
  fail=1
fi
observed_git_head="$(nix develop "path:$PWD" -c bash -c 'git rev-parse --short HEAD' 2>/dev/null | tail -n 1)"
if [ -z "$observed_git_head" ]; then
  printf 'FAIL stage-default-control: could not observe git rev-parse --short HEAD in the dev shell\n' >&2
  fail=1
fi
check_stage_meta stage-default-control "$observed_git_head" "$stage_ctl_log"
check_stage_files "$stage_ctl_out" stage-default-control
if [ -s "$stage_ctl_out/h2-carrier-group-pinned-streaming-pass1.analysis.txt" ]; then
  check_stage_analyzer_output "$stage_ctl_log" stage-default-control "$stage_ctl_out/h2-carrier-group-pinned-streaming-pass1.analysis.txt"
else
  check_stage_analyzer_output "$stage_ctl_log" stage-default-control
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS stage-default-control: exit 0, 16 meta lines with git-resolved git_head, four pass files, analyzer output\n'
fi
if [ "$phase_before" -ne 0 ]; then
  fail=1
fi

exit "$fail"

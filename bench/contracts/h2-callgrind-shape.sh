#!/usr/bin/env bash
# shellcheck disable=SC2016
# Contract: the gated HTTP/2 callgrind driver refuses missing host tools
# before any build or run, validates its options, and reports keyed metadata,
# boundary events, a profile, and the shared summarizer rows for one h2c arm.
#
# Actor: a caller running bench/scripts/run-h2-callgrind.sh from the repository
# root through the dev shell with --help, invalid arguments, missing-tool
# gates, and — when host tools exist — one tiny bounded gated run; transparent
# valgrind and callgrind_control wrappers record each invocation's argv and
# callgrind on/off timestamps while exec'ing the real tools unchanged.
# Boundary: the driver's stdout (cg-meta, cg-event, and summarizer lines), its
# stderr and exit status, the files under --out (profile, server/client
# captures, control log), and each wrapper's recorded invocation. Nothing
# inside the routes, runtime, harness, or summarizer internals is reached.
# Outcome: --help exits 0 with canonical usage, options, and defaults and
# invokes nothing; invalid --arm and --workers refuse nonzero with
# usage/diagnostics, no metadata, and no output directory before the tool gate;
# the legacy arm alias `h2-shared` is accepted as input and emits canonical
# arm/mode labels; missing valgrind
# or callgrind_control exits 2 with a named callgrind-tooling-unavailable
# message before any build, run, or output directory; when host tools are
# absent the documented exit-2 gate branch is asserted; when tools are present
# the tiny run exits 0 with the 20 ordered cg-meta keys bound to the inputs,
# nine ordered cg-event boundary lines, wrapper on/off timestamps inside the
# event window for one pid, the valgrind server argv with profile/mode/workers,
# one PORT and one DONE capture, one non-empty profile, and cg Ir/category/
# alloc/call summary rows with valid shapes. Measured Ir, share, latency, and
# host metadata values are never asserted. Run from the repository root.
set -u

fail=0
test_arm="h2-carrier-group-pinned-streaming-inline"
legacy_test_arm="h2-shared"
test_workers=1
test_requests=20
test_path="/bench"
test_server_cpu=2
test_client_cpu=3
server_bin="${BENCH_PAIRED_SERVER_BIN:-bench/.lake/build/bin/bench-serving}"

tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-h2-callgrind-shape.XXXXXX")" || {
  printf 'FAIL setup: could not create a temporary directory\n' >&2
  exit 1
}
trap 'rm -rf "$tmp_dir"' EXIT
shim_dir="$tmp_dir/shim"
mkdir -p "$shim_dir"

real_valgrind="$(command -v valgrind 2>/dev/null || true)"
real_callgrind_control="$(command -v callgrind_control 2>/dev/null || true)"
valgrind_log="$tmp_dir/valgrind.argv"
control_log="$tmp_dir/control.argv"
: >"$valgrind_log"
: >"$control_log"
real_valgrind_exec="${real_valgrind:-/nonexistent/valgrind}"
real_control_exec="${real_callgrind_control:-/nonexistent/callgrind_control}"

{
  printf '#!/usr/bin/env bash\n'
  printf 'set -u\n'
  printf 'real_valgrind=%q\n' "$real_valgrind_exec"
  printf 'argv_log=%q\n' "$valgrind_log"
  printf 'if [ "${1:-}" = "--version" ]; then\n'
  printf '  exec "$real_valgrind" "$@"\n'
  printf 'fi\n'
  printf 'line="argc=$#"\n'
  printf 'for arg in "$@"; do line="$line $arg"; done\n'
  printf 'printf "%%s\\n" "$line" >>"$argv_log"\n'
  printf 'exec "$real_valgrind" "$@"\n'
} >"$shim_dir/valgrind"
chmod +x "$shim_dir/valgrind"

{
  printf '#!/usr/bin/env bash\n'
  printf 'set -u\n'
  printf 'real_control=%q\n' "$real_control_exec"
  printf 'argv_log=%q\n' "$control_log"
  printf 'ts="$(python3 -c '\''import time; print(time.monotonic_ns())'\'')"\n'
  printf 'line="ts_ns=$ts"\n'
  printf 'for arg in "$@"; do line="$line $arg"; done\n'
  printf 'printf "%%s\\n" "$line" >>"$argv_log"\n'
  printf 'exec "$real_control" "$@"\n'
} >"$shim_dir/callgrind_control"
chmod +x "$shim_dir/callgrind_control"
valgrind_wrapper="$shim_dir/valgrind"
control_wrapper="$shim_dir/callgrind_control"

run_driver() {
  # $1 = timeout seconds, $2 = combined output path; remaining arguments go to the driver.
  local seconds="$1" out="$2" rc=0
  shift 2
  timeout --kill-after=10s "${seconds}s" \
    nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh "$@" >"$out" 2>&1 || rc=$?
  return "$rc"
}

meta_keys_expected=(
  timestamp arm mode workers server_bin requests path server_cpu client_cpu pinning
  valgrind_version lean_version node_version uname nproc cpu_model governor profile
  instrumentation caveat
)
event_names_expected=(
  ready instrument_on go done_validated instrument_off client_stdin_closed client_exit
  server_stdin_closed server_exit
)

validate_cg_meta() {
  # $1 = log text/file path, $2 = label, $3 = expected profile path.
  local log="$1" tag="$2" expected_profile="$3" bad=0 line entry key exact
  local -A seen=()
  local -a keys_seen=()
  while IFS= read -r line; do
    case "$line" in
    "cg-meta "*)
      entry="${line#cg-meta }"
      case "$entry" in
      *=*) ;;
      *)
        printf 'FAIL cg-meta %s: malformed line %s\n' "$tag" "$line" >&2
        bad=1
        continue
        ;;
      esac
      key="${entry%%=*}"
      if [ -z "$key" ]; then
        printf 'FAIL cg-meta %s: empty key in %s\n' "$tag" "$line" >&2
        bad=1
        continue
      fi
      seen[$key]=$((${seen[$key]:-0} + 1))
      keys_seen+=("$key")
      ;;
    esac
  done <"$log"
  if [ "${#keys_seen[@]}" -ne "${#meta_keys_expected[@]}" ]; then
    printf 'FAIL cg-meta %s: %d cg-meta lines, expected exactly %d\n' \
      "$tag" "${#keys_seen[@]}" "${#meta_keys_expected[@]}" >&2
    bad=1
  fi
  local idx
  for ((idx = 0; idx < ${#keys_seen[@]}; idx++)); do
    key="${keys_seen[$idx]}"
    if [ "$idx" -lt "${#meta_keys_expected[@]}" ] && [ "$key" != "${meta_keys_expected[$idx]}" ]; then
      printf 'FAIL cg-meta %s: key %s out of expected order at position %d\n' \
        "$tag" "$key" "$((idx + 1))" >&2
      bad=1
    fi
    if [ "${seen[$key]:-0}" -ne 1 ]; then
      printf 'FAIL cg-meta %s: key %s present %s times, expected exactly 1\n' \
        "$tag" "$key" "${seen[$key]:-0}" >&2
      bad=1
    fi
  done
  for key in "${keys_seen[@]}"; do
    local known=0
    for exact in "${meta_keys_expected[@]}"; do
      if [ "$key" = "$exact" ]; then
        known=1
        break
      fi
    done
    if [ "$known" -eq 0 ]; then
      printf 'FAIL cg-meta %s: unexpected key %s\n' "$tag" "$key" >&2
      bad=1
    fi
  done
  for key in "${meta_keys_expected[@]}"; do
    if [ "${seen[$key]:-0}" -ne 1 ]; then
      printf 'FAIL cg-meta %s: missing key %s\n' "$tag" "$key" >&2
      bad=1
    fi
  done
  for exact in \
    "cg-meta arm=$test_arm" \
    "cg-meta mode=$test_arm" \
    "cg-meta workers=$test_workers" \
    "cg-meta server_bin=$server_bin" \
    "cg-meta requests=$test_requests" \
    "cg-meta path=$test_path" \
    "cg-meta server_cpu=$test_server_cpu" \
    "cg-meta client_cpu=$test_client_cpu" \
    "cg-meta pinning=taskset -c $test_server_cpu server; taskset -c $test_client_cpu client (disjoint)" \
    "cg-meta profile=$expected_profile"; do
    if ! grep -Fxq "$exact" "$log"; then
      printf 'FAIL cg-meta %s: missing exact line %s\n' "$tag" "$exact" >&2
      bad=1
    fi
  done
  for key in timestamp valgrind_version lean_version node_version uname nproc cpu_model governor; do
    if ! grep -q "^cg-meta $key=..*" "$log"; then
      printf 'FAIL cg-meta %s: key %s has an empty value\n' "$tag" "$key" >&2
      bad=1
    fi
  done
  if ! grep -Eq '^cg-meta timestamp=[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$' "$log"; then
    printf 'FAIL cg-meta %s: timestamp is not RFC3339-like\n' "$tag" >&2
    bad=1
  fi
  if ! grep -Eq '^cg-meta nproc=[1-9][0-9]*$' "$log"; then
    printf 'FAIL cg-meta %s: nproc is not a positive integer\n' "$tag" >&2
    bad=1
  fi
  if ! grep -Eq '^cg-meta valgrind_version=valgrind-[^ ]+$' "$log"; then
    printf 'FAIL cg-meta %s: valgrind_version does not name a valgrind version\n' "$tag" >&2
    bad=1
  fi
  if ! grep -Fq 'callgrind_control -i on before GO' "$log" ||
    ! grep -Fq -- '-i off after DONE' "$log" ||
    ! grep -Fq -- '--instr-atstart=no' "$log" ||
    ! grep -Fq 'connection setup and shutdown excluded' "$log"; then
    printf 'FAIL cg-meta %s: instrumentation line does not state the window requirements\n' "$tag" >&2
    bad=1
  fi
  if ! grep -q '^cg-meta caveat=.*workstation development-loop baselines.*never asserted$' "$log"; then
    printf 'FAIL cg-meta %s: caveat does not carry the workstation-baseline and never-asserted statements\n' "$tag" >&2
    bad=1
  fi
  return "$bad"
}

validate_cg_events() {
  # $1 = log text/file path, $2 = label.
  local log="$1" tag="$2" bad=0 line count=0 prev_ts="" ts seq name
  local re='^cg-event seq=([0-9]+) name=([a-z_]+) ts_ns=([0-9]+)$'
  while IFS= read -r line; do
    case "$line" in
    "cg-event "*)
      if ! [[ $line =~ ${re} ]]; then
        printf 'FAIL cg-event %s: malformed line %s\n' "$tag" "$line" >&2
        bad=1
        continue
      fi
      seq="${BASH_REMATCH[1]}"
      name="${BASH_REMATCH[2]}"
      ts="${BASH_REMATCH[3]}"
      count=$((count + 1))
      if [ "$seq" -ne "$count" ]; then
        printf 'FAIL cg-event %s: seq=%s at position %d, expected %d\n' "$tag" "$seq" "$count" "$count" >&2
        bad=1
      fi
      if [ "$count" -le "${#event_names_expected[@]}" ] &&
        [ "$name" != "${event_names_expected[$((count - 1))]}" ]; then
        printf 'FAIL cg-event %s: event %d name=%s, expected %s\n' \
          "$tag" "$count" "$name" "${event_names_expected[$((count - 1))]}" >&2
        bad=1
      fi
      if [ -n "$prev_ts" ] && [ "$ts" -lt "$prev_ts" ]; then
        printf 'FAIL cg-event %s: ts_ns went backwards at event %d\n' "$tag" "$count" >&2
        bad=1
      fi
      prev_ts="$ts"
      ;;
    esac
  done <"$log"
  if [ "$count" -ne "${#event_names_expected[@]}" ]; then
    printf 'FAIL cg-event %s: %d boundary lines, expected exactly %d\n' \
      "$tag" "$count" "${#event_names_expected[@]}" >&2
    bad=1
  fi
  return "$bad"
}

# Phase: --help usage and absence of invocation or output.
phase_before=$fail
help_log="$tmp_dir/help.log"
help_out="$tmp_dir/help-out"
: >"$valgrind_log"
: >"$control_log"
help_rc=0
run_driver 60 "$help_log" --help --valgrind "$valgrind_wrapper" \
  --callgrind-control "$control_wrapper" --out "$help_out" || help_rc=$?
if [ "$help_rc" -ne 0 ]; then
  printf 'FAIL help: exited %d, expected 0\n' "$help_rc" >&2
  tail -n 20 "$help_log" >&2 || true
  fail=1
fi
if [ -s "$valgrind_log" ] || [ -s "$control_log" ]; then
  printf 'FAIL help: invoked valgrind or callgrind_control during --help\n' >&2
  fail=1
fi
if [ -e "$help_out" ]; then
  printf 'FAIL help: created an output directory during --help\n' >&2
  fail=1
fi
help_flat="$(tr '\n' ' ' <"$help_log" | tr -s ' ')"
for needle in \
  'usage: bash bench/scripts/run-h2-callgrind.sh' \
  '--arm h2-carrier-group-pinned-streaming-inline|h2-carrier-group-pinned-streaming-dispatch-inline' \
  '--workers N' '--requests N' '--path PATH' \
  '--server-cpu N' '--client-cpu N' '--out DIR' '--server-bin PATH' \
  '--valgrind PATH' '--callgrind-control PATH' '--no-build' \
  'defaults: --arm h2-carrier-group-pinned-streaming-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3 --out bench/results/h2-callgrind --server-bin bench/.lake/build/bin/bench-serving'; do
  if ! printf '%s\n' "$help_flat" | grep -Fq -- "$needle"; then
    printf 'FAIL help: missing usage text: %s\n' "$needle" >&2
    fail=1
  fi
done
if [ "$fail" -eq "$phase_before" ]; then
  printf 'PASS help: exit 0, options and defaults listed, no invocation or output\n'
fi

# Phase: invalid argument validation before the tool gate.
phase_before=$fail
: >"$valgrind_log"
: >"$control_log"
bad_arm_out="$tmp_dir/bad-arm-out"
bad_arm_log="$tmp_dir/bad-arm.log"
bad_arm_rc=0
run_driver 60 "$bad_arm_log" --arm bogus --no-build \
  --valgrind /nonexistent/valgrind --out "$bad_arm_out" || bad_arm_rc=$?
if [ "$bad_arm_rc" -eq 0 ]; then
  printf 'FAIL invalid-arm: exited 0, expected nonzero\n' >&2
  fail=1
fi
if ! grep -Fq "FAIL --arm expects h2-carrier-group-pinned-streaming-inline or h2-carrier-group-pinned-streaming-dispatch-inline, got 'bogus'" "$bad_arm_log" ||
  ! grep -Fq 'usage: bash bench/scripts/run-h2-callgrind.sh' "$bad_arm_log"; then
  printf 'FAIL invalid-arm: missing arm refusal diagnostic or usage\n' >&2
  tail -n 5 "$bad_arm_log" >&2 || true
  fail=1
fi
if grep -Fq 'FAIL callgrind-tooling-unavailable:' "$bad_arm_log"; then
  printf 'FAIL invalid-arm: tool gate ran before the arm refusal\n' >&2
  fail=1
fi
if grep -q '^cg-meta ' "$bad_arm_log" || [ -e "$bad_arm_out" ]; then
  printf 'FAIL invalid-arm: emitted metadata or created the output directory before refusing\n' >&2
  fail=1
fi
bad_workers_out="$tmp_dir/bad-workers-out"
bad_workers_log="$tmp_dir/bad-workers.log"
bad_workers_rc=0
run_driver 60 "$bad_workers_log" --workers 0 --no-build \
  --valgrind /nonexistent/valgrind --out "$bad_workers_out" || bad_workers_rc=$?
if [ "$bad_workers_rc" -eq 0 ]; then
  printf 'FAIL invalid-workers: exited 0, expected nonzero\n' >&2
  fail=1
fi
if ! grep -Fq 'FAIL --workers must be at least 1, got 0' "$bad_workers_log"; then
  printf 'FAIL invalid-workers: missing --workers refusal diagnostic\n' >&2
  tail -n 5 "$bad_workers_log" >&2 || true
  fail=1
fi
if grep -Fq 'FAIL callgrind-tooling-unavailable:' "$bad_workers_log" ||
  grep -q '^cg-meta ' "$bad_workers_log" || [ -e "$bad_workers_out" ]; then
  printf 'FAIL invalid-workers: tool gate, metadata, or output directory appeared before refusal\n' >&2
  fail=1
fi
if [ -s "$valgrind_log" ] || [ -s "$control_log" ]; then
  printf 'FAIL invalid: invoked valgrind or callgrind_control during refusal\n' >&2
  fail=1
fi
if [ "$fail" -eq "$phase_before" ]; then
  printf 'PASS invalid: arm and workers refusals precede the tool gate with no metadata, output, or invocation\n'
fi

# Phase: tooling gate refusal controls.
phase_before=$fail
gate_no_valgrind_out="$tmp_dir/gate-no-valgrind-out"
gate_no_valgrind_log="$tmp_dir/gate-no-valgrind.log"
gate_no_valgrind_rc=0
run_driver 60 "$gate_no_valgrind_log" --valgrind /nonexistent/valgrind --no-build \
  --out "$gate_no_valgrind_out" || gate_no_valgrind_rc=$?
if [ "$gate_no_valgrind_rc" -ne 2 ]; then
  printf 'FAIL gate-no-valgrind: exited %d, expected 2\n' "$gate_no_valgrind_rc" >&2
  tail -n 20 "$gate_no_valgrind_log" >&2 || true
  fail=1
elif ! grep -Fq 'FAIL callgrind-tooling-unavailable: valgrind not found (/nonexistent/valgrind)' \
  "$gate_no_valgrind_log"; then
  printf 'FAIL gate-no-valgrind: diagnostic does not name the missing valgrind tool\n' >&2
  tail -n 20 "$gate_no_valgrind_log" >&2 || true
  fail=1
elif [ -e "$gate_no_valgrind_out" ] || grep -q '^cg-meta ' "$gate_no_valgrind_log"; then
  printf 'FAIL gate-no-valgrind: built, ran, or created output before the gate refusal\n' >&2
  fail=1
else
  printf 'PASS gate-no-valgrind: exit 2 with named missing-tool diagnostic before build/run\n'
fi
gate_no_control_out="$tmp_dir/gate-no-control-out"
gate_no_control_log="$tmp_dir/gate-no-control.log"
gate_no_control_rc=0
run_driver 60 "$gate_no_control_log" --valgrind true \
  --callgrind-control /nonexistent/callgrind_control --no-build \
  --out "$gate_no_control_out" || gate_no_control_rc=$?
if [ "$gate_no_control_rc" -ne 2 ]; then
  printf 'FAIL gate-no-control: exited %d, expected 2\n' "$gate_no_control_rc" >&2
  tail -n 20 "$gate_no_control_log" >&2 || true
  fail=1
elif ! grep -Fq 'FAIL callgrind-tooling-unavailable: callgrind_control not found (/nonexistent/callgrind_control)' \
  "$gate_no_control_log"; then
  printf 'FAIL gate-no-control: diagnostic does not name the missing callgrind_control tool\n' >&2
  tail -n 20 "$gate_no_control_log" >&2 || true
  fail=1
elif [ -e "$gate_no_control_out" ] || grep -q '^cg-meta ' "$gate_no_control_log"; then
  printf 'FAIL gate-no-control: built, ran, or created output before the gate refusal\n' >&2
  fail=1
else
  printf 'PASS gate-no-control: exit 2 with named missing-tool diagnostic before build/run\n'
fi
if [ "$fail" -eq "$phase_before" ]; then
  printf 'PASS gate: missing valgrind and callgrind_control refuse before build/run/output\n'
fi

# Legacy arm alias is accepted as input (reaches the tool gate rather than the
# invalid-arm refusal before the run path).
gate_legacy_out="$tmp_dir/gate-legacy-out"
gate_legacy_log="$tmp_dir/gate-legacy.log"
gate_legacy_rc=0
run_driver 60 "$gate_legacy_log" --arm "$legacy_test_arm" \
  --valgrind /nonexistent/valgrind --no-build --out "$gate_legacy_out" || gate_legacy_rc=$?
if [ "$gate_legacy_rc" -ne 2 ] ||
  ! grep -Fq 'FAIL callgrind-tooling-unavailable: valgrind not found (/nonexistent/valgrind)' "$gate_legacy_log" ||
  grep -Fq 'FAIL --arm expects' "$gate_legacy_log"; then
  printf 'FAIL legacy-alias-gate: legacy --arm %s was not accepted as an input alias\n' "$legacy_test_arm" >&2
  tail -n 10 "$gate_legacy_log" >&2 || true
  fail=1
else
  printf 'PASS legacy-alias-gate: legacy --arm %s accepted as input alias before the tool gate\n' "$legacy_test_arm"
fi

# Legacy arm alias h2-inline is also accepted as input (reaches the tool gate
# rather than the invalid-arm refusal before the run path).
gate_inline_out="$tmp_dir/gate-inline-out"
gate_inline_log="$tmp_dir/gate-inline.log"
gate_inline_rc=0
run_driver 60 "$gate_inline_log" --arm h2-inline \
  --valgrind /nonexistent/valgrind --no-build --out "$gate_inline_out" || gate_inline_rc=$?
if [ "$gate_inline_rc" -ne 2 ] ||
  ! grep -Fq 'FAIL callgrind-tooling-unavailable: valgrind not found (/nonexistent/valgrind)' "$gate_inline_log" ||
  grep -Fq 'FAIL --arm expects' "$gate_inline_log"; then
  printf 'FAIL legacy-inline-gate: --arm h2-inline was not accepted as an input alias\n' >&2
  tail -n 10 "$gate_inline_log" >&2 || true
  fail=1
else
  printf 'PASS legacy-inline-gate: --arm h2-inline accepted as input alias before the tool gate\n'
fi

# Phase: gated tiny run when host tools are present, or the documented gate
# branch when any required tool is absent.
missing_tools=""
for tool in valgrind callgrind_control taskset node python3; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    missing_tools="${missing_tools:+$missing_tools }$tool"
  fi
done

if [ -n "$missing_tools" ]; then
  phase_before=$fail
  gated_out="$tmp_dir/gated-out"
  gated_log="$tmp_dir/gated.log"
  gated_rc=0
  run_driver 60 "$gated_log" --valgrind /nonexistent/valgrind --no-build \
    --out "$gated_out" || gated_rc=$?
  if [ "$gated_rc" -ne 2 ] || ! grep -Fq 'FAIL callgrind-tooling-unavailable:' "$gated_log"; then
    printf 'FAIL run-gated: host tool(s) absent (%s); exit-2 gate refusal not observed (exit %d)\n' \
      "$missing_tools" "$gated_rc" >&2
    tail -n 20 "$gated_log" >&2 || true
    fail=1
  else
    printf 'PASS run-gated: host tool(s) absent (%s); documented exit-2 gate refusal asserted\n' \
      "$missing_tools"
  fi
else
  if [ ! -x "$server_bin" ]; then
    # shellcheck disable=SC2016
    printf 'FAIL setup: %s is not executable; build it with nix develop "path:$PWD" -c bash -c '\''cd bench && lake build bench-serving'\''\n' "$server_bin" >&2
    exit 1
  fi
  phase_before=$fail
  cg_out="$tmp_dir/cg-run"
  cg_log="$tmp_dir/cg-run.log"
  : >"$valgrind_log"
  : >"$control_log"
  cg_rc=0
  run_driver 180 "$cg_log" \
    --arm "$test_arm" --workers "$test_workers" --requests "$test_requests" \
    --path "$test_path" --server-cpu "$test_server_cpu" --client-cpu "$test_client_cpu" \
    --out "$cg_out" --server-bin "$server_bin" --no-build \
    --valgrind "$valgrind_wrapper" --callgrind-control "$control_wrapper" || cg_rc=$?
  if [ "$cg_rc" -ne 0 ]; then
    if [ "$cg_rc" -eq 124 ] || [ "$cg_rc" -eq 137 ]; then
      printf 'FAIL run: timed out within the 180s bound\n' >&2
    else
      printf 'FAIL run: exited %d within the 180s bound\n' "$cg_rc" >&2
    fi
    tail -n 40 "$cg_log" >&2 || true
    exit 1
  fi
  printf 'PASS run: exit 0 within the bound\n'

  # Metadata lines.
  expected_profile="$cg_out/callgrind.$test_arm.out"
  meta_rc=0
  validate_cg_meta "$cg_log" run "$expected_profile" || meta_rc=$?
  if [ "$meta_rc" -ne 0 ]; then
    fail=1
  else
    printf 'PASS cg-meta: 20 ordered keys present once with input and profile bindings\n'
  fi

  # Boundary events.
  events_rc=0
  validate_cg_events "$cg_log" run || events_rc=$?
  if [ "$events_rc" -ne 0 ]; then
    fail=1
  else
    printf 'PASS cg-event: nine ordered monotonic boundary lines\n'
  fi

  # Valgrind wrapper argv binding.
  valgrind_before=$fail
  expected_valgrind_line="argc=8 --tool=callgrind --instr-atstart=no --callgrind-out-file=$expected_profile $server_bin --mode $test_arm --workers $test_workers"
  valgrind_count="$(grep -c '' "$valgrind_log" 2>/dev/null || true)"
  if [ "$valgrind_count" -ne 1 ]; then
    printf 'FAIL valgrind-argv: %d recorded server invocations, expected exactly 1\n' "$valgrind_count" >&2
    fail=1
  elif [ "$(cat "$valgrind_log")" != "$expected_valgrind_line" ]; then
    printf 'FAIL valgrind-argv: recorded %s, expected %s\n' \
      "$(cat "$valgrind_log")" "$expected_valgrind_line" >&2
    fail=1
  fi
  if [ "$fail" -eq "$valgrind_before" ]; then
    printf 'PASS valgrind-argv: one server invocation with callgrind profile, mode, and workers bound\n'
  fi

  # Callgrind control wrapper timing and pid binding.
  control_before=$fail
  control_count="$(grep -c '' "$control_log" 2>/dev/null || true)"
  if [ "$control_count" -ne 2 ]; then
    printf 'FAIL control-argv: %d callgrind_control invocations, expected exactly 2 (on, off)\n' "$control_count" >&2
    fail=1
  else
    mapfile -t control_lines <"$control_log"
    control_re='^ts_ns=([0-9]+) -i (on|off) ([1-9][0-9]*)$'
    on_ts=""
    off_ts=""
    on_pid=""
    off_pid=""
    if [[ ${control_lines[0]} =~ $control_re ]] && [ "${BASH_REMATCH[2]}" = "on" ]; then
      on_ts="${BASH_REMATCH[1]}"
      on_pid="${BASH_REMATCH[3]}"
    else
      printf 'FAIL control-argv: first invocation is not -i on <pid>: %s\n' "${control_lines[0]}" >&2
      fail=1
    fi
    if [[ ${control_lines[1]} =~ $control_re ]] && [ "${BASH_REMATCH[2]}" = "off" ]; then
      off_ts="${BASH_REMATCH[1]}"
      off_pid="${BASH_REMATCH[3]}"
    else
      printf 'FAIL control-argv: second invocation is not -i off <pid>: %s\n' "${control_lines[1]}" >&2
      fail=1
    fi
    if [ -n "$on_pid" ] && [ "$on_pid" != "$off_pid" ]; then
      printf 'FAIL control-argv: on pid %s differs from off pid %s\n' "$on_pid" "$off_pid" >&2
      fail=1
    fi
    event_ts=()
    mapfile -t event_ts < <(sed -n 's/^cg-event seq=[0-9][0-9]* name=[a-z_]* ts_ns=\([0-9][0-9]*\)$/\1/p' "$cg_log")
    if [ "${#event_ts[@]}" -ne 9 ] || [ -z "$on_ts" ] || [ -z "$off_ts" ]; then
      printf 'FAIL control-argv: need nine event timestamps and both control timestamps\n' >&2
      fail=1
    else
      if [ "$on_ts" -lt "${event_ts[0]}" ] || [ "$on_ts" -gt "${event_ts[1]}" ]; then
        printf 'FAIL control-argv: -i on timestamp %s is outside ready/instrument_on events %s..%s\n' \
          "$on_ts" "${event_ts[0]}" "${event_ts[1]}" >&2
        fail=1
      fi
      if [ "$off_ts" -lt "${event_ts[3]}" ] || [ "$off_ts" -gt "${event_ts[4]}" ]; then
        printf 'FAIL control-argv: -i off timestamp %s is outside done_validated/instrument_off events %s..%s\n' \
          "$off_ts" "${event_ts[3]}" "${event_ts[4]}" >&2
        fail=1
      fi
    fi
  fi
  if [ "$fail" -eq "$control_before" ]; then
    printf 'PASS control-argv: -i on/off bracket the request window on one server pid\n'
  fi

  # Captures and profile.
  captures_before=$fail
  server_capture="$cg_out/callgrind.$test_arm.server.txt"
  client_capture="$cg_out/callgrind.$test_arm.client.txt"
  if [ ! -s "$server_capture" ]; then
    printf 'FAIL captures: missing or empty server capture %s\n' "$server_capture" >&2
    fail=1
  else
    port_count="$(grep -c '^PORT [0-9]\{1,5\}$' "$server_capture" 2>/dev/null || true)"
    if [ "$port_count" -ne 1 ]; then
      printf 'FAIL captures: server capture has %s PORT lines, expected exactly one\n' "$port_count" >&2
      fail=1
    fi
  fi
  if [ ! -s "$client_capture" ]; then
    printf 'FAIL captures: missing or empty client capture %s\n' "$client_capture" >&2
    fail=1
  else
    ready_count="$(grep -cx 'READY' "$client_capture" 2>/dev/null || true)"
    done_count="$(grep -c '^DONE ' "$client_capture" 2>/dev/null || true)"
    if [ "$ready_count" -ne 1 ] || [ "$done_count" -ne 1 ]; then
      printf 'FAIL captures: client capture has READY=%s DONE=%s, expected one each\n' \
        "$ready_count" "$done_count" >&2
      fail=1
    elif ! grep -Fxq "DONE requests=$test_requests completed=$test_requests errors=0" "$client_capture"; then
      printf 'FAIL captures: client DONE row is not bound to requests=%s completed=%s errors=0\n' \
        "$test_requests" "$test_requests" >&2
      fail=1
    fi
  fi
  if [ ! -s "$expected_profile" ]; then
    printf 'FAIL captures: profile missing or empty at %s\n' "$expected_profile" >&2
    fail=1
  fi
  if [ "$fail" -eq "$captures_before" ]; then
    printf 'PASS captures: one PORT, one READY, one bound DONE, and one non-empty profile\n'
  fi

  # Summarizer rows.
  summary_before=$fail
  if ! grep -Eq "^cg Ir total=[0-9]+ requests=$test_requests ir_per_req=[0-9]+\.[0-9]$" "$cg_log"; then
    printf 'FAIL summary: missing or malformed cg Ir total row for requests=%s\n' "$test_requests" >&2
    fail=1
  fi
  if [ "$(grep -c '^cg category ' "$cg_log" || true)" -ne 5 ]; then
    printf 'FAIL summary: cg category rows count is not exactly five\n' >&2
    fail=1
  fi
  for category in http runtime alloc system other; do
    if ! grep -Eq "^cg category $category ir=[0-9]+ share_pct=[0-9]+\.[0-9]$" "$cg_log"; then
      printf 'FAIL summary: missing or malformed cg category row for %s\n' "$category" >&2
      fail=1
    fi
  done
  if ! grep -Eq '^cg alloc calls=[0-9]+ ir=[0-9]+ ir_per_req=[0-9]+\.[0-9]$' "$cg_log"; then
    printf 'FAIL summary: missing or malformed cg alloc row\n' >&2
    fail=1
  fi
  if ! grep -Eq '^cg call total_calls=[0-9]+ edges=[0-9]+$' "$cg_log"; then
    printf 'FAIL summary: missing or malformed cg call row\n' >&2
    fail=1
  fi
  if ! grep -Eq '^cg alloc-symbol symbol=[^ ]+ calls=[0-9]+ ir=[0-9]+$' "$cg_log"; then
    printf 'FAIL summary: missing or malformed cg alloc-symbol row\n' >&2
    fail=1
  fi
  if ! grep -Eq '^cg call-symbol symbol=[^ ]+ calls=[0-9]+ ir=[0-9]+$' "$cg_log"; then
    printf 'FAIL summary: missing or malformed cg call-symbol row\n' >&2
    fail=1
  fi
  if [ "$fail" -eq "$summary_before" ]; then
    printf 'PASS summary: cg Ir, five categories, alloc, call, and symbol rows carry valid shapes\n'
  fi
  if [ "$fail" -eq "$phase_before" ]; then
    printf 'PASS run: bound metadata, events, wrapper invocations, captures, profile, and summary rows\n'
  fi

  # Legacy arm alias acceptance maps to canonical arm/mode/profile labels and
  # canonical server-wrapper argv.
  legacy_cg_out="$tmp_dir/cg-legacy-run"
  legacy_cg_log="$tmp_dir/cg-legacy-run.log"
  : >"$valgrind_log"
  : >"$control_log"
  legacy_cg_rc=0
  run_driver 180 "$legacy_cg_log" \
    --arm "$legacy_test_arm" --workers "$test_workers" --requests 5 \
    --path "$test_path" --server-cpu "$test_server_cpu" --client-cpu "$test_client_cpu" \
    --out "$legacy_cg_out" --server-bin "$server_bin" --no-build \
    --valgrind "$valgrind_wrapper" --callgrind-control "$control_wrapper" || legacy_cg_rc=$?
  if [ "$legacy_cg_rc" -ne 0 ]; then
    printf 'FAIL legacy-alias: driver exited %d within the 180s bound\n' "$legacy_cg_rc" >&2
    tail -n 20 "$legacy_cg_log" >&2 || true
    fail=1
  else
    legacy_profile="$legacy_cg_out/callgrind.$test_arm.out"
    legacy_ok=1
    if ! grep -Fxq "cg-meta arm=$test_arm" "$legacy_cg_log" ||
      ! grep -Fxq "cg-meta mode=$test_arm" "$legacy_cg_log" ||
      ! grep -Fxq "cg-meta profile=$legacy_profile" "$legacy_cg_log"; then
      printf 'FAIL legacy-alias: legacy --arm %s did not emit canonical arm/mode/profile labels\n' \
        "$legacy_test_arm" >&2
      legacy_ok=0
    fi
    legacy_valgrind_expected="argc=8 --tool=callgrind --instr-atstart=no --callgrind-out-file=$legacy_profile $server_bin --mode $test_arm --workers $test_workers"
    if [ "$(cat "$valgrind_log" 2>/dev/null)" != "$legacy_valgrind_expected" ] ||
      [ ! -s "$legacy_profile" ]; then
      printf 'FAIL legacy-alias: wrapper argv/profile did not bind canonical mode %s\n' \
        "$test_arm" >&2
      legacy_ok=0
    fi
    if [ "$legacy_ok" -eq 1 ]; then
      printf 'PASS legacy-alias: --arm %s accepted and emits canonical %s labels\n' \
        "$legacy_test_arm" "$test_arm"
    else
      fail=1
    fi
  fi
fi

# Self-controls: the metadata and event detectors accept a clean synthetic log
# and reject a missing key or a malformed event sequence.
control_dir="$tmp_dir/control"
mkdir -p "$control_dir"
control_profile="/tmp/control/callgrind.$test_arm.out"
control_positive="$control_dir/positive.log"
cat >"$control_positive" <<EOF
cg-meta timestamp=2026-01-01T00:00:00Z
cg-meta arm=$test_arm
cg-meta mode=$test_arm
cg-meta workers=$test_workers
cg-meta server_bin=$server_bin
cg-meta requests=$test_requests
cg-meta path=$test_path
cg-meta server_cpu=$test_server_cpu
cg-meta client_cpu=$test_client_cpu
cg-meta pinning=taskset -c $test_server_cpu server; taskset -c $test_client_cpu client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean-control
cg-meta node_version=v24.0.0
cg-meta uname=Linux-control
cg-meta nproc=16
cg-meta cpu_model=control-cpu
cg-meta governor=unknown
cg-meta profile=$control_profile
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
cg-event seq=1 name=ready ts_ns=100
cg-event seq=2 name=instrument_on ts_ns=200
cg-event seq=3 name=go ts_ns=300
cg-event seq=4 name=done_validated ts_ns=400
cg-event seq=5 name=instrument_off ts_ns=500
cg-event seq=6 name=client_stdin_closed ts_ns=600
cg-event seq=7 name=client_exit ts_ns=700
cg-event seq=8 name=server_stdin_closed ts_ns=800
cg-event seq=9 name=server_exit ts_ns=900
EOF
control_missing_meta="$control_dir/missing-meta.log"
grep -v '^cg-meta mode=' "$control_positive" >"$control_missing_meta"
control_bad_events="$control_dir/bad-events.log"
grep -v '^cg-event ' "$control_positive" >"$control_bad_events"
cat >>"$control_bad_events" <<'EOF'
cg-event seq=1 name=ready ts_ns=100
cg-event seq=2 name=go ts_ns=200
cg-event seq=3 name=instrument_on ts_ns=300
EOF
control_err="$control_dir/detector.err"
control_ok=1
if ! validate_cg_meta "$control_positive" control-positive "$control_profile" >/dev/null 2>"$control_err"; then
  printf 'FAIL self-control: metadata detector rejected the positive control\n' >&2
  cat "$control_err" >&2
  control_ok=0
fi
if ! validate_cg_events "$control_positive" control-positive >/dev/null 2>"$control_err"; then
  printf 'FAIL self-control: event detector rejected the positive control\n' >&2
  cat "$control_err" >&2
  control_ok=0
fi
if validate_cg_meta "$control_missing_meta" control-negative "$control_profile" >/dev/null 2>"$control_err"; then
  printf 'FAIL self-control: metadata detector accepted a log missing cg-meta mode\n' >&2
  control_ok=0
elif ! grep -q 'missing key mode' "$control_err"; then
  printf 'FAIL self-control: metadata detector rejected the missing-mode fixture for the wrong reason\n' >&2
  cat "$control_err" >&2
  control_ok=0
fi
if validate_cg_events "$control_bad_events" control-negative >/dev/null 2>"$control_err"; then
  printf 'FAIL self-control: event detector accepted swapped/truncated boundary events\n' >&2
  control_ok=0
elif ! grep -q 'expected instrument_on' "$control_err" && ! grep -q 'expected exactly 9' "$control_err"; then
  printf 'FAIL self-control: event detector rejected the bad fixture for the wrong reason\n' >&2
  cat "$control_err" >&2
  control_ok=0
fi
if [ "$control_ok" -eq 1 ]; then
  printf 'PASS self-control: metadata and event detectors accept clean and reject missing-key/bad-event controls\n'
else
  fail=1
fi

exit "$fail"

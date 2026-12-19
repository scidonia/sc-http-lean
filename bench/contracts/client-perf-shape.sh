#!/usr/bin/env bash
# shellcheck disable=SC2329
# Contract: the focused client-performance harness exposes its Lean driver
# matrix through `bench/scripts/run-client-perf.sh`, emitting one keyed
# `cperf-client` row per scheduled job in alternating round order with
# construction-bound fields, raw per-job files under `--out`, clean peer exit,
# and temporary driver-directory cleanup.
#
# Actor: a caller running from the repository root inside the dev shell,
# invoking `bench/scripts/run-client-perf.sh` with bounded short-window options
# and selected Lean arms/workloads, or invoking its help and invalid-CLI paths.
# Boundary: the process boundary — script CLI arguments, stdout/stderr, exit
# status, per-job `cperf-client` rows, peer announced `PORT`, raw files under
# `--out`, and temporary build/temporary-directory cleanup. No Lean client,
# server, or framework private state is reached. Loopback 127.0.0.1 only;
# deterministic payloads; no external network or model.
# Outcome: `--help`/`-h` exits 0 with the declared arms/workloads/options and
# starts nothing; invalid arguments, unknown names, and selections resolving to
# no applicable jobs exit nonzero with an explicit message and no rows; bounded
# selected runs emit exactly one 21-key row per scheduled job in declared order
# on odd rounds and exact reverse on even rounds with matching construction
# fields, completed > 0, failed = 0, busy = 0, p50_ns <= p99_ns, numeric
# formats, raw `.row`/peer files under `--out`, and no leftover generated
# driver directories; H2 backpressure rows are 23 keys ending with
# `backpressure_prefix_bytes=98304 backpressure_cancel=true` and
# `handshake=cold`, while H1 backpressure rows stay 21 keys with
# `handshake=none`; `std-standalone` never emits streaming/duplex/subscription
# rows; synthetic row-parser controls accept valid rows and reject malformed
# ones. Measured values are never asserted.
# Run from the repository root inside one dev-shell invocation:
#   nix develop "path:$PWD" -c bash bench/contracts/client-perf-shape.sh
set -u

fail=0
WORKDIR=""
BIN="bench/anchor-hyper/target/release/anchor-hyper"
declared_arms=(lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  lean-standalone lean-originpool std-standalone)
all_workloads=(bodyless small upload streaming duplex subscription handshake backpressure)
ROW_KEYS=(client protocol workload runtime workers declared_workers connections
  max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s
  completed failed busy req_s p50_ns p99_ns)
BP_SUFFIX_KEYS=(backpressure_prefix_bytes backpressure_cancel)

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
  bench/anchor-hyper/Cargo.toml; do
  if [ ! -f "$file" ]; then
    printf 'FAIL required file missing: %s\n' "$file" >&2
    exit 1
  fi
done
for tool in cargo lake lean timeout awk sed grep wc head tail tr find mkdir mktemp; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    printf 'FAIL required tool not found: %s\n' "$tool" >&2
    exit 1
  fi
done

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

row_error() {
  printf 'row invalid: %s\n' "$*" >&2
  return 1
}

# Validate one `cperf-client` row's syntax, pinned key order (21 keys, or 23 for
# H2 backpressure with the two suffix keys after p99_ns), numeric formats,
# relations, and construction bindings:
# $1 line, $2 client, $3 protocol, $4 workload, $5 runtime,
# $6 workers, $7 connections, $8 max_connections, $9 m, $10 concurrency,
# $11 pending_limit, $12 handshake, $13 warmup_s, $14 measure_s.
check_row() {
  local line="$1" e_client="$2" e_proto="$3" e_workload="$4" e_runtime="$5"
  local e_workers="$6" e_conns="$7" e_maxconn="$8" e_m="$9" e_conc="${10}"
  local e_pending="${11}" e_handshake="${12}" e_warmup="${13}" e_measure="${14}"
  if [[ $line == *$'\n'* ]]; then
    row_error "line contains a newline"
    return 1
  fi
  case "$line" in
  "cperf-client "*) ;;
  *)
    row_error "missing cperf-client prefix"
    return 1
    ;;
  esac
  if [[ $line == *" " || $line == *"  "* ]]; then
    row_error "leading, trailing or repeated whitespace"
    return 1
  fi

  local is_h2_bp=0
  if [ "$e_proto" = h2 ] && [ "$e_workload" = backpressure ]; then
    is_h2_bp=1
  fi
  case "$e_client:$e_workload" in
  std:streaming | std:duplex | std:subscription)
    row_error "std workload not applicable: $e_workload"
    return 1
    ;;
  esac
  case "$e_proto:$e_workload" in
  h1:duplex | h1:subscription)
    row_error "workload $e_workload requires h2"
    return 1
    ;;
  esac

  local -a keys=("${ROW_KEYS[@]}")
  if [ "$is_h2_bp" -eq 1 ]; then
    keys+=("${BP_SUFFIX_KEYS[@]}")
  fi
  local -a toks
  read -r -a toks <<<"$line"
  if [ "${toks[0]:-}" != "cperf-client" ]; then
    row_error "missing cperf-client prefix"
    return 1
  fi
  if [ "${#toks[@]}" -ne "$((${#keys[@]} + 1))" ]; then
    row_error "expected $((${#keys[@]} + 1)) tokens, got ${#toks[@]}"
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

  local int_re='^[0-9]+$' dec_re='^[0-9]+\.[0-9]{3}$' k
  for k in workers declared_workers connections m concurrency pending_limit \
    completed failed busy p50_ns p99_ns; do
    if ! [[ ${v[$k]} =~ $int_re ]]; then
      row_error "$k is not an unsigned integer: ${v[$k]}"
      return 1
    fi
  done
  for k in warmup_s measure_s wall_s req_s; do
    if ! [[ ${v[$k]} =~ $dec_re ]]; then
      row_error "$k is not a three-decimal number: ${v[$k]}"
      return 1
    fi
  done
  if [ "$is_h2_bp" -eq 1 ]; then
    if ! [[ ${v[backpressure_prefix_bytes]} =~ $int_re ]] ||
      [ "${v[backpressure_prefix_bytes]}" != "98304" ]; then
      row_error "backpressure_prefix_bytes must be 98304, got ${v[backpressure_prefix_bytes]}"
      return 1
    fi
    if [ "${v[backpressure_cancel]}" != "true" ]; then
      row_error "backpressure_cancel must be true, got ${v[backpressure_cancel]}"
      return 1
    fi
  fi

  case "${v[client]}" in
  leanin | std) ;;
  *)
    row_error "client is not leanin|std: ${v[client]}"
    return 1
    ;;
  esac
  case "${v[runtime]}" in
  leanin | std) ;;
  *)
    row_error "runtime is not leanin|std: ${v[runtime]}"
    return 1
    ;;
  esac
  case "${v[protocol]}" in
  h1 | h2) ;;
  *)
    row_error "protocol is not h1|h2: ${v[protocol]}"
    return 1
    ;;
  esac
  case "${v[workload]}" in
  bodyless | small | upload | streaming | duplex | subscription | handshake | backpressure) ;;
  *)
    row_error "workload is not declared: ${v[workload]}"
    return 1
    ;;
  esac
  if ! [[ ${v[handshake]} =~ ^(cold|reuse|none)$ ]]; then
    row_error "handshake is not cold|reuse|none: ${v[handshake]}"
    return 1
  fi
  if ! [[ ${v[max_connections]} =~ ^(default|[0-9]+)$ ]]; then
    row_error "max_connections is not default or an integer: ${v[max_connections]}"
    return 1
  fi
  for k in workers declared_workers connections m concurrency pending_limit; do
    if [ "$((10#${v[$k]}))" -lt 1 ]; then
      row_error "$k must be >= 1: ${v[$k]}"
      return 1
    fi
  done
  if [ "$((10#${v[completed]}))" -le 0 ]; then
    row_error "completed must be > 0: ${v[completed]}"
    return 1
  fi
  if [ "$((10#${v[failed]}))" -ne 0 ]; then
    row_error "failed must be 0: ${v[failed]}"
    return 1
  fi
  if [ "$((10#${v[busy]}))" -ne 0 ]; then
    row_error "busy must be 0: ${v[busy]}"
    return 1
  fi
  if [ "$((10#${v[p50_ns]}))" -gt "$((10#${v[p99_ns]}))" ]; then
    row_error "p50_ns > p99_ns: ${v[p50_ns]} > ${v[p99_ns]}"
    return 1
  fi

  local expected_pairs=(
    "client=$e_client"
    "protocol=$e_proto"
    "workload=$e_workload"
    "runtime=$e_runtime"
    "workers=$e_workers"
    "declared_workers=$e_workers"
    "connections=$e_conns"
    "max_connections=$e_maxconn"
    "m=$e_m"
    "concurrency=$e_conc"
    "pending_limit=$e_pending"
    "handshake=$e_handshake"
    "warmup_s=$e_warmup"
    "measure_s=$e_measure"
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
  return 0
}

# Synthetic detector controls run in the same invocation as the real rows.
synthetic_control() {
  local label="$1" line="$2" expect="$3" profile="$4"
  local -a expect_args
  case "$profile" in
  h1)
    expect_args=(leanin h1 bodyless leanin 1 1 default 1 8 64 none 0.050 0.100)
    ;;
  h1bp)
    expect_args=(leanin h1 backpressure leanin 1 1 1 1 8 64 none 0.050 0.100)
    ;;
  h2bp)
    expect_args=(leanin h2 backpressure leanin 1 1 default 8 1 64 cold 0.050 0.100)
    ;;
  std)
    expect_args=(std h1 small std 1 1 1 1 8 64 none 0.050 0.100)
    ;;
  *)
    printf 'FAIL control %s: unknown profile %s\n' "$label" "$profile" >&2
    fail=1
    return 1
    ;;
  esac
  if [ "$expect" = accept ]; then
    if check_row "$line" "${expect_args[@]}" 2>/dev/null; then
      printf 'PASS control %s: detector accepts the synthetic row\n' "$label"
    else
      printf 'FAIL control %s: detector rejected a valid synthetic row\n' "$label" >&2
      fail=1
    fi
  else
    if check_row "$line" "${expect_args[@]}" >/dev/null 2>&1; then
      printf 'FAIL control %s: detector accepted a malformed synthetic row\n' "$label" >&2
      fail=1
    else
      printf 'PASS control %s: detector rejects the synthetic row\n' "$label"
    fi
  fi
}

synthetic_h1='cperf-client client=leanin protocol=h1 workload=bodyless runtime=leanin workers=1 declared_workers=1 connections=1 max_connections=default m=1 concurrency=8 pending_limit=64 handshake=none warmup_s=0.050 measure_s=0.100 wall_s=0.180 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000'
synthetic_h1bp='cperf-client client=leanin protocol=h1 workload=backpressure runtime=leanin workers=1 declared_workers=1 connections=1 max_connections=1 m=1 concurrency=8 pending_limit=64 handshake=none warmup_s=0.050 measure_s=0.100 wall_s=0.300 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000'
synthetic_h2bp='cperf-client client=leanin protocol=h2 workload=backpressure runtime=leanin workers=1 declared_workers=1 connections=1 max_connections=default m=8 concurrency=1 pending_limit=64 handshake=cold warmup_s=0.050 measure_s=0.100 wall_s=0.300 completed=2 failed=0 busy=0 req_s=20.000 p50_ns=1000 p99_ns=2000 backpressure_prefix_bytes=98304 backpressure_cancel=true'
synthetic_std='cperf-client client=std protocol=h1 workload=small runtime=std workers=1 declared_workers=1 connections=1 max_connections=1 m=1 concurrency=8 pending_limit=64 handshake=none warmup_s=0.050 measure_s=0.100 wall_s=0.200 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000'

synthetic_control valid-h1 "$synthetic_h1" accept h1
synthetic_control valid-h1-backpressure "$synthetic_h1bp" accept h1bp
synthetic_control valid-h2-backpressure "$synthetic_h2bp" accept h2bp
synthetic_control valid-std "$synthetic_std" accept std
synthetic_control missing-key "${synthetic_h1/ max_connections=default/}" reject h1
synthetic_control duplicate-key "$synthetic_h1 m=1" reject h1
synthetic_control wrong-key-order \
  "${synthetic_h1/completed=10 failed=0/failed=0 completed=10}" reject h1
synthetic_control mismatched-concurrency \
  "${synthetic_h1/concurrency=8 pending_limit=64/concurrency=4 pending_limit=4}" reject h1
synthetic_control mismatched-connections \
  "${synthetic_h1/connections=1 max_connections=default/connections=2 max_connections=default}" reject h1
synthetic_control mismatched-workload \
  "${synthetic_h1/workload=bodyless/workload=small}" reject h1
synthetic_control p50-gt-p99 \
  "${synthetic_h1/p50_ns=1000 p99_ns=2000/p50_ns=9000 p99_ns=2000}" reject h1
synthetic_control nonzero-failed "${synthetic_h1/failed=0/failed=1}" reject h1
synthetic_control nonzero-busy "${synthetic_h1/busy=0/busy=1}" reject h1
synthetic_control zero-completed "${synthetic_h1/completed=10/completed=0}" reject h1
synthetic_control bad-decimal "${synthetic_h1/warmup_s=0.050/warmup_s=0.05}" reject h1
synthetic_control bad-integer "${synthetic_h1/completed=10/completed=ten}" reject h1
synthetic_control negative-value "${synthetic_h1/p50_ns=1000/p50_ns=-1}" reject h1
synthetic_control empty-value "${synthetic_h1/handshake=none/handshake=}" reject h1
synthetic_control extra-token "$synthetic_h1 extra=1" reject h1
synthetic_control h2bp-missing-suffix \
  "${synthetic_h2bp/ backpressure_prefix_bytes=98304 backpressure_cancel=true/}" reject h2bp
synthetic_control h2bp-wrong-handshake \
  "${synthetic_h2bp/handshake=cold/handshake=none}" reject h2bp
synthetic_control h2bp-wrong-prefix \
  "${synthetic_h2bp/backpressure_prefix_bytes=98304/backpressure_prefix_bytes=65536}" reject h2bp
synthetic_control h2bp-cancel-false \
  "${synthetic_h2bp/backpressure_cancel=true/backpressure_cancel=false}" reject h2bp
synthetic_control h2bp-suffix-order \
  "${synthetic_h2bp/backpressure_prefix_bytes=98304 backpressure_cancel=true/backpressure_cancel=true backpressure_prefix_bytes=98304}" reject h2bp
synthetic_control h2bp-suffix-before-p99 \
  "${synthetic_h2bp/p99_ns=2000 backpressure_prefix_bytes=98304 backpressure_cancel=true/backpressure_prefix_bytes=98304 backpressure_cancel=true p99_ns=2000}" reject h2bp
synthetic_control h1bp-with-suffix \
  "$synthetic_h1bp backpressure_prefix_bytes=98304 backpressure_cancel=true" reject h1bp
synthetic_control h1bp-cold "${synthetic_h1bp/handshake=none/handshake=cold}" reject h1bp
if check_row "$synthetic_h1" leanin h1 bodyless leanin 1 2 default 1 8 64 none \
  0.050 0.100 >/dev/null 2>&1; then
  printf 'FAIL control expected-connections: detector accepted a row with wrong expected connections\n' >&2
  fail=1
else
  printf 'PASS control expected-connections: detector rejects a row with wrong expected connections\n'
fi
if check_row "$synthetic_std" std h1 streaming std 1 1 1 1 8 64 none 0.050 0.100 \
  >/dev/null 2>&1; then
  printf 'FAIL control std-unsupported: detector accepted a std streaming expectation\n' >&2
  fail=1
else
  printf 'PASS control std-unsupported: detector rejects a std streaming expectation\n'
fi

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
  if grep -q '^cperf-client ' "$out" || grep -q '^PORT ' "$out"; then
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
    lean-standalone lean-originpool std-standalone bodyless small upload \
    streaming duplex subscription handshake backpressure --rounds \
    --warmup-seconds --measure-seconds --out --arms --workloads --server-cpus \
    --client-cpus; do
    if ! grep -Fq -- "$token" "$out"; then
      printf 'FAIL help %s: declared token missing from usage: %s\n' "$label" "$token" >&2
      fail=1
      return 1
    fi
  done
  printf 'PASS help %s: exit 0 with declared arms/workloads/options and no row\n' "$label"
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
  if grep -q '^cperf-client ' "$out" || grep -q '^PORT ' "$out"; then
    printf 'FAIL refusal %s: emitted a row or started a peer\n' "$label" >&2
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
expect_cli_reject cpu-malformed 'cpu' --client-cpus nope
expect_cli_reject unexpected-arg 'unexpected' --bogus

# Selections that resolve to zero applicable jobs must refuse explicitly rather
# than completing with no rows. `std-standalone` has no streaming/duplex route.
expect_empty_selection_reject std-streaming --arms std-standalone --workloads streaming
expect_empty_selection_reject std-duplex --arms std-standalone --workloads duplex

# ---------------------------------------------------------------------------
# Selected short-window runs against the loopback peer.
# ---------------------------------------------------------------------------
jobs=()
coverage_file="$WORKDIR/coverage.tsv"
: >"$coverage_file" || {
  printf 'FAIL could not create coverage record\n' >&2
  exit 1
}

in_csv() {
  local needle="$1" list="$2"
  [[ ",$list," == *",$needle,"* ]]
}

append_job() {
  # arm|protocol|workload|workers|max_connections|m|concurrency|handshake|pending_limit
  jobs+=("$1|$2|$3|$4|$5|$6|$7|$8|$9")
}

build_schedule() {
  local arms_csv="$1" workloads_csv="$2"
  jobs=()
  local arm workers wl
  for arm in "${declared_arms[@]}"; do
    in_csv "$arm" "$arms_csv" || continue
    if [ "$arm" = std-standalone ]; then
      if in_csv bodyless "$workloads_csv"; then
        append_job "$arm" h1 bodyless 1 1 1 8 none 64
      fi
      if in_csv small "$workloads_csv"; then
        append_job "$arm" h1 small 1 1 1 8 none 64
      fi
      if in_csv upload "$workloads_csv"; then
        append_job "$arm" h1 upload 1 1 1 8 none 64
      fi
      if in_csv handshake "$workloads_csv"; then
        append_job "$arm" h1 handshake 1 1 1 1 cold 64
        append_job "$arm" h1 handshake 1 1 1 1 reuse 64
      fi
      if in_csv backpressure "$workloads_csv"; then
        append_job "$arm" h1 backpressure 1 1 1 8 none 64
      fi
      continue
    fi
    case "$arm" in
    lean-client-n1) workers=1 ;;
    lean-client-n2) workers=2 ;;
    lean-client-n4) workers=4 ;;
    lean-client-n8) workers=8 ;;
    *) workers=1 ;;
    esac

    # H1 rows.
    if in_csv bodyless "$workloads_csv"; then
      for wl in default 1 2 4; do
        append_job "$arm" h1 bodyless "$workers" "$wl" 1 8 none 64
      done
    fi
    if in_csv small "$workloads_csv"; then
      append_job "$arm" h1 small "$workers" default 1 8 none 64
    fi
    if in_csv upload "$workloads_csv"; then
      append_job "$arm" h1 upload "$workers" default 1 8 none 64
    fi
    if in_csv streaming "$workloads_csv"; then
      append_job "$arm" h1 streaming "$workers" default 1 8 none 64
    fi
    if in_csv handshake "$workloads_csv"; then
      append_job "$arm" h1 handshake "$workers" default 1 "$workers" cold 64
      append_job "$arm" h1 handshake "$workers" default 1 "$workers" reuse 64
    fi
    if in_csv backpressure "$workloads_csv"; then
      append_job "$arm" h1 backpressure "$workers" 1 1 8 none 64
    fi

    # H2 rows.
    if in_csv bodyless "$workloads_csv"; then
      for wl in 1 8 32 64; do
        append_job "$arm" h2 bodyless "$workers" default 8 "$wl" none 64
      done
    fi
    if in_csv small "$workloads_csv"; then
      append_job "$arm" h2 small "$workers" default 8 8 none 64
    fi
    if in_csv upload "$workloads_csv"; then
      append_job "$arm" h2 upload "$workers" default 8 8 none 64
    fi
    if in_csv streaming "$workloads_csv"; then
      append_job "$arm" h2 streaming "$workers" default 8 1 none 64
    fi
    if in_csv duplex "$workloads_csv"; then
      append_job "$arm" h2 duplex "$workers" default 8 2 none 64
    fi
    if in_csv subscription "$workloads_csv"; then
      append_job "$arm" h2 subscription "$workers" default 8 2 none 64
    fi
    if in_csv handshake "$workloads_csv"; then
      append_job "$arm" h2 handshake "$workers" default 8 "$workers" cold 64
      append_job "$arm" h2 handshake "$workers" default 8 "$workers" reuse 64
    fi
    if in_csv backpressure "$workloads_csv"; then
      append_job "$arm" h2 backpressure "$workers" default 8 1 none 64
    fi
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

validate_job_row() {
  local job="$1" round="$2" row="$3" warm3="$4" measure3="$5"
  local arm proto workload workers maxconn m conc handshake pending
  IFS='|' read -r arm proto workload workers maxconn m conc handshake pending <<<"$job"
  local client runtime
  if [ "$arm" = std-standalone ]; then
    client=std
    runtime=std
  else
    client=leanin
    runtime=leanin
  fi
  local eff_max=1
  if [ "$maxconn" != default ]; then
    eff_max="$maxconn"
  fi
  local conns
  if [ "$client" = std ]; then
    conns=1
  elif [ "$proto" = h1 ]; then
    if [ "$arm" = lean-standalone ] || [ "$arm" = lean-originpool ]; then
      conns="$eff_max"
    else
      conns=$((workers * eff_max))
    fi
  else
    if [ "$arm" = lean-standalone ] || [ "$arm" = lean-originpool ]; then
      conns=1
    else
      conns="$workers"
    fi
  fi
  local expected_handshake="$handshake"
  if [ "$proto" = h2 ] && [ "$workload" = backpressure ]; then
    expected_handshake=cold
  fi
  if ! check_row "$row" "$client" "$proto" "$workload" "$runtime" "$workers" \
    "$conns" "$maxconn" "$m" "$conc" "$pending" "$expected_handshake" \
    "$warm3" "$measure3"; then
    printf 'FAIL row validation round %s job %s/%s/%s/mc%s/m%s/c%s/%s\n  row: %s\n' \
      "$round" "$arm" "$proto" "$workload" "$maxconn" "$m" "$conc" "$handshake" \
      "$row" >&2
    fail=1
    return 1
  fi
  printf '%s|%s|%s|%s|%s|%s|%s|%s\n' \
    "$arm" "$proto" "$workload" "$maxconn" "$m" "$conc" "$expected_handshake" \
    "$client" >>"$coverage_file"
  return 0
}

run_selection() {
  local label="$1" rounds="$2" warmup="$3" measure="$4" timeout_s="$5"
  local arms_csv="$6" workloads_csv="$7"
  local outdir="$WORKDIR/out-$label"
  printf '\n--- %s: rounds=%s warmup=%s measure=%s arms=%s workloads=%s ---\n' \
    "$label" "$rounds" "$warmup" "$measure" "$arms_csv" "$workloads_csv"
  mkdir -p "$outdir" || {
    printf 'FAIL selection %s: could not create output directory\n' "$label" >&2
    fail=1
    return 1
  }
  build_schedule "$arms_csv" "$workloads_csv"
  local n="${#jobs[@]}"
  if [ "$n" -eq 0 ]; then
    printf 'FAIL selection %s resolved zero jobs\n' "$label" >&2
    fail=1
    return 1
  fi
  local expected_rows=$((n * rounds))
  local stdout="$WORKDIR/$label.stdout" stderr="$WORKDIR/$label.stderr"
  timeout "${timeout_s}s" bash bench/scripts/run-client-perf.sh \
    --rounds "$rounds" --warmup-seconds "$warmup" --measure-seconds "$measure" \
    --out "$outdir" --arms "$arms_csv" --workloads "$workloads_csv" \
    </dev/null >"$stdout" 2>"$stderr"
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
  local run_ok=1
  if [ "${#lines[@]}" -ne "$expected_rows" ]; then
    printf 'FAIL selection %s: expected %s rows, got %s stdout lines\n' \
      "$label" "$expected_rows" "${#lines[@]}" >&2
    fail=1
    run_ok=0
  fi
  local warm3 measure3
  warm3="$(three_decimal "$warmup")"
  measure3="$(three_decimal "$measure")"
  local pos=0 round k idx job row base arm proto workload workers maxconn m conc handshake pending
  for ((round = 1; round <= rounds; round++)); do
    for ((k = 0; k < n; k++)); do
      if [ $((round % 2)) -eq 1 ]; then
        idx=$k
      else
        idx=$((n - 1 - k))
      fi
      job="${jobs[$idx]}"
      if [ "$pos" -ge "${#lines[@]}" ]; then
        printf 'FAIL selection %s: missing stdout row at round %s position %s\n' \
          "$label" "$round" "$((k + 1))" >&2
        fail=1
        run_ok=0
        pos=$((pos + 1))
        continue
      fi
      row="${lines[$pos]}"
      validate_job_row "$job" "$round" "$row" "$warm3" "$measure3" || run_ok=0
      IFS='|' read -r arm proto workload workers maxconn m conc handshake pending <<<"$job"
      base="$outdir/round${round}-${arm}-${proto}-${workload}-mc${maxconn}-m${m}-c${conc}-${handshake}"
      if [ ! -f "$base.row" ]; then
        printf 'FAIL selection %s: missing raw row file %s.row\n' "$label" "$base" >&2
        fail=1
        run_ok=0
      else
        local -a raw_lines=()
        mapfile -t raw_lines <"$base.row"
        if [ "${#raw_lines[@]}" -ne 1 ] || [ "${raw_lines[0]}" != "$row" ]; then
          printf 'FAIL selection %s: raw row file %s.row does not match stdout row\n' \
            "$label" "$base" >&2
          fail=1
          run_ok=0
        fi
      fi
      if [ ! -f "$base.peer.out" ] ||
        ! grep -Eq '^PORT [0-9]{1,5}$' "$base.peer.out"; then
        printf 'FAIL selection %s: peer PORT line missing in %s.peer.out\n' "$label" "$base" >&2
        fail=1
        run_ok=0
      fi
      if [ ! -f "$base.peer.err" ] || [ ! -f "$base.err" ]; then
        printf 'FAIL selection %s: raw peer/client log files missing for %s\n' "$label" "$base" >&2
        fail=1
        run_ok=0
      fi
      pos=$((pos + 1))
    done
  done
  local raw_count
  raw_count="$(find "$outdir" -maxdepth 1 -name '*.row' -type f | wc -l | tr -d '[:space:]')"
  if [ "$raw_count" -ne "$expected_rows" ]; then
    printf 'FAIL selection %s: expected %s raw row files, got %s\n' \
      "$label" "$expected_rows" "$raw_count" >&2
    fail=1
    run_ok=0
  fi
  if [ -e packages/transport-leanin/.lake/build/client-perf ] ||
    [ -e packages/transport-std/.lake/build/client-perf ]; then
    printf 'FAIL selection %s: generated driver build directory was not cleaned up\n' \
      "$label" >&2
    fail=1
    run_ok=0
  fi
  if [ "$run_ok" -eq 1 ]; then
    printf 'PASS selection %s: %s rows in %s round(s) in alternating order, raw files, cleanup\n' \
      "$label" "$expected_rows" "$rounds"
  fi
  return 0
}

# Round 1/2 on the sweeps and standard arm: verifies odd declared order and
# even exact reverse, H1 max_connections default/1/2/4, H2 m=8 concurrency
# 1/8/32/64, and std-standalone bodyless.
run_selection sweeps-2round 2 0.05 0.05 360 \
  'lean-client-n1,lean-client-n2,std-standalone' 'bodyless'

# Remaining Lean arms on the sweeps (n4, n8) and standalone bodyless matrix.
run_selection sweeps-other 1 0.05 0.05 300 \
  'lean-client-n4,lean-client-n8,lean-standalone' 'bodyless'

# Workload matrix on OriginPool (all H1/H2 workloads) and std-standalone's
# supported H1 workloads.
run_selection workloads 1 0.05 0.05 300 \
  'lean-originpool,std-standalone' 'small,upload,streaming,duplex,subscription,handshake'

# Backpressure rows need a window wider than one operation's duration so at
# least one operation is counted: H1 full 256 KiB body, H2 96 KiB prefix+cancel.
run_selection backpressure 1 0.1 0.3 240 \
  'lean-client-n1,lean-standalone,lean-originpool,std-standalone' 'backpressure'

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
  local_arm=""
  for local_arm in "${declared_arms[@]}"; do
    if ! awk -F'|' -v a="$local_arm" '$1==a { found=1 } END { exit !found }' \
      "$coverage_file"; then
      printf 'FAIL coverage: arm %s never appeared in a validated row\n' "$local_arm" >&2
      fail=1
      coverage_ok=0
    fi
  done
  local_wl=""
  for local_wl in "${all_workloads[@]}"; do
    if ! awk -F'|' -v w="$local_wl" '$3==w { found=1 } END { exit !found }' \
      "$coverage_file"; then
      printf 'FAIL coverage: workload %s never appeared in a validated row\n' "$local_wl" >&2
      fail=1
      coverage_ok=0
    fi
  done
  for mc in default 1 2 4; do
    if ! awk -F'|' -v mc="$mc" \
      '$2=="h1" && $3=="bodyless" && $4==mc { found=1 } END { exit !found }' \
      "$coverage_file"; then
      printf 'FAIL coverage: H1 bodyless max_connections sweep missing %s\n' "$mc" >&2
      fail=1
      coverage_ok=0
    fi
  done
  for conc in 1 8 32 64; do
    if ! awk -F'|' -v c="$conc" \
      '$2=="h2" && $3=="bodyless" && $5=="8" && $6==c { found=1 } END { exit !found }' \
      "$coverage_file"; then
      printf 'FAIL coverage: H2 m=8 bodyless concurrency sweep missing %s\n' "$conc" >&2
      fail=1
      coverage_ok=0
    fi
  done
  for hs in cold reuse; do
    if ! awk -F'|' -v hs="$hs" \
      '$3=="handshake" && $7==hs { found=1 } END { exit !found }' \
      "$coverage_file"; then
      printf 'FAIL coverage: handshake row with handshake=%s missing\n' "$hs" >&2
      fail=1
      coverage_ok=0
    fi
  done
  if ! awk -F'|' \
    '$2=="h2" && $3=="backpressure" && $7=="cold" && $8=="leanin" { found=1 } END { exit !found }' \
    "$coverage_file"; then
    printf 'FAIL coverage: no LeanIn H2 backpressure prefix+cancel row\n' >&2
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
  if awk -F'|' \
    '$1=="std-standalone" && ($3=="streaming" || $3=="duplex" || $3=="subscription") { found=1 } END { exit !found }' \
    "$coverage_file"; then
    printf 'FAIL coverage: std-standalone emitted a streaming/duplex/subscription row\n' >&2
    fail=1
    coverage_ok=0
  fi
  if ! awk -F'|' \
    '$1=="std-standalone" && $3=="handshake" && $7=="reuse" { found=1 } END { exit !found }' \
    "$coverage_file"; then
    printf 'FAIL coverage: std-standalone handshake reuse row missing\n' >&2
    fail=1
    coverage_ok=0
  fi
  if [ "$coverage_ok" -eq 1 ]; then
    printf '\nPASS coverage: all arms, workloads, sweeps, handshake modes, backpressure shapes, and std exclusions observed\n'
  fi
fi

if [ "$fail" -eq 0 ]; then
  printf '\nPASS client-perf-shape: shape contract passed\n'
else
  printf '\nFAIL client-perf-shape: one or more checks failed\n' >&2
fi
exit "$fail"

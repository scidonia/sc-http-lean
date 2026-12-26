#!/usr/bin/env bash
# shellcheck disable=SC2329
# Contract: the HTTP/3 client benchmark executable and runner agree with their
# documented process boundary over a tiny bounded loopback run.
#
# Actor: a caller running bench/scripts/run-h3-client-bench.sh, which spawns the native
# transport-quic-bench peer and client over loopback.
# Boundary: the process boundary only - CLI arguments, runner stdout/stderr, client stdout,
# peer process stdout summary, exit status, raw output files under --out, default --out
# path, temporary directory contents and removal, repository certificate absence, and
# leftover peer process visibility. No Lean private state is read and no measured value is
# asserted.
# Outcome: a tiny bounded run exits 0 and emits the fixed-order meta block, exactly the
# declared scenario and arm rows in declared order with the documented key order and
# numeric formats, then the peer summary row; deterministic count relations and
# per-scenario connection and handshake bindings hold; execution=native; pin_status is
# derived from the lakefile pin and agrees between meta and rows. Help exits 0 before any
# build or peer and creates nothing; invalid CLI options refuse nonzero with a diagnostic
# before any build, peer, temp directory, or --out directory. The explicit run writes
# exactly the documented raw files under --out, removes its temporary credentials and work
# directory, leaves no tracked certificate, and leaves no peer process. A default-path
# subset run in an isolated root mirror writes the default output directory and honours
# canonical subset select order. Same-run positive and negative controls prove the parser,
# usage, temp-directory, certificate-search, and process detectors before real inspection.
# Run from the repository root, with the runner's own shared build lock (never wrapped in
# a nested flock).
set -u

fail=0
fail_count=0
fail() {
  printf 'FAIL: %s\n' "$*" >&2
  fail=1
  fail_count=$((fail_count + 1))
}

repo_root="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)" || {
  printf 'FAIL: cannot resolve the repository root\n' >&2
  exit 1
}
cd "$repo_root" || {
  printf 'FAIL: cannot enter repository root\n' >&2
  exit 1
}
bash_bin="$(command -v bash)" || {
  printf 'FAIL: bash not found\n' >&2
  exit 1
}

contract_tmp="$(mktemp -d "${TMPDIR:-/tmp}/h3-client-bench-shape.XXXXXX")" || {
  printf 'FAIL: cannot create a temporary directory\n' >&2
  exit 1
}
cleanup_contract_tmp() {
  rm -rf -- "$contract_tmp"
}
trap cleanup_contract_tmp EXIT INT TERM

runner_script="$repo_root/bench/scripts/run-h3-client-bench.sh"
declared_scenarios=(handshake small-request concurrent large-body paused-backpressure upload-flow-control cancel-deadline-reset reuse-idle)
declared_scenarios_csv="handshake,small-request,concurrent,large-body,paused-backpressure,upload-flow-control,cancel-deadline-reset,reuse-idle"

ROW_KEY_LIST="round scenario arm concurrency requests completed failed cancelled deadline_exceeded reset body_bytes upload_bytes wall_s req_per_s mib_per_s p50_us p99_us handshake_us connections handshakes client_cpu_s client_rss_peak_kib execution pin_status"
PEER_KEY_LIST="round accepted_connections requests request_body_bytes response_body_bytes resets stops peer_cpu_s peer_rss_peak_kib"
PEER_SUMMARY_KEY_LIST="accepted_connections requests request_body_bytes response_body_bytes resets stops"
META_KEYS=(timestamp host kernel arch nproc cpu_model lean_version lean_commit git_head leanin_quic_pin leanin_pin sc_tls_pin sc_crypto_pin pin_status pinning load_before load_after rounds warmup scenarios execution out_dir cadence caveat)

declare -A ROW=()
declare -A PEER=()
declare -A PSM=()
declare -A META=()
why=""

# --- Keyed token parsers ---

# shellcheck disable=SC2034
parse_tokens() {
  local line="$1" prefix="$2" expected="$3" out_name="$4"
  local -n out="$out_name"
  local -a keys=() toks=()
  local rest tok key val i
  case "$line" in
  "$prefix "*) ;;
  *) return 1 ;;
  esac
  rest="${line#"$prefix" }"
  read -r -a keys <<<"$expected"
  read -r -a toks <<<"$rest"
  [ "${#toks[@]}" -eq "${#keys[@]}" ] || return 1
  out=()
  for ((i = 0; i < ${#keys[@]}; i++)); do
    tok="${toks[$i]}"
    case "$tok" in
    *=*) ;;
    *) return 1 ;;
    esac
    key="${tok%%=*}"
    val="${tok#*=}"
    [ "$key" = "${keys[$i]}" ] || return 1
    [ -n "$val" ] || return 1
    out["$key"]="$val"
  done
  return 0
}

parse_row_line() {
  parse_tokens "$1" "h3bench" "$ROW_KEY_LIST" ROW
}

parse_peer_line() {
  parse_tokens "$1" "h3bench-peer" "$PEER_KEY_LIST" PEER
}

parse_peer_summary_line() {
  parse_tokens "$1" "h3bench-peer" "$PEER_SUMMARY_KEY_LIST" PSM
}

parse_meta_block_file() {
  local file="$1"
  local line value i=0 expected rest
  META=()
  while IFS= read -r line || [ -n "$line" ]; do
    [ "$i" -lt "${#META_KEYS[@]}" ] || return 1
    case "$line" in
    "h3bench-meta "*) ;;
    *) return 1 ;;
    esac
    expected="${META_KEYS[$i]}"
    rest="${line#h3bench-meta }"
    case "$rest" in
    "$expected="*) ;;
    *) return 1 ;;
    esac
    value="${rest#"$expected"=}"
    [ -n "$value" ] || return 1
    META["$expected"]="$value"
    i=$((i + 1))
  done <"$file"
  [ "$i" -eq "${#META_KEYS[@]}" ]
}

# --- Field grammar validators ---

validate_meta_values() {
  why=""
  local k
  [[ ${META[nproc]} =~ ^[1-9][0-9]*$ ]] || {
    why="nproc is not a positive integer"
    return 1
  }
  for k in load_before load_after; do
    [[ ${META[$k]} =~ ^[0-9]+([.][0-9]+)?$ ]] || {
      why="$k is not a non-negative decimal"
      return 1
    }
  done
  [[ ${META[timestamp]} =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]] ||
    {
      why="timestamp is not UTC ISO-8601 seconds"
      return 1
    }
  [[ ${META[git_head]} =~ ^[0-9a-f]{40}$ ]] ||
    {
      why="git_head is not 40 lowercase hex digits"
      return 1
    }
  if [ -z "${META[sc_tls_pin]}" ] || [ "${META[sc_tls_pin]}" = "unknown" ]; then
    why="sc_tls_pin is empty or unknown"
    return 1
  fi
  if [ -z "${META[sc_crypto_pin]}" ] || [ "${META[sc_crypto_pin]}" = "unknown" ]; then
    why="sc_crypto_pin is empty or unknown"
    return 1
  fi
  case "${META[pin_status]}" in
  provisional | final) ;;
  *)
    why="pin_status is neither provisional nor final"
    return 1
    ;;
  esac
  if [ "${META[leanin_quic_pin]}" = "c0e1c747cc8051aea057573b5f2c1610e278fc1a" ]; then
    [ "${META[pin_status]}" = "provisional" ] ||
      {
        why="pin_status must be provisional for the c0e1c74 quic-driver pin"
        return 1
      }
  else
    [ "${META[pin_status]}" = "final" ] ||
      {
        why="pin_status must be final for any other quic-driver pin"
        return 1
      }
  fi
  return 0
}

validate_row_grammar() {
  why=""
  local k
  for k in round concurrency requests completed failed cancelled deadline_exceeded reset \
    body_bytes upload_bytes p50_us p99_us handshake_us connections handshakes client_rss_peak_kib; do
    [[ ${ROW[$k]} =~ ^[0-9]+$ ]] ||
      {
        why="$k is not a non-negative integer"
        return 1
      }
  done
  for k in wall_s req_per_s mib_per_s client_cpu_s; do
    [[ ${ROW[$k]} =~ ^[0-9]+\.[0-9]{6}$ ]] ||
      {
        why="$k is not a non-negative six-decimal value"
        return 1
      }
  done
  [ "${ROW[execution]}" = "native" ] ||
    {
      why="execution=${ROW[execution]}"
      return 1
    }
  case "${ROW[pin_status]}" in
  provisional | final) ;;
  *)
    why="row pin_status=${ROW[pin_status]}"
    return 1
    ;;
  esac
  [ "$((10#${ROW[completed]} + 10#${ROW[failed]}))" -eq "$((10#${ROW[requests]}))" ] ||
    {
      why="completed+failed != requests"
      return 1
    }
  [ "$((10#${ROW[p50_us]}))" -le "$((10#${ROW[p99_us]}))" ] ||
    {
      why="p50_us > p99_us"
      return 1
    }
  return 0
}

validate_peer_grammar() {
  why=""
  local k
  for k in round accepted_connections requests request_body_bytes response_body_bytes \
    resets stops peer_rss_peak_kib; do
    [[ ${PEER[$k]} =~ ^[0-9]+$ ]] ||
      {
        why="peer $k is not a non-negative integer"
        return 1
      }
  done
  [[ ${PEER[peer_cpu_s]} =~ ^[0-9]+\.[0-9]{6}$ ]] ||
    {
      why="peer peer_cpu_s is not a non-negative six-decimal value"
      return 1
    }
  return 0
}

validate_peer_summary() {
  why=""
  local k
  for k in accepted_connections requests request_body_bytes response_body_bytes resets stops; do
    [[ ${PSM[$k]} =~ ^[0-9]+$ ]] ||
      {
        why="peer summary $k is not a non-negative integer"
        return 1
      }
  done
  return 0
}

check_run_meta() {
  local file="$1" expected_out="$2" expected_scenarios="$3" expected_rounds="$4" expected_warmup="$5"
  local quic_pin leanin_pin
  why=""
  parse_meta_block_file "$file" ||
    {
      why="meta block is not 24 fixed-order h3bench-meta lines with non-empty values"
      return 1
    }
  validate_meta_values || return 1
  [ "${META[rounds]}" = "$expected_rounds" ] ||
    {
      why="rounds=${META[rounds]} (expected $expected_rounds)"
      return 1
    }
  [ "${META[warmup]}" = "$expected_warmup" ] ||
    {
      why="warmup=${META[warmup]} (expected $expected_warmup)"
      return 1
    }
  [ "${META[execution]}" = "native" ] ||
    {
      why="execution=${META[execution]}"
      return 1
    }
  [ "${META[pinning]}" = "none" ] ||
    {
      why="pinning=${META[pinning]}"
      return 1
    }
  [ "${META[scenarios]}" = "$expected_scenarios" ] ||
    {
      why="scenarios=${META[scenarios]} (expected $expected_scenarios)"
      return 1
    }
  [ "${META[out_dir]}" = "$expected_out" ] ||
    {
      why="out_dir=${META[out_dir]} (expected $expected_out)"
      return 1
    }
  quic_pin="$(sed -n 's/.*require «quic-driver» from git ".*" @ "\([^"]*\)".*/\1/p' \
    "$repo_root/packages/transport-quic/lakefile.lean" | head -n 1)"
  leanin_pin="$(sed -n 's/.*require leanin from git ".*" @ "\([^"]*\)".*/\1/p' \
    "$repo_root/packages/transport-quic/lakefile.lean" | head -n 1)"
  [ -n "$quic_pin" ] || {
    why="could not derive the quic-driver pin from the lakefile"
    return 1
  }
  [ -n "$leanin_pin" ] || {
    why="could not derive the leanin pin from the lakefile"
    return 1
  }
  [ "${META[leanin_quic_pin]}" = "$quic_pin" ] ||
    {
      why="leanin_quic_pin=${META[leanin_quic_pin]} disagrees with lakefile $quic_pin"
      return 1
    }
  [ "${META[leanin_pin]}" = "$leanin_pin" ] ||
    {
      why="leanin_pin=${META[leanin_pin]} disagrees with lakefile $leanin_pin"
      return 1
    }
  return 0
}

# Deterministic structural bindings for a bounded run with requests R and large-body M.
binding_matches() {
  local r="$1" mib="$2" scenario="$3" arm="$4" concurrency="$5" requests="$6" completed="$7" \
    failed="$8" connections="$9" handshakes="${10}" body_bytes="${11}" upload_bytes="${12}" \
    cancelled="${13}" deadline_exceeded="${14}" reset="${15}"
  local expected_concurrency=0 expected_arm_c=0 ec=0 ed=0 er=0
  [ "$completed" -eq "$requests" ] || return 1
  [ "$failed" -eq 0 ] || return 1
  case "$scenario" in
  handshake)
    [ "$arm" = "handshake" ] || return 1
    expected_concurrency=1
    [ "$requests" -eq "$r" ] && [ "$connections" -eq "$r" ] && [ "$handshakes" -eq "$r" ] || return 1
    [ "$body_bytes" -eq 0 ] && [ "$upload_bytes" -eq 0 ] && [ "$cancelled" -eq 0 ] &&
      [ "$deadline_exceeded" -eq 0 ] && [ "$reset" -eq 0 ] || return 1
    ;;
  small-request)
    [ "$arm" = "small" ] || return 1
    expected_concurrency=1
    [ "$requests" -eq "$r" ] && [ "$connections" -eq 1 ] && [ "$handshakes" -eq 1 ] || return 1
    [ "$body_bytes" -eq $((r * 256)) ] && [ "$upload_bytes" -eq 0 ] && [ "$cancelled" -eq 0 ] &&
      [ "$deadline_exceeded" -eq 0 ] && [ "$reset" -eq 0 ] || return 1
    ;;
  concurrent)
    case "$arm" in
    c1) expected_arm_c=1 ;;
    c4) expected_arm_c=4 ;;
    c16) expected_arm_c=16 ;;
    c32) expected_arm_c=32 ;;
    *) return 1 ;;
    esac
    expected_concurrency="$expected_arm_c"
    [ "$requests" -eq "$r" ] && [ "$connections" -eq 1 ] && [ "$handshakes" -eq 1 ] || return 1
    [ "$body_bytes" -eq $((r * 256)) ] && [ "$upload_bytes" -eq 0 ] && [ "$cancelled" -eq 0 ] &&
      [ "$deadline_exceeded" -eq 0 ] && [ "$reset" -eq 0 ] || return 1
    ;;
  large-body)
    [ "$arm" = "${mib}mib" ] || return 1
    expected_concurrency=1
    [ "$requests" -eq 1 ] && [ "$connections" -eq 1 ] && [ "$handshakes" -eq 1 ] || return 1
    [ "$body_bytes" -eq $((mib * 1048576)) ] && [ "$upload_bytes" -eq 0 ] && [ "$cancelled" -eq 0 ] &&
      [ "$deadline_exceeded" -eq 0 ] && [ "$reset" -eq 0 ] || return 1
    ;;
  paused-backpressure)
    [ "$arm" = "paused" ] || return 1
    expected_concurrency=1
    [ "$requests" -eq 2 ] && [ "$connections" -eq 1 ] && [ "$handshakes" -eq 1 ] || return 1
    [ "$body_bytes" -eq $((4 * 1048576 + 256)) ] && [ "$upload_bytes" -eq 0 ] && [ "$cancelled" -eq 0 ] &&
      [ "$deadline_exceeded" -eq 0 ] && [ "$reset" -eq 0 ] || return 1
    ;;
  upload-flow-control)
    [ "$arm" = "upload" ] || return 1
    expected_concurrency=1
    [ "$requests" -eq "$r" ] && [ "$connections" -eq 1 ] && [ "$handshakes" -eq 1 ] || return 1
    [ "$body_bytes" -eq 0 ] && [ "$upload_bytes" -eq $((r * 32768)) ] && [ "$cancelled" -eq 0 ] &&
      [ "$deadline_exceeded" -eq 0 ] && [ "$reset" -eq 0 ] || return 1
    ;;
  cancel-deadline-reset)
    case "$arm" in
    cancel | deadline | reset) ;;
    *) return 1 ;;
    esac
    expected_concurrency=1
    [ "$requests" -eq "$r" ] && [ "$connections" -eq 1 ] && [ "$handshakes" -eq 1 ] || return 1
    [ "$body_bytes" -eq 0 ] && [ "$upload_bytes" -eq 0 ] || return 1
    case "$arm" in
    cancel) ec="$r" ;;
    deadline) ed="$r" ;;
    reset) er="$r" ;;
    esac
    [ "$cancelled" -eq "$ec" ] && [ "$deadline_exceeded" -eq "$ed" ] && [ "$reset" -eq "$er" ] || return 1
    ;;
  reuse-idle)
    [ "$arm" = "reuse" ] || return 1
    expected_concurrency=1
    [ "$requests" -eq "$r" ] && [ "$connections" -eq 1 ] && [ "$handshakes" -eq 1 ] || return 1
    [ "$body_bytes" -eq $((r * 256)) ] && [ "$upload_bytes" -eq 0 ] && [ "$cancelled" -eq 0 ] &&
      [ "$deadline_exceeded" -eq 0 ] && [ "$reset" -eq 0 ] || return 1
    ;;
  *)
    return 1
    ;;
  esac
  [ "$concurrency" -eq "$expected_concurrency" ] || return 1
  return 0
}

row_binding_ok() {
  binding_matches "$1" "$2" "${ROW[scenario]}" "${ROW[arm]}" "${ROW[concurrency]}" \
    "${ROW[requests]}" "${ROW[completed]}" "${ROW[failed]}" "${ROW[connections]}" \
    "${ROW[handshakes]}" "${ROW[body_bytes]}" "${ROW[upload_bytes]}" "${ROW[cancelled]}" \
    "${ROW[deadline_exceeded]}" "${ROW[reset]}"
}

# --- Same-run parser controls ---

schema_tmp="$contract_tmp/schema-probe"
mkdir -p "$schema_tmp" || fail "cannot create schema control directory"

cat >"$schema_tmp/meta-ok.txt" <<'EOF'
h3bench-meta timestamp=2026-01-02T03:04:05Z
h3bench-meta host=control-host
h3bench-meta kernel=6.1.0-control
h3bench-meta arch=x86_64
h3bench-meta nproc=8
h3bench-meta cpu_model=Example CPU Model 9000
h3bench-meta lean_version=Lean (version 4.35.0, x86_64-linux)
h3bench-meta lean_commit=abcdef123456
h3bench-meta git_head=0123456789abcdef0123456789abcdef01234567
h3bench-meta leanin_quic_pin=c0e1c747cc8051aea057573b5f2c1610e278fc1a
h3bench-meta leanin_pin=v0.30.0
h3bench-meta sc_tls_pin=v0.8.0
h3bench-meta sc_crypto_pin=v0.2.0
h3bench-meta pin_status=provisional
h3bench-meta pinning=none
h3bench-meta load_before=0.50
h3bench-meta load_after=0.55
h3bench-meta rounds=1
h3bench-meta warmup=0
h3bench-meta scenarios=handshake,small-request,concurrent,large-body,paused-backpressure,upload-flow-control,cancel-deadline-reset,reuse-idle
h3bench-meta execution=native
h3bench-meta out_dir=control/out
h3bench-meta cadence=re-measure when the adapter changes
h3bench-meta caveat=loopback values are recorded and never asserted
EOF

awk 'NR == 1 { line = $0; next } NR == 2 { print $0; print line; next } { print }' \
  "$schema_tmp/meta-ok.txt" >"$schema_tmp/meta-swapped.txt"
sed '5d' "$schema_tmp/meta-ok.txt" >"$schema_tmp/meta-missing.txt"

if ! { parse_meta_block_file "$schema_tmp/meta-ok.txt" && validate_meta_values; }; then
  fail "schema control: well-formed meta sample did not pass ($why)"
fi
if parse_meta_block_file "$schema_tmp/meta-swapped.txt"; then
  fail "schema control: swapped meta key sample passed"
fi
if parse_meta_block_file "$schema_tmp/meta-missing.txt"; then
  fail "schema control: missing meta key sample passed"
fi

row_ok='h3bench round=1 scenario=handshake arm=handshake concurrency=1 requests=2 completed=2 failed=0 cancelled=0 deadline_exceeded=0 reset=0 body_bytes=0 upload_bytes=0 wall_s=0.012345 req_per_s=100.000000 mib_per_s=0.000000 p50_us=100 p99_us=200 handshake_us=150 connections=2 handshakes=2 client_cpu_s=0.001000 client_rss_peak_kib=1024 execution=native pin_status=provisional'
row_swapped='h3bench round=1 scenario=handshake arm=handshake concurrency=1 failed=0 completed=2 cancelled=0 deadline_exceeded=0 reset=0 body_bytes=0 upload_bytes=0 wall_s=0.012345 req_per_s=100.000000 mib_per_s=0.000000 p50_us=100 p99_us=200 handshake_us=150 connections=2 handshakes=2 client_cpu_s=0.001000 client_rss_peak_kib=1024 execution=native pin_status=provisional'
row_missing='h3bench round=1 scenario=handshake arm=handshake concurrency=1 requests=2 completed=2 failed=0 cancelled=0 deadline_exceeded=0 reset=0 body_bytes=0 upload_bytes=0 wall_s=0.012345 req_per_s=100.000000 mib_per_s=0.000000 p50_us=100 p99_us=200 handshake_us=150 connections=2 client_cpu_s=0.001000 client_rss_peak_kib=1024 execution=native pin_status=provisional'
row_extra='h3bench round=1 scenario=handshake arm=handshake concurrency=1 requests=2 completed=2 failed=0 cancelled=0 deadline_exceeded=0 reset=0 body_bytes=0 upload_bytes=0 wall_s=0.012345 req_per_s=100.000000 mib_per_s=0.000000 p50_us=100 p99_us=200 handshake_us=150 connections=2 handshakes=2 client_cpu_s=0.001000 client_rss_peak_kib=1024 execution=native pin_status=provisional extra=1'
row_bad_sum='h3bench round=1 scenario=handshake arm=handshake concurrency=1 requests=3 completed=2 failed=0 cancelled=0 deadline_exceeded=0 reset=0 body_bytes=0 upload_bytes=0 wall_s=0.012345 req_per_s=100.000000 mib_per_s=0.000000 p50_us=100 p99_us=200 handshake_us=150 connections=2 handshakes=2 client_cpu_s=0.001000 client_rss_peak_kib=1024 execution=native pin_status=provisional'
row_negative_float='h3bench round=1 scenario=handshake arm=handshake concurrency=1 requests=2 completed=2 failed=0 cancelled=0 deadline_exceeded=0 reset=0 body_bytes=0 upload_bytes=0 wall_s=-0.012345 req_per_s=100.000000 mib_per_s=0.000000 p50_us=100 p99_us=200 handshake_us=150 connections=2 handshakes=2 client_cpu_s=0.001000 client_rss_peak_kib=1024 execution=native pin_status=provisional'
row_short_float='h3bench round=1 scenario=handshake arm=handshake concurrency=1 requests=2 completed=2 failed=0 cancelled=0 deadline_exceeded=0 reset=0 body_bytes=0 upload_bytes=0 wall_s=0.012345 req_per_s=100.00 mib_per_s=0.000000 p50_us=100 p99_us=200 handshake_us=150 connections=2 handshakes=2 client_cpu_s=0.001000 client_rss_peak_kib=1024 execution=native pin_status=provisional'
row_interpreted='h3bench round=1 scenario=handshake arm=handshake concurrency=1 requests=2 completed=2 failed=0 cancelled=0 deadline_exceeded=0 reset=0 body_bytes=0 upload_bytes=0 wall_s=0.012345 req_per_s=100.000000 mib_per_s=0.000000 p50_us=100 p99_us=200 handshake_us=150 connections=2 handshakes=2 client_cpu_s=0.001000 client_rss_peak_kib=1024 execution=interpreted pin_status=provisional'
row_pin_final='h3bench round=1 scenario=handshake arm=handshake concurrency=1 requests=2 completed=2 failed=0 cancelled=0 deadline_exceeded=0 reset=0 body_bytes=0 upload_bytes=0 wall_s=0.012345 req_per_s=100.000000 mib_per_s=0.000000 p50_us=100 p99_us=200 handshake_us=150 connections=2 handshakes=2 client_cpu_s=0.001000 client_rss_peak_kib=1024 execution=native pin_status=final'
row_bad_handshake='h3bench round=1 scenario=handshake arm=handshake concurrency=1 requests=2 completed=2 failed=0 cancelled=0 deadline_exceeded=0 reset=0 body_bytes=0 upload_bytes=0 wall_s=0.012345 req_per_s=100.000000 mib_per_s=0.000000 p50_us=100 p99_us=200 handshake_us=150 connections=1 handshakes=2 client_cpu_s=0.001000 client_rss_peak_kib=1024 execution=native pin_status=provisional'
row_bad_reuse='h3bench round=1 scenario=reuse-idle arm=reuse concurrency=1 requests=2 completed=2 failed=0 cancelled=0 deadline_exceeded=0 reset=0 body_bytes=512 upload_bytes=0 wall_s=0.012345 req_per_s=100.000000 mib_per_s=0.000000 p50_us=100 p99_us=200 handshake_us=150 connections=2 handshakes=1 client_cpu_s=0.001000 client_rss_peak_kib=1024 execution=native pin_status=provisional'

if parse_row_line "$row_ok" && validate_row_grammar && row_binding_ok 2 1; then
  :
else
  fail "schema control: well-formed row sample did not pass"
fi
if parse_row_line "$row_swapped"; then
  fail "schema control: swapped row key sample passed"
fi
if parse_row_line "$row_missing"; then
  fail "schema control: missing row key sample passed"
fi
if parse_row_line "$row_extra"; then
  fail "schema control: unknown extra row token sample passed"
fi
if parse_row_line "$row_bad_sum" && validate_row_grammar; then
  fail "schema control: completed+failed != requests sample passed"
fi
if parse_row_line "$row_negative_float" && validate_row_grammar; then
  fail "schema control: negative float sample passed"
fi
if parse_row_line "$row_short_float" && validate_row_grammar; then
  fail "schema control: non-six-decimal float sample passed"
fi
if parse_row_line "$row_interpreted" && validate_row_grammar; then
  fail "schema control: execution=interpreted sample passed"
fi
if parse_row_line "$row_ok" && validate_row_grammar && parse_meta_block_file "$schema_tmp/meta-ok.txt"; then
  [ "${ROW[pin_status]}" = "${META[pin_status]}" ] ||
    fail "schema control: matching pin_status sample did not agree"
fi
if parse_row_line "$row_pin_final" && validate_row_grammar && parse_meta_block_file "$schema_tmp/meta-ok.txt"; then
  if [ "${ROW[pin_status]}" = "${META[pin_status]}" ]; then
    fail "schema control: contradictory pin_status sample passed"
  fi
fi
if parse_row_line "$row_bad_handshake" && validate_row_grammar && row_binding_ok 2 1; then
  fail "schema control: wrong handshake binding sample passed"
fi
if parse_row_line "$row_bad_reuse" && validate_row_grammar && row_binding_ok 2 1; then
  fail "schema control: wrong reuse binding sample passed"
fi

peer_ok='h3bench-peer round=1 accepted_connections=14 requests=5 request_body_bytes=65536 response_body_bytes=5246218 resets=0 stops=0 peer_cpu_s=0.001000 peer_rss_peak_kib=2048'
peer_missing='h3bench-peer round=1 accepted_connections=14 requests=5 request_body_bytes=65536 response_body_bytes=5246218 resets=0 peer_cpu_s=0.001000 peer_rss_peak_kib=2048'
peer_summary_ok='h3bench-peer accepted_connections=14 requests=5 request_body_bytes=65536 response_body_bytes=5246218 resets=0 stops=0'
peer_summary_missing='h3bench-peer accepted_connections=14 requests=5 request_body_bytes=65536 response_body_bytes=5246218 resets=0'
if parse_peer_line "$peer_ok" && validate_peer_grammar; then
  :
else
  fail "schema control: well-formed peer sample did not pass"
fi
if parse_peer_line "$peer_missing"; then
  fail "schema control: missing peer key sample passed"
fi
if parse_peer_summary_line "$peer_summary_ok" && validate_peer_summary; then
  :
else
  fail "schema control: well-formed peer summary sample did not pass"
fi
if parse_peer_summary_line "$peer_summary_missing"; then
  fail "schema control: missing peer summary key sample passed"
fi

# --- Shared detector helpers and their same-run controls ---

dir_is_empty() {
  [ -d "$1" ] && [ -z "$(find "$1" -mindepth 1 -print -quit 2>/dev/null)" ]
}

find_cert_files() {
  find "$@" \( -name '.lake' -type d -prune \) -o -type f \
    \( -name '*.crt' -o -name '*.key' -o -name '*.csr' \) -print 2>/dev/null
}

output_has_usage_words() {
  grep -qF -- 'usage:' "$1" && grep -qF -- 'run-h3-client-bench.sh' "$1"
}

help_has_option() {
  local file="$1" opt="$2"
  if [ "$opt" = "-h" ]; then
    grep -qE -- '(^|[[:space:]])-h([,[:space:]]|$)' "$file"
  else
    grep -qE -- "(^|[[:space:]])${opt}([,[:space:]]|$)" "$file"
  fi
}

find_peer_pids() {
  local pid joined
  local -a args=()
  for pid in /proc/[0-9]*; do
    [ "$pid" = "/proc/$$" ] && continue
    [ -r "$pid/cmdline" ] || continue
    args=()
    mapfile -d '' -t args <"$pid/cmdline" 2>/dev/null || true
    [ "${#args[@]}" -gt 0 ] || continue
    joined="${args[*]}"
    if [[ $joined =~ transport-quic-bench.*--role[[:space:]]+peer ]]; then
      printf '%s\n' "${pid#/proc/}"
    fi
  done
}

# Temp-directory emptiness detector control.
mkdir -p "$contract_tmp/tmp-probe"
if ! dir_is_empty "$contract_tmp/tmp-probe"; then
  fail "temp-directory control: empty probe reported non-empty"
fi
touch "$contract_tmp/tmp-probe/entry"
if dir_is_empty "$contract_tmp/tmp-probe"; then
  fail "temp-directory control: non-empty probe reported empty"
fi
rm -f "$contract_tmp/tmp-probe/entry"
if ! dir_is_empty "$contract_tmp/tmp-probe"; then
  fail "temp-directory control: probe still non-empty after removal"
fi

# Certificate-search detector control.
mkdir -p "$contract_tmp/cert-probe"
if [ -n "$(find_cert_files "$contract_tmp/cert-probe")" ]; then
  fail "certificate-search control: clean probe reported a certificate"
fi
: >"$contract_tmp/cert-probe/leaf.crt"
if [ -z "$(find_cert_files "$contract_tmp/cert-probe")" ]; then
  fail "certificate-search control: probe certificate not found"
fi
rm -f "$contract_tmp/cert-probe/leaf.crt"
if [ -n "$(find_cert_files "$contract_tmp/cert-probe")" ]; then
  fail "certificate-search control: probe still reports a certificate after removal"
fi

# Usage-word detector control.
printf 'usage: bash bench/scripts/run-h3-client-bench.sh [options]\n' >"$contract_tmp/usage-probe.txt"
printf 'help text without the expected markers\n' >"$contract_tmp/not-usage-probe.txt"
if ! output_has_usage_words "$contract_tmp/usage-probe.txt"; then
  fail "usage detector control: positive sample did not match"
fi
if output_has_usage_words "$contract_tmp/not-usage-probe.txt"; then
  fail "usage detector control: negative sample matched"
fi

# Peer process detector control.
"$bash_bin" -c 'trap : 0; while :; do :; done' transport-quic-bench --role peer &
control_peer=$!
peer_found=""
for ((attempt = 0; attempt < 200; attempt++)); do
  peer_found="$(find_peer_pids)"
  [ -n "$peer_found" ] && break
  sleep 0.02
done
if [ -z "$peer_found" ]; then
  fail "peer process detector control: synthetic peer process not found"
fi
kill "$control_peer" 2>/dev/null || true
wait "$control_peer" 2>/dev/null || true
if [ -n "$(find_peer_pids)" ]; then
  fail "peer process detector control: process still matched after reap"
fi

printf 'PASS schema and detector controls\n'

# --- H3B3 help and refusal paths (no build, no peer, no temp or --out side effect) ---

restricted_bin="$contract_tmp/restricted-bin"
mkdir -p "$restricted_bin"
dirname_bin="$(type -P dirname 2>/dev/null || true)"
[ -n "$dirname_bin" ] || dirname_bin="$(command -v dirname)"
case "$dirname_bin" in
/*) ;;
*)
  printf 'FAIL: external dirname not found\n' >&2
  exit 1
  ;;
esac
ln -s "$dirname_bin" "$restricted_bin/dirname"
help_tmp="$contract_tmp/tmp-help"
refuse_tmp="$contract_tmp/tmp-refuse"
mkdir -p "$help_tmp" "$refuse_tmp"

before=$fail_count
for help_flag in --help -h; do
  label="${help_flag#--}"
  help_out="$contract_tmp/help-out-$label"
  help_stdout="$contract_tmp/help-$label.out"
  help_stderr="$contract_tmp/help-$label.err"
  rm -rf -- "$help_out"
  env PATH="$restricted_bin" TMPDIR="$help_tmp" "$bash_bin" "$runner_script" \
    --out "$help_out" "$help_flag" >"$help_stdout" 2>"$help_stderr"
  help_status=$?
  [ "$help_status" -eq 0 ] || fail "H3B3 $help_flag: exit status $help_status"
  output_has_usage_words "$help_stdout" || fail "H3B3 $help_flag: usage line missing"
  for scenario in "${declared_scenarios[@]}"; do
    grep -qF -- "$scenario" "$help_stdout" || fail "H3B3 $help_flag: scenario name $scenario missing"
  done
  for option in --requests --rounds --warmup --scenarios --large-mib --idle-ms --out \
    --peer-cpus --client-cpus --timeout-seconds -h --help; do
    help_has_option "$help_stdout" "$option" || fail "H3B3 $help_flag: option $option missing"
  done
  if grep -qE '^h3bench(-meta|-peer)? ' "$help_stdout"; then
    fail "H3B3 $help_flag: printed a benchmark row on stdout"
  fi
  [ ! -e "$help_out" ] || fail "H3B3 $help_flag: created --out path"
  dir_is_empty "$help_tmp" || fail "H3B3 $help_flag: TMPDIR not empty"
done

check_refusal() {
  local label="$1" expected="$2" out_probe="$3"
  shift 3
  local stdout_file="$contract_tmp/refuse-$label.out"
  local stderr_file="$contract_tmp/refuse-$label.err"
  local status
  rm -rf -- "$out_probe"
  env PATH="$restricted_bin" TMPDIR="$refuse_tmp" "$bash_bin" "$runner_script" \
    "$@" >"$stdout_file" 2>"$stderr_file"
  status=$?
  [ "$status" -ne 0 ] || fail "H3B3 refusal $label: exited 0"
  grep -qF -- "$expected" "$stderr_file" ||
    fail "H3B3 refusal $label: missing diagnostic '$expected'"
  if grep -qE '^h3bench(-meta|-peer)? ' "$stdout_file"; then
    fail "H3B3 refusal $label: printed a benchmark row on stdout"
  fi
  if grep -qE 'lake is not on PATH|required tool not found|nix' "$stderr_file"; then
    fail "H3B3 refusal $label: reached a tool or build check"
  fi
  [ ! -e "$out_probe" ] || fail "H3B3 refusal $label: created --out path"
  dir_is_empty "$refuse_tmp" || fail "H3B3 refusal $label: TMPDIR not empty"
}

refuse_out="$contract_tmp/refuse-out"
check_refusal unknown-option 'unexpected argument' "$refuse_out" \
  --out "$refuse_out" --not-an-option
check_refusal missing-requests-value '--requests requires a value' "$refuse_out" \
  --out "$refuse_out" --requests
check_refusal requests-zero '--requests expects a positive integer' "$refuse_out" \
  --out "$refuse_out" --requests 0
check_refusal requests-nonnumeric '--requests expects a positive integer' "$refuse_out" \
  --out "$refuse_out" --requests abc
check_refusal unknown-scenario 'unknown scenario entry' "$refuse_out" \
  --out "$refuse_out" --scenarios not-a-scenario
check_refusal empty-scenarios '--scenarios must not be empty' "$refuse_out" \
  --out "$refuse_out" --scenarios ''
check_refusal empty-scenario-entry '--scenarios has an empty entry' "$refuse_out" \
  --out "$refuse_out" --scenarios small-request,,concurrent
check_refusal client-cpus-invalid '--client-cpus expects a CPU list' "$refuse_out" \
  --out "$refuse_out" --client-cpus x
check_refusal peer-cpus-invalid '--peer-cpus expects a CPU list' "$refuse_out" \
  --out "$refuse_out" --peer-cpus 0-
check_refusal large-mib-zero '--large-mib expects positive integers' "$refuse_out" \
  --out "$refuse_out" --large-mib 0
check_refusal idle-ms-too-large '--idle-ms must be below the 30000 ms idle timeout' "$refuse_out" \
  --out "$refuse_out" --idle-ms 30000
check_refusal timeout-zero '--timeout-seconds expects a positive integer' "$refuse_out" \
  --out "$refuse_out" --timeout-seconds 0
check_refusal empty-out '--out must not be empty' "$contract_tmp/refuse-out-empty" \
  --out ''

if [ "$fail_count" -eq "$before" ]; then
  printf 'PASS H3B3 help and CLI refusal paths\n'
fi

# --- Snapshot the repository's real default results path before any bounded run ---

results_path="$repo_root/bench/results/h3-client-bench"
snapshot_results() {
  local dir="$1"
  if [ -d "$dir" ]; then
    printf 'DIR\n'
    (cd "$dir" && find . -mindepth 1 -printf '%P %y\n' 2>/dev/null) | LC_ALL=C sort
    (cd "$dir" && find . -type f -exec sha256sum {} + 2>/dev/null) | LC_ALL=C sort
  else
    printf 'ABSENT\n'
  fi
}
snapshot_results "$results_path" >"$contract_tmp/results-before.txt"

# --- H3B2/H3B3 explicit --out bounded run ---

explicit_tmp="$contract_tmp/tmp-explicit"
explicit_out="$contract_tmp/out-explicit"
mkdir -p "$explicit_tmp"
explicit_stdout="$contract_tmp/explicit.stdout"
explicit_stderr="$contract_tmp/explicit.stderr"
timeout --kill-after=10s 1800s env TMPDIR="$explicit_tmp" "$bash_bin" "$runner_script" \
  --requests 2 --rounds 1 --warmup 0 --large-mib 1 --idle-ms 10 \
  --timeout-seconds 300 --out "$explicit_out" >"$explicit_stdout" 2>"$explicit_stderr"
explicit_status=$?

if [ -d "$explicit_out" ]; then
  explicit_out_abs="$(cd "$explicit_out" && pwd)"
else
  explicit_out_abs="$explicit_out"
fi

# H3B2 assertions on runner stdout.
before=$fail_count
if [ "$explicit_status" -ne 0 ]; then
  fail "H3B2 bounded run exited $explicit_status: $(tail -n 5 "$explicit_stderr" | tr '\n' ' ')"
else
  mapfile -t explicit_lines <"$explicit_stdout"
  if [ "${#explicit_lines[@]}" -ne 38 ]; then
    fail "H3B2 stdout: expected 38 lines (24 meta + 13 rows + 1 peer), got ${#explicit_lines[@]}"
  else
    printf '%s\n' "${explicit_lines[@]:0:24}" >"$contract_tmp/explicit-meta-lines.txt"
    printf '%s\n' "${explicit_lines[@]:24:13}" >"$contract_tmp/explicit-row-lines.txt"
    printf '%s\n' "${explicit_lines[@]:37:1}" >"$contract_tmp/explicit-peer-line.txt"

    if ! check_run_meta "$contract_tmp/explicit-meta-lines.txt" "$explicit_out_abs" \
      "$declared_scenarios_csv" 1 0; then
      fail "H3B2 meta: $why"
    fi

    expected_pairs=(
      "handshake handshake"
      "small-request small"
      "concurrent c1"
      "concurrent c4"
      "concurrent c16"
      "concurrent c32"
      "large-body 1mib"
      "paused-backpressure paused"
      "upload-flow-control upload"
      "cancel-deadline-reset cancel"
      "cancel-deadline-reset deadline"
      "cancel-deadline-reset reset"
      "reuse-idle reuse"
    )
    row_sum_connections=0
    row_sum_upload=0
    row_sum_requests_non_handshake=0
    for ((i = 0; i < 13; i++)); do
      line="${explicit_lines[$((24 + i))]}"
      if ! parse_row_line "$line"; then
        fail "H3B2 row $i: key order or token grammar violated"
        continue
      fi
      if ! validate_row_grammar; then
        fail "H3B2 row $i: $why"
        continue
      fi
      [ "${ROW[round]}" = "1" ] || fail "H3B2 row $i: round=${ROW[round]}"
      [ "${ROW[pin_status]}" = "${META[pin_status]}" ] ||
        fail "H3B2 row $i: pin_status disagrees with meta"
      expected_pair="${expected_pairs[$i]}"
      expected_scenario="${expected_pair%% *}"
      expected_arm="${expected_pair#* }"
      [ "${ROW[scenario]}" = "$expected_scenario" ] && [ "${ROW[arm]}" = "$expected_arm" ] ||
        fail "H3B2 row $i: expected ($expected_scenario, $expected_arm), got (${ROW[scenario]}, ${ROW[arm]})"
      if ! row_binding_ok 2 1; then
        fail "H3B2 row $i (${ROW[scenario]}/${ROW[arm]}): deterministic binding relation violated"
      fi
      row_sum_connections=$((row_sum_connections + 10#${ROW[connections]}))
      row_sum_upload=$((row_sum_upload + 10#${ROW[upload_bytes]}))
      if [ "${ROW[scenario]}" != "handshake" ]; then
        row_sum_requests_non_handshake=$((row_sum_requests_non_handshake + 10#${ROW[requests]}))
      fi
    done

    peer_line="${explicit_lines[37]}"
    if ! parse_peer_line "$peer_line"; then
      fail "H3B2 peer row: key order or token grammar violated"
    elif ! validate_peer_grammar; then
      fail "H3B2 peer row: $why"
    else
      [ "${PEER[round]}" = "1" ] || fail "H3B2 peer row: round=${PEER[round]}"
      [ "$((10#${PEER[accepted_connections]}))" -eq "$row_sum_connections" ] ||
        fail "H3B2 peer row: accepted_connections disagrees with sum of row connections ($row_sum_connections)"
      [ "$((10#${PEER[request_body_bytes]}))" -eq "$row_sum_upload" ] ||
        fail "H3B2 peer row: request_body_bytes disagrees with sum of row upload_bytes ($row_sum_upload)"
      [ "$((10#${PEER[response_body_bytes]}))" -eq 5246218 ] ||
        fail "H3B2 peer row: response_body_bytes is not the deterministic total 5246218"
      if [ "$((10#${PEER[requests]}))" -lt 2 ] ||
        [ "$((10#${PEER[requests]}))" -gt "$row_sum_requests_non_handshake" ]; then
        fail "H3B2 peer row: requests outside bound 2..$row_sum_requests_non_handshake"
      fi
    fi
  fi
fi
if [ "$fail_count" -eq "$before" ]; then
  printf 'PASS H3B2 executable and row grammar over the bounded run\n'
fi

# H3B3 explicit-out artifact assertions.
before=$fail_count
if [ "$explicit_status" -ne 0 ]; then
  fail "H3B3 explicit run exited $explicit_status"
elif [ ! -d "$explicit_out" ]; then
  fail "H3B3 explicit --out directory missing"
else
  actual_listing="$(cd "$explicit_out" && find . -mindepth 1 -printf '%P %y\n' 2>/dev/null | LC_ALL=C sort)"
  expected_listing_types="$(printf '%s\n' metadata.txt rows.txt round1-peer.out round1-peer.err \
    round1-client.out round1-client.err | sed 's/$/ f/' | LC_ALL=C sort)"
  [ "$actual_listing" = "$expected_listing_types" ] ||
    fail "H3B3 explicit out directory does not contain exactly the six documented raw files"

  if [ -f "$contract_tmp/explicit-meta-lines.txt" ] && [ -f "$contract_tmp/explicit-row-lines.txt" ] &&
    [ -f "$contract_tmp/explicit-peer-line.txt" ]; then
    cmp -s "$explicit_out/metadata.txt" "$contract_tmp/explicit-meta-lines.txt" ||
      fail "H3B3 metadata.txt differs from the 24 meta lines on stdout"
    cat "$contract_tmp/explicit-row-lines.txt" "$contract_tmp/explicit-peer-line.txt" \
      >"$contract_tmp/explicit-rows-plus-peer.txt"
    cmp -s "$explicit_out/rows.txt" "$contract_tmp/explicit-rows-plus-peer.txt" ||
      fail "H3B3 rows.txt differs from the 14 non-meta lines on stdout"
    cmp -s "$explicit_out/round1-client.out" "$contract_tmp/explicit-row-lines.txt" ||
      fail "H3B3 round1-client.out differs from the 13 h3bench rows on stdout"
  fi

  if [ -f "$explicit_out/round1-client.out" ]; then
    while IFS= read -r line || [ -n "$line" ]; do
      case "$line" in
      "h3bench "*) ;;
      *) fail "H3B3 round1-client.out has a line not starting with 'h3bench '" ;;
      esac
    done <"$explicit_out/round1-client.out"
  else
    fail "H3B3 round1-client.out missing"
  fi

  if [ -f "$explicit_out/round1-peer.out" ]; then
    mapfile -t peer_out_lines <"$explicit_out/round1-peer.out"
    port_idx=-1
    summary_idx=-1
    summary_count=0
    summary_line=""
    for ((i = 0; i < ${#peer_out_lines[@]}; i++)); do
      line="${peer_out_lines[$i]}"
      case "$line" in
      port=*)
        if [[ $line =~ ^port=([0-9]+)$ ]]; then
          port_value="${BASH_REMATCH[1]}"
          if [ "$((10#$port_value))" -ge 1 ] && [ "$((10#$port_value))" -le 65535 ]; then
            [ "$port_idx" -eq -1 ] && port_idx=$i
          else
            fail "H3B3 round1-peer.out: port=$port_value out of range"
          fi
        else
          fail "H3B3 round1-peer.out: malformed port line"
        fi
        ;;
      h3bench-peer\ *)
        summary_count=$((summary_count + 1))
        summary_idx=$i
        summary_line="$line"
        ;;
      esac
    done
    [ "$port_idx" -ge 0 ] || fail "H3B3 round1-peer.out: missing port=<n> line"
    [ "$summary_count" -eq 1 ] ||
      fail "H3B3 round1-peer.out: expected exactly one h3bench-peer summary, got $summary_count"
    if [ "$port_idx" -ge 0 ] && [ "$summary_idx" -ge 0 ] && [ "$port_idx" -gt "$summary_idx" ]; then
      fail "H3B3 round1-peer.out: port line does not precede the summary line"
    fi
    if [ "$summary_count" -eq 1 ]; then
      if ! parse_peer_summary_line "$summary_line"; then
        fail "H3B3 round1-peer.out: peer summary key order violated"
      elif ! validate_peer_summary; then
        fail "H3B3 round1-peer.out: $why"
      fi
    fi
  else
    fail "H3B3 round1-peer.out missing"
  fi

  if [ -f "$explicit_out/round1-peer.err" ]; then
    if grep -qF -- 'transport-quic-bench peer:' "$explicit_out/round1-peer.err"; then
      fail "H3B3 round1-peer.err contains a peer error line"
    fi
  else
    fail "H3B3 round1-peer.err missing"
  fi
  [ -f "$explicit_out/round1-client.err" ] || fail "H3B3 round1-client.err missing"
  if [ -n "$(find_cert_files "$explicit_out")" ]; then
    fail "H3B3 explicit out directory contains a certificate-like file"
  fi
fi

if ! dir_is_empty "$explicit_tmp"; then
  fail "H3B3 explicit run left entries in TMPDIR: $(find "$explicit_tmp" -mindepth 1 -printf '%P ' 2>/dev/null)"
fi
if [ -n "$(find_peer_pids)" ]; then
  fail "H3B3 explicit run left a benchmark peer process running"
fi
if [ -n "$(find_cert_files "$repo_root/bench" "$repo_root/packages/transport-quic")" ]; then
  fail "H3B3 explicit run left a certificate-like file in bench/ or packages/transport-quic/"
fi
if [ "$fail_count" -eq "$before" ]; then
  printf 'PASS H3B3 explicit-out artifacts and cleanup\n'
fi

# --- H3B3 default --out subset run in an isolated root mirror ---

mirror_root="$contract_tmp/mirror-root"
mkdir -p "$mirror_root/bench/scripts" "$mirror_root/bench/results"
cp "$runner_script" "$mirror_root/bench/scripts/run-h3-client-bench.sh"
ln -s "$repo_root/packages" "$mirror_root/packages"
ln -s "$repo_root/.git" "$mirror_root/.git"
mirror_tmp="$contract_tmp/tmp-mirror"
mkdir -p "$mirror_tmp"
mirror_stdout="$contract_tmp/mirror.stdout"
mirror_stderr="$contract_tmp/mirror.stderr"
(
  cd "$mirror_root" &&
    timeout --kill-after=10s 1800s env TMPDIR="$mirror_tmp" "$bash_bin" \
      bench/scripts/run-h3-client-bench.sh \
      --requests 1 --rounds 1 --warmup 0 --scenarios small-request --timeout-seconds 60
) >"$mirror_stdout" 2>"$mirror_stderr"
mirror_status=$?
mirror_results="$mirror_root/bench/results/h3-client-bench"

before=$fail_count
if [ "$mirror_status" -ne 0 ]; then
  fail "H3B3 mirror run exited $mirror_status: $(tail -n 5 "$mirror_stderr" | tr '\n' ' ')"
elif [ ! -d "$mirror_results" ]; then
  fail "H3B3 mirror default results directory missing"
else
  mirror_out_abs="$(cd "$mirror_results" && pwd)"
  mapfile -t mirror_lines <"$mirror_stdout"
  if [ "${#mirror_lines[@]}" -ne 26 ]; then
    fail "H3B3 mirror stdout: expected 26 lines (24 meta + 1 row + 1 peer), got ${#mirror_lines[@]}"
  else
    printf '%s\n' "${mirror_lines[@]:0:24}" >"$contract_tmp/mirror-meta-lines.txt"
    printf '%s\n' "${mirror_lines[@]:24:1}" >"$contract_tmp/mirror-row-line.txt"
    printf '%s\n' "${mirror_lines[@]:25:1}" >"$contract_tmp/mirror-peer-line.txt"
    if ! check_run_meta "$contract_tmp/mirror-meta-lines.txt" "$mirror_out_abs" \
      "small-request" 1 0; then
      fail "H3B3 mirror meta: $why"
    fi
    row_line="${mirror_lines[24]}"
    if ! parse_row_line "$row_line"; then
      fail "H3B3 mirror row: key order or token grammar violated"
    elif ! validate_row_grammar; then
      fail "H3B3 mirror row: $why"
    else
      [ "${ROW[round]}" = "1" ] || fail "H3B3 mirror row: round=${ROW[round]}"
      [ "${ROW[pin_status]}" = "${META[pin_status]}" ] ||
        fail "H3B3 mirror row: pin_status disagrees with meta"
      [ "${ROW[scenario]}" = "small-request" ] && [ "${ROW[arm]}" = "small" ] ||
        fail "H3B3 mirror row: expected (small-request, small), got (${ROW[scenario]}, ${ROW[arm]})"
      row_binding_ok 1 1 ||
        fail "H3B3 mirror row: expected requests=1, completed=1, failed=0, connections=1, handshakes=1, body_bytes=256, upload_bytes=0"
    fi
    peer_line="${mirror_lines[25]}"
    if ! parse_peer_line "$peer_line"; then
      fail "H3B3 mirror peer row: key order or token grammar violated"
    elif ! validate_peer_grammar; then
      fail "H3B3 mirror peer row: $why"
    else
      [ "${PEER[round]}" = "1" ] || fail "H3B3 mirror peer row: round=${PEER[round]}"
    fi
  fi

  expected_listing_types="$(printf '%s\n' metadata.txt rows.txt round1-peer.out round1-peer.err \
    round1-client.out round1-client.err | sed 's/$/ f/' | LC_ALL=C sort)"
  actual_listing="$(cd "$mirror_results" && find . -mindepth 1 -printf '%P %y\n' 2>/dev/null | LC_ALL=C sort)"
  [ "$actual_listing" = "$expected_listing_types" ] ||
    fail "H3B3 mirror default results directory does not contain exactly the six documented raw files"
  if [ -f "$contract_tmp/mirror-meta-lines.txt" ]; then
    cmp -s "$mirror_results/metadata.txt" "$contract_tmp/mirror-meta-lines.txt" ||
      fail "H3B3 mirror metadata.txt differs from the meta lines on stdout"
  fi
  if [ -f "$contract_tmp/mirror-row-line.txt" ] && [ -f "$contract_tmp/mirror-peer-line.txt" ]; then
    cat "$contract_tmp/mirror-row-line.txt" "$contract_tmp/mirror-peer-line.txt" \
      >"$contract_tmp/mirror-rows-plus-peer.txt"
    cmp -s "$mirror_results/rows.txt" "$contract_tmp/mirror-rows-plus-peer.txt" ||
      fail "H3B3 mirror rows.txt is not the one h3bench row followed by one peer row"
    mirror_rows_count="$(wc -l <"$mirror_results/rows.txt")"
    [ "$mirror_rows_count" -eq 2 ] ||
      fail "H3B3 mirror rows.txt has $mirror_rows_count lines (expected 2)"
  fi
fi
if ! dir_is_empty "$mirror_tmp"; then
  fail "H3B3 mirror run left entries in TMPDIR: $(find "$mirror_tmp" -mindepth 1 -printf '%P ' 2>/dev/null)"
fi
if [ -n "$(find_peer_pids)" ]; then
  fail "H3B3 mirror run left a benchmark peer process running"
fi
if [ -n "$(find_cert_files "$repo_root/bench" "$repo_root/packages/transport-quic")" ]; then
  fail "H3B3 mirror run left a certificate-like file in bench/ or packages/transport-quic/"
fi
if [ "$fail_count" -eq "$before" ]; then
  printf 'PASS H3B3 default-path subset mirror run and cleanup\n'
fi

# Repository real default results path must be untouched by both bounded runs.
if ! snapshot_results "$results_path" | cmp -s - "$contract_tmp/results-before.txt"; then
  fail "H3B3 bounded runs modified the repository's bench/results/h3-client-bench path"
fi

if [ "$fail" -eq 0 ]; then
  printf 'PASS h3-client-bench-shape\n'
fi
exit "$fail"

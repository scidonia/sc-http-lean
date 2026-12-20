#!/usr/bin/env bash
# Client facade loopback benchmark and output-shape check.
#
# Actor: a shell caller running inside the repository dev shell, starting
# bench-serving on loopback and a generated Lean measurement driver that uses
# the public TransportLeanin.Client and Standalone surfaces.
# Boundary: the process boundary - bench-serving stdout (`PORT <n>`) and exit
# status, the generated driver's stdout rows and exit status, and the keyed
# metadata the script prints. No private client or server state is named.
# Outcome: one fresh bench-serving process per arm
# (h2-carrier-group-pinned-streaming for h2 arms,
# h1-single-pinned-buffered for h1 arms, --workers 1, FIFO-held stdin) serves
# the arm's requests; legacy server-mode aliases h2-serve and h1-shared are
# accepted and emit canonical serve-carrier mode labels; the run emits exactly
# one cfbench-meta line per metadata key in the fixed order timestamp host
# kernel arch nproc cpu governor lean_version lean_commit git_head leanin_pin
# pinning load_before load_after caveat, then the cfbench rows in arm order:
# handshake workers=1,2,4; stream mode=h2-concurrency concurrency=1,8,32;
# backpressure mode=h1-concurrency; h1max
# mode=h1-single-pinned-buffered max_connections=default,1,2,4. Measured values are
# recorded raw and never asserted; only construction and shape relations are
# checked (required keys once and in order, positive counts, p50 <= p99,
# numeric formats, echoed arm values, clean exits).
#
# Measurement construction (constants are fixed in the generated driver):
# * handshake: one client worker lane and one fresh h2c connection per worker
#   (N = 1, 2, 4); per worker one discarded warmup cold iteration, 5 measured
#   cold iterations (fresh Standalone construction through first bodyless GET),
#   one warmup request to establish the connection, then 10 measured warm
#   bodyless GETs per worker reusing it; `requests` in the row is the total
#   measured warm requests (N * 10).
# * stream: one worker h2c connection, offered concurrency C = 1, 8, 32 bodyless
#   GETs per batch, 1 discarded warmup batch, 5 measured batches; `requests` is
#   5 * C.
# * backpressure: one worker h1.1 connection (maxConnections=1, pendingLimit=16
#   above offered concurrency 8), 1 discarded warmup batch, 5 measured batches
#   of 8 concurrent bodyless GETs.
# * h1max: one worker h1.1 client with maxConnections omitted (default), 1, 2, 4,
#   offered concurrency 8, 1 discarded warmup batch, 5 measured batches.
# * batch arms record per-request latency from submission through response and
#   throughput from the first measured batch start to the last completion.
#
# The script runs inside one dev-shell invocation from the repository root:
#   nix develop "path:$PWD" -c bash bench/contracts/client-facade-bench.sh
# It never calls nix develop. It builds bench-serving once with
# `(cd bench && lake build bench-serving)` and runs
# bench/.lake/build/bin/bench-serving directly, and builds TransportLeanin
# once with `(cd packages/transport-leanin && lake build TransportLeanin)`.
#
# Temporary lifecycle: the generated Lean driver is written to
# packages/transport-leanin/.lake/build/client-facade-bench/Driver.lean and run
# from packages/transport-leanin with `lake env lean` and the seven LeanIn
# --load-dynlib flags. Per-arm FIFOs, server logs, driver captures and the
# generated driver all live under that untracked build directory and are
# removed by the EXIT/INT/TERM trap; a live server is killed and waited on by
# the same trap.
set -u

port_wait_seconds=60
exit_wait_seconds=30
driver_timeout_seconds=180

declare -a row_files=()
driver_dir=""
server_bin=""
server_pid=""
server_fd_open=0

fail() {
  printf 'FAIL %s\n' "$*" >&2
  exit 1
}

cleanup() {
  if [ "$server_fd_open" -eq 1 ]; then
    exec 3>&-
    server_fd_open=0
  fi
  if [ -n "$server_pid" ]; then
    if kill -0 "$server_pid" 2>/dev/null; then
      kill "$server_pid" 2>/dev/null || true
    fi
    wait "$server_pid" 2>/dev/null || true
    server_pid=""
  fi
  if [ -n "$driver_dir" ] && [ -d "$driver_dir" ]; then
    rm -rf "$driver_dir"
  fi
}

trap 'cleanup' EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

while [ "$#" -gt 0 ]; do
  case "$1" in
  *)
    fail "unexpected argument '$1'; usage: bash bench/contracts/client-facade-bench.sh"
    ;;
  esac
done

if ! [ -f bench/lakefile.lean ] || ! [ -f packages/transport-leanin/lakefile.lean ]; then
  fail "run from the repository root (bench/lakefile.lean or packages/transport-leanin/lakefile.lean not found)"
fi

for tool in lake lean git mkfifo timeout nproc date uname awk sed head tail wc cat sleep kill; do
  command -v "$tool" >/dev/null 2>&1 || fail "required tool not found in dev shell: $tool"
done

(cd bench && lake build bench-serving) || fail "build bench-serving failed"
server_bin="bench/.lake/build/bin/bench-serving"
[ -x "$server_bin" ] || fail "bench-serving binary missing or not executable: $server_bin"
printf 'PASS build bench-serving\n'

(cd packages/transport-leanin && lake build TransportLeanin) || fail "build TransportLeanin failed"
printf 'PASS build TransportLeanin\n'

driver_dir="packages/transport-leanin/.lake/build/client-facade-bench"
rm -rf "$driver_dir"
mkdir -p "$driver_dir/controls" || fail "could not create the generated-driver directory"

# ---------------------------------------------------------------------------
# Output-shape validator, used on synthetic samples before and on live output.
# ---------------------------------------------------------------------------
validate_file() {
  local file="$1" label="$2"
  local -a lines
  mapfile -t lines <"$file" || {
    printf 'FAIL validate %s: cannot read %s\n' "$label" "$file" >&2
    return 1
  }
  if [ "${#lines[@]}" -ne 26 ]; then
    printf 'FAIL validate %s: expected 26 lines (15 cfbench-meta + 11 cfbench rows), got %d\n' \
      "$label" "${#lines[@]}" >&2
    return 1
  fi

  local -a meta_keys=(
    timestamp host kernel arch nproc cpu governor lean_version lean_commit
    git_head leanin_pin pinning load_before load_after caveat
  )
  local i key line prefix val
  for i in "${!meta_keys[@]}"; do
    key="${meta_keys[$i]}"
    line="${lines[$i]}"
    prefix="cfbench-meta ${key}="
    if [[ "$line" != "${prefix}"* ]]; then
      printf 'FAIL validate %s: meta line %d expected %s<nonempty>, got: %s\n' \
        "$label" "$((i + 1))" "$key" "$line" >&2
      return 1
    fi
    val="${line:${#prefix}}"
    if [ -z "$val" ]; then
      printf 'FAIL validate %s: meta key %s has an empty value\n' "$label" "$key" >&2
      return 1
    fi
    case "$key" in
    nproc)
      if ! [[ "$val" =~ ^[1-9][0-9]*$ ]]; then
        printf 'FAIL validate %s: nproc is not a positive integer: %s\n' "$label" "$val" >&2
        return 1
      fi
      ;;
    git_head)
      if ! [[ "$val" =~ ^[0-9a-f]{40}$ ]]; then
        printf 'FAIL validate %s: git_head is not 40 lowercase hex digits: %s\n' "$label" "$val" >&2
        return 1
      fi
      ;;
    pinning)
      if [ "$val" != "none" ]; then
        printf 'FAIL validate %s: pinning must be none, got: %s\n' "$label" "$val" >&2
        return 1
      fi
      ;;
    load_before | load_after)
      if ! [[ "$val" =~ ^[0-9]+(\.[0-9]+)?(,[0-9]+(\.[0-9]+)?){2}$ ]]; then
        printf 'FAIL validate %s: %s is not three comma-separated nonnegative decimals: %s\n' \
          "$label" "$key" "$val" >&2
        return 1
      fi
      ;;
    esac
  done

  local -a row_kinds=(
    handshake handshake handshake
    stream stream stream
    backpressure
    h1max h1max h1max h1max
  )
  local -a row_keys=(
    "workers connections iterations warmup requests cold_p50_ns cold_p99_ns warm_p50_ns warm_p99_ns"
    "workers connections iterations warmup requests cold_p50_ns cold_p99_ns warm_p50_ns warm_p99_ns"
    "workers connections iterations warmup requests cold_p50_ns cold_p99_ns warm_p50_ns warm_p99_ns"
    "mode concurrency workers iterations warmup requests req_s p50_ns p99_ns"
    "mode concurrency workers iterations warmup requests req_s p50_ns p99_ns"
    "mode concurrency workers iterations warmup requests req_s p50_ns p99_ns"
    "mode max_connections offered workers iterations warmup requests req_s p50_ns p99_ns"
    "mode max_connections default offered workers iterations warmup requests req_s p50_ns p99_ns"
    "mode max_connections default offered workers iterations warmup requests req_s p50_ns p99_ns"
    "mode max_connections default offered workers iterations warmup requests req_s p50_ns p99_ns"
    "mode max_connections default offered workers iterations warmup requests req_s p50_ns p99_ns"
  )

  local r field key_name key_val token
  local -A values
  for r in "${!row_kinds[@]}"; do
    line="${lines[$((15 + r))]}"
    if [[ "$line" != "cfbench "* ]]; then
      printf 'FAIL validate %s: row %d does not start with cfbench: %s\n' "$label" "$((r + 1))" "$line" >&2
      return 1
    fi
    if [[ "$line" == " "* || "$line" == *" " || "$line" == *"  "* ]]; then
      printf 'FAIL validate %s: row %d has leading, trailing or repeated whitespace: %s\n' \
        "$label" "$((r + 1))" "$line" >&2
      return 1
    fi
    local -a tokens
    read -r -a tokens <<<"$line"
    if [ "${tokens[0]}" != "cfbench" ] || [ "${tokens[1]}" != "${row_kinds[$r]}" ]; then
      printf 'FAIL validate %s: row %d expected kind %s, got: %s\n' \
        "$label" "$((r + 1))" "${row_kinds[$r]}" "$line" >&2
      return 1
    fi
    local -a expected_keys
    read -r -a expected_keys <<<"${row_keys[$r]}"
    if [ "${#tokens[@]}" -ne $((2 + ${#expected_keys[@]})) ]; then
      printf 'FAIL validate %s: row %d (%s) has %d fields, expected %d: %s\n' \
        "$label" "$((r + 1))" "${row_kinds[$r]}" "$(( ${#tokens[@]} - 2 ))" \
        "${#expected_keys[@]}" "$line" >&2
      return 1
    fi
    values=()
    local j
    for ((j = 0; j < ${#expected_keys[@]}; j++)); do
      token="${tokens[$((2 + j))]}"
      if [[ "$token" != *=* ]]; then
        printf 'FAIL validate %s: row %d field %d is not key=value: %s\n' \
          "$label" "$((r + 1))" "$((j + 1))" "$token" >&2
        return 1
      fi
      key_name="${token%%=*}"
      key_val="${token#*=}"
      if [ "$key_name" != "${expected_keys[$j]}" ]; then
        printf 'FAIL validate %s: row %d field %d expected key %s, got %s\n' \
          "$label" "$((r + 1))" "$((j + 1))" "${expected_keys[$j]}" "$key_name" >&2
        return 1
      fi
      if [ -z "$key_val" ]; then
        printf 'FAIL validate %s: row %d key %s has an empty value\n' \
          "$label" "$((r + 1))" "$key_name" >&2
        return 1
      fi
      values[$key_name]="$key_val"
    done

    local workers="${values[workers]}" iterations="${values[iterations]}"
    local warmup="${values[warmup]}" requests="${values[requests]}"
    if ! [[ "$iterations" =~ ^[1-9][0-9]*$ ]]; then
      printf 'FAIL validate %s: row %d iterations is not a positive integer: %s\n' \
        "$label" "$((r + 1))" "$iterations" >&2
      return 1
    fi
    if ! [[ "$warmup" =~ ^[0-9]+$ ]]; then
      printf 'FAIL validate %s: row %d warmup is not a nonnegative integer: %s\n' \
        "$label" "$((r + 1))" "$warmup" >&2
      return 1
    fi
    if ! [[ "$requests" =~ ^[1-9][0-9]*$ ]]; then
      printf 'FAIL validate %s: row %d requests is not a positive integer: %s\n' \
        "$label" "$((r + 1))" "$requests" >&2
      return 1
    fi

    case "${row_kinds[$r]}" in
    handshake)
      local expected_workers connections cold_p50 cold_p99 warm_p50 warm_p99
      case "$r" in
      0) expected_workers=1 ;;
      1) expected_workers=2 ;;
      2) expected_workers=4 ;;
      *) expected_workers=0 ;;
      esac
      if [ "$workers" != "$expected_workers" ]; then
        printf 'FAIL validate %s: handshake row %d expected workers=%s, got %s\n' \
          "$label" "$((r + 1))" "$expected_workers" "$workers" >&2
        return 1
      fi
      connections="${values[connections]}"
      if ! [[ "$connections" =~ ^[1-9][0-9]*$ ]] || [ "$connections" -ne "$workers" ]; then
        printf 'FAIL validate %s: handshake row %d connections=%s does not equal workers=%s\n' \
          "$label" "$((r + 1))" "$connections" "$workers" >&2
        return 1
      fi
      cold_p50="${values[cold_p50_ns]}"
      cold_p99="${values[cold_p99_ns]}"
      warm_p50="${values[warm_p50_ns]}"
      warm_p99="${values[warm_p99_ns]}"
      for val in "$cold_p50" "$cold_p99" "$warm_p50" "$warm_p99"; do
        if ! [[ "$val" =~ ^[0-9]+$ ]]; then
          printf 'FAIL validate %s: handshake row %d timing is not a nonnegative integer: %s\n' \
            "$label" "$((r + 1))" "$val" >&2
          return 1
        fi
      done
      if [ "$cold_p50" -gt "$cold_p99" ] || [ "$warm_p50" -gt "$warm_p99" ]; then
        printf 'FAIL validate %s: handshake row %d has p50 > p99 (%s/%s, %s/%s)\n' \
          "$label" "$((r + 1))" "$cold_p50" "$cold_p99" "$warm_p50" "$warm_p99" >&2
        return 1
      fi
      ;;
    stream)
      local expected_concurrency mode req_s p50 p99
      case "$r" in
      3) expected_concurrency=1 ;;
      4) expected_concurrency=8 ;;
      5) expected_concurrency=32 ;;
      *) expected_concurrency=0 ;;
      esac
      mode="${values[mode]}"
      if [ "$mode" != "h2-concurrency" ]; then
        printf 'FAIL validate %s: stream row %d expected mode=h2-concurrency, got %s\n' \
          "$label" "$((r + 1))" "$mode" >&2
        return 1
      fi
      if [ "${values[concurrency]}" != "$expected_concurrency" ]; then
        printf 'FAIL validate %s: stream row %d expected concurrency=%s, got %s\n' \
          "$label" "$((r + 1))" "$expected_concurrency" "${values[concurrency]}" >&2
        return 1
      fi
      if [ "$workers" != "1" ]; then
        printf 'FAIL validate %s: stream row %d expected workers=1, got %s\n' \
          "$label" "$((r + 1))" "$workers" >&2
        return 1
      fi
      req_s="${values[req_s]}"
      p50="${values[p50_ns]}"
      p99="${values[p99_ns]}"
      if ! [[ "$req_s" =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
        printf 'FAIL validate %s: stream row %d req_s is not numeric: %s\n' \
          "$label" "$((r + 1))" "$req_s" >&2
        return 1
      fi
      if ! [[ "$p50" =~ ^[0-9]+$ ]] || ! [[ "$p99" =~ ^[0-9]+$ ]]; then
        printf 'FAIL validate %s: stream row %d p50/p99 is not a nonnegative integer: %s/%s\n' \
          "$label" "$((r + 1))" "$p50" "$p99" >&2
        return 1
      fi
      if [ "$p50" -gt "$p99" ]; then
        printf 'FAIL validate %s: stream row %d has p50=%s > p99=%s\n' \
          "$label" "$((r + 1))" "$p50" "$p99" >&2
        return 1
      fi
      ;;
    backpressure)
      local mode req_s p50 p99
      mode="${values[mode]}"
      if [ "$mode" != "h1-concurrency" ]; then
        printf 'FAIL validate %s: backpressure row expected mode=h1-concurrency, got %s\n' \
          "$label" "$mode" >&2
        return 1
      fi
      if [ "${values[max_connections]}" != "1" ] || [ "${values[offered]}" != "8" ]; then
        printf 'FAIL validate %s: backpressure row expected max_connections=1 offered=8, got %s/%s\n' \
          "$label" "${values[max_connections]}" "${values[offered]}" >&2
        return 1
      fi
      if [ "$workers" != "1" ]; then
        printf 'FAIL validate %s: backpressure row expected workers=1, got %s\n' \
          "$label" "$workers" >&2
        return 1
      fi
      req_s="${values[req_s]}"
      p50="${values[p50_ns]}"
      p99="${values[p99_ns]}"
      if ! [[ "$req_s" =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
        printf 'FAIL validate %s: backpressure row req_s is not numeric: %s\n' "$label" "$req_s" >&2
        return 1
      fi
      if ! [[ "$p50" =~ ^[0-9]+$ ]] || ! [[ "$p99" =~ ^[0-9]+$ ]]; then
        printf 'FAIL validate %s: backpressure row p50/p99 is not a nonnegative integer: %s/%s\n' \
          "$label" "$p50" "$p99" >&2
        return 1
      fi
      if [ "$p50" -gt "$p99" ]; then
        printf 'FAIL validate %s: backpressure row has p50=%s > p99=%s\n' \
          "$label" "$p50" "$p99" >&2
        return 1
      fi
      ;;
    h1max)
      local expected_mc expected_def mode req_s p50 p99 maxc def
      case "$r" in
      7) expected_mc="default"; expected_def="true" ;;
      8) expected_mc="1"; expected_def="false" ;;
      9) expected_mc="2"; expected_def="false" ;;
      10) expected_mc="4"; expected_def="false" ;;
      *) expected_mc=""; expected_def="" ;;
      esac
      mode="${values[mode]}"
      maxc="${values[max_connections]}"
      def="${values[default]}"
      if [ "$mode" != "h1-single-pinned-buffered" ] || [ "${values[offered]}" != "8" ] || [ "$workers" != "1" ]; then
        printf 'FAIL validate %s: h1max row %d expected mode=h1-single-pinned-buffered offered=8 workers=1, got %s/%s/%s\n' \
          "$label" "$((r + 1))" "$mode" "${values[offered]}" "$workers" >&2
        return 1
      fi
      if [ "$maxc" != "$expected_mc" ] || [ "$def" != "$expected_def" ]; then
        printf 'FAIL validate %s: h1max row %d expected max_connections=%s default=%s, got %s/%s\n' \
          "$label" "$((r + 1))" "$expected_mc" "$expected_def" "$maxc" "$def" >&2
        return 1
      fi
      if [ "$maxc" = "default" ]; then
        if [ "$def" != "true" ]; then
          printf 'FAIL validate %s: h1max row %d default=true required with max_connections=default\n' \
            "$label" "$((r + 1))" >&2
          return 1
        fi
      else
        if ! [[ "$maxc" =~ ^[1-9][0-9]*$ ]] || [ "$def" != "false" ]; then
          printf 'FAIL validate %s: h1max row %d numeric max_connections requires default=false\n' \
            "$label" "$((r + 1))" >&2
          return 1
        fi
      fi
      req_s="${values[req_s]}"
      p50="${values[p50_ns]}"
      p99="${values[p99_ns]}"
      if ! [[ "$req_s" =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
        printf 'FAIL validate %s: h1max row %d req_s is not numeric: %s\n' \
          "$label" "$((r + 1))" "$req_s" >&2
        return 1
      fi
      if ! [[ "$p50" =~ ^[0-9]+$ ]] || ! [[ "$p99" =~ ^[0-9]+$ ]]; then
        printf 'FAIL validate %s: h1max row %d p50/p99 is not a nonnegative integer: %s/%s\n' \
          "$label" "$((r + 1))" "$p50" "$p99" >&2
        return 1
      fi
      if [ "$p50" -gt "$p99" ]; then
        printf 'FAIL validate %s: h1max row %d has p50=%s > p99=%s\n' \
          "$label" "$((r + 1))" "$p50" "$p99" >&2
        return 1
      fi
      ;;
    esac
  done
  return 0
}

# ---------------------------------------------------------------------------
# Synthetic affirmative and negative controls for the validator.
# ---------------------------------------------------------------------------
controls_dir="$driver_dir/controls"
good_sample="$controls_dir/good.out"
cat >"$good_sample" <<'EOF'
cfbench-meta timestamp=2026-01-01T00:00:00Z
cfbench-meta host=sample-host
cfbench-meta kernel=6.0.0-sample
cfbench-meta arch=x86_64
cfbench-meta nproc=8
cfbench-meta cpu=Sample CPU Model
cfbench-meta governor=performance
cfbench-meta lean_version=Lean (version 4.35.0, sample)
cfbench-meta lean_commit=0123456789abcdef0123456789abcdef01234567
cfbench-meta git_head=0123456789abcdef0123456789abcdef01234567
cfbench-meta leanin_pin=v0.26.0
cfbench-meta pinning=none
cfbench-meta load_before=0.10,0.20,0.30
cfbench-meta load_after=0.15,0.20,0.30
cfbench-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance
cfbench handshake workers=1 connections=1 iterations=5 warmup=1 requests=10 cold_p50_ns=1000 cold_p99_ns=2000 warm_p50_ns=500 warm_p99_ns=900
cfbench handshake workers=2 connections=2 iterations=5 warmup=1 requests=20 cold_p50_ns=1100 cold_p99_ns=2100 warm_p50_ns=510 warm_p99_ns=910
cfbench handshake workers=4 connections=4 iterations=5 warmup=1 requests=40 cold_p50_ns=1200 cold_p99_ns=2200 warm_p50_ns=520 warm_p99_ns=920
cfbench stream mode=h2-concurrency concurrency=1 workers=1 iterations=5 warmup=1 requests=5 req_s=1000.00 p50_ns=10 p99_ns=20
cfbench stream mode=h2-concurrency concurrency=8 workers=1 iterations=5 warmup=1 requests=40 req_s=2000.00 p50_ns=11 p99_ns=21
cfbench stream mode=h2-concurrency concurrency=32 workers=1 iterations=5 warmup=1 requests=160 req_s=3000.00 p50_ns=12 p99_ns=22
cfbench backpressure mode=h1-concurrency max_connections=1 offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=4000.00 p50_ns=13 p99_ns=23
cfbench h1max mode=h1-single-pinned-buffered max_connections=default default=true offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=5000.00 p50_ns=14 p99_ns=24
cfbench h1max mode=h1-single-pinned-buffered max_connections=1 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=5100.00 p50_ns=15 p99_ns=25
cfbench h1max mode=h1-single-pinned-buffered max_connections=2 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=5200.00 p50_ns=16 p99_ns=26
cfbench h1max mode=h1-single-pinned-buffered max_connections=4 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=5300.00 p50_ns=17 p99_ns=27
EOF

if validate_file "$good_sample" good-sample; then
  printf 'PASS controls good-sample\n'
else
  fail "affirmative control rejected the well-formed sample"
fi

bad_sample="$controls_dir/bad-malformed-row.out"
sed 's/p50_ns=10 p99_ns=20/p50_ns=10 p99_ns=20 extra/' "$good_sample" >"$bad_sample"
if validate_file "$bad_sample" malformed-row 2>/dev/null; then
  fail "negative control accepted a malformed row"
else
  printf 'PASS controls reject-malformed-row\n'
fi

bad_sample="$controls_dir/bad-missing-key.out"
grep -v '^cfbench-meta pinning=none$' "$good_sample" >"$bad_sample"
if validate_file "$bad_sample" missing-key 2>/dev/null; then
  fail "negative control accepted a missing meta key"
else
  printf 'PASS controls reject-missing-key\n'
fi

bad_sample="$controls_dir/bad-wrong-meta-order.out"
awk 'NR==2 { saved=$0; next } NR==3 { print; print saved; next } { print }' \
  "$good_sample" >"$bad_sample"
if validate_file "$bad_sample" wrong-meta-order 2>/dev/null; then
  fail "negative control accepted meta keys in the wrong order"
else
  printf 'PASS controls reject-wrong-meta-order\n'
fi

bad_sample="$controls_dir/bad-wrong-row-order.out"
awk 'NR==16 { saved=$0; next } NR==17 { print; print saved; next } { print }' \
  "$good_sample" >"$bad_sample"
if validate_file "$bad_sample" wrong-row-order 2>/dev/null; then
  fail "negative control accepted rows in the wrong arm order"
else
  printf 'PASS controls reject-wrong-row-order\n'
fi

bad_sample="$controls_dir/bad-wrong-row-key-order.out"
sed 's/p50_ns=10 p99_ns=20/p99_ns=20 p50_ns=10/' "$good_sample" >"$bad_sample"
if validate_file "$bad_sample" wrong-row-key-order 2>/dev/null; then
  fail "negative control accepted row keys in the wrong order"
else
  printf 'PASS controls reject-wrong-row-key-order\n'
fi

bad_sample="$controls_dir/bad-p50-gt-p99.out"
sed 's/p50_ns=10 p99_ns=20/p50_ns=10 p99_ns=5/' "$good_sample" >"$bad_sample"
if validate_file "$bad_sample" p50-gt-p99 2>/dev/null; then
  fail "negative control accepted p50 > p99"
else
  printf 'PASS controls reject-p50-gt-p99\n'
fi

bad_sample="$controls_dir/bad-mismatched-arm-echo.out"
sed 's/concurrency=8 /concurrency=4 /' "$good_sample" >"$bad_sample"
if validate_file "$bad_sample" mismatched-arm-echo 2>/dev/null; then
  fail "negative control accepted a mismatched arm echo"
else
  printf 'PASS controls reject-mismatched-arm-echo\n'
fi

bad_sample="$controls_dir/bad-default-flag.out"
sed 's/max_connections=default default=true/max_connections=default default=false/' \
  "$good_sample" >"$bad_sample"
if validate_file "$bad_sample" default-flag 2>/dev/null; then
  fail "negative control accepted max_connections=default with default=false"
else
  printf 'PASS controls reject-default-flag-mismatch\n'
fi

# ---------------------------------------------------------------------------
# Generated measurement driver.
# ---------------------------------------------------------------------------
cat >"$driver_dir/Driver.lean" <<'LEAN_DRIVER_EOF'
/-
  Generated loopback measurement driver for TransportLeanin.Client.

  Actor: Lean worker tasks on a benchmark-owned Executor with carriers, calling
  the public TransportLeanin.Client and Standalone surfaces against a
  bench-serving loopback listener on 127.0.0.1:<port>.

  Boundary: public facade calls and their typed outcomes plus the loopback
  socket traffic; no private client, pool or connection state is named.

  Output: one keyed cfbench row per invocation in the arm order written by the
  calling script. Measured values are recorded raw and never asserted.

  Construction constants: handshake arms use one discarded warmup iteration, 5
  measured cold iterations and 10 measured warm requests per worker; batch arms
  offer 1, 8 or 32 concurrent bodyless GETs per batch, discard 1 warmup batch
  and measure 5 batches; the h1.1 backpressure arm uses maxConnections=1 with
  pendingLimit=16 above offered concurrency 8; h1max arms offer 8 concurrent
  requests with maxConnections default, 1, 2 or 4.

  Run from packages/transport-leanin with:
    lake env lean --load-dynlib=... --run .lake/build/client-facade-bench/Driver.lean --arm <arm> --port <n> ...
-/
import TransportLeanin.Client
import Http.Client.Config
import Http.Protocol
import Http.Value
import Http.Wire.Types
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex

open Http
open TransportLeanin.Client

namespace ClientFacadeBenchDriver

def expectedStatus : Nat := 200

def expectedBodySize : Nat := 200

def handshakeWarmup : Nat := 1

def handshakeIterations : Nat := 5

def handshakeWarmRequestsPerWorker : Nat := 10

def batchWarmup : Nat := 1

def batchIterations : Nat := 5

def h1Offered : Nat := 8

def getRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def makeStandaloneConfig (port : Nat) : IO Standalone.Config := do
  let url : Url :=
    { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none =>
      throw (IO.userError s!"loopback port {port} has no canonical origin")
  | some origin =>
      pure {
        destination := { origin := origin, protocol := .negotiate }
        maxConnections := 1 }

def freshControls : IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  pure (TransportLeanin.Controls.withoutStop hooks clock)

def pinnedAsync {α : Type} (action : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync action))

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

def runUnpinnedIO {α : Type} (push : LeanIn.Task.Item → BaseIO Unit)
    (action : IO α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _task ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

def percentile (sorted : Array Nat) (percent : Nat) : Nat :=
  if sorted.isEmpty then
    0
  else
    let n := sorted.size
    let rank := (percent * n + 99) / 100
    let index := if rank == 0 then 0 else rank - 1
    sorted[index.min (n - 1)]!

def padLeft2 (n : Nat) : String :=
  let text := toString n
  if text.length >= 2 then text else "0" ++ text

def formatRate (count durationNanos : Nat) : String :=
  if durationNanos == 0 then
    "0.00"
  else
    let scaled := (count * 1_000_000_000 * 100) / durationNanos
    s!"{scaled / 100}.{padLeft2 (scaled % 100)}"

def responseAccepted (response : Response) : Bool :=
  response.status.code == expectedStatus && response.body.size == expectedBodySize

def checkOutcome (label : String)
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :
    Except String Unit :=
  match outcome with
  | .ok response =>
      if responseAccepted response then
        .ok ()
      else
        .error s!"{label}: status {response.status.code} body {response.body.size}"
  | .error failure =>
      .error s!"{label}: {reprStr failure}"

def handshakeWorker {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (controls : IO TransportLeanin.Controls) (config : Standalone.Config) (port : Nat)
    (warmup iterations warmPerWorker : Nat) :
    LeanIn.Task.Async (Except String (Array Nat × Array Nat)) := do
  let mut failures : Array String := #[]
  let mut cold : Array Nat := #[]
  for i in [0:warmup + iterations] do
    let started ← LeanIn.Task.Async.ofIO IO.monoNanosNow
    match ← Standalone.new e config controls with
    | .error err =>
        failures := failures.push s!"cold Standalone.new failed: {reprStr err}"
    | .ok s =>
        let outcome ← Standalone.run s (getRequest port "/cold")
        let ended ← LeanIn.Task.Async.ofIO IO.monoNanosNow
        match checkOutcome "cold request" outcome with
        | .ok () =>
            if i >= warmup then
              cold := cold.push (ended - started)
        | .error detail =>
            failures := failures.push detail
        match ← Standalone.close s with
        | .ok none => pure ()
        | .ok (some err) =>
            failures := failures.push s!"cold Standalone.close note: {reprStr err}"
        | .error err =>
            failures := failures.push s!"cold Standalone.close failed: {reprStr err}"
  let mut warm : Array Nat := #[]
  match ← Standalone.new e config controls with
  | .error err =>
      failures := failures.push s!"warm Standalone.new failed: {reprStr err}"
  | .ok s =>
      let warmupOut ← Standalone.run s (getRequest port "/warmup")
      match checkOutcome "warmup request" warmupOut with
      | .ok () => pure ()
      | .error detail => failures := failures.push detail
      for _ in [0:warmPerWorker] do
        let started ← LeanIn.Task.Async.ofIO IO.monoNanosNow
        let outcome ← Standalone.run s (getRequest port "/warm")
        let ended ← LeanIn.Task.Async.ofIO IO.monoNanosNow
        match checkOutcome "warm request" outcome with
        | .ok () => warm := warm.push (ended - started)
        | .error detail => failures := failures.push detail
      match ← Standalone.close s with
      | .ok none => pure ()
      | .ok (some err) =>
          failures := failures.push s!"warm Standalone.close note: {reprStr err}"
      | .error err =>
          failures := failures.push s!"warm Standalone.close failed: {reprStr err}"
  if failures.isEmpty then
    pure (.ok (cold, warm))
  else
    pure (.error (String.intercalate "; " failures.toList))

def runHandshake (port workers : Nat) : IO (Except String String) := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 workers
  let controls ← freshControls
  let config ← makeStandaloneConfig port
  let driver : LeanIn.Task.Async (Except String String) := do
    let mut entries :
        Array (LeanIn.Runtime.PinnedEntry (Except String (Array Nat × Array Nat))) := #[]
    for w in [0:workers] do
      let body := pinnedAsync
        (handshakeWorker e controls config port handshakeWarmup handshakeIterations
          handshakeWarmRequestsPerWorker)
      match ← LeanIn.Runtime.Pinned.startOn e w body with
      | .error refusal =>
          return .error s!"Pinned.startOn worker {w} refused: {reprStr refusal}"
      | .ok entry => entries := entries.push entry
    let mut cold : Array Nat := #[]
    let mut warm : Array Nat := #[]
    for entry in entries do
      match ← LeanIn.Runtime.PinnedEntry.await entry with
      | .completed (.ok (coldSamples, warmSamples)) =>
          cold := cold ++ coldSamples
          warm := warm ++ warmSamples
      | .completed (.error detail) => return .error detail
      | .failed cause => return .error s!"worker entry failed: {cause}"
      | .cancelled cause => return .error s!"worker entry cancelled: {cause}"
      | .laneStopped => return .error "worker entry settled laneStopped"
    if cold.isEmpty || warm.isEmpty then
      return .error "handshake arm recorded no latency samples"
    else
      let coldSorted := cold.qsort (fun a b => a < b)
      let warmSorted := warm.qsort (fun a b => a < b)
      let warmTotal := workers * handshakeWarmRequestsPerWorker
      pure (.ok s!"cfbench handshake workers={workers} connections={workers} iterations={handshakeIterations} warmup={handshakeWarmup} requests={warmTotal} cold_p50_ns={percentile coldSorted 50} cold_p99_ns={percentile coldSorted 99} warm_p50_ns={percentile warmSorted 50} warm_p99_ns={percentile warmSorted 99}")
  let (_, outcome) ← LeanIn.Runtime.runCarriers e workers driver
  pure outcome

def runClientRequest (client : TransportLeanin.Client.Client) (port : Nat) (path : String) :
    LeanIn.Task.Async (Except String Nat) := do
  let started ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  let outcome ← TransportLeanin.Client.Client.run client (getRequest port path)
  let ended ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  match outcome with
  | .ok response =>
      if responseAccepted response then
        pure (.ok (ended - started))
      else
        pure (.error s!"request {path}: status {response.status.code} body {response.body.size}")
  | .error failure =>
      pure (.error s!"request {path}: {reprStr failure}")

def runBatch (client : TransportLeanin.Client.Client) (port offered : Nat)
    (batchLabel : String) : LeanIn.Task.Async (Except String (Array Nat)) := do
  let mut tasks : Array (LeanIn.Task.Task (Except String Nat)) := #[]
  for i in [0:offered] do
    let task ← LeanIn.Task.Async.spawn
      (runClientRequest client port s!"/{batchLabel}/{i}")
    tasks := tasks.push task
  let mut samples : Array Nat := #[]
  let mut error? : Option String := none
  for task in tasks do
    let result ← LeanIn.Task.Async.await task
    match result with
    | .ok latency => samples := samples.push latency
    | .error detail =>
        if error?.isNone then error? := some detail
  match error? with
  | some detail => pure (.error detail)
  | none => pure (.ok samples)

def runBatches (config : TransportLeanin.Client.Config) (port offered warmup iterations : Nat)
    (batchPrefix : String) : IO (Except String (Array Nat × Nat)) := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControls
  match ← TransportLeanin.Client.Client.new e config controls with
  | .error err => pure (.error s!"Client.new failed: {reprStr err}")
  | .ok client =>
      let driver : LeanIn.Task.Async (Except String (Array Nat × Nat)) := do
        for w in [0:warmup] do
          match ← runBatch client port offered s!"{batchPrefix}-warmup{w}" with
          | .ok _ => pure ()
          | .error detail => return .error detail
        let started ← LeanIn.Task.Async.ofIO IO.monoNanosNow
        let mut samples : Array Nat := #[]
        for b in [0:iterations] do
          match ← runBatch client port offered s!"{batchPrefix}-batch{b}" with
          | .ok batchSamples => samples := samples ++ batchSamples
          | .error detail => return .error detail
        let ended ← LeanIn.Task.Async.ofIO IO.monoNanosNow
        let closeNote ← runUnpinnedIO (LeanIn.Runtime.sharedPush e)
          (TransportLeanin.Client.Client.close client)
        match closeNote with
        | none => pure ()
        | some err => return .error s!"Client.close note: {reprStr err}"
        if samples.isEmpty then
          return .error "batch arm recorded no latency samples"
        else
          pure (.ok (samples, ended - started))
      let (_, outcome) ← LeanIn.Runtime.runCarriers e 1 driver
      pure outcome

def streamRow (concurrency iterations warmup : Nat) (samples : Array Nat)
    (durationNanos : Nat) : String :=
  let sorted := samples.qsort (fun a b => a < b)
  let requests := iterations * concurrency
  s!"cfbench stream mode=h2-concurrency concurrency={concurrency} workers=1 iterations={iterations} warmup={warmup} requests={requests} req_s={formatRate requests durationNanos} p50_ns={percentile sorted 50} p99_ns={percentile sorted 99}"

def backpressureRow (offered iterations warmup : Nat) (samples : Array Nat)
    (durationNanos : Nat) : String :=
  let sorted := samples.qsort (fun a b => a < b)
  let requests := iterations * offered
  s!"cfbench backpressure mode=h1-concurrency max_connections=1 offered={offered} workers=1 iterations={iterations} warmup={warmup} requests={requests} req_s={formatRate requests durationNanos} p50_ns={percentile sorted 50} p99_ns={percentile sorted 99}"

def h1maxRow (maxConnectionsLabel defaultLabel : String) (offered iterations warmup : Nat)
    (samples : Array Nat) (durationNanos : Nat) : String :=
  let sorted := samples.qsort (fun a b => a < b)
  let requests := iterations * offered
  s!"cfbench h1max mode=h1-single-pinned-buffered max_connections={maxConnectionsLabel} default={defaultLabel} offered={offered} workers=1 iterations={iterations} warmup={warmup} requests={requests} req_s={formatRate requests durationNanos} p50_ns={percentile sorted 50} p99_ns={percentile sorted 99}"

structure Options where
  arm : String := ""
  port : Nat := 0
  workers : Nat := 1
  concurrency : Nat := 1
  maxConnections : String := "1"

def usage : String :=
  "usage: Driver.lean --arm <handshake|stream|backpressure|h1max> --port <n> [--workers <n>] [--concurrency <n>] [--max-connections <default|n>]"

private def parseNatural (flag value : String) : IO Nat := do
  match value.toNat? with
  | some n => pure n
  | none => throw (IO.userError s!"{flag} expects a natural number, got {reprStr value}")

private def parseArgsAux (args : List String) (options : Options) : IO Options := do
  match args with
  | [] => pure options
  | "--arm" :: value :: rest =>
      parseArgsAux rest { options with arm := value }
  | "--port" :: value :: rest => do
      let port ← parseNatural "--port" value
      parseArgsAux rest { options with port := port }
  | "--workers" :: value :: rest => do
      let workers ← parseNatural "--workers" value
      parseArgsAux rest { options with workers := workers }
  | "--concurrency" :: value :: rest => do
      let concurrency ← parseNatural "--concurrency" value
      parseArgsAux rest { options with concurrency := concurrency }
  | "--max-connections" :: value :: rest =>
      parseArgsAux rest { options with maxConnections := value }
  | arg :: _ =>
      throw (IO.userError s!"unexpected argument {reprStr arg}\n{usage}")

def parseArgs (args : List String) : IO Options := do
  let options ← parseArgsAux args {}
  if options.arm.isEmpty then
    throw (IO.userError s!"--arm is required\n{usage}")
  if options.port == 0 || options.port > 65535 then
    throw (IO.userError s!"--port expects a port in 1..65535, got {options.port}")
  if options.workers == 0 then
    throw (IO.userError "--workers expects a positive integer")
  if options.concurrency == 0 then
    throw (IO.userError "--concurrency expects a positive integer")
  pure options

def printOutcome (outcome : Except String String) : IO UInt32 := do
  match outcome with
  | .ok line =>
      IO.println line
      (← IO.getStdout).flush
      pure 0
  | .error detail =>
      IO.eprintln s!"client-facade-bench driver: {detail}"
      pure 1

def runMain (options : Options) : IO UInt32 := do
  match options.arm with
  | "handshake" =>
      printOutcome (← runHandshake options.port options.workers)
  | "stream" =>
      let config : TransportLeanin.Client.Config :=
        { connection := { protocol := .negotiate }, maxConnections := 1 }
      match ← runBatches config options.port options.concurrency batchWarmup batchIterations "stream" with
      | .error detail => printOutcome (.error detail)
      | .ok (samples, durationNanos) =>
          printOutcome (.ok (streamRow options.concurrency batchIterations batchWarmup
            samples durationNanos))
  | "backpressure" =>
      let config : TransportLeanin.Client.Config :=
        { connection := { protocol := .http1 }
          maxConnections := 1
          pendingLimit := options.concurrency * 2 }
      match ← runBatches config options.port options.concurrency batchWarmup batchIterations
          "backpressure" with
      | .error detail => printOutcome (.error detail)
      | .ok (samples, durationNanos) =>
          printOutcome (.ok (backpressureRow options.concurrency batchIterations batchWarmup
            samples durationNanos))
  | "h1max" =>
      let (config, label, defLabel) ←
        match options.maxConnections with
        | "default" =>
            pure (({ connection := { protocol := .http1 } } : TransportLeanin.Client.Config),
              "default", "true")
        | text =>
            match text.toNat? with
            | some m =>
                if m > 0 then
                  pure (({ connection := { protocol := .http1 }, maxConnections := m } :
                    TransportLeanin.Client.Config), toString m, "false")
                else
                  throw (IO.userError "--max-connections expects default or a positive integer")
            | none =>
                throw (IO.userError "--max-connections expects default or a positive integer")
      match ← runBatches config options.port h1Offered batchWarmup batchIterations "h1max" with
      | .error detail => printOutcome (.error detail)
      | .ok (samples, durationNanos) =>
          printOutcome (.ok (h1maxRow label defLabel h1Offered batchIterations batchWarmup
            samples durationNanos))
  | other =>
      throw (IO.userError s!"unknown arm {reprStr other}\n{usage}")

end ClientFacadeBenchDriver

def main (args : List String) : IO UInt32 := do
  try
    let options ← ClientFacadeBenchDriver.parseArgs args
    ClientFacadeBenchDriver.runMain options
  catch error =>
    IO.eprintln s!"client-facade-bench driver: {error}"
    pure 1
LEAN_DRIVER_EOF

# ---------------------------------------------------------------------------
# Server lifecycle and per-arm run.
# ---------------------------------------------------------------------------
loadavg_three() {
  awk '{ printf "%s,%s,%s\n", $1, $2, $3 }' /proc/loadavg 2>/dev/null
}

wait_for_port() {
  local pid="$1" capture="$2" i=0 port=""
  local max_ticks=$((port_wait_seconds * 10))
  while [ "$i" -lt "$max_ticks" ]; do
    kill -0 "$pid" 2>/dev/null || return 1
    port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$capture" 2>/dev/null | head -n 1)"
    if [ -n "$port" ]; then
      printf '%s\n' "$port"
      return 0
    fi
    i=$((i + 1))
    sleep 0.1
  done
  return 1
}

wait_for_exit() {
  local pid="$1" i=0
  local max_ticks=$((exit_wait_seconds * 10))
  while [ "$i" -lt "$max_ticks" ] && kill -0 "$pid" 2>/dev/null; do
    i=$((i + 1))
    sleep 0.1
  done
  if kill -0 "$pid" 2>/dev/null; then
    return 1
  fi
  return 0
}

run_arm() {
  local label="$1" mode="$2"
  shift 2
  local row_file="$driver_dir/$label.row"
  local err_file="$driver_dir/$label.driver.err"
  local log_file="$driver_dir/$label.server.log"
  local fifo="$driver_dir/$label.fifo"
  local port detail port_count line_count driver_rc server_rc

  mkfifo "$fifo" || fail "arm $label: mkfifo failed for $fifo"
  "$server_bin" --mode "$mode" --workers 1 <"$fifo" >"$log_file" 2>&1 &
  server_pid=$!
  exec 3>"$fifo" || fail "arm $label: could not open FIFO writer"
  server_fd_open=1

  if ! port="$(wait_for_port "$server_pid" "$log_file")" || [ -z "$port" ]; then
    detail="$(tail -n 5 "$log_file" 2>/dev/null | tr '\n' ' ')"
    fail "arm $label: no PORT line within ${port_wait_seconds}s (server output: ${detail:-empty})"
  fi
  port_count="$(grep -c '^PORT [0-9]\{1,5\}$' "$log_file" 2>/dev/null || true)"
  if [ "$port_count" -ne 1 ]; then
    fail "arm $label: expected exactly one PORT line, got $port_count"
  fi

  (cd packages/transport-leanin && timeout --kill-after=5s "${driver_timeout_seconds}s" \
    lake env lean \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_common.so \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_mpsc.so \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_spsc.so \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libsync_core.so \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
    --run .lake/build/client-facade-bench/Driver.lean --port "$port" "$@") \
    >"$row_file" 2>"$err_file"
  driver_rc=$?
  if [ "$driver_rc" -ne 0 ]; then
    detail="$(tail -n 10 "$err_file" 2>/dev/null | tr '\n' ' ')"
    out_detail="$(grep -E 'error:' "$row_file" 2>/dev/null | head -n 20 | tr '\n' ' ')"
    fail "arm $label: driver exited $driver_rc against port $port: stderr=${detail:-empty} errors=${out_detail:-none}"
  fi

  line_count="$(wc -l <"$row_file" | tr -d ' ')"
  if [ "$line_count" -ne 1 ]; then
    detail="$(head -n 20 "$row_file" 2>/dev/null | tr '\n' ' ')"
    fail "arm $label: driver emitted $line_count stdout lines, expected exactly 1 row: $detail"
  fi
  if ! grep -q '^cfbench ' "$row_file"; then
    fail "arm $label: driver stdout is not a cfbench row: $(head -n 1 "$row_file")"
  fi

  exec 3>&-
  server_fd_open=0
  if ! wait_for_exit "$server_pid"; then
    fail "arm $label: server did not exit within ${exit_wait_seconds}s after stdin EOF"
  fi
  wait "$server_pid" 2>/dev/null
  server_rc=$?
  server_pid=""
  if [ "$server_rc" -ne 0 ]; then
    detail="$(tail -n 5 "$log_file" 2>/dev/null | tr '\n' ' ')"
    fail "arm $label: server exited $server_rc after stdin EOF: ${detail:-empty}"
  fi
  rm -f "$fifo"
  row_files+=("$row_file")
  printf 'PASS arm %s\n' "$label"
}

check_legacy_mode_alias() {
  local legacy_mode="$1" canonical_mode="$2"
  local fifo="$driver_dir/legacy-$legacy_mode.fifo"
  local log="$driver_dir/legacy-$legacy_mode.server.log"
  local port rc
  mkfifo "$fifo" || fail "legacy-alias $legacy_mode: mkfifo failed"
  "$server_bin" --mode "$legacy_mode" --workers 1 <"$fifo" >"$log" 2>&1 &
  server_pid=$!
  exec 3>"$fifo" || fail "legacy-alias $legacy_mode: could not open FIFO writer"
  server_fd_open=1
  if ! port="$(wait_for_port "$server_pid" "$log")" || [ -z "$port" ]; then
    fail "legacy-alias $legacy_mode: no PORT line within ${port_wait_seconds}s"
  fi
  exec 3>&-
  server_fd_open=0
  if ! wait_for_exit "$server_pid"; then
    fail "legacy-alias $legacy_mode: server did not exit within ${exit_wait_seconds}s after stdin EOF"
  fi
  wait "$server_pid" 2>/dev/null
  rc=$?
  server_pid=""
  if [ "$rc" -ne 0 ]; then
    fail "legacy-alias $legacy_mode: server exited $rc after stdin EOF"
  fi
  if ! grep -q "^serve-carrier mode=$canonical_mode " "$log" ||
    grep -q "^serve-carrier mode=$legacy_mode " "$log"; then
    fail "legacy-alias $legacy_mode: did not emit canonical serve-carrier mode=$canonical_mode"
  fi
  rm -f "$fifo"
  printf 'PASS legacy-alias %s -> %s\n' "$legacy_mode" "$canonical_mode"
}

timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)" || fail "date -u failed"
load_before="$(loadavg_three)"
if ! [[ "$load_before" =~ ^[0-9]+(\.[0-9]+)?(,[0-9]+(\.[0-9]+)?){2}$ ]]; then
  fail "/proc/loadavg before the arms is not three nonnegative decimals: '$load_before'"
fi

check_legacy_mode_alias "h2-serve" "h2-carrier-group-pinned-streaming"
check_legacy_mode_alias "h1-shared" "h1-single-pinned-buffered"

run_arm "handshake-1" "h2-carrier-group-pinned-streaming" --arm handshake --workers 1
run_arm "handshake-2" "h2-carrier-group-pinned-streaming" --arm handshake --workers 2
run_arm "handshake-4" "h2-carrier-group-pinned-streaming" --arm handshake --workers 4
run_arm "stream-1" "h2-carrier-group-pinned-streaming" --arm stream --concurrency 1
run_arm "stream-8" "h2-carrier-group-pinned-streaming" --arm stream --concurrency 8
run_arm "stream-32" "h2-carrier-group-pinned-streaming" --arm stream --concurrency 32
run_arm "backpressure-8" "h1-single-pinned-buffered" --arm backpressure --concurrency 8
run_arm "h1max-default" "h1-single-pinned-buffered" --arm h1max --max-connections default --concurrency 8
run_arm "h1max-1" "h1-single-pinned-buffered" --arm h1max --max-connections 1 --concurrency 8
run_arm "h1max-2" "h1-single-pinned-buffered" --arm h1max --max-connections 2 --concurrency 8
run_arm "h1max-4" "h1-single-pinned-buffered" --arm h1max --max-connections 4 --concurrency 8

load_after="$(loadavg_three)"
if ! [[ "$load_after" =~ ^[0-9]+(\.[0-9]+)?(,[0-9]+(\.[0-9]+)?){2}$ ]]; then
  fail "/proc/loadavg after the arms is not three nonnegative decimals: '$load_after'"
fi

host="$(hostname 2>/dev/null || true)"
[ -n "$host" ] || host="$(uname -n 2>/dev/null || true)"
[ -n "$host" ] || fail "hostname unavailable"
kernel="$(uname -r 2>/dev/null)" || fail "uname -r failed"
arch="$(uname -m 2>/dev/null)" || fail "uname -m failed"
nproc_value="$(nproc 2>/dev/null)" || fail "nproc failed"
if ! [[ "$nproc_value" =~ ^[1-9][0-9]*$ ]]; then
  fail "nproc is not a positive integer: '$nproc_value'"
fi
cpu="$(lscpu 2>/dev/null | sed -n 's/^Model name:[[:space:]]*//p' | head -n 1)"
[ -n "$cpu" ] || cpu="unknown"
governor="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || true)"
[ -n "$governor" ] || governor="unknown"
lean_version="$(lean --version 2>&1 | head -n 1)"
[ -n "$lean_version" ] || fail "lean --version produced no output"
lean_commit="$(lean --version 2>&1 | sed -n 's/.*commit \([0-9a-f]\{7,40\}\).*/\1/p' | head -n 1)"
[ -n "$lean_commit" ] || lean_commit="unknown"
git_head="$(git rev-parse HEAD 2>/dev/null)" || fail "git rev-parse HEAD failed"
if ! [[ "$git_head" =~ ^[0-9a-f]{40}$ ]]; then
  fail "git HEAD is not 40 lowercase hex digits: '$git_head'"
fi
leanin_pin="$(sed -n 's/.*require leanin from git ".*"@"\([^"]*\)".*/\1/p' \
  packages/transport-leanin/lakefile.lean | head -n 1)"
[ -n "$leanin_pin" ] || fail "could not read the leanin pin from packages/transport-leanin/lakefile.lean"

meta_lines=(
  "cfbench-meta timestamp=$timestamp"
  "cfbench-meta host=$host"
  "cfbench-meta kernel=$kernel"
  "cfbench-meta arch=$arch"
  "cfbench-meta nproc=$nproc_value"
  "cfbench-meta cpu=$cpu"
  "cfbench-meta governor=$governor"
  "cfbench-meta lean_version=$lean_version"
  "cfbench-meta lean_commit=$lean_commit"
  "cfbench-meta git_head=$git_head"
  "cfbench-meta leanin_pin=$leanin_pin"
  "cfbench-meta pinning=none"
  "cfbench-meta load_before=$load_before"
  "cfbench-meta load_after=$load_after"
  "cfbench-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance"
)

live_file="$driver_dir/live.out"
: >"$live_file" || fail "could not create $live_file"
for meta_line in "${meta_lines[@]}"; do
  printf '%s\n' "$meta_line" >>"$live_file" || fail "could not write meta line"
done
for row_file in "${row_files[@]}"; do
  cat "$row_file" >>"$live_file" || fail "could not append row from $row_file"
done

validate_file "$live_file" live-output || exit 1
printf 'PASS validate live-output\n'
cat "$live_file" || fail "could not print live output"
printf 'PASS complete\n'

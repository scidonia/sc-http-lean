#!/usr/bin/env bash
# Contract: the streaming proxy fixture bench runs four protocol cells against the Node loopback
# SSE upstream and emits keyed `proxy-streaming-bench scenario=proxy-streaming-fixture ...` rows in
# declared cell order followed by one summary row.
#
# Actor: a caller running bench/contracts/proxy-streaming-shape.sh from the repository root inside
# the dev shell; the contract invokes bench/scripts/run-proxy-streaming.sh with --out <tmp> under a
# bounded timeout, and the runner starts the Node loopback SSE upstream and the native bench driver.
# Boundary: the runner's exit status within the bounded wait, its stdout/stderr, the --out log copy
# at <out_dir>/proxy-streaming.log, and the contract's own synthetic control logs; nothing inside
# the proxy fixture, client, upstream Node process, or driver is reached.
# Outcome: the contract exits 0 iff its parser self-controls pass before any executable output is
# inspected, the runner exits 0 within 180s, exactly five lines appear in fixed cell order
# h1_to_h1, h1_to_h2, h2_to_h1, h2_to_h2 plus the summary with the exact key tuple/order and fixed
# fields (scenario=proxy-streaming-fixture kind=fixture streams=8 tokens_per_stream=4 concurrency=4
# concurrent_streams=4 source_pulls=32 status=ok), the seven measured fields are present as
# non-negative numeric values without asserting their values, the summary reports 4/4/0, and the
# stdout and --out log are byte-identical. Fixture/bench shape only; no library route or policy is
# inspected.
# Run from the repository root inside the dev shell.
set -u

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-proxy-streaming-shape.XXXXXX")" || {
  printf 'FAIL setup: could not create a temporary directory\n' >&2
  exit 1
}
trap 'rm -rf "$work_dir"' EXIT

validate_log() {
  # $1 = log path, $2 = label.
  local log="$1" label="$2"
  local -a lines=()
  local line count i
  local num_re='([0-9]+([.][0-9]+)?)'
  local cells=(h1_to_h1 h1_to_h2 h2_to_h1 h2_to_h2)
  if [ ! -f "$log" ]; then
    printf 'FAIL contract: %s log missing\n' "$label" >&2
    return 1
  fi
  while IFS= read -r line || [ -n "$line" ]; do
    lines+=("$line")
  done <"$log"
  count="${#lines[@]}"
  if [ "$count" -ne 5 ]; then
    printf 'FAIL contract: %s line count %d expected exactly 5\n' "$label" "$count" >&2
    return 1
  fi
  for i in 0 1 2 3 4; do
    if [[ ${lines[$i]} == *"status=fail"* ]]; then
      printf 'FAIL contract: %s status=fail at line %d\n' "$label" "$((i + 1))" >&2
      return 1
    fi
  done
  for i in 0 1 2 3; do
    local cell="${cells[$i]}"
    local proto="${cell%%_to_*}"
    local upstream="${cell##*_to_}"
    local re="^proxy-streaming-bench scenario=proxy-streaming-fixture kind=fixture cell=${cell} downstream=${proto} upstream=${upstream} streams=8 tokens_per_stream=4 concurrency=4 status=ok token_p50_ms=${num_re} token_p99_ms=${num_re} ttfb_ms=${num_re} streams_per_sec=${num_re} concurrent_streams=4 rss_kb=([0-9]+) source_pulls=32 client_cpu_s=${num_re} server_cpu_s=${num_re}\$"
    if ! [[ ${lines[$i]} =~ $re ]]; then
      printf 'FAIL contract: %s row %d mismatch: %s\n' "$label" "$((i + 1))" "${lines[$i]}" >&2
      return 1
    fi
  done
  local summary_re='^proxy-streaming-bench summary scenarios=4 ok=4 fail=0$'
  if ! [[ ${lines[4]} =~ $summary_re ]]; then
    printf 'FAIL contract: %s row 5 mismatch (summary): %s\n' "$label" "${lines[4]}" >&2
    return 1
  fi
  return 0
}

check_out_identity() {
  # $1 = stdout log path, $2 = --out log path, $3 = label.
  local stdout_log="$1" out_log="$2" label="$3"
  if [ ! -s "$out_log" ]; then
    printf 'FAIL contract: %s --out log missing or empty\n' "$label" >&2
    return 1
  fi
  if ! cmp -s "$stdout_log" "$out_log"; then
    printf 'FAIL contract: %s --out log mismatch with stdout\n' "$label" >&2
    return 1
  fi
  return 0
}

write_positive_control() {
  cat >"$1" <<'EOF'
proxy-streaming-bench scenario=proxy-streaming-fixture kind=fixture cell=h1_to_h1 downstream=h1 upstream=h1 streams=8 tokens_per_stream=4 concurrency=4 status=ok token_p50_ms=12.345 token_p99_ms=23.456 ttfb_ms=0.789 streams_per_sec=101.234 concurrent_streams=4 rss_kb=4096 source_pulls=32 client_cpu_s=0.123 server_cpu_s=0.456
proxy-streaming-bench scenario=proxy-streaming-fixture kind=fixture cell=h1_to_h2 downstream=h1 upstream=h2 streams=8 tokens_per_stream=4 concurrency=4 status=ok token_p50_ms=11.111 token_p99_ms=22.222 ttfb_ms=1.111 streams_per_sec=102.222 concurrent_streams=4 rss_kb=4196 source_pulls=32 client_cpu_s=0.222 server_cpu_s=0.555
proxy-streaming-bench scenario=proxy-streaming-fixture kind=fixture cell=h2_to_h1 downstream=h2 upstream=h1 streams=8 tokens_per_stream=4 concurrency=4 status=ok token_p50_ms=10.999 token_p99_ms=21.999 ttfb_ms=2.222 streams_per_sec=103.333 concurrent_streams=4 rss_kb=4296 source_pulls=32 client_cpu_s=0.333 server_cpu_s=0.666
proxy-streaming-bench scenario=proxy-streaming-fixture kind=fixture cell=h2_to_h2 downstream=h2 upstream=h2 streams=8 tokens_per_stream=4 concurrency=4 status=ok token_p50_ms=9.876 token_p99_ms=19.876 ttfb_ms=3.333 streams_per_sec=104.444 concurrent_streams=4 rss_kb=4396 source_pulls=32 client_cpu_s=0.444 server_cpu_s=0.777
proxy-streaming-bench summary scenarios=4 ok=4 fail=0
EOF
}

expect_rejection() {
  # $1 = control id, $2 = label, $3 = log path, $4 = expected diagnostic substring.
  local id="$1" label="$2" log="$3" expected="$4" output
  if output="$(validate_log "$log" "$label" 2>&1)"; then
    printf 'FAIL self-control %s: mutated log was accepted (expected rejection naming %s)\n' \
      "$id" "$expected" >&2
    return 1
  fi
  if [[ "$output" != *"$expected"* ]]; then
    printf 'FAIL self-control %s: rejection diagnostic %s did not name %s\n' \
      "$id" "$output" "$expected" >&2
    return 1
  fi
  printf 'PASS self-control: negative control %s rejected (%s)\n' "$id" "$expected"
  return 0
}

expect_pair_rejection() {
  # $1 = control id, $2 = label, $3 = stdout path, $4 = out path, $5 = expected substring.
  local id="$1" label="$2" stdout_log="$3" out_log="$4" expected="$5" output
  if output="$(check_out_identity "$stdout_log" "$out_log" "$label" 2>&1)"; then
    printf 'FAIL self-control %s: mismatched --out log was accepted\n' "$id" >&2
    return 1
  fi
  if [[ "$output" != *"$expected"* ]]; then
    printf 'FAIL self-control %s: rejection diagnostic %s did not name %s\n' \
      "$id" "$output" "$expected" >&2
    return 1
  fi
  printf 'PASS self-control: negative control %s rejected (%s)\n' "$id" "$expected"
  return 0
}

# Phase: parser self-controls, before any executable output is inspected.
controls_dir="$work_dir/controls"
mkdir -p "$controls_dir" || {
  printf 'FAIL setup: could not create the controls directory\n' >&2
  exit 1
}
positive="$controls_dir/positive.log"
write_positive_control "$positive"

if ! validate_log "$positive" control; then
  printf 'FAIL self-control: positive control was rejected by log parser\n' >&2
  exit 1
fi
printf 'PASS self-control: positive control accepted by log parser\n'

# Positive control with different measured values proves no timing/RSS/CPU assertion.
different="$controls_dir/positive-different-values.log"
cat >"$different" <<'EOF'
proxy-streaming-bench scenario=proxy-streaming-fixture kind=fixture cell=h1_to_h1 downstream=h1 upstream=h1 streams=8 tokens_per_stream=4 concurrency=4 status=ok token_p50_ms=999.999 token_p99_ms=1000.001 ttfb_ms=88.888 streams_per_sec=0.001 concurrent_streams=4 rss_kb=1 source_pulls=32 client_cpu_s=77.777 server_cpu_s=66.666
proxy-streaming-bench scenario=proxy-streaming-fixture kind=fixture cell=h1_to_h2 downstream=h1 upstream=h2 streams=8 tokens_per_stream=4 concurrency=4 status=ok token_p50_ms=987.654 token_p99_ms=987.655 ttfb_ms=77.777 streams_per_sec=0.002 concurrent_streams=4 rss_kb=2 source_pulls=32 client_cpu_s=55.555 server_cpu_s=44.444
proxy-streaming-bench scenario=proxy-streaming-fixture kind=fixture cell=h2_to_h1 downstream=h2 upstream=h1 streams=8 tokens_per_stream=4 concurrency=4 status=ok token_p50_ms=876.543 token_p99_ms=876.544 ttfb_ms=66.666 streams_per_sec=0.003 concurrent_streams=4 rss_kb=3 source_pulls=32 client_cpu_s=33.333 server_cpu_s=22.222
proxy-streaming-bench scenario=proxy-streaming-fixture kind=fixture cell=h2_to_h2 downstream=h2 upstream=h2 streams=8 tokens_per_stream=4 concurrency=4 status=ok token_p50_ms=765.432 token_p99_ms=765.433 ttfb_ms=55.555 streams_per_sec=0.004 concurrent_streams=4 rss_kb=4 source_pulls=32 client_cpu_s=11.111 server_cpu_s=1.111
proxy-streaming-bench summary scenarios=4 ok=4 fail=0
EOF
if ! validate_log "$different" control; then
  printf 'FAIL self-control: positive control with different measured values was rejected\n' >&2
  exit 1
fi
printf 'PASS self-control: positive control with different measured values accepted\n'

neg="$controls_dir/control-01.log"
sed '1d' "$positive" >"$neg"
expect_rejection 01 log "$neg" "line count" || exit 1

neg="$controls_dir/control-02.log"
{
  cat "$positive"
  printf 'proxy-streaming-bench detail cell=h1_to_h1 detail=extra\n'
} >"$neg"
expect_rejection 02 log "$neg" "line count" || exit 1

neg="$controls_dir/control-03.log"
sed -e '3s/.*/proxy-streaming-bench scenario=proxy-streaming-fixture kind=fixture cell=h1_to_h2 downstream=h1 upstream=h2 streams=8 tokens_per_stream=4 concurrency=4 status=ok token_p50_ms=11.111 token_p99_ms=22.222 ttfb_ms=1.111 streams_per_sec=102.222 concurrent_streams=4 rss_kb=4196 source_pulls=32 client_cpu_s=0.222 server_cpu_s=0.555/' \
  "$positive" >"$neg"
expect_rejection 03 log "$neg" "row 3" || exit 1

neg="$controls_dir/control-04.log"
{
  sed -n '3p' "$positive"
  sed -n '1p' "$positive"
  sed -n '2p' "$positive"
  sed -n '4p' "$positive"
  sed -n '5p' "$positive"
} >"$neg"
expect_rejection 04 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-05.log"
sed '1s/kind=fixture/kind=baseline/' "$positive" >"$neg"
expect_rejection 05 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-06.log"
sed '1s/cell=h1_to_h1/cell=h1_to_h2/' "$positive" >"$neg"
expect_rejection 06 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-07.log"
sed '1s/downstream=h1/downstream=h2/' "$positive" >"$neg"
expect_rejection 07 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-08.log"
sed '1s/upstream=h1/upstream=h2/' "$positive" >"$neg"
expect_rejection 08 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-09.log"
sed '1s/streams=8/streams=7/' "$positive" >"$neg"
expect_rejection 09 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-10.log"
sed '1s/tokens_per_stream=4/tokens_per_stream=3/' "$positive" >"$neg"
expect_rejection 10 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-11.log"
sed '1s/concurrency=4/concurrency=3/' "$positive" >"$neg"
expect_rejection 11 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-12.log"
sed '1s/concurrent_streams=4/concurrent_streams=3/' "$positive" >"$neg"
expect_rejection 12 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-13.log"
sed '1s/source_pulls=32/source_pulls=31/' "$positive" >"$neg"
expect_rejection 13 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-14.log"
sed '1s/status=ok/status=fail/' "$positive" >"$neg"
expect_rejection 14 log "$neg" "status=fail" || exit 1

neg="$controls_dir/control-15.log"
sed '5s/scenarios=4/scenarios=3/' "$positive" >"$neg"
expect_rejection 15 log "$neg" "row 5" || exit 1

neg="$controls_dir/control-16.log"
sed '5s/ok=4/ok=3/' "$positive" >"$neg"
expect_rejection 16 log "$neg" "row 5" || exit 1

neg="$controls_dir/control-17.log"
sed '5s/fail=0/fail=1/' "$positive" >"$neg"
expect_rejection 17 log "$neg" "row 5" || exit 1

neg="$controls_dir/control-18.log"
sed '1s/ token_p50_ms=12.345 token_p99_ms=23.456/ token_p99_ms=23.456 token_p50_ms=12.345/' \
  "$positive" >"$neg"
expect_rejection 18 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-19.log"
sed '1s/ streams=8 tokens_per_stream=4/ tokens_per_stream=4/' "$positive" >"$neg"
expect_rejection 19 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-20.log"
sed '1s/token_p50_ms=12.345/token_p50_ms=fast/' "$positive" >"$neg"
expect_rejection 20 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-21.log"
sed '1s/token_p99_ms=23.456/token_p99_ms=-1.000/' "$positive" >"$neg"
expect_rejection 21 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-22.log"
sed '1s/rss_kb=4096/rss_kb=abc/' "$positive" >"$neg"
expect_rejection 22 log "$neg" "row 1" || exit 1

neg="$controls_dir/control-23.log"
sed '1s/server_cpu_s=0.456/server_cpu_s=/' "$positive" >"$neg"
expect_rejection 23 log "$neg" "row 1" || exit 1

printf 'PASS self-control: 23 negative controls rejected with named diagnostics\n'

mismatch_out="$controls_dir/positive-mismatched-out.log"
sed '1s/token_p50_ms=12.345/token_p50_ms=12.346/' "$positive" >"$mismatch_out"
expect_pair_rejection 24 log "$positive" "$mismatch_out" "mismatch" || exit 1
printf 'PASS self-control: stdout/--out mismatch rejected with named diagnostic\n'

# Phase: bounded runner execution with stdout/stderr split and --out capture.
driver_log="$work_dir/stdout.log"
driver_err="$work_dir/stderr.log"
out_dir="$work_dir/out"
driver_rc=0
timeout --kill-after=1s 180s \
  bash bench/scripts/run-proxy-streaming.sh --out "$out_dir" \
  >"$driver_log" 2>"$driver_err" || driver_rc=$?
if [ "$driver_rc" -ne 0 ]; then
  printf 'FAIL runner: exit %d within the 180s bound\n' "$driver_rc" >&2
  sed -n '1,80p' "$driver_err" >&2
  exit 1
fi
printf 'PASS runner: exit 0 within the 180s bound\n'

fail=0
if validate_log "$driver_log" stdout; then
  printf 'PASS output: 5 lines match the four-cell and summary shape\n'
else
  fail=1
fi

out_log="$out_dir/proxy-streaming.log"
if check_out_identity "$driver_log" "$out_log" output; then
  printf 'PASS output: stdout and --out log are byte-identical\n'
else
  fail=1
fi

if grep -q 'status=fail' "$driver_log"; then
  printf 'FAIL output: status=fail present in bench rows\n' >&2
  fail=1
fi

exit "$fail"

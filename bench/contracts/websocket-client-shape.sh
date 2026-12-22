#!/usr/bin/env bash
# Contract: the WebSocket client shape bench runs six loopback scenarios against the
# `nats-shape-peer` fixture and emits keyed `wsclient-bench scenario=...` rows in declared order
# followed by one summary row.
#
# Actor: a caller running bench/contracts/websocket-client-shape.sh from the repository root
# inside the dev shell; the contract invokes bench/scripts/run-websocket-client-bench.sh with
# --out <tmp> under a bounded timeout, and the driver starts one fixture peer per scenario on
# loopback 127.0.0.1.
# Boundary: the runner's exit status within the bounded wait, its stdout, and the --out copy at
# <out_dir>/websocket-client.log; nothing inside the client, carrier, or fixture peer is reached.
# Outcome: the contract exits 0 iff its parser self-controls pass before any executable output is
# inspected, the runner exits 0 within 120s, the six scenario rows appear exactly once in declared
# order with exact key tuples and fixed counts/flags (subscriptions=16 messages=128 writers=4
# frames=128, batch_messages=48, ping_pong=ok, peer_close_full=ok, stop_before_close=ok), the
# summary row reports 6/6/0, and the stdout and --out log are byte-identical. Measured batch counts
# are bounded only by their construction; absolute timings are never asserted.
# Run from the repository root inside the dev shell.
set -u

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-websocket-client-shape.XXXXXX")" || {
  printf 'FAIL setup: could not create a temporary directory\n' >&2
  exit 1
}
trap 'rm -rf "$work_dir"' EXIT

validate_log() {
  # $1 = log path, $2 = label.
  local log="$1" label="$2"
  local -a lines=()
  local line count i
  if [ ! -f "$log" ]; then
    printf 'FAIL contract: %s log missing\n' "$label" >&2
    return 1
  fi
  while IFS= read -r line || [ -n "$line" ]; do
    lines+=("$line")
  done <"$log"
  count="${#lines[@]}"
  if [ "$count" -ne 7 ]; then
    printf 'FAIL contract: %s line count %d expected exactly 7\n' "$label" "$count" >&2
    return 1
  fi
  for i in 0 1 2 3 4 5 6; do
    if [[ ${lines[$i]} == *"status=fail"* ]]; then
      printf 'FAIL contract: %s status=fail at line %d\n' "$label" "$((i + 1))" >&2
      return 1
    fi
  done
  # shellcheck disable=SC2016 # fixed program constants, not shell expressions
  local nats_re='^wsclient-bench scenario=nats-shape status=ok subscriptions=16 messages=128 writers=4 frames=128 batches=([0-9]+) max_batch=([0-9]+) backpressure_full=([0-9]+) offers_parked=([0-9]+) flush_ordering=ok slice_batch=ok closed=ok$'
  # shellcheck disable=SC2016
  local coalesced_re='^wsclient-bench scenario=coalesced-batch-slice status=ok batch_messages=48 batches=([0-9]+) cap_leftover=ok slice_view=ok ping_pong=ok closed=ok$'
  # shellcheck disable=SC2016
  local keepalive_re='^wsclient-bench scenario=keepalive-pump status=ok ping_pong=ok pump_closed=ok$'
  # shellcheck disable=SC2016
  local closefull_re='^wsclient-bench scenario=peer-close-full status=ok peer_close_full=ok buffered_drain=ok peer_close_code=1008$'
  # shellcheck disable=SC2016
  local stopclose_re='^wsclient-bench scenario=stop-before-close status=ok stop_before_close=ok pump_closed=ok$'
  # shellcheck disable=SC2016
  local timeout_re='^wsclient-bench scenario=close-timeout status=ok close_timeout=ok$'
  # shellcheck disable=SC2016
  local summary_re='^wsclient-bench summary scenarios=6 ok=6 fail=0$'

  if [[ ${lines[0]} =~ $nats_re ]]; then
    local batches="${BASH_REMATCH[1]}" max_batch="${BASH_REMATCH[2]}"
    local full="${BASH_REMATCH[3]}" parked="${BASH_REMATCH[4]}"
    if [ "$batches" -lt 1 ] || [ "$batches" -ge 128 ]; then
      printf 'FAIL contract: %s batches %s outside coalesced range\n' "$label" "$batches" >&2
      return 1
    fi
    if [ "$max_batch" -lt 2 ]; then
      printf 'FAIL contract: %s max_batch %s did not coalesce\n' "$label" "$max_batch" >&2
      return 1
    fi
    if [ "$full" -lt 4 ]; then
      printf 'FAIL contract: %s backpressure_full %s below 4\n' "$label" "$full" >&2
      return 1
    fi
    if [ "$parked" -lt 4 ]; then
      printf 'FAIL contract: %s offers_parked %s below 4\n' "$label" "$parked" >&2
      return 1
    fi
  else
    printf 'FAIL contract: %s row 1 mismatch: %s\n' "$label" "${lines[0]}" >&2
    return 1
  fi
  if [[ ${lines[1]} =~ $coalesced_re ]]; then
    local cbatch="${BASH_REMATCH[1]}"
    if [ "$cbatch" -lt 6 ] || [ "$cbatch" -gt 48 ]; then
      printf 'FAIL contract: %s batches %s outside cap-8 range\n' "$label" "$cbatch" >&2
      return 1
    fi
  else
    printf 'FAIL contract: %s row 2 mismatch: %s\n' "$label" "${lines[1]}" >&2
    return 1
  fi
  if ! [[ ${lines[2]} =~ $keepalive_re ]]; then
    printf 'FAIL contract: %s row 3 mismatch: %s\n' "$label" "${lines[2]}" >&2
    return 1
  fi
  if ! [[ ${lines[3]} =~ $closefull_re ]]; then
    printf 'FAIL contract: %s row 4 mismatch: %s\n' "$label" "${lines[3]}" >&2
    return 1
  fi
  if ! [[ ${lines[4]} =~ $stopclose_re ]]; then
    printf 'FAIL contract: %s row 5 mismatch: %s\n' "$label" "${lines[4]}" >&2
    return 1
  fi
  if ! [[ ${lines[5]} =~ $timeout_re ]]; then
    printf 'FAIL contract: %s row 6 mismatch: %s\n' "$label" "${lines[5]}" >&2
    return 1
  fi
  if ! [[ ${lines[6]} =~ $summary_re ]]; then
    printf 'FAIL contract: %s row 7 mismatch: %s\n' "$label" "${lines[6]}" >&2
    return 1
  fi
  return 0
}

write_positive_control() {
  local path="$1"
  {
    printf 'wsclient-bench scenario=nats-shape status=ok subscriptions=16 messages=128 writers=4 frames=128 batches=32 max_batch=4 backpressure_full=31 offers_parked=31 flush_ordering=ok slice_batch=ok closed=ok\n'
    printf 'wsclient-bench scenario=coalesced-batch-slice status=ok batch_messages=48 batches=6 cap_leftover=ok slice_view=ok ping_pong=ok closed=ok\n'
    printf 'wsclient-bench scenario=keepalive-pump status=ok ping_pong=ok pump_closed=ok\n'
    printf 'wsclient-bench scenario=peer-close-full status=ok peer_close_full=ok buffered_drain=ok peer_close_code=1008\n'
    printf 'wsclient-bench scenario=stop-before-close status=ok stop_before_close=ok pump_closed=ok\n'
    printf 'wsclient-bench scenario=close-timeout status=ok close_timeout=ok\n'
    printf 'wsclient-bench summary scenarios=6 ok=6 fail=0\n'
  } >"$path"
}

expect_rejection() {
  # $1 = control id, $2 = detector, $3 = log path, $4 = expected token.
  local control_id="$1" detector="$2" log="$3" token="$4"
  local err_file="$work_dir/control-${control_id}.err"
  local rc=0
  case "$detector" in
  log) validate_log "$log" "control-${control_id}" 2>"$err_file" || rc=$? ;;
  *)
    printf 'FAIL self-control: unknown detector %s for control %s\n' "$detector" "$control_id" >&2
    exit 1
    ;;
  esac
  if [ "$rc" -eq 0 ]; then
    printf 'FAIL self-control: control %s passed detector %s, expected rejection\n' \
      "$control_id" "$detector" >&2
    cat "$err_file" >&2
    exit 1
  fi
  if ! grep -Fq -- "$token" "$err_file"; then
    printf 'FAIL self-control: control %s rejected by %s without expected token %s\n' \
      "$control_id" "$detector" "$token" >&2
    cat "$err_file" >&2
    exit 1
  fi
}

# Phase: parser self-controls, before any executable output is inspected.
controls_dir="$work_dir/controls"
mkdir -p "$controls_dir" || {
  printf 'FAIL setup: could not create the control directory\n' >&2
  exit 1
}
positive="$controls_dir/positive.log"
write_positive_control "$positive"

if ! validate_log "$positive" control; then
  printf 'FAIL self-control: positive control rejected by log parser\n' >&2
  exit 1
fi
printf 'PASS self-control: positive control accepted by log parser\n'

neg="$controls_dir/control-01.log"
sed '1d' "$positive" >"$neg"
expect_rejection 01 log "$neg" "line count"

neg="$controls_dir/control-02.log"
{
  sed -n '1,2p' "$positive"
  sed -n '4p' "$positive"
  sed -n '3p' "$positive"
  sed -n '5,7p' "$positive"
} >"$neg"
expect_rejection 02 log "$neg" "row 3"

neg="$controls_dir/control-03.log"
sed -e '4d' -e '3p' "$positive" >"$neg"
expect_rejection 03 log "$neg" "row 4"

neg="$controls_dir/control-04.log"
sed '1s/status=ok/status=fail/' "$positive" >"$neg"
expect_rejection 04 log "$neg" "status=fail"

neg="$controls_dir/control-05.log"
sed '1s/ closed=ok//' "$positive" >"$neg"
expect_rejection 05 log "$neg" "row 1"

neg="$controls_dir/control-06.log"
sed '1s/messages=128/messages=127/' "$positive" >"$neg"
expect_rejection 06 log "$neg" "row 1"

neg="$controls_dir/control-07.log"
sed '2s/slice_view=ok/slice_view=no/' "$positive" >"$neg"
expect_rejection 07 log "$neg" "row 2"

neg="$controls_dir/control-08.log"
{
  cat "$positive"
  printf 'wsclient-bench extra line\n'
} >"$neg"
expect_rejection 08 log "$neg" "line count"

neg="$controls_dir/control-09.log"
sed '7s/ok=6 fail=0/ok=5 fail=1/' "$positive" >"$neg"
expect_rejection 09 log "$neg" "row 7"

neg="$controls_dir/control-10.log"
sed '1s/max_batch=4/max_batch=1/' "$positive" >"$neg"
expect_rejection 10 log "$neg" "max_batch"

neg="$controls_dir/control-11.log"
sed '1s/batches=32/batches=999/' "$positive" >"$neg"
expect_rejection 11 log "$neg" "batches"

neg="$controls_dir/control-12.log"
sed '1s/backpressure_full=31/backpressure_full=0/' "$positive" >"$neg"
expect_rejection 12 log "$neg" "backpressure_full"

printf 'PASS self-control: 12 negative controls rejected with named diagnostics\n'

# Phase: bounded runner execution with stdout/stderr split and --out capture.
driver_log="$work_dir/stdout.log"
driver_err="$work_dir/stderr.log"
out_dir="$work_dir/out"
driver_rc=0
timeout --kill-after=1s 120s \
  bash bench/scripts/run-websocket-client-bench.sh --out "$out_dir" \
  >"$driver_log" 2>"$driver_err" || driver_rc=$?
if [ "$driver_rc" -ne 0 ]; then
  if [ "$driver_rc" -eq 124 ] || [ "$driver_rc" -eq 137 ]; then
    printf 'FAIL runner: timed out within the 120s bound (exit %d)\n' "$driver_rc" >&2
  else
    printf 'FAIL runner: exited %d within the 120s bound\n' "$driver_rc" >&2
  fi
  printf -- '--- runner stdout tail ---\n' >&2
  tail -n 20 "$driver_log" >&2 2>/dev/null || true
  printf -- '--- runner stderr tail ---\n' >&2
  tail -n 20 "$driver_err" >&2 2>/dev/null || true
  exit 1
fi
printf 'PASS runner: exit 0 within the 120s bound\n'

fail=0
if validate_log "$driver_log" stdout; then
  printf 'PASS rows: six scenario rows in declared order and summary row exact\n'
else
  fail=1
fi

out_log="$out_dir/websocket-client.log"
if [ ! -s "$out_log" ]; then
  printf 'FAIL out-file: %s missing or empty\n' "$out_log" >&2
  fail=1
elif ! cmp -s "$driver_log" "$out_log"; then
  printf 'FAIL out-file: websocket-client.log differs from stdout\n' >&2
  fail=1
else
  printf 'PASS out-file: websocket-client.log byte-identical to stdout\n'
fi

if grep -q 'status=fail' "$driver_log"; then
  printf 'FAIL rows: status=fail present in output\n' >&2
  fail=1
fi

exit "$fail"

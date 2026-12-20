#!/usr/bin/env bash
# Contract: the outbound dispatcher benchmark runs both arms in alternating
# passes against a loopback peer and reports keyed structure only.
#
# Actor: a caller running bench-dispatcher against a loopback peer started as
# in the serving contract (bench-serving --mode
# h2-carrier-group-pinned-streaming, piped stdin); the
# dispatcher itself connects the pinned session and submits streams from
# non-owner threads.
# Boundary: the dispatcher's stdout (keyed meta and summary lines), its exit
# status, and the peer's exit status after stdin EOF. Nothing inside the
# runtime, the session, or the harness is reached; the peer's stderr is not
# asserted empty (it logs one expected transport-closed line per clean client
# close).
# Outcome: the dispatcher exits 0 within a bounded wait and prints the keyed
# meta lines (timestamp, lean_version, git_head, streams, arms, and the
# workstation-baseline caveat) plus exactly four summary lines —
# baseline 1, worker0-contention 1, baseline 2, worker0-contention 2 — each
# matching `dispatcher <arm> <pass> streams_s=<number> p50=<number+unit>
# p99=<number+unit>`. It also prints exactly five `dispatcher-carrier` rows,
# one per pass including the warmup baseline pass 0, with the exact keys,
# carrier 0 worker_index 0, cadence literal, and each measured row immediately
# before its summary line; a small `--metered` run carries the same rows with
# `metered=true` beside the existing `dispatcher-metrics` lines. Figure and
# snapshot values are deliberately never asserted.
# Run from the repository root.
set -u

fail=0
dispatcher_log="$(mktemp "${TMPDIR:-/tmp}/bench-dispatcher-log.XXXXXX")"
peer_out="$(mktemp "${TMPDIR:-/tmp}/bench-dispatcher-peer.XXXXXX")"
peer_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-dispatcher-peer-in.XXXXXX")"
metered_log="$(mktemp "${TMPDIR:-/tmp}/bench-dispatcher-metered-log.XXXXXX")"
metered_peer_out="$(mktemp "${TMPDIR:-/tmp}/bench-dispatcher-metered-peer.XXXXXX")"
metered_peer_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-dispatcher-metered-peer-in.XXXXXX")"
trap 'rm -f "$dispatcher_log" "$peer_out" "$peer_fifo" "$metered_log" "$metered_peer_out" "$metered_peer_fifo"' EXIT

is_number() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]
}

is_latency() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$ ]]
}

check_carriers() {
  # $1 = dispatcher log, $2 = expected metered flag, $3 = label.
  local log="$1" metered_flag="$2" label="$3"
  local line lineno=0 total=0 arm pass carrier worker key tuple order="" expected_order ok=1
  local last_meta_line=0 first_summary_line=0 c_line s_line warm_line
  local -A seen=() carrier_line=() summary_line=()
  # The patterns are fixed program constants, not expressions of this shell.
  # shellcheck disable=SC2016
  local carrier_re='^dispatcher-carrier arm=(baseline|worker0-contention) pass=([0-9]+) carrier=([0-9]+) worker_index=([0-9]+) park_count=[0-9]+ unpark_count=[0-9]+ queue_depth=[0-9]+ pinned_depth=[0-9]+ metered='"$metered_flag"' cadence=after-pass-before-executor-stop$'
  # shellcheck disable=SC2016
  local summary_re2='^dispatcher (baseline|worker0-contention) ([1-9]) streams_s=[0-9]+\.[0-9]{2} p50=[^ ]+ p99=[^ ]+$'
  while IFS= read -r line; do
    lineno=$((lineno + 1))
    if [[ $line == "dispatcher-meta "* ]]; then
      last_meta_line=$lineno
    elif [[ $line == dispatcher-carrier* ]]; then
      total=$((total + 1))
      if [[ $line =~ $carrier_re ]]; then
        arm="${BASH_REMATCH[1]}"
        pass="${BASH_REMATCH[2]}"
        carrier="${BASH_REMATCH[3]}"
        worker="${BASH_REMATCH[4]}"
        if [ "$carrier" -ne 0 ] || [ "$worker" -ne 0 ]; then
          printf 'FAIL %s carrier: row has carrier=%s worker_index=%s, expected 0/0: %s\n' \
            "$label" "$carrier" "$worker" "$line" >&2
          ok=0
          fail=1
        fi
        if [ "$pass" -eq 0 ] && [ "$arm" != baseline ]; then
          printf 'FAIL %s carrier: pass=0 row carries arm=%s, expected baseline warmup\n' \
            "$label" "$arm" >&2
          ok=0
          fail=1
        fi
        key="$arm:$pass"
        seen[$key]=$((${seen[$key]:-0} + 1))
        carrier_line[$key]=$lineno
        order="$order $arm-$pass"
      else
        printf 'FAIL %s carrier: malformed dispatcher-carrier row %s\n' "$label" "$line" >&2
        ok=0
        fail=1
      fi
    elif [[ $line == "dispatcher "* ]]; then
      if [[ $line =~ $summary_re2 ]]; then
        key="${BASH_REMATCH[1]}:${BASH_REMATCH[2]}"
        summary_line[$key]=$lineno
        if [ "$first_summary_line" -eq 0 ]; then
          first_summary_line=$lineno
        fi
      fi
    fi
  done <"$log"
  if [ "$total" -ne 5 ]; then
    printf 'FAIL %s carrier: %d dispatcher-carrier rows, expected exactly 5 (warmup baseline 0 plus four measured passes)\n' \
      "$label" "$total" >&2
    ok=0
    fail=1
  fi
  expected_order=" baseline-0 baseline-1 worker0-contention-1 baseline-2 worker0-contention-2"
  if [ "$order" != "$expected_order" ]; then
    printf 'FAIL %s carrier: carrier row order %s, expected%s\n' \
      "$label" "${order:-<none>}" "$expected_order" >&2
    ok=0
    fail=1
  fi
  for tuple in baseline:0 baseline:1 worker0-contention:1 baseline:2 worker0-contention:2; do
    if [ "${seen[$tuple]:-0}" -ne 1 ]; then
      printf 'FAIL %s carrier: (arm:pass %s) seen %s times, expected exactly 1\n' \
        "$label" "$tuple" "${seen[$tuple]:-0}" >&2
      ok=0
      fail=1
    fi
  done
  for tuple in baseline:1 worker0-contention:1 baseline:2 worker0-contention:2; do
    c_line="${carrier_line[$tuple]:-0}"
    s_line="${summary_line[$tuple]:-0}"
    if [ "$c_line" -eq 0 ] || [ "$s_line" -eq 0 ]; then
      continue
    fi
    if [ "$c_line" -ne "$((s_line - 1))" ]; then
      printf 'FAIL %s carrier: row for %s at line %s is not immediately before its summary line %s\n' \
        "$label" "$tuple" "$c_line" "$s_line" >&2
      ok=0
      fail=1
    fi
  done
  warm_line="${carrier_line[baseline:0]:-0}"
  if [ "$warm_line" -ne 0 ]; then
    if [ "$warm_line" -le "$last_meta_line" ] || [ "$first_summary_line" -eq 0 ] || [ "$warm_line" -ge "$first_summary_line" ]; then
      printf 'FAIL %s carrier: warmup baseline 0 row at line %s is not after the meta lines and before the first summary line\n' \
        "$label" "$warm_line" >&2
      ok=0
      fail=1
    fi
  fi
  if [ "$ok" -eq 1 ]; then
    printf 'PASS %s carrier: 5 rows, carrier 0 worker_index 0, pass 0 then A B A B adjacency\n' "$label"
  fi
}

check_meta_and_summaries() {
  # $1 = dispatcher log, $2 = label.
  local log="$1" label="$2"
  local line key arm pass rate p50 p99 count=0 order="" expected_order ok=1
  local -A meta_seen=() cell_seen=()
  # The pattern is a fixed program constant, not an expression of this shell.
  # shellcheck disable=SC2016
  local summary_re2='^dispatcher (baseline|worker0-contention) ([1-9]) streams_s=([0-9]+\.[0-9]{2}) p50=([^ ]+) p99=([^ ]+)$'
  while IFS= read -r line; do
    case "$line" in
    "dispatcher-meta "*)
      key="${line#dispatcher-meta }"
      key="${key%%=*}"
      if [ -n "$key" ]; then
        meta_seen[$key]=$((${meta_seen[$key]:-0} + 1))
      fi
      ;;
    esac
  done <"$log"
  for key in timestamp lean_version git_head streams arms caveat; do
    if [ "${meta_seen[$key]:-0}" -ne 1 ]; then
      printf 'FAIL %s meta: key %s present %s times, expected exactly 1\n' \
        "$label" "$key" "${meta_seen[$key]:-0}" >&2
      ok=0
      fail=1
    fi
  done
  if ! grep -q '^dispatcher-meta caveat=.*workstation development-loop baselines.*reference gcloud instance$' "$log"; then
    printf 'FAIL %s meta: caveat line does not carry the workstation-baseline requirement\n' "$label" >&2
    ok=0
    fail=1
  fi
  while IFS= read -r line; do
    if [[ $line =~ $summary_re2 ]]; then
      arm="${BASH_REMATCH[1]}"
      pass="${BASH_REMATCH[2]}"
      rate="${BASH_REMATCH[3]}"
      p50="${BASH_REMATCH[4]}"
      p99="${BASH_REMATCH[5]}"
      if ! is_number "$rate" || ! is_latency "$p50" || ! is_latency "$p99"; then
        printf 'FAIL %s summary: malformed values in %s\n' "$label" "$line" >&2
        ok=0
        fail=1
        continue
      fi
      count=$((count + 1))
      cell_seen["$arm:$pass"]=$((${cell_seen["$arm:$pass"]:-0} + 1))
      order="$order $arm-$pass"
    elif [[ $line == "dispatcher "* ]]; then
      printf 'FAIL %s summary: malformed line %s\n' "$label" "$line" >&2
      ok=0
      fail=1
    fi
  done <"$log"
  if [ "$count" -ne 4 ]; then
    printf 'FAIL %s summary: %d lines, expected exactly 4 (2 arms x 2 passes)\n' "$label" "$count" >&2
    ok=0
    fail=1
  fi
  expected_order=" baseline-1 worker0-contention-1 baseline-2 worker0-contention-2"
  if [ "$order" != "$expected_order" ]; then
    printf 'FAIL %s summary: run order %s, expected%s\n' "$label" "${order:-<none>}" "$expected_order" >&2
    ok=0
    fail=1
  fi
  for arm in baseline worker0-contention; do
    for pass in 1 2; do
      if [ "${cell_seen["$arm:$pass"]:-0}" -ne 1 ]; then
        printf 'FAIL %s cells: (arm %s, pass %s) seen %s times, expected exactly 1\n' \
          "$label" "$arm" "$pass" "${cell_seen["$arm:$pass"]:-0}" >&2
        ok=0
        fail=1
      fi
    done
  done
  if [ "$ok" -eq 1 ]; then
    printf 'PASS %s meta and summary: keys once, caveat present, 4 lines A B A B\n' "$label"
  fi
}

check_metered_metrics() {
  # $1 = dispatcher log, $2 = label.
  local log="$1" label="$2"
  local line key tuple ok=1
  local -A seen=()
  # The pattern is a fixed program constant, not an expression of this shell.
  # shellcheck disable=SC2016
  local metric_re='^dispatcher-metrics arm=(baseline|worker0-contention) pass=([0-9]+) ready=[0-9]+ parked=[0-9]+ carrier_count=[0-9]+ metered=true cadence=after-pass-before-executor-stop$'
  while IFS= read -r line; do
    if [[ $line =~ $metric_re ]]; then
      key="${BASH_REMATCH[1]}:${BASH_REMATCH[2]}"
      seen[$key]=$((${seen[$key]:-0} + 1))
    fi
  done <"$log"
  for tuple in baseline:0 baseline:1 worker0-contention:1 baseline:2 worker0-contention:2; do
    if [ "${seen[$tuple]:-0}" -ne 1 ]; then
      printf 'FAIL %s metrics: dispatcher-metrics summary line for %s seen %s times, expected exactly 1\n' \
        "$label" "$tuple" "${seen[$tuple]:-0}" >&2
      ok=0
      fail=1
    fi
  done
  if [ "$ok" -eq 1 ]; then
    printf 'PASS %s metrics: dispatcher-metrics summary lines present for all 5 passes\n' "$label"
  fi
}

declare -A meta_seen=()
declare -A cell_seen=()
run_order=""

# Phase: legacy mode alias maps to canonical emitted serve-carrier label.
legacy_out="$(mktemp "${TMPDIR:-/tmp}/bench-dispatcher-legacy-peer.XXXXXX")"
legacy_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-dispatcher-legacy-peer-in.XXXXXX")"
mkfifo "$legacy_fifo"
nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode h2-serve' \
  <"$legacy_fifo" >"$legacy_out" 2>&1 &
legacy_pid=$!
exec 3>"$legacy_fifo"
i=0
legacy_port=""
while [ "$i" -lt 300 ]; do
  kill -0 "$legacy_pid" 2>/dev/null || break
  legacy_port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$legacy_out" | head -n 1)"
  if [ -n "$legacy_port" ]; then
    break
  fi
  i=$((i + 1))
  sleep 0.1
done
if [ -z "$legacy_port" ]; then
  printf 'FAIL legacy-alias: legacy --mode h2-serve printed no PORT line\n' >&2
  exec 3>&- 2>/dev/null
  kill "$legacy_pid" 2>/dev/null
  wait "$legacy_pid" 2>/dev/null
  fail=1
else
  exec 3>&-
  i=0
  while [ "$i" -lt 300 ] && kill -0 "$legacy_pid" 2>/dev/null; do
    i=$((i + 1))
    sleep 0.1
  done
  if kill -0 "$legacy_pid" 2>/dev/null; then
    printf 'FAIL legacy-alias: legacy --mode h2-serve did not exit after stdin EOF\n' >&2
    kill "$legacy_pid" 2>/dev/null
    wait "$legacy_pid" 2>/dev/null
    fail=1
  else
    wait "$legacy_pid" 2>/dev/null
    legacy_rc=$?
    if [ "$legacy_rc" -ne 0 ]; then
      printf 'FAIL legacy-alias: legacy --mode h2-serve exited %d after stdin EOF\n' "$legacy_rc" >&2
      fail=1
    elif ! grep -q '^serve-carrier mode=h2-carrier-group-pinned-streaming ' "$legacy_out" ||
      grep -q '^serve-carrier mode=h2-serve ' "$legacy_out"; then
      printf 'FAIL legacy-alias: legacy --mode h2-serve did not emit canonical serve-carrier mode=h2-carrier-group-pinned-streaming\n' >&2
      fail=1
    else
      printf 'PASS legacy-alias: legacy --mode h2-serve maps to canonical serve-carrier mode=h2-carrier-group-pinned-streaming\n'
    fi
  fi
fi
rm -f "$legacy_fifo" "$legacy_out"

# Phase: peer up — bench-serving --mode h2-carrier-group-pinned-streaming, FIFO-held stdin, bounded wait.
mkfifo "$peer_fifo"
nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode h2-carrier-group-pinned-streaming' \
  <"$peer_fifo" >"$peer_out" 2>&1 &
peer_pid=$!
exec 3>"$peer_fifo"

i=0
port=""
while [ "$i" -lt 300 ]; do
  kill -0 "$peer_pid" 2>/dev/null || break
  port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$peer_out" | head -n 1)"
  if [ -n "$port" ]; then
    break
  fi
  i=$((i + 1))
  sleep 0.1
done
if [ -z "$port" ]; then
  printf 'FAIL peer: no PORT line within the bounded wait\n' >&2
  exec 3>&-
  kill "$peer_pid" 2>/dev/null
  wait "$peer_pid" 2>/dev/null
  exit 1
fi
printf 'PASS peer: port %s announced\n' "$port"

# Phase: dispatcher run, bounded.
rc=0
# The inner script is a program for that shell, not an expression of this one.
# shellcheck disable=SC2016
timeout --kill-after=10s 180s \
  nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-dispatcher --port "$1"' _ "$port" \
  >"$dispatcher_log" 2>&1 || rc=$?
if [ "$rc" -ne 0 ]; then
  if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
    printf 'FAIL dispatcher: timed out within the 180s bound\n' >&2
  else
    printf 'FAIL dispatcher: exited %d within the 180s bound\n' "$rc" >&2
  fi
  exec 3>&-
  kill "$peer_pid" 2>/dev/null
  wait "$peer_pid" 2>/dev/null
  exit 1
fi
printf 'PASS dispatcher: exit 0 within the bound\n'

# Phase: meta lines, keyed — each required key exactly once with a non-empty
# value; the caveat binds the steering's workstation-baseline requirement.
while IFS= read -r line; do
  case "$line" in
  "dispatcher-meta "*)
    key="${line#dispatcher-meta }"
    key="${key%%=*}"
    if [ -n "$key" ]; then
      meta_seen[$key]=$((${meta_seen[$key]:-0} + 1))
    fi
    ;;
  esac
done <"$dispatcher_log"
for key in timestamp lean_version git_head streams arms caveat; do
  if [ "${meta_seen[$key]:-0}" -ne 1 ]; then
    printf 'FAIL meta: key %s present %s times, expected exactly 1\n' \
      "$key" "${meta_seen[$key]:-0}" >&2
    fail=1
  fi
done
if ! grep -q '^dispatcher-meta caveat=.*workstation development-loop baselines.*reference gcloud instance$' "$dispatcher_log"; then
  printf 'FAIL meta: caveat line does not carry the workstation-baseline requirement\n' >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS meta: required keys exactly once, caveat present\n'
fi

# Phase: summary lines — shape, binding, A B A B order.
# The pattern is a fixed program constant, not an expression of this shell.
# shellcheck disable=SC2016
summary_re='^dispatcher (baseline|worker0-contention) ([1-9]) streams_s=([0-9]+\.[0-9]{2}) p50=([^ ]+) p99=([^ ]+)$'
count=0
while IFS= read -r line; do
  if [[ $line =~ ${summary_re} ]]; then
    arm="${BASH_REMATCH[1]}"
    pass="${BASH_REMATCH[2]}"
    rate="${BASH_REMATCH[3]}"
    p50="${BASH_REMATCH[4]}"
    p99="${BASH_REMATCH[5]}"
    if ! is_number "$rate" || ! is_latency "$p50" || ! is_latency "$p99"; then
      printf 'FAIL summary: malformed values in %s\n' "$line" >&2
      fail=1
      continue
    fi
    count=$((count + 1))
    cell_seen["$arm:$pass"]=$((${cell_seen["$arm:$pass"]:-0} + 1))
    run_order="$run_order $arm-$pass"
  elif [ "${line#dispatcher }" != "$line" ]; then
    printf 'FAIL summary: malformed line %s\n' "$line" >&2
    fail=1
  fi
done <"$dispatcher_log"
if [ "$count" -ne 4 ]; then
  printf 'FAIL summary: %d lines, expected exactly 4 (2 arms x 2 passes)\n' "$count" >&2
  fail=1
fi
expected_order=" baseline-1 worker0-contention-1 baseline-2 worker0-contention-2"
if [ "$run_order" != "$expected_order" ]; then
  printf 'FAIL summary: run order %s, expected%s\n' "${run_order:-<none>}" "$expected_order" >&2
  fail=1
fi
for arm in baseline worker0-contention; do
  for pass in 1 2; do
    if [ "${cell_seen["$arm:$pass"]:-0}" -ne 1 ]; then
      printf 'FAIL cells: (arm %s, pass %s) seen %s times, expected exactly 1\n' \
        "$arm" "$pass" "${cell_seen["$arm:$pass"]:-0}" >&2
      fail=1
    fi
  done
done
if [ "$fail" -eq 0 ]; then
  printf 'PASS summary: 4 lines, A B A B order, shapes bound\n'
fi

# Phase: carrier rows — five per run, bound to pass and summary adjacency.
check_carriers "$dispatcher_log" false plain

# Phase: peer exit 0 after stdin EOF (stderr deliberately not asserted empty).
exec 3>&-
i=0
while [ "$i" -lt 300 ] && kill -0 "$peer_pid" 2>/dev/null; do
  i=$((i + 1))
  sleep 0.1
done
if kill -0 "$peer_pid" 2>/dev/null; then
  printf 'FAIL peer: did not exit after stdin EOF within the bounded wait\n' >&2
  fail=1
  kill "$peer_pid" 2>/dev/null
  wait "$peer_pid" 2>/dev/null
else
  wait "$peer_pid" 2>/dev/null
  rc=$?
  if [ "$rc" -ne 0 ]; then
    printf 'FAIL peer: exit status %d after stdin EOF\n' "$rc" >&2
    fail=1
  else
    printf 'PASS peer: clean exit after stdin EOF\n'
  fi
fi

# Phase: metered dispatcher run — carrier rows carry metered=true beside
# dispatcher-metrics lines on a fresh loopback peer.
mkfifo "$metered_peer_fifo"
nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode h2-carrier-group-pinned-streaming' \
  <"$metered_peer_fifo" >"$metered_peer_out" 2>&1 &
metered_peer_pid=$!
exec 3>"$metered_peer_fifo"

i=0
metered_port=""
while [ "$i" -lt 300 ]; do
  kill -0 "$metered_peer_pid" 2>/dev/null || break
  metered_port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$metered_peer_out" | head -n 1)"
  if [ -n "$metered_port" ]; then
    break
  fi
  i=$((i + 1))
  sleep 0.1
done
if [ -z "$metered_port" ]; then
  printf 'FAIL metered peer: no PORT line within the bounded wait\n' >&2
  exec 3>&-
  kill "$metered_peer_pid" 2>/dev/null
  wait "$metered_peer_pid" 2>/dev/null
  exit 1
fi
printf 'PASS metered peer: port %s announced\n' "$metered_port"

mrc=0
# The inner script is a program for that shell, not an expression of this one.
# shellcheck disable=SC2016
timeout --kill-after=10s 180s \
  nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-dispatcher --port "$1" --metered --streams 20' _ "$metered_port" \
  >"$metered_log" 2>&1 || mrc=$?
if [ "$mrc" -ne 0 ]; then
  if [ "$mrc" -eq 124 ] || [ "$mrc" -eq 137 ]; then
    printf 'FAIL metered dispatcher: timed out within the 180s bound\n' >&2
  else
    printf 'FAIL metered dispatcher: exited %d within the 180s bound\n' "$mrc" >&2
  fi
  exec 3>&-
  kill "$metered_peer_pid" 2>/dev/null
  wait "$metered_peer_pid" 2>/dev/null
  exit 1
fi
printf 'PASS metered dispatcher: exit 0 within the bound\n'

check_meta_and_summaries "$metered_log" metered
check_carriers "$metered_log" true metered
check_metered_metrics "$metered_log" metered

# Phase: metered peer exit 0 after stdin EOF.
exec 3>&-
i=0
while [ "$i" -lt 300 ] && kill -0 "$metered_peer_pid" 2>/dev/null; do
  i=$((i + 1))
  sleep 0.1
done
if kill -0 "$metered_peer_pid" 2>/dev/null; then
  printf 'FAIL metered peer: did not exit after stdin EOF within the bounded wait\n' >&2
  fail=1
  kill "$metered_peer_pid" 2>/dev/null
  wait "$metered_peer_pid" 2>/dev/null
else
  wait "$metered_peer_pid" 2>/dev/null
  prc=$?
  if [ "$prc" -ne 0 ]; then
    printf 'FAIL metered peer: exit status %d after stdin EOF\n' "$prc" >&2
    fail=1
  else
    printf 'PASS metered peer: clean exit after stdin EOF\n'
  fi
fi

exit "$fail"

#!/usr/bin/env bash
# Contract: the outbound dispatcher benchmark runs both arms in alternating
# passes against a loopback peer and reports keyed structure only.
#
# Actor: a caller running bench-dispatcher against a loopback peer started as
# in the serving contract (bench-serving --mode h2-serve, piped stdin); the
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
# p99=<number+unit>`. Figure values are deliberately never asserted.
# Run from the repository root.
set -u

fail=0
dispatcher_log="$(mktemp "${TMPDIR:-/tmp}/bench-dispatcher-log.XXXXXX")"
peer_out="$(mktemp "${TMPDIR:-/tmp}/bench-dispatcher-peer.XXXXXX")"
peer_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-dispatcher-peer-in.XXXXXX")"
trap 'rm -f "$dispatcher_log" "$peer_out" "$peer_fifo"' EXIT

is_number() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]
}

is_latency() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$ ]]
}

declare -A meta_seen=()
declare -A cell_seen=()
run_order=""

# Phase: peer up — bench-serving --mode h2-serve, FIFO-held stdin, bounded wait.
mkfifo "$peer_fifo"
nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode h2-serve' \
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
  exec 3>&- 2>/dev/null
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
  exec 3>&- 2>/dev/null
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

# Phase: peer exit 0 after stdin EOF (stderr deliberately not asserted empty).
exec 3>&- 2>/dev/null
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

exit "$fail"

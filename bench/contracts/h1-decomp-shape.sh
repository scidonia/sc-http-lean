#!/usr/bin/env bash
# Contract: the HTTP/1.1 serving-cost decomposition instrument reports the
# keyed meta, validation, component, cycle, and remainder shape against a
# loopback peer.
#
# Actor: a developer running the contract from the repository root; the script
# starts bench-serving --mode h1-single-pinned-buffered with FIFO-held stdin
# (the
# decomp-shape peer idiom), reads the announced PORT, invokes
# bench-h1-decomp --port <n> within a bounded wait, and closes the peer's
# stdin.
# Boundary: the instrument's stdout (keyed h1-decomp-meta, h1-decomp validation,
# h1-decomp component, h1-decomp cycle, and h1-decomp remainder lines), its
# exit status within a bounded wait, and the peer's exit status after stdin
# EOF. Nothing inside the harness, the runtime, the route, or the mirror is
# reached; the peer's stderr is not asserted empty (it logs one expected
# transport-closed line per clean client close).
# Outcome: the instrument exits 0 within a bounded wait and prints the keyed
# meta lines (timestamp, lean_version, git_head, rows, passes and iterations
# sharing one line, warmup, cycle, peer, remainder, allocations, caveat), one
# `h1-decomp validation <row>=ok` per declared row, eight component lines in
# pass-major declared row order, two cycle lines in pass order 1 2, and two
# remainder lines in pass order 1 2 each after that pass's cycle line. Figure
# values are deliberately never asserted. The keyed parsers are proven against
# positive and negative controls before any executable is inspected. Run from
# the repository root.
set -u

fail=0
decomp_log="$(mktemp "${TMPDIR:-/tmp}/bench-h1-decomp-log.XXXXXX")"
peer_out="$(mktemp "${TMPDIR:-/tmp}/bench-h1-decomp-peer.XXXXXX")"
peer_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-h1-decomp-peer-in.XXXXXX")"
trap 'rm -f "$decomp_log" "$peer_out" "$peer_fifo"' EXIT

expected_rows="parse-head handler response-encode socket-write"

is_latency() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$ ]]
}

is_perop() {
  [[ $1 =~ ^[0-9]+\.[0-9]{2}$ ]]
}

is_int() {
  [[ $1 =~ ^-?[0-9]+$ ]]
}

check_component() {
  # $1 = candidate line; echoes "<row> <pass>" on match.
  local re='^h1-decomp component ([^ ]+) ([^ ]+) ns/op=[0-9]+ small-allocs/op=[0-9]+\.[0-9]{2}$'
  if [[ $1 =~ $re ]]; then
    printf '%s %s\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}"
  else
    return 1
  fi
}

meta_keys() {
  # $1 = a h1-decomp-meta line body; echoes one key per key=value token.
  local -a tokens=()
  local tok key value count=0
  read -ra tokens <<<"$1"
  for tok in "${tokens[@]}"; do
    case "$tok" in
    *=*)
      key="${tok%%=*}"
      value="${tok#*=}"
      if [[ ! $key =~ ^[a-z_]+$ ]] || [ -z "$value" ]; then
        return 1
      fi
      printf '%s\n' "$key"
      count=$((count + 1))
      ;;
    esac
  done
  [ "$count" -gt 0 ]
}

check_cycle() {
  # $1 = candidate cycle line; echoes the pass number on match.
  local re='^h1-decomp cycle ([1-9][0-9]*) requests=[0-9]+ ns/op=[0-9]+ p50=([^ ]+) p99=([^ ]+) small-allocs/op=([^ ]+)$'
  if [[ ! $1 =~ $re ]]; then
    return 1
  fi
  local pass="${BASH_REMATCH[1]}"
  local p50="${BASH_REMATCH[2]}"
  local p99="${BASH_REMATCH[3]}"
  local perop="${BASH_REMATCH[4]}"
  if ! is_latency "$p50" || ! is_latency "$p99" || ! is_perop "$perop"; then
    return 1
  fi
  printf '%s\n' "$pass"
}

check_remainder() {
  # $1 = candidate remainder line; echoes the pass number on match.
  local re='^h1-decomp remainder ([1-9][0-9]*) ns=(-?[0-9]+)$'
  if [[ $1 =~ $re ]]; then
    printf '%s\n' "${BASH_REMATCH[1]}"
  else
    return 1
  fi
}

# Affirmative and negative controls for the parsers themselves, before any
# executable is inspected.
if [ "$(check_component "h1-decomp component parse-head 1 ns/op=4827 small-allocs/op=311.00")" != "parse-head 1" ]; then
  printf 'FAIL: parser positive control did not match a component line\n' >&2
  fail=1
fi
if [ -n "$(check_component "sc-http: Lean (version 4.35.0)")" ]; then
  printf 'FAIL: parser negative control matched a non-probe line\n' >&2
  fail=1
fi
if [ -n "$(check_component "h1-decomp component parse-head 1 ns/op=4827 small-allocs/op=311.0")" ]; then
  printf 'FAIL: parser negative control accepted a one-decimal small-allocs/op\n' >&2
  fail=1
fi
if [ -n "$(check_component "h1-decomp component parse-head 1 ns/op=4827")" ]; then
  printf 'FAIL: parser negative control accepted a component line without small-allocs/op\n' >&2
  fail=1
fi
if [ "$(meta_keys "passes=2 iterations=10000")" != $'passes\niterations' ]; then
  printf 'FAIL: meta parser positive control did not credit both keys\n' >&2
  fail=1
fi
if meta_keys "no keyed tokens here" >/dev/null 2>&1; then
  printf 'FAIL: meta parser negative control accepted a line with no key=value token\n' >&2
  fail=1
fi
if [ "$(check_cycle "h1-decomp cycle 1 requests=1000 ns/op=136958 p50=133.795us p99=195.853us small-allocs/op=1836.85")" != "1" ]; then
  printf 'FAIL: cycle parser positive control did not match a cycle line\n' >&2
  fail=1
fi
if [ -n "$(check_cycle "h1-decomp cycle 1 requests=1000 ns/op=136958 p50=133.795 p99=195.853us small-allocs/op=1836.85")" ]; then
  printf 'FAIL: cycle parser negative control accepted a latency without a unit\n' >&2
  fail=1
fi
if [ -n "$(check_cycle "h1-decomp cycle 1 requests=1000 ns/op=136958 p50=133.795us p99=195.853us small-allocs/op=1836.8")" ]; then
  printf 'FAIL: cycle parser negative control accepted a one-decimal small-allocs/op\n' >&2
  fail=1
fi
if [ -n "$(check_cycle "h1-decomp cycle 1 requests=1000 p50=133.795us p99=195.853us small-allocs/op=1836.85")" ]; then
  printf 'FAIL: cycle parser negative control accepted a cycle line without ns/op\n' >&2
  fail=1
fi
if [ "$(check_remainder "h1-decomp remainder 1 ns=130262")" != "1" ]; then
  printf 'FAIL: remainder parser positive control did not match a remainder line\n' >&2
  fail=1
fi
if [ "$(check_remainder "h1-decomp remainder 2 ns=-5")" != "2" ]; then
  printf 'FAIL: remainder parser positive control did not accept a negative remainder\n' >&2
  fail=1
fi
if [ -n "$(check_remainder "h1-decomp remainder 1 ns=1.5")" ]; then
  printf 'FAIL: remainder parser negative control accepted a non-integer value\n' >&2
  fail=1
fi
if ! is_latency "12.345us" || is_latency "12.345"; then
  printf 'FAIL: latency shape control failed\n' >&2
  fail=1
fi
if ! is_perop "123.45" || is_perop "123.4"; then
  printf 'FAIL: per-op shape control failed\n' >&2
  fail=1
fi
if ! is_int "-5" || ! is_int "5" || is_int "5.0"; then
  printf 'FAIL: integer shape control failed\n' >&2
  fail=1
fi

# Phase: legacy mode alias maps to canonical emitted serve-carrier label.
legacy_out="$(mktemp "${TMPDIR:-/tmp}/bench-h1-decomp-legacy-peer.XXXXXX")"
legacy_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-h1-decomp-legacy-peer-in.XXXXXX")"
mkfifo "$legacy_fifo"
nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode h1-shared' \
  <"$legacy_fifo" >"$legacy_out" 2>&1 &
legacy_pid=$!
exec 3>"$legacy_fifo"
i=0
legacy_port=""
while [ "$i" -lt 1800 ]; do
  kill -0 "$legacy_pid" 2>/dev/null || break
  legacy_port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$legacy_out" | head -n 1)"
  if [ -n "$legacy_port" ]; then
    break
  fi
  i=$((i + 1))
  sleep 0.1
done
if [ -z "$legacy_port" ]; then
  printf 'FAIL legacy-alias: legacy --mode h1-shared printed no PORT line\n' >&2
  exec 3>&- 2>/dev/null
  kill "$legacy_pid" 2>/dev/null
  wait "$legacy_pid" 2>/dev/null
  fail=1
else
  exec 3>&-
  i=0
  while [ "$i" -lt 1800 ] && kill -0 "$legacy_pid" 2>/dev/null; do
    i=$((i + 1))
    sleep 0.1
  done
  if kill -0 "$legacy_pid" 2>/dev/null; then
    printf 'FAIL legacy-alias: legacy --mode h1-shared did not exit after stdin EOF\n' >&2
    kill "$legacy_pid" 2>/dev/null
    wait "$legacy_pid" 2>/dev/null
    fail=1
  else
    wait "$legacy_pid" 2>/dev/null
    legacy_rc=$?
    if [ "$legacy_rc" -ne 0 ]; then
      printf 'FAIL legacy-alias: legacy --mode h1-shared exited %d after stdin EOF\n' "$legacy_rc" >&2
      fail=1
    elif ! grep -q '^serve-carrier mode=h1-single-pinned-buffered ' "$legacy_out" ||
      grep -q '^serve-carrier mode=h1-shared ' "$legacy_out"; then
      printf 'FAIL legacy-alias: legacy --mode h1-shared did not emit canonical serve-carrier mode=h1-single-pinned-buffered\n' >&2
      fail=1
    else
      printf 'PASS legacy-alias: legacy --mode h1-shared maps to canonical serve-carrier mode=h1-single-pinned-buffered\n'
    fi
  fi
fi
rm -f "$legacy_fifo" "$legacy_out"

# Phase: peer up — bench-serving --mode h1-single-pinned-buffered, FIFO-held stdin, bounded wait.
mkfifo "$peer_fifo"
nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode h1-single-pinned-buffered' \
  <"$peer_fifo" >"$peer_out" 2>&1 &
peer_pid=$!
exec 3>"$peer_fifo"

i=0
port=""
while [ "$i" -lt 1800 ]; do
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

# Phase: instrument run, bounded.
rc=0
# The inner script is a program for that shell, not an expression of this one.
# shellcheck disable=SC2016
timeout --kill-after=10s 180s \
  nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-h1-decomp --port "$1"' _ "$port" \
  >"$decomp_log" 2>&1 || rc=$?
if [ "$rc" -ne 0 ]; then
  if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
    printf 'FAIL decomp: timed out within the 180s bound\n' >&2
  else
    printf 'FAIL decomp: exited %d within the 180s bound\n' "$rc" >&2
  fi
  exec 3>&- 2>/dev/null
  kill "$peer_pid" 2>/dev/null
  wait "$peer_pid" 2>/dev/null
  exit 1
fi
printf 'PASS decomp: exit 0 within the bound\n'

# Phase: meta lines, keyed — each required key exactly once with a non-empty
# value; rows binds the declared row order; passes and iterations share one
# line and both keys are credited from it; the statements bind the cycle,
# peer, remainder, allocations, and caveat requirements.
declare -A meta_seen=()
declare -A meta_line=()
while IFS= read -r line; do
  case "$line" in
  "h1-decomp-meta "*)
    body="${line#h1-decomp-meta }"
    if ! keys="$(meta_keys "$body")"; then
      printf 'FAIL meta: malformed line %s\n' "$line" >&2
      fail=1
      continue
    fi
    while IFS= read -r key; do
      meta_seen[$key]=$((${meta_seen[$key]:-0} + 1))
    done <<EOF
$keys
EOF
    first="${body%%=*}"
    meta_line[$first]="$line"
    ;;
  esac
done <"$decomp_log"
for key in timestamp lean_version git_head rows passes iterations warmup cycle peer remainder allocations caveat; do
  if [ "${meta_seen[$key]:-0}" -ne 1 ]; then
    printf 'FAIL meta: key %s present %s times, expected exactly 1\n' \
      "$key" "${meta_seen[$key]:-0}" >&2
    fail=1
  fi
done
for key in timestamp lean_version git_head rows passes warmup cycle peer remainder allocations caveat; do
  if [ -z "${meta_line[$key]:-}" ]; then
    printf 'FAIL meta: key %s is not the first key of its own line\n' "$key" >&2
    fail=1
  fi
done
if [ -n "${meta_line[rows]:-}" ] && [ "${meta_line[rows]}" != "h1-decomp-meta rows=$expected_rows" ]; then
  printf 'FAIL meta: rows line does not name the four declared rows in order\n' >&2
  fail=1
fi
# shellcheck disable=SC2016
passes_re='^h1-decomp-meta passes=2 iterations=[0-9]+$'
if [ -n "${meta_line[passes]:-}" ] && ! [[ ${meta_line[passes]} =~ ${passes_re} ]]; then
  printf 'FAIL meta: passes/iterations line does not carry passes=2 and a numeric iterations on one line\n' >&2
  fail=1
fi
if ! grep -q '^h1-decomp-meta cycle=.*warm loopback keep-alive connection to h1-single-pinned-buffered peer.*accept/connect and warmup requests excluded' "$decomp_log"; then
  printf 'FAIL meta: cycle line does not carry the canonical warm connection and exclusion statement\n' >&2
  fail=1
fi
if ! grep -q '^h1-decomp-meta peer=bench-serving --mode h1-single-pinned-buffered' "$decomp_log"; then
  printf 'FAIL meta: peer line does not name bench-serving --mode h1-single-pinned-buffered\n' >&2
  fail=1
fi
if ! grep -q '^h1-decomp-meta remainder=.*socket-write reported alongside, not subtracted' "$decomp_log"; then
  printf 'FAIL meta: remainder line does not carry the socket-write-alongside statement\n' >&2
  fail=1
fi
if ! grep -q '^h1-decomp-meta allocations=.*IO.getNumHeartbeats.*no complete allocation count or proxy is claimed' "$decomp_log"; then
  printf 'FAIL meta: allocations line does not carry the heartbeat and no-proxy statement\n' >&2
  fail=1
fi
if ! grep -q '^h1-decomp-meta caveat=.*workstation development-loop baselines.*reference gcloud instance$' "$decomp_log"; then
  printf 'FAIL meta: caveat line does not carry the workstation-baseline requirement\n' >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS meta: required keys exactly once, rows and shared passes bound, statements present\n'
fi

# Phase: validation lines — exactly one `h1-decomp validation <row>=ok` per
# declared row.
declare -A validation_seen=()
validation_count=0
validation_re='^h1-decomp validation ([a-z0-9-]+)=ok$'
while IFS= read -r line; do
  if [[ $line =~ ${validation_re} ]]; then
    row="${BASH_REMATCH[1]}"
    validation_count=$((validation_count + 1))
    validation_seen[$row]=$((${validation_seen[$row]:-0} + 1))
  elif [ "${line#h1-decomp validation }" != "$line" ]; then
    printf 'FAIL validation: malformed line %s\n' "$line" >&2
    fail=1
  fi
done <"$decomp_log"
if [ "$validation_count" -ne 4 ]; then
  printf 'FAIL validation: %d lines, expected exactly 4 (one per declared row)\n' \
    "$validation_count" >&2
  fail=1
fi
for row in $expected_rows; do
  if [ "${validation_seen[$row]:-0}" -ne 1 ]; then
    printf 'FAIL validation: row %s seen %s times, expected exactly 1\n' \
      "$row" "${validation_seen[$row]:-0}" >&2
    fail=1
  fi
done
if [ "$fail" -eq 0 ]; then
  printf 'PASS validation: 4 rows ok exactly once\n'
fi

# Phase: component lines — shape, binding, pass-major declared row order.
declare -A component_seen=()
component_count=0
component_order=""
while IFS= read -r line; do
  if ap="$(check_component "$line")"; then
    row="${ap%% *}"
    pass="${ap#* }"
    case " $expected_rows " in
    *" $row "*) ;;
    *)
      printf 'FAIL component: row %s is not one of the declared four\n' "$row" >&2
      fail=1
      continue
      ;;
    esac
    case "$pass" in
    1 | 2) ;;
    *)
      printf 'FAIL component: pass %s is not one of the declared passes 1 2\n' "$pass" >&2
      fail=1
      continue
      ;;
    esac
    component_count=$((component_count + 1))
    component_seen["$row:$pass"]=$((${component_seen["$row:$pass"]:-0} + 1))
    component_order="$component_order $row-$pass"
  elif [ "${line#h1-decomp component }" != "$line" ]; then
    printf 'FAIL component: malformed line %s\n' "$line" >&2
    fail=1
  fi
done <"$decomp_log"
if [ "$component_count" -ne 8 ]; then
  printf 'FAIL component: %d lines, expected exactly 8 (4 rows x 2 passes)\n' \
    "$component_count" >&2
  fail=1
fi
expected_component_order=""
for pass in 1 2; do
  for row in $expected_rows; do
    expected_component_order="$expected_component_order $row-$pass"
    if [ "${component_seen["$row:$pass"]:-0}" -ne 1 ]; then
      printf 'FAIL component: (row %s, pass %s) seen %s times, expected exactly 1\n' \
        "$row" "$pass" "${component_seen["$row:$pass"]:-0}" >&2
      fail=1
    fi
  done
done
if [ "$component_order" != "$expected_component_order" ]; then
  printf 'FAIL component: run order %s, expected%s\n' \
    "${component_order:-<none>}" "$expected_component_order" >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS component: 8 lines, pass-major declared row order, shapes bound\n'
fi

# Phase: cycle lines — shape, binding, pass order 1 2.
declare -A cycle_seen=()
declare -A cycle_lineno=()
cycle_count=0
cycle_order=""
lineno=0
while IFS= read -r line; do
  lineno=$((lineno + 1))
  if cpass="$(check_cycle "$line")"; then
    case "$cpass" in
    1 | 2) ;;
    *)
      printf 'FAIL cycle: pass %s is not one of the declared passes 1 2\n' "$cpass" >&2
      fail=1
      continue
      ;;
    esac
    cycle_count=$((cycle_count + 1))
    cycle_seen[$cpass]=$((${cycle_seen[$cpass]:-0} + 1))
    cycle_order="$cycle_order $cpass"
    cycle_lineno[$cpass]=$lineno
  elif [ "${line#h1-decomp cycle }" != "$line" ]; then
    printf 'FAIL cycle: malformed line %s\n' "$line" >&2
    fail=1
  fi
done <"$decomp_log"
if [ "$cycle_count" -ne 2 ]; then
  printf 'FAIL cycle: %d lines, expected exactly 2 (one per pass)\n' "$cycle_count" >&2
  fail=1
fi
if [ "$cycle_order" != " 1 2" ]; then
  printf 'FAIL cycle: pass order %s, expected 1 2\n' "${cycle_order:-<none>}" >&2
  fail=1
fi
for pass in 1 2; do
  if [ "${cycle_seen[$pass]:-0}" -ne 1 ]; then
    printf 'FAIL cycle: pass %s seen %s times, expected exactly 1\n' \
      "$pass" "${cycle_seen[$pass]:-0}" >&2
    fail=1
  fi
done
if [ "$fail" -eq 0 ]; then
  printf 'PASS cycle: 2 lines, pass order 1 2, shapes bound\n'
fi

# Phase: remainder lines — signed-integer shape, pass order 1 2, each printed
# after that pass's cycle line.
declare -A remainder_seen=()
declare -A remainder_lineno=()
remainder_count=0
remainder_order=""
lineno=0
while IFS= read -r line; do
  lineno=$((lineno + 1))
  if rpass="$(check_remainder "$line")"; then
    case "$rpass" in
    1 | 2) ;;
    *)
      printf 'FAIL remainder: pass %s is not one of the declared passes 1 2\n' "$rpass" >&2
      fail=1
      continue
      ;;
    esac
    remainder_count=$((remainder_count + 1))
    remainder_seen[$rpass]=$((${remainder_seen[$rpass]:-0} + 1))
    remainder_order="$remainder_order $rpass"
    remainder_lineno[$rpass]=$lineno
  elif [ "${line#h1-decomp remainder }" != "$line" ]; then
    printf 'FAIL remainder: malformed line %s\n' "$line" >&2
    fail=1
  fi
done <"$decomp_log"
if [ "$remainder_count" -ne 2 ]; then
  printf 'FAIL remainder: %d lines, expected exactly 2 (one per pass)\n' \
    "$remainder_count" >&2
  fail=1
fi
if [ "$remainder_order" != " 1 2" ]; then
  printf 'FAIL remainder: pass order %s, expected 1 2\n' "${remainder_order:-<none>}" >&2
  fail=1
fi
for pass in 1 2; do
  if [ "${remainder_seen[$pass]:-0}" -ne 1 ]; then
    printf 'FAIL remainder: pass %s seen %s times, expected exactly 1\n' \
      "$pass" "${remainder_seen[$pass]:-0}" >&2
    fail=1
  fi
  if [ -n "${remainder_lineno[$pass]:-}" ] && [ -n "${cycle_lineno[$pass]:-}" ] &&
    [ "${remainder_lineno[$pass]}" -le "${cycle_lineno[$pass]}" ]; then
    printf 'FAIL remainder: pass %s is not printed after that pass'\''s cycle line\n' \
      "$pass" >&2
    fail=1
  fi
done
if [ "$fail" -eq 0 ]; then
  printf 'PASS remainder: 2 lines, pass order 1 2, printed after cycle\n'
fi

# Phase: peer exit 0 after stdin EOF (stderr deliberately not asserted empty).
exec 3>&- 2>/dev/null
i=0
while [ "$i" -lt 1800 ] && kill -0 "$peer_pid" 2>/dev/null; do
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

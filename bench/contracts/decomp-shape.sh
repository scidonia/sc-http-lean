#!/usr/bin/env bash
# Contract: the per-component serving-cost decomposition instrument reports the
# keyed meta, validation, component, cycle, throughput, and remainder shape
# against a loopback peer.
#
# Actor: a developer running the contract from the repository root; the script
# starts bench-serving --mode h2-carrier-group-pinned-streaming with FIFO-held
# stdin (the
# dispatcher-shape peer idiom), reads the announced PORT, invokes
# bench-h2-decomp --port <n>, and closes the peer's stdin.
# Boundary: the instrument's stdout (keyed decomp-meta, decomp validation,
# decomp component, decomp cycle, decomp throughput, and decomp remainder
# lines), its exit status within a bounded wait, and the peer's exit status
# after stdin EOF. Nothing inside the harness, the runtime, the route, or the
# mirror is reached; the peer's stderr is not asserted empty (it logs one
# expected transport-closed line per clean client close).
# Outcome: the instrument exits 0 within a bounded wait and prints the keyed
# meta lines (timestamp, lean_version, git_head, rows, passes and iterations
# sharing one line, cycle, throughput, peer, allocations, caveat), one
# `decomp validation <row>=ok` per declared row, twelve component lines in
# pass-major pipeline order, two cycle lines, two throughput lines, and two
# remainder lines each after its pass's cycle and throughput lines. Figure
# values are deliberately never asserted. The keyed parser is proven against
# positive and negative controls before any executable is inspected. Run from
# the repository root.
set -u

fail=0
decomp_log="$(mktemp "${TMPDIR:-/tmp}/bench-decomp-log.XXXXXX")"
peer_out="$(mktemp "${TMPDIR:-/tmp}/bench-decomp-peer.XXXXXX")"
peer_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-decomp-peer-in.XXXXXX")"
trap 'rm -f "$decomp_log" "$peer_out" "$peer_fifo"' EXIT

expected_rows="frame-decode hpack-decode stream-state-offer drain-await-handler response-encode socket-write"

is_latency() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$ ]]
}

is_rate() {
  [[ $1 =~ ^[0-9]+\.[0-9]{2}$ ]]
}

is_int() {
  [[ $1 =~ ^-?[0-9]+$ ]]
}

check_component() {
  # $1 = candidate line; echoes "<row> <pass>" on match.
  case "$1" in
  "decomp component "*)
    rest="${1#decomp component }"
    case "$rest" in
    *" ns/op="*) ;;
    *) return 1 ;;
    esac
    row_pass="${rest%% ns/op=*}"
    value="${rest#* ns/op=}"
    case "$row_pass" in
    *" "*) ;;
    *) return 1 ;;
    esac
    row="${row_pass%% *}"
    pass="${row_pass#* }"
    case "$row" in
    "" | *" "*) return 1 ;;
    esac
    case "$pass" in
    "" | *" "*) return 1 ;;
    esac
    case "$value" in
    "" | *[!0-9]*) return 1 ;;
    esac
    printf '%s %s\n' "$row" "$pass"
    ;;
  *) return 1 ;;
  esac
}

meta_keys() {
  # $1 = a decomp-meta line body; echoes one key per key=value token.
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

# Affirmative controls for the parsers themselves, before any executable is
# inspected.
if [ "$(check_component "decomp component frame-decode 1 ns/op=380")" != "frame-decode 1" ]; then
  printf 'FAIL: parser positive control did not match a component line\n' >&2
  fail=1
fi
if [ -n "$(check_component "sc-http: Lean (version 4.35.0)")" ]; then
  printf 'FAIL: parser negative control matched a non-probe line\n' >&2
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
if ! is_latency "12.345us" || is_latency "12.345"; then
  printf 'FAIL: latency shape control failed\n' >&2
  fail=1
fi
if ! is_rate "123.45" || is_rate "123.4"; then
  printf 'FAIL: rate shape control failed\n' >&2
  fail=1
fi
if ! is_int "-5" || ! is_int "5" || is_int "5.0"; then
  printf 'FAIL: integer shape control failed\n' >&2
  fail=1
fi

# Phase: legacy mode alias maps to canonical emitted serve-carrier label.
legacy_out="$(mktemp "${TMPDIR:-/tmp}/bench-decomp-legacy-peer.XXXXXX")"
legacy_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-decomp-legacy-peer-in.XXXXXX")"
mkfifo "$legacy_fifo"
nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode h2-serve' \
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
  printf 'FAIL legacy-alias: legacy --mode h2-serve printed no PORT line\n' >&2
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
  nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-h2-decomp --port "$1"' _ "$port" \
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
# value; rows binds the declared pipeline order; passes and iterations share
# one line and both keys are credited from it; the caveat binds the
# workstation-baseline requirement.
declare -A meta_seen=()
declare -A meta_line=()
while IFS= read -r line; do
  case "$line" in
  "decomp-meta "*)
    body="${line#decomp-meta }"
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
for key in timestamp lean_version git_head rows passes iterations cycle throughput peer allocations caveat; do
  if [ "${meta_seen[$key]:-0}" -ne 1 ]; then
    printf 'FAIL meta: key %s present %s times, expected exactly 1\n' \
      "$key" "${meta_seen[$key]:-0}" >&2
    fail=1
  fi
done
for key in timestamp lean_version git_head rows passes cycle throughput peer allocations caveat; do
  if [ -z "${meta_line[$key]:-}" ]; then
    printf 'FAIL meta: key %s is not the first key of its own line\n' "$key" >&2
    fail=1
  fi
done
if [ -n "${meta_line[rows]:-}" ] && [ "${meta_line[rows]}" != "decomp-meta rows=$expected_rows" ]; then
  printf 'FAIL meta: rows line does not name the six declared rows in pipeline order\n' >&2
  fail=1
fi
# shellcheck disable=SC2016
passes_re='^decomp-meta passes=2 iterations=[0-9]+$'
if [ -n "${meta_line[passes]:-}" ] && ! [[ ${meta_line[passes]} =~ ${passes_re} ]]; then
  printf 'FAIL meta: passes/iterations line does not carry passes=2 and a numeric iterations on one line\n' >&2
  fail=1
fi
if ! grep -q '^decomp-meta peer=bench-serving --mode h2-carrier-group-pinned-streaming' "$decomp_log"; then
  printf 'FAIL meta: peer line does not name bench-serving --mode h2-carrier-group-pinned-streaming\n' >&2
  fail=1
fi
if ! grep -q '^decomp-meta allocations=.*no per-op allocation counter' "$decomp_log"; then
  printf 'FAIL meta: allocations line does not carry the no-per-op-allocation-counter statement\n' >&2
  fail=1
fi
if ! grep -q '^decomp-meta caveat=.*workstation development-loop baselines.*reference gcloud instance$' "$decomp_log"; then
  printf 'FAIL meta: caveat line does not carry the workstation-baseline requirement\n' >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS meta: required keys exactly once, rows and shared passes bound, caveat present\n'
fi

# Phase: validation lines — exactly one `decomp validation <row>=ok` per
# declared row.
declare -A validation_seen=()
validation_count=0
validation_re='^decomp validation ([a-z0-9-]+)=ok$'
while IFS= read -r line; do
  if [[ $line =~ ${validation_re} ]]; then
    row="${BASH_REMATCH[1]}"
    validation_count=$((validation_count + 1))
    validation_seen[$row]=$((${validation_seen[$row]:-0} + 1))
  elif [ "${line#decomp validation }" != "$line" ]; then
    printf 'FAIL validation: malformed line %s\n' "$line" >&2
    fail=1
  fi
done <"$decomp_log"
if [ "$validation_count" -ne 6 ]; then
  printf 'FAIL validation: %d lines, expected exactly 6 (one per declared row)\n' \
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
  printf 'PASS validation: 6 rows ok exactly once\n'
fi

# Phase: component lines — shape, binding, pass-major pipeline order.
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
      printf 'FAIL component: row %s is not one of the declared six\n' "$row" >&2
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
  elif [ "${line#decomp component }" != "$line" ]; then
    printf 'FAIL component: malformed line %s\n' "$line" >&2
    fail=1
  fi
done <"$decomp_log"
if [ "$component_count" -ne 12 ]; then
  printf 'FAIL component: %d lines, expected exactly 12 (6 rows x 2 passes)\n' \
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
  printf 'PASS component: 12 lines, pass-major pipeline order, shapes bound\n'
fi

# Phase: cycle lines — shape, binding, pass order 1 2.
declare -A cycle_seen=()
declare -A cycle_lineno=()
cycle_count=0
cycle_order=""
cycle_re='^decomp cycle ([1-9][0-9]*) requests=[0-9]+ p50=([^ ]+) p99=([^ ]+)$'
lineno=0
while IFS= read -r line; do
  lineno=$((lineno + 1))
  if [[ $line =~ ${cycle_re} ]]; then
    pass="${BASH_REMATCH[1]}"
    p50="${BASH_REMATCH[2]}"
    p99="${BASH_REMATCH[3]}"
    if ! is_latency "$p50" || ! is_latency "$p99"; then
      printf 'FAIL cycle: malformed values in %s\n' "$line" >&2
      fail=1
      continue
    fi
    case "$pass" in
    1 | 2) ;;
    *)
      printf 'FAIL cycle: pass %s is not one of the declared passes 1 2\n' "$pass" >&2
      fail=1
      continue
      ;;
    esac
    cycle_count=$((cycle_count + 1))
    cycle_seen[$pass]=$((${cycle_seen[$pass]:-0} + 1))
    cycle_order="$cycle_order $pass"
    cycle_lineno[$pass]=$lineno
  elif [ "${line#decomp cycle }" != "$line" ]; then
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

# Phase: throughput lines — shape, binding, pass order 1 2.
declare -A throughput_seen=()
declare -A throughput_lineno=()
throughput_count=0
throughput_order=""
throughput_re='^decomp throughput ([1-9][0-9]*) req_s=([^ ]+)$'
lineno=0
while IFS= read -r line; do
  lineno=$((lineno + 1))
  if [[ $line =~ ${throughput_re} ]]; then
    pass="${BASH_REMATCH[1]}"
    rate="${BASH_REMATCH[2]}"
    if ! is_rate "$rate"; then
      printf 'FAIL throughput: malformed rate in %s\n' "$line" >&2
      fail=1
      continue
    fi
    case "$pass" in
    1 | 2) ;;
    *)
      printf 'FAIL throughput: pass %s is not one of the declared passes 1 2\n' "$pass" >&2
      fail=1
      continue
      ;;
    esac
    throughput_count=$((throughput_count + 1))
    throughput_seen[$pass]=$((${throughput_seen[$pass]:-0} + 1))
    throughput_order="$throughput_order $pass"
    throughput_lineno[$pass]=$lineno
  elif [ "${line#decomp throughput }" != "$line" ]; then
    printf 'FAIL throughput: malformed line %s\n' "$line" >&2
    fail=1
  fi
done <"$decomp_log"
if [ "$throughput_count" -ne 2 ]; then
  printf 'FAIL throughput: %d lines, expected exactly 2 (one per pass)\n' \
    "$throughput_count" >&2
  fail=1
fi
if [ "$throughput_order" != " 1 2" ]; then
  printf 'FAIL throughput: pass order %s, expected 1 2\n' "${throughput_order:-<none>}" >&2
  fail=1
fi
for pass in 1 2; do
  if [ "${throughput_seen[$pass]:-0}" -ne 1 ]; then
    printf 'FAIL throughput: pass %s seen %s times, expected exactly 1\n' \
      "$pass" "${throughput_seen[$pass]:-0}" >&2
    fail=1
  fi
done
if [ "$fail" -eq 0 ]; then
  printf 'PASS throughput: 2 lines, pass order 1 2, shapes bound\n'
fi

# Phase: remainder lines — integer shape (optional leading minus), pass order
# 1 2, each printed after that pass's cycle and throughput lines.
declare -A remainder_seen=()
declare -A remainder_lineno=()
remainder_count=0
remainder_order=""
remainder_re='^decomp remainder ([1-9][0-9]*) ns=([^ ]+)$'
lineno=0
while IFS= read -r line; do
  lineno=$((lineno + 1))
  if [[ $line =~ ${remainder_re} ]]; then
    pass="${BASH_REMATCH[1]}"
    value="${BASH_REMATCH[2]}"
    if ! is_int "$value"; then
      printf 'FAIL remainder: malformed value in %s\n' "$line" >&2
      fail=1
      continue
    fi
    case "$pass" in
    1 | 2) ;;
    *)
      printf 'FAIL remainder: pass %s is not one of the declared passes 1 2\n' "$pass" >&2
      fail=1
      continue
      ;;
    esac
    remainder_count=$((remainder_count + 1))
    remainder_seen[$pass]=$((${remainder_seen[$pass]:-0} + 1))
    remainder_order="$remainder_order $pass"
    remainder_lineno[$pass]=$lineno
  elif [ "${line#decomp remainder }" != "$line" ]; then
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
  if [ -n "${remainder_lineno[$pass]:-}" ] && [ -n "${throughput_lineno[$pass]:-}" ] &&
    [ "${remainder_lineno[$pass]}" -le "${throughput_lineno[$pass]}" ]; then
    printf 'FAIL remainder: pass %s is not printed after that pass'\''s throughput line\n' \
      "$pass" >&2
    fail=1
  fi
done
if [ "$fail" -eq 0 ]; then
  printf 'PASS remainder: 2 lines, pass order 1 2, printed after cycle and throughput\n'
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

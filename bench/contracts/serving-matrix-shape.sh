#!/usr/bin/env bash
# Contract: the serving matrix driver runs every arm — ours and the anchors —
# in alternating rounds and reports keyed structure only.
#
# Actor: a caller running the matrix driver from the repository root with small
# honest parameters; the driver itself starts bench-serving, the anchor servers,
# and h2load.
# Boundary: the driver's stdout (meta and matrix lines), its exit status, and
# the raw per-(arm, round) files it writes. Nothing inside the routes, the
# anchors, the runtime, or the harness is reached.
# Outcome: the driver exits 0 within a bounded wait and prints the keyed meta
# lines (timestamp, h2load_version, git_head, uname, caveat, matched_concurrency,
# arms, and the five anchor-toolchain versions) plus exactly one summary line
# per (arm, round) of the twenty declared arms and round count, arms appearing
# in the declared order within each round, including the four added arms
# (`h2-inline-4`, `h2-shared`, `h2-shared-m1`, `h2-shared-4`) and the added
# `h2-shared` mode binding, each line matching `matrix <round>
# <arm> url_port=<digits> req_s=<number> p50=<number+unit> p99=<number+unit>`,
# and a non-empty raw file per (arm, round). Each measured Lean arm's matrix
# line is immediately followed by its `matrix-carrier` rows with round, arm,
# mode (including `h2-shared`), worker-order carrier binding, and cadence
# literal; anchor arms and the warmup emit none. Figure and snapshot values are
# deliberately never asserted.
# Run from the repository root.
set -u

fail=0
rounds=2
nrequests=200
out_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-matrix-out.XXXXXX")"
driver_log="$(mktemp "${TMPDIR:-/tmp}/bench-matrix-log.XXXXXX")"
trap 'rm -rf "$out_dir" "$driver_log"' EXIT

is_number() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]
}

is_latency() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$ ]]
}

declare -A meta_seen=()
declare -A cell_seen=()
declare -A round_order=()

# The pattern is a fixed program constant, not an expression of this shell.
# shellcheck disable=SC2016
matrix_line_re='^matrix ([1-9][0-9]*) (h1-serve|h1-shared|h1-dispatched-1|h1-dispatched-n|h1-dispatched-mailbox|h2-serve|h2-serve-m1|h2-serve-4|h2-inline|h2-inline-m1|h2-inline-4|h2-shared|h2-shared-m1|h2-shared-4|node-h1|node-h2|node-h2-m1|hyper-h1|hyper-h2|hyper-h2-m1) url_port=([0-9]+) req_s=([^ ]+) p50=([^ ]+) p99=([^ ]+)$'
# The pattern is a fixed program constant, not an expression of this shell.
# shellcheck disable=SC2016
carrier_line_re='^matrix-carrier round=([1-9][0-9]*) arm=(h1-serve|h1-shared|h1-dispatched-1|h1-dispatched-n|h1-dispatched-mailbox|h2-serve|h2-serve-m1|h2-serve-4|h2-inline|h2-inline-m1|h2-inline-4|h2-shared|h2-shared-m1|h2-shared-4) mode=(h1-serve|h1-shared|h1-dispatched-1|h1-dispatched-n|h1-dispatched-mailbox|h2-serve|h2-inline|h2-shared) carrier=([0-9]+) worker_index=([0-9]+) park_count=[0-9]+ unpark_count=[0-9]+ queue_depth=[0-9]+ pinned_depth=[0-9]+ metered=false cadence=after-route-return-before-executor-stop$'

rc=0
timeout --kill-after=10s 180s \
  nix develop "path:$PWD" -c bash bench/scripts/run-serving-matrix.sh \
  --rounds "$rounds" --nrequests "$nrequests" --out "$out_dir" \
  >"$driver_log" || rc=$?
if [ "$rc" -ne 0 ]; then
  if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
    printf 'FAIL driver: timed out within the 180s bound\n' >&2
  else
    printf 'FAIL driver: exited %d within the 180s bound\n' "$rc" >&2
  fi
  exit 1
fi
printf 'PASS driver: exit 0 within the bound\n'

# Phase: meta lines, keyed — each required key exactly once with a non-empty
# value; the caveat binds the steering's workstation-baseline requirement.
while IFS= read -r line; do
  case "$line" in
  "matrix-meta "*)
    key="${line#matrix-meta }"
    key="${key%%=*}"
    if [ -n "$key" ]; then
      meta_seen[$key]=$((${meta_seen[$key]:-0} + 1))
    fi
    ;;
  esac
done <"$driver_log"
for key in timestamp h2load_version git_head uname caveat matched_concurrency arms \
  node_version cargo_version rustc_version hyper_version tokio_version; do
  if [ "${meta_seen[$key]:-0}" -ne 1 ]; then
    printf 'FAIL meta: key %s present %s times, expected exactly 1\n' \
      "$key" "${meta_seen[$key]:-0}" >&2
    fail=1
  fi
done
for key in node_version cargo_version rustc_version hyper_version tokio_version; do
  if ! grep -q "^matrix-meta $key=.." "$driver_log"; then
    printf 'FAIL meta: key %s has an empty value\n' "$key" >&2
    fail=1
  fi
done
if ! grep -q '^matrix-meta caveat=.*workstation development-loop baselines.*reference gcloud instance$' "$driver_log"; then
  printf 'FAIL meta: caveat line does not carry the workstation-baseline requirement\n' >&2
  fail=1
fi
expected_arms='h1-serve node-h1 h1-shared hyper-h1 h1-dispatched-1 h1-dispatched-n h1-dispatched-mailbox h2-serve h2-serve-m1 h2-serve-4 h2-inline h2-inline-m1 h2-inline-4 h2-shared h2-shared-m1 h2-shared-4 node-h2 node-h2-m1 hyper-h2 hyper-h2-m1'
if ! grep -Fxq "matrix-meta arms=$expected_arms" "$driver_log"; then
  printf 'FAIL meta: arms line does not name the twenty declared arms in order\n' >&2
  fail=1
fi
if ! grep -q '^matrix-meta matched_concurrency=.*-m 1.*-m 8' "$driver_log"; then
  printf 'FAIL meta: matched_concurrency line does not state the matched -m 1/-m 8 construction\n' >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS meta: required keys exactly once with values, caveat present\n'
fi

# Phase: matrix summary lines — shape, binding, per-round declared order.
matrix_count=0
while IFS= read -r line; do
  if [[ $line =~ ${matrix_line_re} ]]; then
    rnd="${BASH_REMATCH[1]}"
    arm="${BASH_REMATCH[2]}"
    req_s="${BASH_REMATCH[4]}"
    p50="${BASH_REMATCH[5]}"
    p99="${BASH_REMATCH[6]}"
    if ! is_number "$req_s" || ! is_latency "$p50" || ! is_latency "$p99"; then
      printf 'FAIL matrix: malformed values in %s\n' "$line" >&2
      fail=1
      continue
    fi
    matrix_count=$((matrix_count + 1))
    cell_seen["$rnd:$arm"]=$((${cell_seen["$rnd:$arm"]:-0} + 1))
    round_order[$rnd]="${round_order[$rnd]:-} $arm"
  elif [ "${line#matrix }" != "$line" ]; then
    printf 'FAIL matrix: malformed summary line %s\n' "$line" >&2
    fail=1
  fi
done <"$driver_log"
if [ "$matrix_count" -ne 40 ]; then
  printf 'FAIL matrix: %d summary lines, expected exactly 40 (20 arms x 2 rounds)\n' "$matrix_count" >&2
  fail=1
fi
expected_order=" h1-serve node-h1 h1-shared hyper-h1 h1-dispatched-1 h1-dispatched-n h1-dispatched-mailbox h2-serve h2-serve-m1 h2-serve-4 h2-inline h2-inline-m1 h2-inline-4 h2-shared h2-shared-m1 h2-shared-4 node-h2 node-h2-m1 hyper-h2 hyper-h2-m1"
for rnd in 1 2; do
  if [ "${round_order[$rnd]:-}" != "$expected_order" ]; then
    printf 'FAIL matrix: round %s arm order %s, expected%s\n' \
      "$rnd" "${round_order[$rnd]:-<none>}" "$expected_order" >&2
    fail=1
  fi
done
if [ "$fail" -eq 0 ]; then
  printf 'PASS matrix: 40 lines, declared order both rounds, shapes bound\n'
fi

# Phase: carrier rows — grouping, binding, count, mode, and absence.
declare -A carrier_matrix_line=()
declare -A carrier_group_seen=()
declare -A carrier_group_line=()
carrier_total=0
carrier_before_matrix=0
carrier_ok=1
first_matrix_line=0
lineno=0
while IFS= read -r line; do
  lineno=$((lineno + 1))
  if [[ $line =~ ${matrix_line_re} ]]; then
    if [ "$first_matrix_line" -eq 0 ]; then
      first_matrix_line=$lineno
    fi
    carrier_matrix_line["${BASH_REMATCH[1]}:${BASH_REMATCH[2]}"]=$lineno
  elif [[ $line == matrix-carrier* ]]; then
    carrier_total=$((carrier_total + 1))
    if [ "$first_matrix_line" -eq 0 ]; then
      carrier_before_matrix=$((carrier_before_matrix + 1))
    fi
    if [[ $line =~ ${carrier_line_re} ]]; then
      rnd="${BASH_REMATCH[1]}"
      arm="${BASH_REMATCH[2]}"
      mode="${BASH_REMATCH[3]}"
      carrier_index="${BASH_REMATCH[4]}"
      worker_index="${BASH_REMATCH[5]}"
      case "$arm" in
      h2-serve-m1 | h2-serve-4) want_mode=h2-serve ;;
      h2-inline-m1 | h2-inline-4) want_mode=h2-inline ;;
      h2-shared | h2-shared-m1 | h2-shared-4) want_mode=h2-shared ;;
      *) want_mode="$arm" ;;
      esac
      if [ "$mode" != "$want_mode" ]; then
        printf 'FAIL carrier: round %s arm %s has mode=%s, expected %s\n' \
          "$rnd" "$arm" "$mode" "$want_mode" >&2
        carrier_ok=0
        fail=1
      fi
      gkey="$rnd:$arm"
      gseq="${carrier_group_seen[$gkey]:-0}"
      if [ "$carrier_index" -ne "$gseq" ] || [ "$worker_index" -ne "$gseq" ]; then
        printf 'FAIL carrier: round %s arm %s row %d has carrier=%s worker_index=%s, expected %d\n' \
          "$rnd" "$arm" "$gseq" "$carrier_index" "$worker_index" "$gseq" >&2
        carrier_ok=0
        fail=1
      fi
      carrier_group_line["$gkey:$gseq"]=$lineno
      carrier_group_seen[$gkey]=$((gseq + 1))
    else
      printf 'FAIL carrier: malformed matrix-carrier row %s\n' "$line" >&2
      carrier_ok=0
      fail=1
    fi
  fi
done <"$driver_log"

lean_arms="h1-serve h1-shared h1-dispatched-1 h1-dispatched-n h1-dispatched-mailbox h2-serve h2-serve-m1 h2-serve-4 h2-inline h2-inline-m1 h2-inline-4 h2-shared h2-shared-m1 h2-shared-4"
for rnd in 1 2; do
  for arm in $lean_arms; do
    case "$arm" in
    h1-dispatched-n | h2-serve-4 | h2-inline-4 | h2-shared-4) expected_n=4 ;;
    *) expected_n=1 ;;
    esac
    gkey="$rnd:$arm"
    seen="${carrier_group_seen[$gkey]:-0}"
    mline="${carrier_matrix_line[$gkey]:-0}"
    if [ "$seen" -ne "$expected_n" ]; then
      printf 'FAIL carrier: round %s arm %s has %d matrix-carrier rows, expected %d\n' \
        "$rnd" "$arm" "$seen" "$expected_n" >&2
      carrier_ok=0
      fail=1
      continue
    fi
    if [ "$mline" -eq 0 ]; then
      printf 'FAIL carrier: round %s arm %s has no matrix summary line to follow\n' \
        "$rnd" "$arm" >&2
      carrier_ok=0
      fail=1
      continue
    fi
    k=0
    while [ "$k" -lt "$expected_n" ]; do
      c_line="${carrier_group_line["$gkey:$k"]:-0}"
      want_line=$((mline + 1 + k))
      if [ "$c_line" -ne "$want_line" ]; then
        printf 'FAIL carrier: round %s arm %s row %d at line %s, expected immediately after its matrix line at line %s (position %s)\n' \
          "$rnd" "$arm" "$k" "$c_line" "$mline" "$want_line" >&2
        carrier_ok=0
        fail=1
      fi
      k=$((k + 1))
    done
  done
done

if [ "$carrier_total" -ne 52 ]; then
  printf 'FAIL carrier: %d matrix-carrier rows, expected exactly 52 for the fourteen Lean arms across two rounds\n' \
    "$carrier_total" >&2
  carrier_ok=0
  fail=1
fi

if [ "$carrier_before_matrix" -ne 0 ]; then
  printf 'FAIL carrier: %d matrix-carrier rows emitted before the first matrix line (warmup emits none)\n' \
    "$carrier_before_matrix" >&2
  carrier_ok=0
  fail=1
fi

for anchor in node-h1 node-h2 node-h2-m1 hyper-h1 hyper-h2 hyper-h2-m1; do
  hits="$(grep -cE "^matrix-carrier round=[0-9]+ arm=${anchor} " "$driver_log" || true)"
  if [ "${hits:-0}" -ne 0 ]; then
    printf 'FAIL carrier: anchor arm %s emitted %s matrix-carrier rows, expected none\n' \
      "$anchor" "$hits" >&2
    carrier_ok=0
    fail=1
  fi
done

detector_count="$(grep -c '^matrix-carrier ' "$driver_log" || true)"
if [ "${detector_count:-0}" -ne 52 ]; then
  printf 'FAIL carrier: ^matrix-carrier detector found %s rows in the same run, expected the 52 Lean-arm rows as affirmative control\n' \
    "${detector_count:-0}" >&2
  carrier_ok=0
  fail=1
fi

if [ "$carrier_ok" -eq 1 ]; then
  printf 'PASS carrier: 52 rows grouped after the Lean matrix lines, modes and carriers bound; anchors and warmup emit none\n'
fi

# Phase: raw files — one non-empty file per (arm, round).
for arm in h1-serve node-h1 h1-shared hyper-h1 h1-dispatched-1 h1-dispatched-n h1-dispatched-mailbox h2-serve h2-serve-m1 h2-serve-4 h2-inline h2-inline-m1 h2-inline-4 h2-shared h2-shared-m1 h2-shared-4 node-h2 node-h2-m1 hyper-h2 hyper-h2-m1; do
  for rnd in 1 2; do
    if [ "${cell_seen["$rnd:$arm"]:-0}" -ne 1 ]; then
      printf 'FAIL cells: (round %s, arm %s) seen %s times, expected exactly 1\n' \
        "$rnd" "$arm" "${cell_seen["$rnd:$arm"]:-0}" >&2
      fail=1
    fi
    if ! [ -s "$out_dir/$arm-r$rnd.txt" ]; then
      printf 'FAIL raw: %s missing or empty\n' "$out_dir/$arm-r$rnd.txt" >&2
      fail=1
    fi
  done
done
if [ "$fail" -eq 0 ]; then
  printf 'PASS raw: 40 non-empty files under the scenario out dir\n'
fi

exit "$fail"

#!/usr/bin/env bash
# Contract: the paired h2-serve-4 driver runs two server binaries in
# alternation on one host and reports keyed structure only.
#
# Actor: a caller running bench/scripts/run-paired-h2-serve-4.sh from the
# repository root with small honest parameters; the driver itself starts
# bench-serving and h2load.
# Boundary: the driver's stdout (paired-meta and paired lines), its exit
# status, and the raw per-(round, arm) files it writes under its output
# directory. Nothing inside the routes, the runtime, the server
# implementation, or the harness is reached.
# Outcome: the driver exits 0 within a bounded wait, prints the required keyed
# paired-meta lines exactly once with their values bound to the inputs, prints
# exactly 2*rounds paired lines alternating A then B per round with the keyed
# shape and numeric load/latency fields, emits no paired line for the warmup,
# and writes one non-empty raw file per (round, arm). Observed
# throughput/latency/load values and host metadata values are never asserted.
# Run from the repository root.
set -u

fail=0
rounds=2
nrequests=200
warmup=50
git_head_a_value=contract-arm-a
git_head_b_value=contract-arm-b
leanin_a_value=contract-leanin-a
leanin_b_value=contract-leanin-b
server_bin="${BENCH_PAIRED_SERVER_BIN:-bench/.lake/build/bin/bench-serving}"
if [ ! -x "$server_bin" ]; then
  printf 'FAIL setup: %s is not executable; build it with nix develop "path:$PWD" -c bash -c '\''cd bench && lake build bench-serving'\''\n' "$server_bin" >&2
  exit 1
fi

out_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-paired-out.XXXXXX")"
driver_log="$(mktemp "${TMPDIR:-/tmp}/bench-paired-log.XXXXXX")"
trap 'rm -rf "$out_dir" "$driver_log"' EXIT

is_number() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]
}

is_latency() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$ ]]
}

rc=0
timeout --kill-after=10s 180s \
  nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serve-4.sh \
  --server-a "$server_bin" --server-b "$server_bin" \
  --git-head-a "$git_head_a_value" --git-head-b "$git_head_b_value" \
  --leanin-a "$leanin_a_value" --leanin-b "$leanin_b_value" \
  --rounds "$rounds" --nrequests "$nrequests" --warmup "$warmup" \
  --out "$out_dir" >"$driver_log" 2>&1 || rc=$?
if [ "$rc" -ne 0 ]; then
  if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
    printf 'FAIL driver: timed out within the 180s bound\n' >&2
  else
    printf 'FAIL driver: exited %d within the 180s bound\n' "$rc" >&2
  fi
  tail -n 20 "$driver_log" >&2
  exit 1
fi
printf 'PASS driver: exit 0 within the bound\n'

# Phase: meta lines, keyed — each required key exactly once; fixed and
# input-bound lines match exactly; host metadata keys have non-empty values.
declare -A meta_seen=()
while IFS= read -r line; do
  case "$line" in
  "paired-meta "*)
    key="${line#paired-meta }"
    key="${key%%=*}"
    if [ -n "$key" ]; then
      meta_seen[$key]=$((${meta_seen[$key]:-0} + 1))
    fi
    ;;
  esac
done <"$driver_log"
for key in timestamp h2load_version lean_version uname nproc cpu_model governor \
  git_head_a git_head_b leanin_a leanin_b server_a server_b mode workers requests \
  warmup rounds clients h2_max_concurrent_streams pinning caveat; do
  if [ "${meta_seen[$key]:-0}" -ne 1 ]; then
    printf 'FAIL meta: key %s present %s times, expected exactly 1\n' \
      "$key" "${meta_seen[$key]:-0}" >&2
    fail=1
  fi
done
for key in timestamp h2load_version lean_version uname nproc cpu_model governor; do
  if ! grep -q "^paired-meta $key=.." "$driver_log"; then
    printf 'FAIL meta: key %s has an empty value\n' "$key" >&2
    fail=1
  fi
done
for exact in \
  'paired-meta mode=h2-serve' \
  'paired-meta workers=4' \
  "paired-meta requests=$nrequests" \
  "paired-meta warmup=$warmup" \
  "paired-meta rounds=$rounds" \
  'paired-meta clients=4' \
  'paired-meta h2_max_concurrent_streams=8' \
  'paired-meta pinning=none' \
  "paired-meta git_head_a=$git_head_a_value" \
  "paired-meta git_head_b=$git_head_b_value" \
  "paired-meta leanin_a=$leanin_a_value" \
  "paired-meta leanin_b=$leanin_b_value" \
  "paired-meta server_a=$server_bin" \
  "paired-meta server_b=$server_bin"; do
  if ! grep -Fxq "$exact" "$driver_log"; then
    printf 'FAIL meta: missing exact line %s\n' "$exact" >&2
    fail=1
  fi
done
if ! grep -q '^paired-meta caveat=.*workstation development-loop baselines.*leased reference gcloud instance$' "$driver_log"; then
  printf 'FAIL meta: caveat line does not carry the workstation-baseline requirement\n' >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS meta: required keys exactly once with input bindings, caveat present\n'
fi

# Phase: paired summary lines — shape, alternating order, numeric values.
# The pattern is a fixed program constant, not an expression of this shell.
# shellcheck disable=SC2016
paired_line_re='^paired round=([1-9][0-9]*) arm=(A|B) url_port=([0-9]+) req_s=([^ ]+) p50=([^ ]+) p99=([^ ]+) load_before=([^ ]+) load_after=([^ ]+)$'
paired_count=0
while IFS= read -r line; do
  case "$line" in
  "paired "*)
    if [[ $line =~ ${paired_line_re} ]]; then
      paired_count=$((paired_count + 1))
      rnd="${BASH_REMATCH[1]}"
      arm="${BASH_REMATCH[2]}"
      req_s="${BASH_REMATCH[4]}"
      p50="${BASH_REMATCH[5]}"
      p99="${BASH_REMATCH[6]}"
      load_before="${BASH_REMATCH[7]}"
      load_after="${BASH_REMATCH[8]}"
      want_round=$(((paired_count + 1) / 2))
      if [ "$((paired_count % 2))" -eq 1 ]; then
        want_arm=A
      else
        want_arm=B
      fi
      if [ "$rnd" -ne "$want_round" ] || [ "$arm" != "$want_arm" ]; then
        printf 'FAIL paired: line %d has round=%s arm=%s, expected round=%d arm=%s\n' \
          "$paired_count" "$rnd" "$arm" "$want_round" "$want_arm" >&2
        fail=1
      fi
      if ! is_number "$req_s" || ! is_latency "$p50" || ! is_latency "$p99" ||
        ! is_number "$load_before" || ! is_number "$load_after"; then
        printf 'FAIL paired: malformed numeric fields in %s\n' "$line" >&2
        fail=1
      fi
    else
      printf 'FAIL paired: malformed paired line %s\n' "$line" >&2
      fail=1
    fi
    ;;
  esac
done <"$driver_log"
if [ "$paired_count" -ne $((2 * rounds)) ]; then
  printf 'FAIL paired: %d paired lines, expected exactly %d\n' \
    "$paired_count" "$((2 * rounds))" >&2
  fail=1
fi
warmup_paired_count="$(grep -c '^paired .*round=warmup' "$driver_log" || true)"
if [ "${warmup_paired_count:-0}" -ne 0 ]; then
  printf 'FAIL paired: warmup emitted %d paired line(s), expected 0\n' \
    "${warmup_paired_count:-0}" >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS paired: %d lines in alternating A/B order with bound shape\n' "$paired_count"
fi

# Phase: raw files — one non-empty file per (round, arm), exactly 4 total.
for ((rnd = 1; rnd <= rounds; rnd++)); do
  for arm in A B; do
    raw="$out_dir/$arm-r$rnd.txt"
    if ! [ -s "$raw" ]; then
      printf 'FAIL raw: missing or empty %s\n' "$raw" >&2
      fail=1
    fi
  done
done
raw_count="$(find "$out_dir" -maxdepth 1 -type f -print | wc -l)"
if [ "$raw_count" -ne $((2 * rounds)) ]; then
  printf 'FAIL raw: %d regular files in the scenario out dir, expected exactly %d\n' \
    "$raw_count" "$((2 * rounds))" >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS raw: %d non-empty files under the scenario out dir\n' "$((2 * rounds))"
fi

exit "$fail"

#!/usr/bin/env bash
# Contract: the paired h2-carrier-group-pinned-streaming-4 driver runs two
# server binaries in
# alternation on one host and reports keyed structure only. With the optional
# third-arm flags it rotates three arms and reports the same keyed structure
# with the C arm metadata included.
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
# and writes one non-empty raw file per (round, arm). With --server-c,
# --git-head-c, and --leanin-c, it prints the same keyed meta structure with
# the C input bindings, prints exactly 3*rounds paired lines rotating A B C /
# B C A / C A B by round, emits no paired line for the warmup, and writes one
# non-empty raw file per (round, arm). Observed throughput/latency/load values
# and host metadata values are never asserted.
# Run from the repository root.
set -u

fail=0
rounds=2
nrequests=200
warmup=50
git_head_a_value=contract-arm-a
git_head_b_value=contract-arm-b
git_head_c_value=contract-arm-c
leanin_a_value=contract-leanin-a
leanin_b_value=contract-leanin-b
leanin_c_value=contract-leanin-c
server_bin="${BENCH_PAIRED_SERVER_BIN:-bench/.lake/build/bin/bench-serving}"
if [ ! -x "$server_bin" ]; then
  printf 'FAIL setup: %s is not executable; build it with nix develop "path:$PWD" -c bash -c '\''cd bench && lake build bench-serving'\''\n' "$server_bin" >&2
  exit 1
fi

out_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-paired-out.XXXXXX")"
driver_log="$(mktemp "${TMPDIR:-/tmp}/bench-paired-log.XXXXXX")"
out_dir3="$(mktemp -d "${TMPDIR:-/tmp}/bench-paired-out3.XXXXXX")"
driver_log3="$(mktemp "${TMPDIR:-/tmp}/bench-paired-log3.XXXXXX")"
control_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-paired-control.XXXXXX")"
trap 'rm -rf "$out_dir" "$driver_log" "$out_dir3" "$driver_log3" "$control_dir"' EXIT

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
  if ! grep -q "^paired-meta $key=..*" "$driver_log"; then
    printf 'FAIL meta: key %s has an empty value\n' "$key" >&2
    fail=1
  fi
done
for exact in \
  'paired-meta mode=h2-carrier-group-pinned-streaming' \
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

# Phase: three-arm invocation — the optional C flags add a third arm whose
# warmup runs A B C and whose measured rounds rotate A B C / B C A / C A B.
rc3=0
timeout --kill-after=10s 180s \
  nix develop "path:$PWD" -c bash bench/scripts/run-paired-h2-serve-4.sh \
  --server-a "$server_bin" --server-b "$server_bin" --server-c "$server_bin" \
  --git-head-a "$git_head_a_value" --git-head-b "$git_head_b_value" \
  --git-head-c "$git_head_c_value" \
  --leanin-a "$leanin_a_value" --leanin-b "$leanin_b_value" \
  --leanin-c "$leanin_c_value" \
  --rounds "$rounds" --nrequests "$nrequests" --warmup "$warmup" \
  --out "$out_dir3" >"$driver_log3" 2>&1 || rc3=$?
if [ "$rc3" -ne 0 ]; then
  if [ "$rc3" -eq 124 ] || [ "$rc3" -eq 137 ]; then
    printf 'FAIL 3-arm driver: timed out within the 180s bound\n' >&2
  else
    printf 'FAIL 3-arm driver: exited %d within the 180s bound\n' "$rc3" >&2
  fi
  tail -n 20 "$driver_log3" >&2
  fail=1
else
  printf 'PASS 3-arm driver: exit 0 within the bound\n'
fi

# Phase: three-arm meta lines, keyed — every two-arm key plus the C input keys
# appears exactly once; fixed and input-bound lines match exactly.
check_meta_3arm() {
  local log="$1" tag="$2"
  local bad=0 line key exact
  local -A seen=()
  while IFS= read -r line; do
    case "$line" in
    "paired-meta "*)
      key="${line#paired-meta }"
      key="${key%%=*}"
      if [ -n "$key" ]; then
        seen[$key]=$((${seen[$key]:-0} + 1))
      fi
      ;;
    esac
  done <"$log"
  for key in timestamp h2load_version lean_version uname nproc cpu_model governor \
    git_head_a git_head_b git_head_c leanin_a leanin_b leanin_c server_a server_b \
    server_c mode workers requests warmup rounds clients \
    h2_max_concurrent_streams pinning caveat; do
    if [ "${seen[$key]:-0}" -ne 1 ]; then
      printf 'FAIL meta %s: key %s present %s times, expected exactly 1\n' \
        "$tag" "$key" "${seen[$key]:-0}" >&2
      bad=1
    fi
  done
  for key in timestamp h2load_version lean_version uname nproc cpu_model governor; do
    if ! grep -q "^paired-meta $key=..*" "$log"; then
      printf 'FAIL meta %s: key %s has an empty value\n' "$tag" "$key" >&2
      bad=1
    fi
  done
  for exact in \
    'paired-meta mode=h2-carrier-group-pinned-streaming' \
    'paired-meta workers=4' \
    "paired-meta requests=$nrequests" \
    "paired-meta warmup=$warmup" \
    "paired-meta rounds=$rounds" \
    'paired-meta clients=4' \
    'paired-meta h2_max_concurrent_streams=8' \
    'paired-meta pinning=none' \
    "paired-meta git_head_a=$git_head_a_value" \
    "paired-meta git_head_b=$git_head_b_value" \
    "paired-meta git_head_c=$git_head_c_value" \
    "paired-meta leanin_a=$leanin_a_value" \
    "paired-meta leanin_b=$leanin_b_value" \
    "paired-meta leanin_c=$leanin_c_value" \
    "paired-meta server_a=$server_bin" \
    "paired-meta server_b=$server_bin" \
    "paired-meta server_c=$server_bin"; do
    if ! grep -Fxq "$exact" "$log"; then
      printf 'FAIL meta %s: missing exact line %s\n' "$tag" "$exact" >&2
      bad=1
    fi
  done
  if ! grep -q '^paired-meta caveat=.*workstation development-loop baselines.*leased reference gcloud instance$' "$log"; then
    printf 'FAIL meta %s: caveat line does not carry the workstation-baseline requirement\n' "$tag" >&2
    bad=1
  fi
  return "$bad"
}

if ! check_meta_3arm "$driver_log3" "3-arm"; then
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS meta 3-arm: required keys exactly once with input bindings, caveat present\n'
fi

# Phase: three-arm paired summary lines — fixed shape, rotation order, numeric
# values. The pattern is a fixed program constant, not an expression of this
# shell.
# shellcheck disable=SC2016
paired_line_re3='^paired round=([1-9][0-9]*) arm=(A|B|C) url_port=([0-9]+) req_s=([^ ]+) p50=([^ ]+) p99=([^ ]+) load_before=([^ ]+) load_after=([^ ]+)$'
check_paired_3arm() {
  local log="$1" tag="$2"
  local bad=0 line rnd arm req_s p50 p99 load_before load_after
  local count=0 want_round offset slot idx want_arm warmup_paired_count
  local arms=(A B C)
  while IFS= read -r line; do
    case "$line" in
    "paired "*)
      if [[ $line =~ ${paired_line_re3} ]]; then
        count=$((count + 1))
        rnd="${BASH_REMATCH[1]}"
        arm="${BASH_REMATCH[2]}"
        req_s="${BASH_REMATCH[4]}"
        p50="${BASH_REMATCH[5]}"
        p99="${BASH_REMATCH[6]}"
        load_before="${BASH_REMATCH[7]}"
        load_after="${BASH_REMATCH[8]}"
        want_round=$(((count + 2) / 3))
        offset=$(((want_round - 1) % 3))
        slot=$(((count - 1) % 3))
        idx=$(((offset + slot) % 3))
        want_arm="${arms[$idx]}"
        if [ "$rnd" -ne "$want_round" ] || [ "$arm" != "$want_arm" ]; then
          printf 'FAIL paired %s: line %d has round=%s arm=%s, expected round=%d arm=%s\n' \
            "$tag" "$count" "$rnd" "$arm" "$want_round" "$want_arm" >&2
          bad=1
        fi
        if ! is_number "$req_s" || ! is_latency "$p50" || ! is_latency "$p99" ||
          ! is_number "$load_before" || ! is_number "$load_after"; then
          printf 'FAIL paired %s: malformed numeric fields in %s\n' "$tag" "$line" >&2
          bad=1
        fi
      else
        printf 'FAIL paired %s: malformed paired line %s\n' "$tag" "$line" >&2
        bad=1
      fi
      ;;
    esac
  done <"$log"
  if [ "$count" -ne $((3 * rounds)) ]; then
    printf 'FAIL paired %s: %d paired lines, expected exactly %d\n' \
      "$tag" "$count" "$((3 * rounds))" >&2
    bad=1
  fi
  warmup_paired_count="$(grep -c '^paired .*round=warmup' "$log" || true)"
  if [ "${warmup_paired_count:-0}" -ne 0 ]; then
    printf 'FAIL paired %s: warmup emitted %d paired line(s), expected 0\n' \
      "$tag" "${warmup_paired_count:-0}" >&2
    bad=1
  fi
  return "$bad"
}

if ! check_paired_3arm "$driver_log3" "3-arm"; then
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS paired 3-arm: %d lines in rotating A/B/C order with bound shape\n' "$((3 * rounds))"
fi

# Phase: three-arm raw files — one non-empty file per (round, arm), exactly 6
# total for two rounds.
for ((rnd = 1; rnd <= rounds; rnd++)); do
  for arm in A B C; do
    raw="$out_dir3/$arm-r$rnd.txt"
    if ! [ -s "$raw" ]; then
      printf 'FAIL raw 3-arm: missing or empty %s\n' "$raw" >&2
      fail=1
    fi
  done
done
raw_count3="$(find "$out_dir3" -maxdepth 1 -type f -print | wc -l)"
if [ "$raw_count3" -ne $((3 * rounds)) ]; then
  printf 'FAIL raw 3-arm: %d regular files in the scenario out dir, expected exactly %d\n' \
    "$raw_count3" "$((3 * rounds))" >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS raw 3-arm: %d non-empty files under the scenario out dir\n' "$((3 * rounds))"
fi

# Self-controls: the same meta and rotation detectors must reject a log missing
# the C metadata key and one whose second round does not rotate, and accept the
# well-formed control.
control_positive="$control_dir/positive.log"
control_missing_c="$control_dir/missing-c.log"
control_bad_rotation="$control_dir/bad-rotation.log"
control_err="$control_dir/detector.err"
cat >"$control_positive" <<EOF
paired-meta timestamp=2026-01-01T00:00:00Z
paired-meta h2load_version=nghttp2-control
paired-meta lean_version=Lean-control
paired-meta uname=Linux-control
paired-meta nproc=16
paired-meta cpu_model=control-cpu
paired-meta governor=unknown
paired-meta git_head_a=$git_head_a_value
paired-meta git_head_b=$git_head_b_value
paired-meta git_head_c=$git_head_c_value
paired-meta leanin_a=$leanin_a_value
paired-meta leanin_b=$leanin_b_value
paired-meta leanin_c=$leanin_c_value
paired-meta server_a=$server_bin
paired-meta server_b=$server_bin
paired-meta server_c=$server_bin
paired-meta mode=h2-carrier-group-pinned-streaming
paired-meta workers=4
paired-meta requests=$nrequests
paired-meta warmup=$warmup
paired-meta rounds=$rounds
paired-meta clients=4
paired-meta h2_max_concurrent_streams=8
paired-meta pinning=none
paired-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance
paired round=1 arm=A url_port=10001 req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
paired round=1 arm=B url_port=10002 req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
paired round=1 arm=C url_port=10003 req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
paired round=2 arm=B url_port=10004 req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
paired round=2 arm=C url_port=10005 req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
paired round=2 arm=A url_port=10006 req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
EOF
grep -v '^paired-meta git_head_c=' "$control_positive" >"$control_missing_c"
grep -v '^paired ' "$control_positive" >"$control_bad_rotation"
cat >>"$control_bad_rotation" <<'EOF'
paired round=1 arm=A url_port=10001 req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
paired round=1 arm=B url_port=10002 req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
paired round=1 arm=C url_port=10003 req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
paired round=2 arm=A url_port=10004 req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
paired round=2 arm=B url_port=10005 req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
paired round=2 arm=C url_port=10006 req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
EOF

positive_ok=1
if ! check_meta_3arm "$control_positive" "control-positive" >/dev/null 2>"$control_err"; then
  positive_ok=0
  printf 'FAIL self-control: meta detector rejected the positive control\n' >&2
  cat "$control_err" >&2
fi
if ! check_paired_3arm "$control_positive" "control-positive" >/dev/null 2>"$control_err"; then
  positive_ok=0
  printf 'FAIL self-control: rotation detector rejected the positive control\n' >&2
  cat "$control_err" >&2
fi
if [ "$positive_ok" -eq 1 ]; then
  printf 'PASS self-control: meta and rotation detectors accept the positive control\n'
else
  fail=1
fi
if check_meta_3arm "$control_missing_c" "control-negative" >/dev/null 2>"$control_err"; then
  printf 'FAIL self-control: meta detector accepted a log missing paired-meta git_head_c\n' >&2
  fail=1
elif grep -q 'git_head_c' "$control_err"; then
  printf 'PASS self-control: meta detector rejects missing git_head_c\n'
else
  printf 'FAIL self-control: meta detector rejected the missing-C fixture for the wrong reason\n' >&2
  cat "$control_err" >&2
  fail=1
fi
if check_paired_3arm "$control_bad_rotation" "control-negative" >/dev/null 2>"$control_err"; then
  printf 'FAIL self-control: rotation detector accepted round 2 A B C\n' >&2
  fail=1
elif grep -q 'has round=2 arm=A, expected round=2 arm=B' "$control_err"; then
  printf 'PASS self-control: rotation detector rejects round 2 A B C\n'
else
  printf 'FAIL self-control: rotation detector rejected the bad-rotation fixture for the wrong reason\n' >&2
  cat "$control_err" >&2
  fail=1
fi

exit "$fail"

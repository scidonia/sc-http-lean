#!/usr/bin/env bash
# Contract: the paired serving driver runs two server binaries in alternation
# under h2load --h1 on one host and reports keyed structure only.
#
# Actor: a caller running bench/scripts/run-paired-serving.sh from the
# repository root with tiny honest parameters; the driver itself starts the
# two bench-serving binaries on loopback ports and runs h2load --h1.
# Boundary: the driver's stdout (pairsrv-meta and pairsrv lines), its exit
# status, and the raw per-(round, arm) files it writes under its output
# directory. Nothing inside the server, the h2load parsing internals, or the
# harness is reached.
# Outcome: the driver exits 0 within a bounded wait, prints the required keyed
# pairsrv-meta lines exactly once with their values bound to the inputs, prints
# exactly 2*rounds pairsrv lines alternating A then B per round with the keyed
# shape and numeric load/latency fields, emits no pairsrv line for the warmup,
# and writes one non-empty raw file per (round, arm). Its default canonical
# mode is `h1-carrier-group-pinned-dispatch-mailbox`; the legacy mode alias
# `h1-dispatched-mailbox` is accepted as input and emits the canonical mode
# label and shape. Observed
# throughput/latency/load values and host metadata values are never asserted.
# Invalid inputs and a missing server binary exit nonzero quickly under the
# same interface. Run from the repository root.
set -u

fail=0
rounds=2
nrequests=200
warmup=50
clients=4
mode_value=h1-carrier-group-pinned-dispatch-mailbox
legacy_mode_value=h1-dispatched-mailbox
workers_value=1
git_head_a_value=contract-arm-a
git_head_b_value=contract-arm-b
leanin_a_value=contract-leanin-a
leanin_b_value=contract-leanin-b
server_bin="${BENCH_PAIRED_SERVER_BIN:-bench/.lake/build/bin/bench-serving}"
if [ ! -x "$server_bin" ]; then
  # shellcheck disable=SC2016
  printf 'FAIL setup: %s is not executable; build it with nix develop "path:$PWD" -c bash -c '\''cd bench && lake build bench-serving'\''\n' "$server_bin" >&2
  exit 1
fi

out_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-paired-serving-out.XXXXXX")"
driver_log="$(mktemp "${TMPDIR:-/tmp}/bench-paired-serving-log.XXXXXX")"
control_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-paired-serving-control.XXXXXX")"
trap 'rm -rf "$out_dir" "$driver_log" "$control_dir"' EXIT

is_number() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]
}

is_latency() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$ ]]
}

check_meta() {
  # $1 = driver log, $2 = label.
  local log="$1" tag="$2"
  local bad=0 line key exact
  local -A seen=()
  while IFS= read -r line; do
    case "$line" in
    "pairsrv-meta "*)
      key="${line#pairsrv-meta }"
      key="${key%%=*}"
      if [ -n "$key" ]; then
        seen[$key]=$((${seen[$key]:-0} + 1))
      fi
      ;;
    esac
  done <"$log"
  for key in timestamp h2load_version lean_version uname nproc cpu_model governor \
    git_head_a git_head_b leanin_a leanin_b server_a server_b mode workers requests \
    warmup rounds clients pinning caveat; do
    if [ "${seen[$key]:-0}" -ne 1 ]; then
      printf 'FAIL meta %s: key %s present %s times, expected exactly 1\n' \
        "$tag" "$key" "${seen[$key]:-0}" >&2
      bad=1
    fi
  done
  for key in timestamp h2load_version lean_version uname nproc cpu_model governor; do
    if ! grep -q "^pairsrv-meta $key=..*" "$log"; then
      printf 'FAIL meta %s: key %s has an empty value\n' "$tag" "$key" >&2
      bad=1
    fi
  done
  for exact in \
    "pairsrv-meta mode=$mode_value" \
    "pairsrv-meta workers=$workers_value" \
    "pairsrv-meta requests=$nrequests" \
    "pairsrv-meta warmup=$warmup" \
    "pairsrv-meta rounds=$rounds" \
    "pairsrv-meta clients=$clients" \
    'pairsrv-meta pinning=none' \
    "pairsrv-meta git_head_a=$git_head_a_value" \
    "pairsrv-meta git_head_b=$git_head_b_value" \
    "pairsrv-meta leanin_a=$leanin_a_value" \
    "pairsrv-meta leanin_b=$leanin_b_value" \
    "pairsrv-meta server_a=$server_bin" \
    "pairsrv-meta server_b=$server_bin"; do
    if ! grep -Fxq "$exact" "$log"; then
      printf 'FAIL meta %s: missing exact line %s\n' "$tag" "$exact" >&2
      bad=1
    fi
  done
  if ! grep -q '^pairsrv-meta caveat=.*workstation development-loop baselines.*leased reference gcloud instance$' "$log"; then
    printf 'FAIL meta %s: caveat line does not carry the workstation-baseline requirement\n' "$tag" >&2
    bad=1
  fi
  return "$bad"
}

check_pairsrv() {
  # $1 = driver log, $2 = label.
  local log="$1" tag="$2"
  local bad=0 line rnd arm req_s p50 p99 load_before load_after
  local count=0 want_round want_arm warmup_count
  # The pattern is a fixed program constant, not an expression of this shell.
  # shellcheck disable=SC2016
  local pairsrv_line_re='^pairsrv ([1-9][0-9]*) (A|B) req_s=([^ ]+) p50=([^ ]+) p99=([^ ]+) load_before=([^ ]+) load_after=([^ ]+)$'
  while IFS= read -r line; do
    case "$line" in
    "pairsrv "*)
      if [[ $line =~ ${pairsrv_line_re} ]]; then
        count=$((count + 1))
        rnd="${BASH_REMATCH[1]}"
        arm="${BASH_REMATCH[2]}"
        req_s="${BASH_REMATCH[3]}"
        p50="${BASH_REMATCH[4]}"
        p99="${BASH_REMATCH[5]}"
        load_before="${BASH_REMATCH[6]}"
        load_after="${BASH_REMATCH[7]}"
        want_round=$(((count + 1) / 2))
        if [ "$((count % 2))" -eq 1 ]; then
          want_arm=A
        else
          want_arm=B
        fi
        if [ "$rnd" -ne "$want_round" ] || [ "$arm" != "$want_arm" ]; then
          printf 'FAIL pairsrv %s: line %d has round=%s arm=%s, expected round=%d arm=%s\n' \
            "$tag" "$count" "$rnd" "$arm" "$want_round" "$want_arm" >&2
          bad=1
        fi
        if ! is_number "$req_s" || ! is_latency "$p50" || ! is_latency "$p99" ||
          ! is_number "$load_before" || ! is_number "$load_after"; then
          printf 'FAIL pairsrv %s: malformed numeric fields in %s\n' "$tag" "$line" >&2
          bad=1
        fi
      else
        printf 'FAIL pairsrv %s: malformed pairsrv line %s\n' "$tag" "$line" >&2
        bad=1
      fi
      ;;
    esac
  done <"$log"
  if [ "$count" -ne $((2 * rounds)) ]; then
    printf 'FAIL pairsrv %s: %d measured lines, expected exactly %d\n' \
      "$tag" "$count" "$((2 * rounds))" >&2
    bad=1
  fi
  warmup_count="$(grep -c '^pairsrv warmup ' "$log" || true)"
  if [ "${warmup_count:-0}" -ne 0 ]; then
    printf 'FAIL pairsrv %s: warmup emitted %d pairsrv line(s), expected 0\n' \
      "$tag" "${warmup_count:-0}" >&2
    bad=1
  fi
  return "$bad"
}

check_raw() {
  # $1 = output directory, $2 = label.
  local dir="$1" tag="$2"
  local bad=0 rnd arm raw raw_count
  for ((rnd = 1; rnd <= rounds; rnd++)); do
    for arm in A B; do
      raw="$dir/$arm-r$rnd.txt"
      if ! [ -s "$raw" ]; then
        printf 'FAIL raw %s: missing or empty %s\n' "$tag" "$raw" >&2
        bad=1
      fi
    done
  done
  raw_count="$(find "$dir" -maxdepth 1 -type f -print | wc -l)"
  if [ "$raw_count" -ne $((2 * rounds)) ]; then
    printf 'FAIL raw %s: %d regular files in %s, expected exactly %d\n' \
      "$tag" "$raw_count" "$dir" "$((2 * rounds))" >&2
    bad=1
  fi
  return "$bad"
}

check_refusal() {
  # $1 = label; then expected stderr substrings up to "--"; then driver args.
  local label="$1"
  shift
  local -a wants=()
  while [ "$#" -gt 0 ] && [ "$1" != "--" ]; do
    wants+=("$1")
    shift
  done
  if [ "$#" -gt 0 ]; then
    shift
  fi
  local log="$control_dir/refusal-$label.out"
  local err="$control_dir/refusal-$label.err"
  local rc=0 want
  timeout --kill-after=1s 60s \
    nix develop "path:$PWD" -c bash bench/scripts/run-paired-serving.sh "$@" \
    >"$log" 2>"$err" || rc=$?
  if [ "$rc" -eq 0 ]; then
    printf 'FAIL refusal %s: exited 0, expected a nonzero refusal\n' "$label" >&2
    return 1
  fi
  if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
    printf 'FAIL refusal %s: timed out (rc=%d), expected a bounded refusal\n' "$label" "$rc" >&2
    return 1
  fi
  for want in "${wants[@]}"; do
    if ! grep -Fq -- "$want" "$err"; then
      printf 'FAIL refusal %s: stderr does not name %s\n' "$label" "$want" >&2
      tail -n 5 "$err" >&2
      return 1
    fi
  done
  printf 'PASS refusal %s: exit %d with %s on stderr\n' "$label" "$rc" "${wants[*]}"
  return 0
}

check_reject() {
  # $1 = label, $2 = expected diagnostic substring, $3 = check function,
  # remaining arguments passed to the check function.
  local label="$1" want="$2" check_fn="$3"
  shift 3
  local err="$control_dir/reject-$label.err"
  if "$check_fn" "$@" >/dev/null 2>"$err"; then
    printf 'FAIL self-control: detector accepted %s, expected rejection naming %s\n' \
      "$label" "$want" >&2
    return 1
  fi
  if ! grep -Fq -- "$want" "$err"; then
    printf 'FAIL self-control: detector rejected %s for the wrong reason, expected %s\n' \
      "$label" "$want" >&2
    cat "$err" >&2
    return 1
  fi
  printf 'PASS self-control: %s rejected with %s\n' "$label" "$want"
  return 0
}

common_args=(
  --workers "$workers_value"
  --server-a "$server_bin" --server-b "$server_bin"
  --git-head-a "$git_head_a_value" --git-head-b "$git_head_b_value"
  --leanin-a "$leanin_a_value" --leanin-b "$leanin_b_value"
  --rounds "$rounds" --nrequests "$nrequests" --warmup "$warmup"
  --clients "$clients"
)

rc=0
timeout --kill-after=10s 240s \
  nix develop "path:$PWD" -c bash bench/scripts/run-paired-serving.sh \
  "${common_args[@]}" --out "$out_dir" >"$driver_log" 2>&1 || rc=$?
if [ "$rc" -ne 0 ]; then
  if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
    printf 'FAIL driver: timed out within the 240s bound\n' >&2
  else
    printf 'FAIL driver: exited %d within the 240s bound\n' "$rc" >&2
  fi
  tail -n 20 "$driver_log" >&2
  exit 1
fi
printf 'PASS driver: exit 0 within the bound\n'

if check_meta "$driver_log" driver; then
  printf 'PASS meta: required keys exactly once with input bindings, caveat present\n'
else
  fail=1
fi

if check_pairsrv "$driver_log" driver; then
  printf 'PASS pairsrv: %d lines in alternating A/B order with bound shape\n' "$((2 * rounds))"
else
  fail=1
fi

if check_raw "$out_dir" driver; then
  printf 'PASS raw: %d non-empty files under the scenario out dir\n' "$((2 * rounds))"
else
  fail=1
fi

# Phase: legacy mode alias acceptance maps to the canonical emitted label and
# the same keyed shape.
legacy_out="$(mktemp -d "${TMPDIR:-/tmp}/bench-paired-serving-legacy-out.XXXXXX")"
legacy_log="$(mktemp "${TMPDIR:-/tmp}/bench-paired-serving-legacy-log.XXXXXX")"
trap 'rm -rf "$out_dir" "$driver_log" "$control_dir" "$legacy_out" "$legacy_log"' EXIT
legacy_args=("${common_args[@]}" --mode "$legacy_mode_value")
legacy_rc=0
timeout --kill-after=10s 240s \
  nix develop "path:$PWD" -c bash bench/scripts/run-paired-serving.sh \
  "${legacy_args[@]}" --out "$legacy_out" >"$legacy_log" 2>&1 || legacy_rc=$?
if [ "$legacy_rc" -ne 0 ]; then
  printf 'FAIL legacy-alias: driver exited %d within the 240s bound\n' "$legacy_rc" >&2
  tail -n 20 "$legacy_log" >&2
  fail=1
else
  if ! check_meta "$legacy_log" legacy-alias; then
    fail=1
  fi
  if ! check_pairsrv "$legacy_log" legacy-alias; then
    fail=1
  fi
  if ! check_raw "$legacy_out" legacy-alias; then
    fail=1
  fi
  if grep -Fq "pairsrv-meta mode=$legacy_mode_value" "$legacy_log"; then
    printf 'FAIL legacy-alias: legacy mode %s appeared in emitted meta\n' \
      "$legacy_mode_value" >&2
    fail=1
  else
    printf 'PASS legacy-alias: --mode %s accepted and emits canonical %s labels\n' \
      "$legacy_mode_value" "$mode_value"
  fi
fi

# Negative controls: invalid inputs and a missing binary refuse with a fast
# nonzero exit under the same interface.
check_refusal unknown-flag 'usage:' 'unknown argument' -- \
  "${common_args[@]}" --bogus-flag --out "$control_dir/neg-out" || fail=1
check_refusal rounds-zero '--rounds' -- \
  "${common_args[@]}" --rounds 0 --out "$control_dir/neg-out" || fail=1
check_refusal missing-server 'server A binary missing' -- \
  "${common_args[@]}" --server-a /nonexistent/bench-serving \
  --out "$control_dir/neg-out" || fail=1

# Self-controls: the same meta, pairsrv, and raw detectors accept a well-formed
# synthetic fixture and reject mutated fixtures with their expected diagnostic.
control_positive="$control_dir/positive.log"
cat >"$control_positive" <<EOF
pairsrv-meta timestamp=2026-01-01T00:00:00Z
pairsrv-meta h2load_version=nghttp2-control
pairsrv-meta lean_version=Lean-control
pairsrv-meta uname=Linux-control
pairsrv-meta nproc=16
pairsrv-meta cpu_model=control-cpu
pairsrv-meta governor=unknown
pairsrv-meta git_head_a=$git_head_a_value
pairsrv-meta git_head_b=$git_head_b_value
pairsrv-meta leanin_a=$leanin_a_value
pairsrv-meta leanin_b=$leanin_b_value
pairsrv-meta server_a=$server_bin
pairsrv-meta server_b=$server_bin
pairsrv-meta mode=$mode_value
pairsrv-meta workers=$workers_value
pairsrv-meta requests=$nrequests
pairsrv-meta warmup=$warmup
pairsrv-meta rounds=$rounds
pairsrv-meta clients=$clients
pairsrv-meta pinning=none
pairsrv-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance
pairsrv 1 A req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 1 B req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 2 A req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 2 B req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
EOF

raw_positive="$control_dir/raw-pos"
mkdir -p "$raw_positive"
for ((rnd = 1; rnd <= rounds; rnd++)); do
  for arm in A B; do
    printf 'raw\n' >"$raw_positive/$arm-r$rnd.txt"
  done
done

control_err="$control_dir/positive.err"
if check_meta "$control_positive" control-positive >/dev/null 2>"$control_err" &&
  check_pairsrv "$control_positive" control-positive >/dev/null 2>>"$control_err" &&
  check_raw "$raw_positive" control-positive >/dev/null 2>>"$control_err"; then
  printf 'PASS self-control: meta, pairsrv, and raw detectors accept the positive control\n'
else
  printf 'FAIL self-control: a detector rejected the positive control\n' >&2
  cat "$control_err" >&2
  fail=1
fi

grep -v '^pairsrv-meta mode=' "$control_positive" >"$control_dir/missing-meta-mode.log"
check_reject missing-meta-mode 'key mode present' \
  check_meta "$control_dir/missing-meta-mode.log" control-negative || fail=1

{
  cat "$control_positive"
  printf 'pairsrv-meta mode=%s\n' "$mode_value"
} >"$control_dir/duplicate-meta-key.log"
check_reject duplicate-meta-key 'key mode present 2 times' \
  check_meta "$control_dir/duplicate-meta-key.log" control-negative || fail=1

{
  grep -v '^pairsrv ' "$control_positive"
  cat <<'EOF'
pairsrv 1 B req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 1 A req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 2 A req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 2 B req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
EOF
} >"$control_dir/wrong-arm-order.log"
check_reject wrong-arm-order 'expected round=1 arm=A' \
  check_pairsrv "$control_dir/wrong-arm-order.log" control-negative || fail=1

grep -v '^pairsrv 2 B ' "$control_positive" >"$control_dir/wrong-line-count.log"
check_reject wrong-line-count 'expected exactly 4' \
  check_pairsrv "$control_dir/wrong-line-count.log" control-negative || fail=1

{
  grep -v '^pairsrv ' "$control_positive"
  cat <<'EOF'
pairsrv 1 A req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 1 B req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 3 A req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 2 B req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
EOF
} >"$control_dir/wrong-round-number.log"
check_reject wrong-round-number 'expected round=2 arm=A' \
  check_pairsrv "$control_dir/wrong-round-number.log" control-negative || fail=1

{
  grep -v '^pairsrv ' "$control_positive"
  cat <<'EOF'
pairsrv 1 A req_s=100.0 p50=12 p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 1 B req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 2 A req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 2 B req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
EOF
} >"$control_dir/malformed-latency.log"
check_reject malformed-latency 'malformed numeric fields' \
  check_pairsrv "$control_dir/malformed-latency.log" control-negative || fail=1

{
  grep -v '^pairsrv ' "$control_positive"
  cat <<'EOF'
pairsrv 1 A req_s=abc p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 1 B req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 2 A req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairsrv 2 B req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
EOF
} >"$control_dir/non-numeric-req-s.log"
check_reject non-numeric-req-s 'malformed numeric fields' \
  check_pairsrv "$control_dir/non-numeric-req-s.log" control-negative || fail=1

{
  cat "$control_positive"
  printf 'pairsrv warmup A req_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20\n'
} >"$control_dir/warmup-line.log"
check_reject warmup-line 'warmup emitted' \
  check_pairsrv "$control_dir/warmup-line.log" control-negative || fail=1

cp -R "$raw_positive" "$control_dir/raw-missing"
rm "$control_dir/raw-missing/B-r2.txt"
check_reject raw-missing 'missing or empty' \
  check_raw "$control_dir/raw-missing" control-negative || fail=1

cp -R "$raw_positive" "$control_dir/raw-empty"
: >"$control_dir/raw-empty/A-r1.txt"
check_reject raw-empty 'missing or empty' \
  check_raw "$control_dir/raw-empty" control-negative || fail=1

cp -R "$raw_positive" "$control_dir/raw-extra"
printf 'extra\n' >"$control_dir/raw-extra/extraneous.txt"
check_reject raw-extra 'expected exactly 4' \
  check_raw "$control_dir/raw-extra" control-negative || fail=1

exit "$fail"

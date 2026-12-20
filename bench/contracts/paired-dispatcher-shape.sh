#!/usr/bin/env bash
# Contract: the paired dispatcher driver runs two client binaries in
# alternation against fresh loopback peers on one host and reports keyed
# structure only.
#
# Actor: a caller running bench/scripts/run-paired-dispatcher.sh from the
# repository root with tiny honest parameters; the driver itself starts a
# fresh bench-serving --mode h2-carrier-group-pinned-streaming peer per run
# and the two bench-dispatcher clients against it.
# Boundary: the driver's stdout (pairdisp-meta and pairdisp lines), its exit
# status, and the raw per-(round, tree) files it writes under its output
# directory. Nothing inside the peer, the client, the dispatcher arms, or the
# runtime is reached.
# Outcome: the driver exits 0 within a bounded wait, prints the required keyed
# pairdisp-meta lines exactly once with their values bound to the inputs,
# prints exactly rounds*8 pairdisp lines with tree order A then B on odd
# rounds and B then A on even rounds, four rows per tree run in the order
# baseline pass 1, worker0-contention pass 1, baseline pass 2,
# worker0-contention pass 2, each (round, tree, arm, pass) tuple once, with
# numeric load/latency fields, and writes one non-empty raw file per
# (round, tree). Observed throughput/latency/load values and host metadata
# values are never asserted. Invalid inputs and a missing binary exit nonzero
# quickly under the same interface. Run from the repository root.
set -u

fail=0
rounds=2
streams=20
client_timeout=60
git_head_a_value=contract-arm-a
git_head_b_value=contract-arm-b
leanin_a_value=contract-leanin-a
leanin_b_value=contract-leanin-b
server_bin="${BENCH_PAIRED_SERVER_BIN:-bench/.lake/build/bin/bench-serving}"
dispatcher_bin="${BENCH_PAIRED_DISPATCHER_BIN:-bench/.lake/build/bin/bench-dispatcher}"
if [ ! -x "$server_bin" ]; then
  # shellcheck disable=SC2016
  printf 'FAIL setup: %s is not executable; build it with nix develop "path:$PWD" -c bash -c '\''cd bench && lake build bench-serving'\''\n' "$server_bin" >&2
  exit 1
fi
if [ ! -x "$dispatcher_bin" ]; then
  # shellcheck disable=SC2016
  printf 'FAIL setup: %s is not executable; build it with nix develop "path:$PWD" -c bash -c '\''cd bench && lake build bench-dispatcher'\''\n' "$dispatcher_bin" >&2
  exit 1
fi

out_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-paired-disp-out.XXXXXX")"
driver_log="$(mktemp "${TMPDIR:-/tmp}/bench-paired-disp-log.XXXXXX")"
control_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-paired-disp-control.XXXXXX")"
trap 'rm -rf "$out_dir" "$driver_log" "$control_dir"' EXIT

real_server_bin="$server_bin"
peer_wrapper="$control_dir/bench-serving-wrapper"
peer_argv_log="$control_dir/peer-argv.log"
: >"$peer_argv_log"
{
  printf '#!/usr/bin/env bash\n'
  printf 'set -u\n'
  printf 'log=%q\n' "$peer_argv_log"
  printf 'line="argc=$#"\n'
  printf 'for arg in "$@"; do line="$line $arg"; done\n'
  printf 'printf "%%s\\n" "$line" >>"$log"\n'
  printf 'exec %q "$@"\n' "$real_server_bin"
} >"$peer_wrapper"
chmod +x "$peer_wrapper"
server_bin="$peer_wrapper"

# Phase: legacy aliases (driver internal peer mode and bench-serving input)
# map to canonical emitted labels.
legacy_out="$control_dir/legacy-peer.out"
legacy_fifo="$control_dir/legacy-peer.fifo"
if ! mkfifo "$legacy_fifo"; then
  printf 'FAIL legacy-alias: mkfifo failed\n' >&2
  fail=1
else
  "$real_server_bin" --mode h2-serve <"$legacy_fifo" >"$legacy_out" 2>&1 &
  legacy_pid=$!
exec 3>"$legacy_fifo"
i=0
legacy_port=""
while [ "$i" -lt 600 ]; do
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
  while [ "$i" -lt 600 ] && kill -0 "$legacy_pid" 2>/dev/null; do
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
fi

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
    "pairdisp-meta "*)
      key="${line#pairdisp-meta }"
      key="${key%%=*}"
      if [ -n "$key" ]; then
        seen[$key]=$((${seen[$key]:-0} + 1))
      fi
      ;;
    esac
  done <"$log"
  for key in timestamp lean_version uname nproc cpu_model governor \
    git_head_a git_head_b leanin_a leanin_b peer client_a client_b streams \
    rounds pinning caveat; do
    if [ "${seen[$key]:-0}" -ne 1 ]; then
      printf 'FAIL meta %s: key %s present %s times, expected exactly 1\n' \
        "$tag" "$key" "${seen[$key]:-0}" >&2
      bad=1
    fi
  done
  for key in timestamp lean_version uname nproc cpu_model governor; do
    if ! grep -q "^pairdisp-meta $key=..*" "$log"; then
      printf 'FAIL meta %s: key %s has an empty value\n' "$tag" "$key" >&2
      bad=1
    fi
  done
  for exact in \
    "pairdisp-meta peer=$server_bin" \
    "pairdisp-meta client_a=$dispatcher_bin" \
    "pairdisp-meta client_b=$dispatcher_bin" \
    "pairdisp-meta streams=$streams" \
    "pairdisp-meta rounds=$rounds" \
    'pairdisp-meta pinning=none' \
    "pairdisp-meta git_head_a=$git_head_a_value" \
    "pairdisp-meta git_head_b=$git_head_b_value" \
    "pairdisp-meta leanin_a=$leanin_a_value" \
    "pairdisp-meta leanin_b=$leanin_b_value"; do
    if ! grep -Fxq "$exact" "$log"; then
      printf 'FAIL meta %s: missing exact line %s\n' "$tag" "$exact" >&2
      bad=1
    fi
  done
  if ! grep -q '^pairdisp-meta caveat=.*workstation development-loop baselines.*leased reference gcloud instance$' "$log"; then
    printf 'FAIL meta %s: caveat line does not carry the workstation-baseline requirement\n' "$tag" >&2
    bad=1
  fi
  return "$bad"
}

check_pairdisp() {
  # $1 = driver log, $2 = label.
  local log="$1" tag="$2"
  local bad=0 line rnd tree arm pass streams_s p50 p99 load_before load_after
  local count=0 run_index row_index want_round want_tree want_arm want_pass slot
  local key rnd_i tree_i arm_i pass_i
  local -A seen=()
  # The pattern is a fixed program constant, not an expression of this shell.
  # shellcheck disable=SC2016
  local pairdisp_line_re='^pairdisp ([1-9][0-9]*) (A|B) arm=(baseline|worker0-contention) pass=([12]) streams_s=([^ ]+) p50=([^ ]+) p99=([^ ]+) load_before=([^ ]+) load_after=([^ ]+)$'
  while IFS= read -r line; do
    case "$line" in
    "pairdisp "*)
      if [[ $line =~ ${pairdisp_line_re} ]]; then
        count=$((count + 1))
        rnd="${BASH_REMATCH[1]}"
        tree="${BASH_REMATCH[2]}"
        arm="${BASH_REMATCH[3]}"
        pass="${BASH_REMATCH[4]}"
        streams_s="${BASH_REMATCH[5]}"
        p50="${BASH_REMATCH[6]}"
        p99="${BASH_REMATCH[7]}"
        load_before="${BASH_REMATCH[8]}"
        load_after="${BASH_REMATCH[9]}"
        run_index=$(((count - 1) / 4))
        row_index=$(((count - 1) % 4))
        want_round=$((run_index / 2 + 1))
        slot=$((run_index % 2))
        if [ "$((want_round % 2))" -eq 1 ]; then
          if [ "$slot" -eq 0 ]; then
            want_tree=A
          else
            want_tree=B
          fi
        else
          if [ "$slot" -eq 0 ]; then
            want_tree=B
          else
            want_tree=A
          fi
        fi
        case "$row_index" in
        0)
          want_arm=baseline
          want_pass=1
          ;;
        1)
          want_arm=worker0-contention
          want_pass=1
          ;;
        2)
          want_arm=baseline
          want_pass=2
          ;;
        *)
          want_arm=worker0-contention
          want_pass=2
          ;;
        esac
        if [ "$rnd" -ne "$want_round" ] || [ "$tree" != "$want_tree" ] ||
          [ "$arm" != "$want_arm" ] || [ "$pass" != "$want_pass" ]; then
          printf 'FAIL pairdisp %s: line %d has round=%s tree=%s arm=%s pass=%s, expected round=%d tree=%s arm=%s pass=%s\n' \
            "$tag" "$count" "$rnd" "$tree" "$arm" "$pass" \
            "$want_round" "$want_tree" "$want_arm" "$want_pass" >&2
          bad=1
        fi
        key="$rnd:$tree:$arm:$pass"
        seen[$key]=$((${seen[$key]:-0} + 1))
        if [ "${seen[$key]}" -ne 1 ]; then
          printf 'FAIL pairdisp %s: duplicate tuple round=%s tree=%s arm=%s pass=%s\n' \
            "$tag" "$rnd" "$tree" "$arm" "$pass" >&2
          bad=1
        fi
        if ! is_number "$streams_s" || ! is_latency "$p50" || ! is_latency "$p99" ||
          ! is_number "$load_before" || ! is_number "$load_after"; then
          printf 'FAIL pairdisp %s: malformed numeric fields in %s\n' "$tag" "$line" >&2
          bad=1
        fi
      else
        printf 'FAIL pairdisp %s: malformed pairdisp line %s\n' "$tag" "$line" >&2
        bad=1
      fi
      ;;
    esac
  done <"$log"
  if [ "$count" -ne $((rounds * 8)) ]; then
    printf 'FAIL pairdisp %s: %d measured lines, expected exactly %d\n' \
      "$tag" "$count" "$((rounds * 8))" >&2
    bad=1
  fi
  for ((rnd_i = 1; rnd_i <= rounds; rnd_i++)); do
    for tree_i in A B; do
      for arm_i in baseline worker0-contention; do
        for pass_i in 1 2; do
          key="$rnd_i:$tree_i:$arm_i:$pass_i"
          if [ "${seen[$key]:-0}" -ne 1 ]; then
            printf 'FAIL pairdisp %s: tuple round=%d tree=%s arm=%s pass=%s seen %s times, expected exactly 1\n' \
              "$tag" "$rnd_i" "$tree_i" "$arm_i" "$pass_i" "${seen[$key]:-0}" >&2
            bad=1
          fi
        done
      done
    done
  done
  return "$bad"
}

check_raw() {
  # $1 = output directory, $2 = label.
  local dir="$1" tag="$2"
  local bad=0 rnd tree raw raw_count
  for ((rnd = 1; rnd <= rounds; rnd++)); do
    for tree in A B; do
      raw="$dir/$tree-r$rnd.txt"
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
    nix develop "path:$PWD" -c bash bench/scripts/run-paired-dispatcher.sh "$@" \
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
  --peer "$server_bin"
  --client-a "$dispatcher_bin" --client-b "$dispatcher_bin"
  --git-head-a "$git_head_a_value" --git-head-b "$git_head_b_value"
  --leanin-a "$leanin_a_value" --leanin-b "$leanin_b_value"
  --rounds "$rounds" --streams "$streams" --timeout "$client_timeout"
)

rc=0
timeout --kill-after=10s 240s \
  nix develop "path:$PWD" -c bash bench/scripts/run-paired-dispatcher.sh \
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

# Phase: peer wrapper argv — every driver peer invocation binds the canonical
# mode token.
peer_inv_count=0
peer_argv_bad=0
while IFS= read -r line; do
  [ -n "$line" ] || continue
  peer_inv_count=$((peer_inv_count + 1))
  if [ "$line" != "argc=2 --mode h2-carrier-group-pinned-streaming" ]; then
    printf 'FAIL peer-argv: peer invocation %d is %s, expected argc=2 --mode h2-carrier-group-pinned-streaming\n' \
      "$peer_inv_count" "$line" >&2
    peer_argv_bad=1
    fail=1
  fi
done <"$peer_argv_log"
if [ "$peer_inv_count" -ne $((2 * rounds)) ]; then
  printf 'FAIL peer-argv: %d peer invocations, expected exactly %d\n' \
    "$peer_inv_count" "$((2 * rounds))" >&2
  fail=1
fi
if [ "$peer_argv_bad" -eq 0 ] && [ "$peer_inv_count" -eq $((2 * rounds)) ]; then
  printf 'PASS peer-argv: %d fresh peer invocations bind canonical mode h2-carrier-group-pinned-streaming\n' \
    "$peer_inv_count"
fi

if check_meta "$driver_log" driver; then
  printf 'PASS meta: required keys exactly once with input bindings, caveat present\n'
else
  fail=1
fi

if check_pairdisp "$driver_log" driver; then
  printf 'PASS pairdisp: %d lines with alternating tree order and bound shape\n' "$((rounds * 8))"
else
  fail=1
fi

if check_raw "$out_dir" driver; then
  printf 'PASS raw: %d non-empty files under the scenario out dir\n' "$((2 * rounds))"
else
  fail=1
fi

# Negative controls: invalid inputs and a missing binary refuse with a fast
# nonzero exit under the same interface.
check_refusal unknown-flag 'usage:' 'unknown argument' -- \
  "${common_args[@]}" --bogus-flag --out "$control_dir/neg-out" || fail=1
check_refusal rounds-zero '--rounds' -- \
  "${common_args[@]}" --rounds 0 --out "$control_dir/neg-out" || fail=1
check_refusal streams-zero '--streams' -- \
  "${common_args[@]}" --streams 0 --out "$control_dir/neg-out" || fail=1
check_refusal timeout-zero '--timeout' -- \
  "${common_args[@]}" --timeout 0 --out "$control_dir/neg-out" || fail=1
check_refusal missing-peer 'peer binary missing' -- \
  "${common_args[@]}" --peer /nonexistent/bench-serving \
  --out "$control_dir/neg-out" || fail=1

# Self-controls: the same meta, pairdisp, and raw detectors accept a
# well-formed synthetic fixture and reject mutated fixtures with their expected
# diagnostic.
control_positive="$control_dir/positive.log"
cat >"$control_positive" <<EOF
pairdisp-meta timestamp=2026-01-01T00:00:00Z
pairdisp-meta lean_version=Lean-control
pairdisp-meta uname=Linux-control
pairdisp-meta nproc=16
pairdisp-meta cpu_model=control-cpu
pairdisp-meta governor=unknown
pairdisp-meta git_head_a=$git_head_a_value
pairdisp-meta git_head_b=$git_head_b_value
pairdisp-meta leanin_a=$leanin_a_value
pairdisp-meta leanin_b=$leanin_b_value
pairdisp-meta peer=$server_bin
pairdisp-meta client_a=$dispatcher_bin
pairdisp-meta client_b=$dispatcher_bin
pairdisp-meta streams=$streams
pairdisp-meta rounds=$rounds
pairdisp-meta pinning=none
pairdisp-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance
pairdisp 1 A arm=baseline pass=1 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 1 A arm=worker0-contention pass=1 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 1 A arm=baseline pass=2 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 1 A arm=worker0-contention pass=2 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 1 B arm=baseline pass=1 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 1 B arm=worker0-contention pass=1 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 1 B arm=baseline pass=2 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 1 B arm=worker0-contention pass=2 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 2 B arm=baseline pass=1 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 2 B arm=worker0-contention pass=1 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 2 B arm=baseline pass=2 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 2 B arm=worker0-contention pass=2 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 2 A arm=baseline pass=1 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 2 A arm=worker0-contention pass=1 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 2 A arm=baseline pass=2 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
pairdisp 2 A arm=worker0-contention pass=2 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20
EOF

raw_positive="$control_dir/raw-pos"
mkdir -p "$raw_positive"
for ((rnd = 1; rnd <= rounds; rnd++)); do
  for tree in A B; do
    printf 'raw\n' >"$raw_positive/$tree-r$rnd.txt"
  done
done

control_err="$control_dir/positive.err"
if check_meta "$control_positive" control-positive >/dev/null 2>"$control_err" &&
  check_pairdisp "$control_positive" control-positive >/dev/null 2>>"$control_err" &&
  check_raw "$raw_positive" control-positive >/dev/null 2>>"$control_err"; then
  printf 'PASS self-control: meta, pairdisp, and raw detectors accept the positive control\n'
else
  printf 'FAIL self-control: a detector rejected the positive control\n' >&2
  cat "$control_err" >&2
  fail=1
fi

grep -v '^pairdisp-meta peer=' "$control_positive" >"$control_dir/missing-meta-peer.log"
check_reject missing-meta-peer 'key peer present' \
  check_meta "$control_dir/missing-meta-peer.log" control-negative || fail=1

{
  cat "$control_positive"
  printf 'pairdisp-meta rounds=%s\n' "$rounds"
} >"$control_dir/duplicate-meta-key.log"
check_reject duplicate-meta-key 'key rounds present 2 times' \
  check_meta "$control_dir/duplicate-meta-key.log" control-negative || fail=1

sed -e 's/^pairdisp 2 B /pairdisp 2 X /' \
  -e 's/^pairdisp 2 A /pairdisp 2 B /' \
  -e 's/^pairdisp 2 X /pairdisp 2 A /' \
  "$control_positive" >"$control_dir/wrong-tree-order.log"
check_reject wrong-tree-order 'expected round=2 tree=B' \
  check_pairdisp "$control_dir/wrong-tree-order.log" control-negative || fail=1

sed -e 's/^pairdisp 1 A arm=worker0-contention pass=1 /pairdisp 1 A arm=SWAP /' \
  -e 's/^pairdisp 1 A arm=baseline pass=2 /pairdisp 1 A arm=worker0-contention pass=1 /' \
  -e 's/^pairdisp 1 A arm=SWAP /pairdisp 1 A arm=baseline pass=2 /' \
  "$control_positive" >"$control_dir/wrong-row-order.log"
check_reject wrong-row-order 'expected round=1 tree=A arm=worker0-contention pass=1' \
  check_pairdisp "$control_dir/wrong-row-order.log" control-negative || fail=1

grep -v '^pairdisp 2 A arm=worker0-contention pass=2 ' \
  "$control_positive" >"$control_dir/wrong-line-count-15.log"
check_reject wrong-line-count-15 'expected exactly 16' \
  check_pairdisp "$control_dir/wrong-line-count-15.log" control-negative || fail=1

{
  cat "$control_positive"
  printf 'pairdisp 2 A arm=baseline pass=1 streams_s=100.0 p50=1.0ms p99=2.0ms load_before=0.10 load_after=0.20\n'
} >"$control_dir/wrong-line-count-17.log"
check_reject wrong-line-count-17 'expected exactly 16' \
  check_pairdisp "$control_dir/wrong-line-count-17.log" control-negative || fail=1

sed 's/streams_s=100[.]0/streams_s=abc/' \
  "$control_positive" >"$control_dir/malformed-streams-s.log"
check_reject malformed-streams-s 'malformed numeric fields' \
  check_pairdisp "$control_dir/malformed-streams-s.log" control-negative || fail=1

sed 's/p50=1[.]0ms/p50=12/' \
  "$control_positive" >"$control_dir/unitless-latency.log"
check_reject unitless-latency 'malformed numeric fields' \
  check_pairdisp "$control_dir/unitless-latency.log" control-negative || fail=1

sed 's/load_before=0[.]10/load_before=none/' \
  "$control_positive" >"$control_dir/non-numeric-load.log"
check_reject non-numeric-load 'malformed numeric fields' \
  check_pairdisp "$control_dir/non-numeric-load.log" control-negative || fail=1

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

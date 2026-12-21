#!/usr/bin/env bash
# Contract: the matched-worker serving matrix profile runs the exact 26 matched
# arms (Node cluster, hyper single/explicit-multi, and Lean carrier-group
# workers at 1/2/4/8 for H1 and H2) under one fixed h2load construction and
# reports keyed structure only.
#
# Actor: a caller running the matrix driver from the repository root with
# `--profile matched --rounds 2 --nrequests 20 --out <temp>`; the driver itself
# starts bench-serving, the anchor servers, and h2load.
# Boundary: the driver's stdout (meta, matrix-server, matrix, matrix-carrier,
# and matrix-connection rows), its exit status, the raw per-(arm, round) files
# it writes, and the argv of each h2load process the driver spawns (observed
# through a transparent PATH-prepended wrapper that execs the real h2load).
# Nothing inside the routes, the anchors, the runtime, or the harness is
# reached.
# Outcome: the driver exits 0 within a bounded wait and prints the keyed meta
# lines (timestamp, h2load_version, git_head, uname, caveat, matched_concurrency,
# profile=matched, exact 26-arm arms string, exact numeric keyed server_workers
# mapping, construction naming `-n <nrequests> -c 4`, H1 `--h1`, H2
# `-p h2c -m 8`, one fresh server per (arm, round), the worker-count axis, and
# the warmup; rounds=2, nrequests=20, clients=4, h2_max_concurrent_streams=8,
# warmup_arm=h1-carrier-group-pinned-streaming, warmup_nrequests=1000, out_dir,
# and the five anchor-toolchain versions). Exactly 52 summary lines (26 arms x
# 2 rounds) appear in the declared order within each round, each matching
# `matrix <round> <arm> url_port=<digits> workers=<digits>
# runtime=<leanin|single|cluster|multi> req_s=<number> p50=<latency>
# p99=<latency> max=<latency>` with the arm's exact runtime/workers: Node
# cluster N -> cluster/N; hyper single -> single/1; hyper multi-N -> multi/N;
# Lean queued-wN and inline-wN -> leanin/N. Each matrix line is immediately
# preceded by exactly one matching matrix-server row (52 total, exact runtime,
# workers, declared_workers; none for warmup). The same run records exactly 53
# non-`--version` h2load invocations: one 1000-request warmup (`-n 1000 --h1
# -c 4`), then rounds 1-2 over the 26 arms with `-n 20`, H1 arms `--h1 -c 4`,
# H2 arms `-p h2c -m 8 -c 4`, each URL bound to its cell's matrix url_port, in
# declared order; the wrapper execs the real h2load. Exactly 60 matrix-carrier
# rows appear: each matched Lean cell has exactly N carrier rows (carrier and
# worker_index 0..N-1) immediately after its matrix line, and anchors/warmup
# emit none. Every matched Lean cell has at least one matrix-connection row
# after its carrier rows and exactly one matrix-connection-total row (16 total
# rows across 8 Lean arms x 2 rounds), counts sum to total, and anchors/warmup
# emit none; no fixed per-loop row count is asserted. Fifty-two non-empty raw
# files `<out>/<arm>-r<round>.txt` exist. Refusal controls: `--profile bogus`
# and missing `--profile` value exit nonzero with a `--profile` diagnostic and
# no matrix/meta rows; an unknown argument exits nonzero with a `usage:` line
# naming `default|matched` and no matrix/meta rows. Figure and snapshot values
# are deliberately never asserted.
# Run from the repository root.
set -u

fail=0
rounds=2
nrequests=20
out_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-matched-out.XXXXXX")"
driver_log="$(mktemp "${TMPDIR:-/tmp}/bench-matched-log.XXXXXX")"
shim_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-matched-shim.XXXXXX")"
argv_log="$(mktemp "${TMPDIR:-/tmp}/bench-matched-argv.XXXXXX")"
refusal_log="$(mktemp "${TMPDIR:-/tmp}/bench-matched-refusal.XXXXXX")"
trap 'rm -rf "$out_dir" "$driver_log" "$shim_dir" "$argv_log" "$refusal_log"' EXIT

# Transparent h2load wrapper: records each non-`--version` invocation's exact
# argv for the argv phase, then execs the real h2load unchanged.
real_h2load="$(nix develop "path:$PWD" -c bash -c 'command -v h2load' 2>/dev/null | tail -n 1)" || real_h2load=""
if [ -z "$real_h2load" ] || [ ! -x "$real_h2load" ]; then
  printf 'FAIL setup: could not resolve an executable h2load inside the dev shell\n' >&2
  exit 1
fi
{
  printf '#!/usr/bin/env bash\n'
  printf 'set -u\n'
  printf 'real_h2load=%q\n' "$real_h2load"
  printf 'argv_log=%q\n' "$argv_log"
  printf 'if [ "${1:-}" = "--version" ]; then\n'
  printf '  exec "$real_h2load" "$@"\n'
  printf 'fi\n'
  printf 'line="argc=$#"\n'
  printf 'for arg in "$@"; do line="$line $arg"; done\n'
  printf 'printf "%%s\\n" "$line" >>"$argv_log"\n'
  printf 'exec "$real_h2load" "$@"\n'
} >"$shim_dir/h2load"
chmod +x "$shim_dir/h2load"

is_number() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]
}

is_latency() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$ ]]
}

matched_arms='node-h1-cluster-1 node-h1-cluster-2 node-h1-cluster-4 node-h1-cluster-8 hyper-h1-single hyper-h1-multi-1 hyper-h1-multi-2 hyper-h1-multi-4 hyper-h1-multi-8 h1-carrier-group-queued-buffered-w1 h1-carrier-group-queued-buffered-w2 h1-carrier-group-queued-buffered-w4 h1-carrier-group-queued-buffered-w8 node-h2-cluster-1 node-h2-cluster-2 node-h2-cluster-4 node-h2-cluster-8 hyper-h2-single hyper-h2-multi-1 hyper-h2-multi-2 hyper-h2-multi-4 hyper-h2-multi-8 h2-carrier-group-pinned-streaming-inline-w1 h2-carrier-group-pinned-streaming-inline-w2 h2-carrier-group-pinned-streaming-inline-w4 h2-carrier-group-pinned-streaming-inline-w8'
lean_arms='h1-carrier-group-queued-buffered-w1 h1-carrier-group-queued-buffered-w2 h1-carrier-group-queued-buffered-w4 h1-carrier-group-queued-buffered-w8 h2-carrier-group-pinned-streaming-inline-w1 h2-carrier-group-pinned-streaming-inline-w2 h2-carrier-group-pinned-streaming-inline-w4 h2-carrier-group-pinned-streaming-inline-w8'
declare -A arm_runtime=()
declare -A arm_workers=()
declare -A arm_proto=()
declare -A arm_mode=()
for n in 1 2 4 8; do
  arm_runtime["node-h1-cluster-$n"]=cluster
  arm_workers["node-h1-cluster-$n"]=$n
  arm_proto["node-h1-cluster-$n"]=h1
  arm_mode["node-h1-cluster-$n"]=-
  arm_runtime["node-h2-cluster-$n"]=cluster
  arm_workers["node-h2-cluster-$n"]=$n
  arm_proto["node-h2-cluster-$n"]=h2
  arm_mode["node-h2-cluster-$n"]=-
  arm_runtime["hyper-h1-multi-$n"]=multi
  arm_workers["hyper-h1-multi-$n"]=$n
  arm_proto["hyper-h1-multi-$n"]=h1
  arm_mode["hyper-h1-multi-$n"]=-
  arm_runtime["hyper-h2-multi-$n"]=multi
  arm_workers["hyper-h2-multi-$n"]=$n
  arm_proto["hyper-h2-multi-$n"]=h2
  arm_mode["hyper-h2-multi-$n"]=-
  arm_runtime["h1-carrier-group-queued-buffered-w$n"]=leanin
  arm_workers["h1-carrier-group-queued-buffered-w$n"]=$n
  arm_proto["h1-carrier-group-queued-buffered-w$n"]=h1
  arm_mode["h1-carrier-group-queued-buffered-w$n"]=h1-carrier-group-queued-buffered
  arm_runtime["h2-carrier-group-pinned-streaming-inline-w$n"]=leanin
  arm_workers["h2-carrier-group-pinned-streaming-inline-w$n"]=$n
  arm_proto["h2-carrier-group-pinned-streaming-inline-w$n"]=h2
  arm_mode["h2-carrier-group-pinned-streaming-inline-w$n"]=h2-carrier-group-pinned-streaming-inline
done
arm_runtime[hyper-h1-single]=single
arm_workers[hyper-h1-single]=1
arm_proto[hyper-h1-single]=h1
arm_mode[hyper-h1-single]=-
arm_runtime[hyper-h2-single]=single
arm_workers[hyper-h2-single]=1
arm_proto[hyper-h2-single]=h2
arm_mode[hyper-h2-single]=-

declare -A meta_seen=()
declare -A cell_seen=()
declare -A round_order=()
declare -A matrix_line_no=()
declare -A matrix_workers=()
declare -A matrix_runtime=()
declare -A server_line_no=()
declare -A server_runtime=()
declare -A server_workers=()
declare -A server_declared=()
declare -A carrier_last_line=()

# The pattern is a fixed program constant, not an expression of this shell.
# shellcheck disable=SC2016
matrix_line_re='^matrix ([1-9][0-9]*) (node-h1-cluster-[1248]|node-h2-cluster-[1248]|hyper-h1-single|hyper-h1-multi-[1248]|hyper-h2-single|hyper-h2-multi-[1248]|h1-carrier-group-queued-buffered-w[1248]|h2-carrier-group-pinned-streaming-inline-w[1248]) url_port=([0-9]+) workers=([0-9]+) runtime=(leanin|single|cluster|multi) req_s=([^ ]+) p50=([^ ]+) p99=([^ ]+) max=([^ ]+)$'
# The pattern is a fixed program constant, not an expression of this shell.
# shellcheck disable=SC2016
server_line_re='^matrix-server round=([1-9][0-9]*) arm=(node-h1-cluster-[1248]|node-h2-cluster-[1248]|hyper-h1-single|hyper-h1-multi-[1248]|hyper-h2-single|hyper-h2-multi-[1248]|h1-carrier-group-queued-buffered-w[1248]|h2-carrier-group-pinned-streaming-inline-w[1248]) runtime=(leanin|single|cluster|multi) workers=([0-9]+) declared_workers=([0-9]+|auto)$'
# The pattern is a fixed program constant, not an expression of this shell.
# shellcheck disable=SC2016
carrier_line_re='^matrix-carrier round=([1-9][0-9]*) arm=(h1-carrier-group-queued-buffered-w[1248]|h2-carrier-group-pinned-streaming-inline-w[1248]) mode=(h1-carrier-group-queued-buffered|h2-carrier-group-pinned-streaming-inline) carrier=([0-9]+) worker_index=([0-9]+) park_count=[0-9]+ unpark_count=[0-9]+ queue_depth=[0-9]+ pinned_depth=[0-9]+ metered=false cadence=after-route-return-before-executor-stop$'
# The pattern is a fixed program constant, not an expression of this shell.
# shellcheck disable=SC2016
connection_line_re='^matrix-connection round=([1-9][0-9]*) arm=(h1-carrier-group-queued-buffered-w[1248]|h2-carrier-group-pinned-streaming-inline-w[1248]) mode=(h1-carrier-group-queued-buffered|h2-carrier-group-pinned-streaming-inline) accepted_loop=([0-9]+|none) connections=([0-9]+) cadence=after-route-return-before-executor-stop$'
# The pattern is a fixed program constant, not an expression of this shell.
# shellcheck disable=SC2016
connection_total_re='^matrix-connection-total round=([1-9][0-9]*) arm=(h1-carrier-group-queued-buffered-w[1248]|h2-carrier-group-pinned-streaming-inline-w[1248]) connections=([0-9]+)$'

rc=0
timeout --kill-after=10s 240s \
  nix develop "path:$PWD" -c bash -c \
  'PATH="$1:$PATH"; shift; exec bash bench/scripts/run-serving-matrix.sh "$@"' \
  _ "$shim_dir" --profile matched --rounds "$rounds" --nrequests "$nrequests" --out "$out_dir" \
  >"$driver_log" || rc=$?
if [ "$rc" -ne 0 ]; then
  if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
    printf 'FAIL driver: timed out within the 240s bound\n' >&2
  else
    printf 'FAIL driver: exited %d within the 240s bound\n' "$rc" >&2
  fi
  exit 1
fi
printf 'PASS driver: exit 0 within the bound\n'

# Phase: meta lines, keyed — each required key exactly once with a non-empty
# value.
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
  node_version cargo_version rustc_version hyper_version tokio_version \
  profile server_workers construction rounds nrequests clients \
  h2_max_concurrent_streams warmup_arm warmup_nrequests out_dir; do
  if [ "${meta_seen[$key]:-0}" -ne 1 ]; then
    printf 'FAIL meta: key %s present %s times, expected exactly 1\n' \
      "$key" "${meta_seen[$key]:-0}" >&2
    fail=1
  fi
  if ! grep -q "^matrix-meta $key=..*" "$driver_log"; then
    printf 'FAIL meta: key %s has an empty value\n' "$key" >&2
    fail=1
  fi
done
if ! grep -q '^matrix-meta caveat=.*workstation development-loop baselines.*reference gcloud instance$' "$driver_log"; then
  printf 'FAIL meta: caveat line does not carry the workstation-baseline requirement\n' >&2
  fail=1
fi
if ! grep -Fxq "matrix-meta profile=matched" "$driver_log"; then
  printf 'FAIL meta: profile line does not name matched\n' >&2
  fail=1
fi
if ! grep -Fxq "matrix-meta arms=$matched_arms" "$driver_log"; then
  printf 'FAIL meta: arms line does not name the twenty-six matched arms in order\n' >&2
  fail=1
fi
expected_server_workers=""
for arm in $matched_arms; do
  if [ -n "$expected_server_workers" ]; then
    expected_server_workers+=","
  fi
  expected_server_workers+="$arm:${arm_workers[$arm]}"
done
if ! grep -Fxq "matrix-meta server_workers=$expected_server_workers" "$driver_log"; then
  printf 'FAIL meta: server_workers line does not carry the exact numeric keyed arm:workers mapping\n' >&2
  fail=1
fi
construction_line="$(grep '^matrix-meta construction=' "$driver_log" | head -n 1 || true)"
if [ -z "$construction_line" ]; then
  printf 'FAIL meta: construction line missing\n' >&2
  fail=1
else
  for fragment in '-n <nrequests> -c 4' 'H1 --h1' 'H2 -p h2c -m 8' 'fresh server' 'worker-count axis' 'warmup 1000 requests on h1-carrier-group-pinned-streaming'; do
    if [[ $construction_line != *"$fragment"* ]]; then
      printf 'FAIL meta: construction line lacks %s: %s\n' "$fragment" "$construction_line" >&2
      fail=1
    fi
  done
fi
if ! grep -q '^matrix-meta matched_concurrency=.*-m 1.*-m 8' "$driver_log"; then
  printf 'FAIL meta: matched_concurrency line does not state the matched -m 1/-m 8 construction\n' >&2
  fail=1
fi
for kv in "rounds=$rounds" "nrequests=$nrequests" "clients=4" \
  "h2_max_concurrent_streams=8" \
  "warmup_arm=h1-carrier-group-pinned-streaming" "warmup_nrequests=1000"; do
  if ! grep -Fxq "matrix-meta $kv" "$driver_log"; then
    printf 'FAIL meta: line does not equal %s\n' "$kv" >&2
    fail=1
  fi
done
if [ "$fail" -eq 0 ]; then
  printf 'PASS meta: required keys exactly once with values, profile/arms/server_workers/construction bound\n'
fi

# Phase: matrix-server attestations — 52 rows with well-formed fields.
server_count=0
server_ok=1
lineno=0
while IFS= read -r line; do
  lineno=$((lineno + 1))
  if [[ $line == matrix-server* ]]; then
    server_count=$((server_count + 1))
    if [[ $line =~ ${server_line_re} ]]; then
      rnd="${BASH_REMATCH[1]}"
      arm="${BASH_REMATCH[2]}"
      s_runtime="${BASH_REMATCH[3]}"
      s_workers="${BASH_REMATCH[4]}"
      s_declared="${BASH_REMATCH[5]}"
      key="$rnd:$arm"
      if [ -n "${server_line_no[$key]:-}" ]; then
        printf 'FAIL server: duplicate matrix-server row for round %s arm %s\n' "$rnd" "$arm" >&2
        server_ok=0
        fail=1
      fi
      server_line_no[$key]=$lineno
      server_runtime[$key]="$s_runtime"
      server_workers[$key]="$s_workers"
      server_declared[$key]="$s_declared"
    else
      printf 'FAIL server: malformed matrix-server row %s\n' "$line" >&2
      server_ok=0
      fail=1
    fi
  fi
done <"$driver_log"
if [ "$server_count" -ne 52 ]; then
  printf 'FAIL server: %d matrix-server rows, expected exactly 52 (26 arms x 2 rounds)\n' "$server_count" >&2
  server_ok=0
  fail=1
fi
if [ "$server_ok" -eq 1 ]; then
  printf 'PASS server: 52 matrix-server rows with well-formed fields\n'
fi

# Phase: matrix summary lines — shape, binding, per-round declared order.
matrix_count=0
matrix_ok=1
lineno=0
while IFS= read -r line; do
  lineno=$((lineno + 1))
  if [[ $line =~ ${matrix_line_re} ]]; then
    rnd="${BASH_REMATCH[1]}"
    arm="${BASH_REMATCH[2]}"
    port="${BASH_REMATCH[3]}"
    w_val="${BASH_REMATCH[4]}"
    rt_val="${BASH_REMATCH[5]}"
    req_s="${BASH_REMATCH[6]}"
    p50="${BASH_REMATCH[7]}"
    p99="${BASH_REMATCH[8]}"
    max_lat="${BASH_REMATCH[9]}"
    if ! is_number "$req_s" || ! is_latency "$p50" || ! is_latency "$p99" || ! is_latency "$max_lat"; then
      printf 'FAIL matrix: malformed values in %s\n' "$line" >&2
      fail=1
      matrix_ok=0
      continue
    fi
    if ! [[ $port =~ ^[0-9]+$ ]]; then
      printf 'FAIL matrix: malformed url_port in %s\n' "$line" >&2
      fail=1
      matrix_ok=0
    fi
    if [ "$rt_val" != "${arm_runtime[$arm]}" ] || [ "$w_val" != "${arm_workers[$arm]}" ]; then
      printf 'FAIL matrix: round %s arm %s has workers=%s runtime=%s, expected workers=%s runtime=%s\n' \
        "$rnd" "$arm" "$w_val" "$rt_val" "${arm_workers[$arm]}" "${arm_runtime[$arm]}" >&2
      matrix_ok=0
      fail=1
    fi
    matrix_count=$((matrix_count + 1))
    key="$rnd:$arm"
    cell_seen[$key]=$((${cell_seen[$key]:-0} + 1))
    if [ -n "${matrix_line_no[$key]:-}" ]; then
      printf 'FAIL matrix: duplicate matrix line for round %s arm %s\n' "$rnd" "$arm" >&2
      matrix_ok=0
      fail=1
    fi
    matrix_line_no[$key]=$lineno
    matrix_workers[$key]="$w_val"
    matrix_runtime[$key]="$rt_val"
    round_order[$rnd]="${round_order[$rnd]:-} $arm"
  elif [ "${line#matrix }" != "$line" ]; then
    printf 'FAIL matrix: malformed summary line %s\n' "$line" >&2
    matrix_ok=0
    fail=1
  fi
done <"$driver_log"
if [ "$matrix_count" -ne 52 ]; then
  printf 'FAIL matrix: %d summary lines, expected exactly 52 (26 arms x 2 rounds)\n' "$matrix_count" >&2
  fail=1
fi
expected_order=" $matched_arms"
for rnd in 1 2; do
  if [ "${round_order[$rnd]:-}" != "$expected_order" ]; then
    printf 'FAIL matrix: round %s arm order %s, expected%s\n' \
      "$rnd" "${round_order[$rnd]:-<none>}" "$expected_order" >&2
    fail=1
  fi
done
# Bind every matrix-server row to its matrix line and arm mapping.
for rnd in 1 2; do
  for arm in $matched_arms; do
    key="$rnd:$arm"
    mline="${matrix_line_no[$key]:-0}"
    sline="${server_line_no[$key]:-0}"
    if [ "$mline" -eq 0 ] || [ "$sline" -eq 0 ]; then
      printf 'FAIL server: round %s arm %s lacks matrix line or matrix-server row\n' "$rnd" "$arm" >&2
      matrix_ok=0
      fail=1
      continue
    fi
    if [ "$sline" -ne "$((mline - 1))" ]; then
      printf 'FAIL server: round %s arm %s matrix-server at line %s, expected immediately before matrix line %s\n' \
        "$rnd" "$arm" "$sline" "$mline" >&2
      matrix_ok=0
      fail=1
    fi
    want_rt="${arm_runtime[$arm]}"
    want_w="${arm_workers[$arm]}"
    s_rt="${server_runtime[$key]}"
    s_w="${server_workers[$key]}"
    s_decl="${server_declared[$key]}"
    m_rt="${matrix_runtime[$key]}"
    m_w="${matrix_workers[$key]}"
    if [ "$s_rt" != "$m_rt" ] || [ "$s_w" != "$m_w" ]; then
      printf 'FAIL server: round %s arm %s matrix-server runtime=%s workers=%s disagrees with matrix runtime=%s workers=%s\n' \
        "$rnd" "$arm" "$s_rt" "$s_w" "$m_rt" "$m_w" >&2
      matrix_ok=0
      fail=1
    fi
    if [ "$s_rt" != "$want_rt" ] || [ "$s_w" != "$want_w" ] || [ "$s_decl" != "$want_w" ]; then
      printf 'FAIL server: round %s arm %s matrix-server runtime=%s workers=%s declared_workers=%s, expected runtime=%s workers=%s declared_workers=%s\n' \
        "$rnd" "$arm" "$s_rt" "$s_w" "$s_decl" "$want_rt" "$want_w" "$want_w" >&2
      matrix_ok=0
      fail=1
    fi
  done
done
if [ "$matrix_ok" -eq 1 ]; then
  printf 'PASS matrix: 52 lines, declared order both rounds, workers/runtime/max bound, matrix-server immediately precedes each\n'
fi

# Phase: h2load argv — every driver->h2load invocation recorded by the
# transparent wrapper, in driver order, with exact per-arm flags, request
# counts, and target URL port bound to its (round, arm) matrix line.
declare -A argv_cell_port=()
while IFS= read -r line; do
  if [[ $line =~ ${matrix_line_re} ]]; then
    argv_cell_port["${BASH_REMATCH[1]}:${BASH_REMATCH[2]}"]="${BASH_REMATCH[3]}"
  fi
done <"$driver_log"

argv_lines=()
mapfile -t argv_lines <"$argv_log"
argv_count="${#argv_lines[@]}"
argv_ok=1

if [ "$argv_count" -ne 53 ]; then
  printf 'FAIL argv: %d h2load invocation lines, expected exactly 53 (1 warmup + 2 rounds x 26 arms)\n' \
    "$argv_count" >&2
  argv_ok=0
  fail=1
fi

compare_argv_record() {
  local pos="$1" label="$2"
  shift 2
  local -a want=("$@")
  local line="${argv_lines[$((pos - 1))]:-}"
  local -a fields=()
  read -r -a fields <<<"$line"
  local argc_token="${fields[0]:-}"
  local declared_argc
  if [[ $argc_token =~ ^argc=([0-9]+)$ ]]; then
    declared_argc="${BASH_REMATCH[1]}"
  else
    printf 'FAIL argv: invocation %d (%s) expected argc=%d [%s], observed malformed record [%s]\n' \
      "$pos" "$label" "${#want[@]}" "${want[*]}" "${line:-<missing>}" >&2
    return 1
  fi
  local got_argc=$(( ${#fields[@]} - 1 ))
  if [ "$declared_argc" -ne "$got_argc" ]; then
    printf 'FAIL argv: invocation %d (%s) record declares argc=%s but carries %d fields [%s]\n' \
      "$pos" "$label" "$declared_argc" "$got_argc" "${fields[*]:1}" >&2
    return 1
  fi
  local want_argc="${#want[@]}"
  if [ "$got_argc" -ne "$want_argc" ]; then
    printf 'FAIL argv: invocation %d (%s) expected argc=%d [%s], observed argc=%d [%s]\n' \
      "$pos" "$label" "$want_argc" "${want[*]}" "$got_argc" "${fields[*]:1}" >&2
    return 1
  fi
  local i
  for ((i = 0; i < want_argc; i++)); do
    if [ "${fields[$((i + 1))]}" != "${want[$i]}" ]; then
      printf 'FAIL argv: invocation %d (%s) expected argc=%d [%s], observed argc=%d [%s]\n' \
        "$pos" "$label" "$want_argc" "${want[*]}" "$got_argc" "${fields[*]:1}" >&2
      return 1
    fi
  done
  return 0
}

compare_upto="$argv_count"
if [ "$compare_upto" -gt 53 ]; then
  compare_upto=53
fi

pos=1
if [ "$compare_upto" -ge 1 ]; then
  warmup_line="${argv_lines[0]}"
  warmup_fields=()
  read -r -a warmup_fields <<<"$warmup_line"
  warmup_record_ok=1
  if [[ ${warmup_fields[0]:-} =~ ^argc=([0-9]+)$ ]]; then
    warmup_declared="${BASH_REMATCH[1]}"
    warmup_got=$(( ${#warmup_fields[@]} - 1 ))
    if [ "$warmup_declared" -ne "$warmup_got" ] || [ "$warmup_got" -ne 6 ]; then
      warmup_record_ok=0
    fi
  else
    warmup_record_ok=0
  fi
  if [ "$warmup_record_ok" -eq 1 ]; then
    if [ "${warmup_fields[1]:-}" != "-n" ] || [ "${warmup_fields[2]:-}" != "1000" ] ||
      [ "${warmup_fields[3]:-}" != "--h1" ] || [ "${warmup_fields[4]:-}" != "-c" ] ||
      [ "${warmup_fields[5]:-}" != "4" ] ||
      [[ ! ${warmup_fields[6]:-} =~ ^http://127\.0\.0\.1:[0-9]{1,5}/$ ]]; then
      warmup_record_ok=0
    fi
  fi
  if [ "$warmup_record_ok" -ne 1 ]; then
    printf 'FAIL argv: invocation 1 (warmup h1-carrier-group-pinned-streaming) expected argc=6 [-n 1000 --h1 -c 4 http://127.0.0.1:<digits>/], observed [%s]\n' \
      "${warmup_line:-<missing>}" >&2
    argv_ok=0
    fail=1
  fi
  pos=2
fi

if [ "$argv_ok" -eq 1 ]; then
  for rnd in 1 2; do
    for arm in $matched_arms; do
      if [ "$pos" -gt "$compare_upto" ]; then
        break 2
      fi
      want_url_port="${argv_cell_port["$rnd:$arm"]:-}"
      if [ -n "$want_url_port" ]; then
        want_url="http://127.0.0.1:$want_url_port/"
      else
        want_url="http://127.0.0.1:<no-matrix-url_port>/"
      fi
      if [ "${arm_proto[$arm]}" = "h1" ]; then
        want=(-n 20 --h1 -c 4 "$want_url")
      else
        want=(-n 20 -p h2c -m 8 -c 4 "$want_url")
      fi
      if ! compare_argv_record "$pos" "round $rnd $arm" "${want[@]}"; then
        argv_ok=0
        fail=1
        break 2
      fi
      pos=$((pos + 1))
    done
  done
fi

if [ "$argv_ok" -eq 1 ]; then
  printf 'PASS argv: 53 h2load invocations in declared order bound to per-arm flags, request counts, and matrix url_port; real h2load executed\n'
fi

# Phase: carrier rows — grouping, binding, count, mode, and absence.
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
      if [ "$mode" != "${arm_mode[$arm]}" ]; then
        printf 'FAIL carrier: round %s arm %s has mode=%s, expected %s\n' \
          "$rnd" "$arm" "$mode" "${arm_mode[$arm]}" >&2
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
      carrier_last_line["$gkey"]=$lineno
    else
      printf 'FAIL carrier: malformed matrix-carrier row %s\n' "$line" >&2
      carrier_ok=0
      fail=1
    fi
  fi
done <"$driver_log"

for rnd in 1 2; do
  for arm in $lean_arms; do
    expected_n="${arm_workers[$arm]}"
    gkey="$rnd:$arm"
    seen="${carrier_group_seen[$gkey]:-0}"
    mline="${matrix_line_no[$gkey]:-0}"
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

if [ "$carrier_total" -ne 60 ]; then
  printf 'FAIL carrier: %d matrix-carrier rows, expected exactly 60 for the eight matched Lean arms across two rounds\n' \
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
for arm in $matched_arms; do
  case "$arm" in
  h1-carrier-group-queued-buffered-w* | h2-carrier-group-pinned-streaming-inline-w*) continue ;;
  esac
  hits="$(grep -cE "^matrix-carrier round=[0-9]+ arm=${arm} " "$driver_log" || true)"
  if [ "${hits:-0}" -ne 0 ]; then
    printf 'FAIL carrier: anchor arm %s emitted %s matrix-carrier rows, expected none\n' \
      "$arm" "$hits" >&2
    carrier_ok=0
    fail=1
  fi
done
detector_count="$(grep -c '^matrix-carrier ' "$driver_log" || true)"
if [ "${detector_count:-0}" -ne 60 ]; then
  printf 'FAIL carrier: ^matrix-carrier detector found %s rows in the same run, expected the 60 Lean-arm rows as affirmative control\n' \
    "${detector_count:-0}" >&2
  carrier_ok=0
  fail=1
fi
if [ "$carrier_ok" -eq 1 ]; then
  printf 'PASS carrier: 60 rows grouped after the matched Lean matrix lines, modes and carriers bound; anchors and warmup emit none\n'
fi

# Phase: forwarded connection distribution — every matched Lean cell emits at
# least one matrix-connection row after its carriers and exactly one total
# whose value equals the sum; anchors and warmup emit none.
declare -A conn_count=()
declare -A conn_sum=()
declare -A conn_min_line=()
declare -A conn_max_line=()
declare -A conn_total_count=()
declare -A conn_total_val=()
declare -A conn_total_line=()
conn_rows_total=0
conn_total_rows_total=0
conn_before_matrix=0
conn_ok=1
lineno=0
while IFS= read -r line; do
  lineno=$((lineno + 1))
  if [[ $line == matrix-connection-total* ]]; then
    conn_total_rows_total=$((conn_total_rows_total + 1))
    if [[ $line =~ ${connection_total_re} ]]; then
      rnd="${BASH_REMATCH[1]}"
      arm="${BASH_REMATCH[2]}"
      cval="${BASH_REMATCH[3]}"
      key="$rnd:$arm"
      conn_total_count[$key]=$((${conn_total_count[$key]:-0} + 1))
      conn_total_val[$key]="$cval"
      conn_total_line[$key]=$lineno
    else
      printf 'FAIL connection: malformed matrix-connection-total row %s\n' "$line" >&2
      conn_ok=0
      fail=1
    fi
  elif [[ $line == matrix-connection* ]]; then
    conn_rows_total=$((conn_rows_total + 1))
    if [[ $line =~ ${connection_line_re} ]]; then
      rnd="${BASH_REMATCH[1]}"
      arm="${BASH_REMATCH[2]}"
      mode="${BASH_REMATCH[3]}"
      connections="${BASH_REMATCH[5]}"
      key="$rnd:$arm"
      if [ "$mode" != "${arm_mode[$arm]}" ]; then
        printf 'FAIL connection: round %s arm %s has mode=%s, expected %s\n' \
          "$rnd" "$arm" "$mode" "${arm_mode[$arm]}" >&2
        conn_ok=0
        fail=1
      fi
      if [ "$((10#$connections))" -lt 1 ]; then
        printf 'FAIL connection: round %s arm %s has non-positive connections=%s\n' \
          "$rnd" "$arm" "$connections" >&2
        conn_ok=0
        fail=1
      fi
      conn_count[$key]=$((${conn_count[$key]:-0} + 1))
      conn_sum[$key]=$(( ${conn_sum[$key]:-0} + 10#$connections ))
      if [ -z "${conn_min_line[$key]:-}" ]; then
        conn_min_line[$key]=$lineno
      fi
      conn_max_line[$key]=$lineno
      if [ -z "${matrix_line_no[$key]:-}" ]; then
        conn_before_matrix=$((conn_before_matrix + 1))
      fi
    else
      printf 'FAIL connection: malformed matrix-connection row %s\n' "$line" >&2
      conn_ok=0
      fail=1
    fi
  fi
done <"$driver_log"

for rnd in 1 2; do
  for arm in $lean_arms; do
    key="$rnd:$arm"
    seen="${conn_count[$key]:-0}"
    totals="${conn_total_count[$key]:-0}"
    mline="${matrix_line_no[$key]:-0}"
    cline="${carrier_last_line[$key]:-0}"
    if [ "$seen" -lt 1 ]; then
      printf 'FAIL connection: round %s arm %s emitted %d matrix-connection rows, expected at least 1\n' \
        "$rnd" "$arm" "$seen" >&2
      conn_ok=0
      fail=1
    fi
    if [ "$totals" -ne 1 ]; then
      printf 'FAIL connection: round %s arm %s emitted %d matrix-connection-total rows, expected exactly 1\n' \
        "$rnd" "$arm" "$totals" >&2
      conn_ok=0
      fail=1
    fi
    if [ "$mline" -eq 0 ] || [ "$cline" -eq 0 ]; then
      printf 'FAIL connection: round %s arm %s lacks matrix line or carrier rows\n' \
        "$rnd" "$arm" >&2
      conn_ok=0
      fail=1
      continue
    fi
    if [ "${conn_min_line[$key]:-0}" -le "$cline" ]; then
      printf 'FAIL connection: round %s arm %s first matrix-connection at line %s, expected after carriers (last carrier line %s)\n' \
        "$rnd" "$arm" "${conn_min_line[$key]:-0}" "$cline" >&2
      conn_ok=0
      fail=1
    fi
    if [ "${conn_total_line[$key]:-0}" -le "${conn_max_line[$key]:-0}" ]; then
      printf 'FAIL connection: round %s arm %s matrix-connection-total at line %s, expected after matrix-connection rows (last %s)\n' \
        "$rnd" "$arm" "${conn_total_line[$key]:-0}" "${conn_max_line[$key]:-0}" >&2
      conn_ok=0
      fail=1
    fi
    if [ "$totals" -eq 1 ]; then
      total_val="${conn_total_val[$key]}"
      if [ "${conn_sum[$key]:-0}" -ne "$((10#$total_val))" ]; then
        printf 'FAIL connection: round %s arm %s matrix-connection counts sum to %s but total reports %s\n' \
          "$rnd" "$arm" "${conn_sum[$key]:-0}" "$total_val" >&2
        conn_ok=0
        fail=1
      fi
    fi
  done
done
if [ "$conn_before_matrix" -ne 0 ]; then
  printf 'FAIL connection: %d matrix-connection rows emitted before the first matrix line (warmup emits none)\n' \
    "$conn_before_matrix" >&2
  conn_ok=0
  fail=1
fi
if [ "$conn_total_rows_total" -ne 16 ]; then
  printf 'FAIL connection: %d matrix-connection-total rows, expected exactly 16 (8 Lean arms x 2 rounds)\n' \
    "$conn_total_rows_total" >&2
  conn_ok=0
  fail=1
fi
for arm in $matched_arms; do
  case "$arm" in
  h1-carrier-group-queued-buffered-w* | h2-carrier-group-pinned-streaming-inline-w*) continue ;;
  esac
  conn_hits="$(grep -cE "^matrix-connection(-total)? round=[0-9]+ arm=${arm} " "$driver_log" || true)"
  if [ "${conn_hits:-0}" -ne 0 ]; then
    printf 'FAIL connection: anchor arm %s emitted %s matrix-connection rows, expected none\n' \
      "$arm" "$conn_hits" >&2
    conn_ok=0
    fail=1
  fi
done
if [ "$conn_ok" -eq 1 ]; then
  printf 'PASS connection: every matched Lean cell carries forwarded distribution summing to one total; anchors emit none\n'
fi

# Phase: raw files — one non-empty file per (arm, round).
for arm in $matched_arms; do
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
  printf 'PASS raw: 52 non-empty files under the scenario out dir\n'
fi

# Phase: refusal controls — bogus/missing profile fail with a --profile
# diagnostic and no matrix/meta rows; an unknown argument fails with usage
# naming default|matched and no matrix/meta rows.
run_refusal() {
  local label="$1" want_pattern="$2" want_usage="$3"
  shift 3
  local rrc=0
  : >"$refusal_log"
  bash bench/scripts/run-serving-matrix.sh "$@" >"$refusal_log" 2>&1 || rrc=$?
  if [ "$rrc" -eq 0 ]; then
    printf 'FAIL refusal: %s exited 0, expected nonzero\n' "$label" >&2
    fail=1
    return
  fi
  if grep -q '^matrix' "$refusal_log"; then
    printf 'FAIL refusal: %s emitted matrix/meta rows\n' "$label" >&2
    fail=1
  fi
  if ! grep -q -- "$want_pattern" "$refusal_log"; then
    printf 'FAIL refusal: %s lacks diagnostic %s\n' "$label" "$want_pattern" >&2
    fail=1
  fi
  if [ "$want_usage" -eq 1 ]; then
    if ! grep -q '^usage: .*default|matched' "$refusal_log"; then
      printf 'FAIL refusal: %s lacks usage naming default|matched\n' "$label" >&2
      fail=1
    fi
  fi
}
run_refusal 'profile bogus' '--profile expects default or matched' 0 --profile bogus
run_refusal 'profile missing value' '--profile expects a value' 0 --profile
run_refusal 'unknown argument' 'unknown argument' 1 --bogus-argument
if [ "$fail" -eq 0 ]; then
  printf 'PASS refusal: bogus/missing profile and unknown argument refused without matrix rows\n'
fi

exit "$fail"

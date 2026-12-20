#!/usr/bin/env bash
# shellcheck disable=SC2016
# Contract: the paired HTTP/2 serving driver runs two server binaries in
# alternation A then B on one host under h2load -p h2c, starts a fresh server
# process with FIFO-held stdin per run, and reports keyed structure only.
#
# Actor: a caller running bench/scripts/run-paired-h2-serving.sh from the
# repository root with --help, invalid arguments, and a bounded tiny honest
# invocation; transparent PATH-prepended h2load and server-binary wrappers
# record each invocation's exact argv (and server stdin is a FIFO) while
# exec'ing the real programs unchanged.
# Boundary: the driver's stdout (h2paired-meta and h2paired lines), stderr and
# exit status, the raw per-(round, arm) files under --out, each h2load argv and
# target URL port observed through the wrapper, and each server wrapper's argv
# and stdin kind. Nothing inside the routes, runtime, harness, or h2load parser
# is reached.
# Outcome: --help exits 0 with the usage, option list, and defaults, and invokes
# neither h2load nor a server; an invalid --rounds 0 or --mode refuses nonzero
# with its validation message, no metadata/rows, no output directory, and no
# invocation; the tiny two-round run exits 0 and emits the 26 keyed
# h2paired-meta lines exactly once with input bindings and construction notes,
# 2*rounds h2paired rows in alternating A/B round order with bound arms, order,
# mode, workers, clients, streams, git_head, leanin_rev, server path, url_port,
# clean request counts, and numeric latency/load/wall fields, no warmup row,
# one non-empty raw h2load file per (round, arm), and exactly 2 warmup plus
# 2*rounds measured h2load and server-wrapper invocations in A/B order with
# matching -n/-p/-m/-c argv, URL ports bound to the rows, and FIFO stdin.
# Throughput, latency, wall-time, load, and host metadata values are never
# asserted. Run from the repository root.
set -u

fail=0
rounds_value=2
requests_value=50
warmup_value=10
clients_value=2
streams_value=4
workers_value=2
mode_value=h2-carrier-group-pinned-streaming-inline
legacy_mode_value=h2-shared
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
case "$server_bin" in
/*) real_server="$server_bin" ;;
*) real_server="$PWD/$server_bin" ;;
esac

tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-paired-h2-shape.XXXXXX")" || {
  printf 'FAIL setup: could not create a temporary directory\n' >&2
  exit 1
}
trap 'rm -rf "$tmp_dir"' EXIT
shim_dir="$tmp_dir/shim"
mkdir -p "$shim_dir"
h2load_log="$tmp_dir/h2load.argv"
server_log="$tmp_dir/server.argv"
: >"$h2load_log"
: >"$server_log"

# Resolve the real h2load inside the dev shell for the transparent wrapper.
real_h2load="$(nix develop "path:$PWD" -c bash -c 'command -v h2load' 2>/dev/null | tail -n 1)" || real_h2load=""
if [ -z "$real_h2load" ] || [ ! -x "$real_h2load" ]; then
  printf 'FAIL setup: could not resolve an executable h2load inside the dev shell\n' >&2
  exit 1
fi

{
  printf '#!/usr/bin/env bash\n'
  printf 'set -u\n'
  printf 'real_h2load=%q\n' "$real_h2load"
  printf 'argv_log=%q\n' "$h2load_log"
  printf 'if [ "${1:-}" = "--version" ]; then\n'
  printf '  exec "$real_h2load" "$@"\n'
  printf 'fi\n'
  printf 'line="argc=$#"\n'
  printf 'for arg in "$@"; do line="$line $arg"; done\n'
  printf 'printf "%%s\\n" "$line" >>"$argv_log"\n'
  printf 'exec "$real_h2load" "$@"\n'
} >"$shim_dir/h2load"
chmod +x "$shim_dir/h2load"

write_server_wrapper() {
  local wrapper_path="$1" label="$2"
  {
    printf '#!/usr/bin/env bash\n'
    printf 'set -u\n'
    printf 'server_log=%q\n' "$server_log"
    printf 'real_server=%q\n' "$real_server"
    printf 'label=%s\n' "$label"
    printf 'stdin_fifo=0\n'
    printf 'if [ -p /dev/stdin ]; then stdin_fifo=1; fi\n'
    printf 'line="label=$label stdin_fifo=$stdin_fifo argc=$#"\n'
    printf 'for arg in "$@"; do line="$line $arg"; done\n'
    printf 'printf "%%s\\n" "$line" >>"$server_log"\n'
    printf 'exec "$real_server" "$@"\n'
  } >"$wrapper_path"
  chmod +x "$wrapper_path"
}
write_server_wrapper "$shim_dir/server-a" A
write_server_wrapper "$shim_dir/server-b" B
server_a_wrapper="$shim_dir/server-a"
server_b_wrapper="$shim_dir/server-b"

run_driver() {
  # $1 = timeout seconds, $2 = combined output path; remaining arguments go to the driver.
  local seconds="$1" out="$2" rc=0
  shift 2
  timeout --kill-after=10s "${seconds}s" \
    nix develop "path:$PWD" -c bash -c \
    'PATH="$1:$PATH"; shift; exec bash bench/scripts/run-paired-h2-serving.sh "$@"' \
    _ "$shim_dir" "$@" >"$out" 2>&1 || rc=$?
  return "$rc"
}

is_number() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]
}

is_latency() {
  [[ $1 =~ ^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$ ]]
}

expected_meta_keys="timestamp h2load_version lean_version uname nproc cpu_model governor git_head_a git_head_b leanin_a leanin_b server_a server_b mode workers requests warmup rounds clients h2_max_concurrent_streams warmup_construction order_construction wall_construction fresh_server pinning caveat"

validate_meta() {
  # $1 = driver log, $2 = label; prints failures and returns nonzero on any.
  local log="$1" tag="$2" bad=0 line key exact
  local -A seen=()
  local -a keys_seen=()
  while IFS= read -r line; do
    case "$line" in
    "h2paired-meta "*)
      local entry="${line#h2paired-meta }"
      case "$entry" in
      *=*) ;;
      *)
        printf 'FAIL meta %s: malformed line %s\n' "$tag" "$line" >&2
        bad=1
        continue
        ;;
      esac
      key="${entry%%=*}"
      if [ -z "$key" ]; then
        printf 'FAIL meta %s: empty key in %s\n' "$tag" "$line" >&2
        bad=1
        continue
      fi
      seen[$key]=$((${seen[$key]:-0} + 1))
      keys_seen+=("$key")
      ;;
    esac
  done <"$log"
  for key in $expected_meta_keys; do
    if [ "${seen[$key]:-0}" -ne 1 ]; then
      printf 'FAIL meta %s: key %s present %s times, expected exactly 1\n' \
        "$tag" "$key" "${seen[$key]:-0}" >&2
      bad=1
    fi
  done
  for key in "${keys_seen[@]}"; do
    case " $expected_meta_keys " in
    *" $key "*) ;;
    *)
      printf 'FAIL meta %s: unexpected key %s\n' "$tag" "$key" >&2
      bad=1
      ;;
    esac
  done
  for key in timestamp h2load_version lean_version uname nproc cpu_model governor \
    warmup_construction order_construction wall_construction fresh_server; do
    if ! grep -q "^h2paired-meta $key=..*" "$log"; then
      printf 'FAIL meta %s: key %s has an empty value\n' "$tag" "$key" >&2
      bad=1
    fi
  done
  for exact in \
    "h2paired-meta mode=$mode_value" \
    "h2paired-meta workers=$workers_value" \
    "h2paired-meta requests=$requests_value" \
    "h2paired-meta warmup=$warmup_value" \
    "h2paired-meta rounds=$rounds_value" \
    "h2paired-meta clients=$clients_value" \
    "h2paired-meta h2_max_concurrent_streams=$streams_value" \
    'h2paired-meta pinning=none' \
    "h2paired-meta git_head_a=$git_head_a_value" \
    "h2paired-meta git_head_b=$git_head_b_value" \
    "h2paired-meta leanin_a=$leanin_a_value" \
    "h2paired-meta leanin_b=$leanin_b_value" \
    "h2paired-meta server_a=$server_a_wrapper" \
    "h2paired-meta server_b=$server_b_wrapper"; do
    if ! grep -Fxq "$exact" "$log"; then
      printf 'FAIL meta %s: missing exact line %s\n' "$tag" "$exact" >&2
      bad=1
    fi
  done
  if ! grep -Fq 'h2paired-meta warmup_construction=one discard h2load' "$log" ||
    ! grep -Fq 'warmup emits no h2paired row and writes no raw file' "$log"; then
    printf 'FAIL meta %s: warmup_construction does not document the discard warmup run and its omitted row/file\n' "$tag" >&2
    bad=1
  fi
  if ! grep -Fq 'h2paired-meta order_construction=alternating A then B per round' "$log" ||
    ! grep -Fq 'order is the 1-based measured-run sequence across all rounds' "$log"; then
    printf 'FAIL meta %s: order_construction does not document alternating order and the 1-based measured sequence\n' "$tag" >&2
    bad=1
  fi
  if ! grep -Fq 'h2paired-meta wall_construction=wall_s is the elapsed seconds across the h2load process invocation' "$log"; then
    printf 'FAIL meta %s: wall_construction does not document wall_s\n' "$tag" >&2
    bad=1
  fi
  if ! grep -Fq 'h2paired-meta fresh_server=one fresh bench-serving process per arm per run' "$log"; then
    printf 'FAIL meta %s: fresh_server does not document one fresh server per run\n' "$tag" >&2
    bad=1
  fi
  if ! grep -q '^h2paired-meta caveat=.*workstation development-loop baselines.*never asserted.*leased reference gcloud instance$' "$log"; then
    printf 'FAIL meta %s: caveat line does not carry the workstation-baseline, never-asserted, and reference-instance statements\n' "$tag" >&2
    bad=1
  fi
  return "$bad"
}

validate_rows() {
  # $1 = driver log, $2 = label; prints failures and returns nonzero on any.
  local log="$1" tag="$2" bad=0 line
  local count=0 idx want_round want_arm want_order
  local rnd arm order port row_mode row_workers row_clients row_streams
  local completed failed errored timed_out req_s p50 p99 wall_s load_before load_after
  local git_head leanin_rev server want_git want_leanin want_server
  # The pattern is a fixed program constant, not an expression of this shell.
  # shellcheck disable=SC2016
  local row_re='^h2paired round=([1-9][0-9]*) arm=(A|B) order=([1-9][0-9]*) url_port=([0-9]+) mode=([^ ]+) workers=([0-9]+) clients=([0-9]+) streams=([0-9]+) completed=([0-9]+) failed=([0-9]+) errored=([0-9]+) timeout=([0-9]+) req_s=([^ ]+) p50=([^ ]+) p99=([^ ]+) wall_s=([^ ]+) load_before=([^ ]+) load_after=([^ ]+) git_head=([^ ]+) leanin_rev=([^ ]+) server=([^ ]+)$'
  while IFS= read -r line; do
    case "$line" in
    "h2paired "*)
      if ! [[ $line =~ ${row_re} ]]; then
        printf 'FAIL rows %s: malformed h2paired line %s\n' "$tag" "$line" >&2
        bad=1
        continue
      fi
      idx=$count
      count=$((count + 1))
      rnd="${BASH_REMATCH[1]}"
      arm="${BASH_REMATCH[2]}"
      order="${BASH_REMATCH[3]}"
      port="${BASH_REMATCH[4]}"
      row_mode="${BASH_REMATCH[5]}"
      row_workers="${BASH_REMATCH[6]}"
      row_clients="${BASH_REMATCH[7]}"
      row_streams="${BASH_REMATCH[8]}"
      completed="${BASH_REMATCH[9]}"
      failed="${BASH_REMATCH[10]}"
      errored="${BASH_REMATCH[11]}"
      timed_out="${BASH_REMATCH[12]}"
      req_s="${BASH_REMATCH[13]}"
      p50="${BASH_REMATCH[14]}"
      p99="${BASH_REMATCH[15]}"
      wall_s="${BASH_REMATCH[16]}"
      load_before="${BASH_REMATCH[17]}"
      load_after="${BASH_REMATCH[18]}"
      git_head="${BASH_REMATCH[19]}"
      leanin_rev="${BASH_REMATCH[20]}"
      server="${BASH_REMATCH[21]}"
      want_round=$(((count + 1) / 2))
      if [ "$((count % 2))" -eq 1 ]; then want_arm=A; else want_arm=B; fi
      want_order="$count"
      if [ "$rnd" -ne "$want_round" ] || [ "$arm" != "$want_arm" ] || [ "$order" -ne "$want_order" ]; then
        printf 'FAIL rows %s: line %d has round=%s arm=%s order=%s, expected round=%d arm=%s order=%d\n' \
          "$tag" "$count" "$rnd" "$arm" "$order" "$want_round" "$want_arm" "$want_order" >&2
        bad=1
      fi
      if [ "$port" -lt 1 ] || [ "$port" -gt 65535 ]; then
        printf 'FAIL rows %s: line %d url_port=%s is outside 1..65535\n' "$tag" "$count" "$port" >&2
        bad=1
      fi
      if [ "$row_mode" != "$mode_value" ] || [ "$row_workers" -ne "$workers_value" ] ||
        [ "$row_clients" -ne "$clients_value" ] || [ "$row_streams" -ne "$streams_value" ]; then
        printf 'FAIL rows %s: line %d mode/workers/clients/streams=%s/%s/%s/%s do not match inputs\n' \
          "$tag" "$count" "$row_mode" "$row_workers" "$row_clients" "$row_streams" >&2
        bad=1
      fi
      if [ "$completed" -lt "$requests_value" ] || [ "$failed" -ne 0 ] ||
        [ "$errored" -ne 0 ] || [ "$timed_out" -ne 0 ]; then
        printf 'FAIL rows %s: line %d has non-clean counts completed=%s failed=%s errored=%s timeout=%s\n' \
          "$tag" "$count" "$completed" "$failed" "$errored" "$timed_out" >&2
        bad=1
      fi
      if ! is_number "$req_s" || ! is_latency "$p50" || ! is_latency "$p99" ||
        ! is_number "$wall_s" || ! is_number "$load_before" || ! is_number "$load_after"; then
        printf 'FAIL rows %s: line %d has malformed numeric fields: %s\n' "$tag" "$count" "$line" >&2
        bad=1
      fi
      if [ "$want_arm" = "A" ]; then
        want_git="$git_head_a_value"
        want_leanin="$leanin_a_value"
        want_server="$server_a_wrapper"
      else
        want_git="$git_head_b_value"
        want_leanin="$leanin_b_value"
        want_server="$server_b_wrapper"
      fi
      if [ "$git_head" != "$want_git" ] || [ "$leanin_rev" != "$want_leanin" ] ||
        [ "$server" != "$want_server" ]; then
        printf 'FAIL rows %s: line %d arm bindings git_head=%s leanin_rev=%s server=%s do not match arm %s inputs\n' \
          "$tag" "$count" "$git_head" "$leanin_rev" "$server" "$want_arm" >&2
        bad=1
      fi
      ;;
    esac
  done <"$log"
  if [ "$count" -ne $((2 * rounds_value)) ]; then
    printf 'FAIL rows %s: %d h2paired lines, expected exactly %d\n' \
      "$tag" "$count" "$((2 * rounds_value))" >&2
    bad=1
  fi
  if grep -q '^h2paired .*round=warmup' "$log"; then
    printf 'FAIL rows %s: warmup emitted an h2paired row\n' "$tag" >&2
    bad=1
  fi
  return "$bad"
}

# Phase: --help usage and absence of invocation.
phase_before=$fail
: >"$h2load_log"
: >"$server_log"
help_log="$tmp_dir/help.log"
help_rc=0
run_driver 60 "$help_log" --help || help_rc=$?
if [ "$help_rc" -ne 0 ]; then
  printf 'FAIL help: exited %d, expected 0\n' "$help_rc" >&2
  tail -n 20 "$help_log" >&2 || true
  fail=1
fi
if [ -s "$h2load_log" ] || [ -s "$server_log" ]; then
  printf 'FAIL help: invoked h2load or a server during --help\n' >&2
  fail=1
fi
help_flat="$(tr '\n' ' ' <"$help_log" | tr -s ' ')"
for needle in \
  'usage: bash bench/scripts/run-paired-h2-serving.sh' \
  '--mode h2-carrier-group-pinned-streaming-inline|h2-carrier-group-pinned-streaming-dispatch-inline' \
  '--workers N' '--clients N' '--h2-streams N' '--requests N' '--warmup N' '--rounds N' \
  '--server-a PATH' '--server-b PATH' \
  '--git-head-a REV' '--git-head-b REV' '--leanin-a REV' '--leanin-b REV' '--out DIR' \
  'defaults: --mode h2-carrier-group-pinned-streaming-inline --workers 1 --clients 4 --h2-streams 8 --requests 4000 --warmup 1000 --rounds 3'; do
  if ! printf '%s\n' "$help_flat" | grep -Fq -- "$needle"; then
    printf 'FAIL help: missing usage text: %s\n' "$needle" >&2
    fail=1
  fi
done
if [ "$fail" -eq "$phase_before" ]; then
  printf 'PASS help: exit 0, options and defaults listed, no invocation\n'
fi

# Phase: invalid argument validation before any invocation or output directory.
phase_before=$fail
: >"$h2load_log"
: >"$server_log"
for bad_case in rounds mode; do
  bad_log="$tmp_dir/bad-$bad_case.log"
  bad_out="$tmp_dir/bad-$bad_case-out"
  bad_rc=0
  if [ "$bad_case" = "rounds" ]; then
    run_driver 60 "$bad_log" --rounds 0 --out "$bad_out" || bad_rc=$?
  else
    run_driver 60 "$bad_log" --mode bogus --out "$bad_out" || bad_rc=$?
  fi
  if [ "$bad_rc" -eq 0 ]; then
    printf 'FAIL invalid-%s: exited 0, expected nonzero\n' "$bad_case" >&2
    fail=1
  fi
  if [ "$bad_case" = "rounds" ]; then
    if ! grep -Fq 'FAIL --rounds must be at least 1, got 0' "$bad_log"; then
      printf 'FAIL invalid-rounds: missing --rounds validation message\n' >&2
      tail -n 5 "$bad_log" >&2 || true
      fail=1
    fi
  else
    if ! grep -Fq "FAIL --mode expects h2-carrier-group-pinned-streaming-inline or h2-carrier-group-pinned-streaming-dispatch-inline, got 'bogus'" "$bad_log" ||
      ! grep -Fq 'usage: bash bench/scripts/run-paired-h2-serving.sh' "$bad_log"; then
      printf 'FAIL invalid-mode: missing mode validation message or usage\n' >&2
      tail -n 5 "$bad_log" >&2 || true
      fail=1
    fi
  fi
  if grep -Eq '^(h2paired-meta|h2paired) ' "$bad_log"; then
    printf 'FAIL invalid-%s: emitted metadata or rows before refusing\n' "$bad_case" >&2
    fail=1
  fi
  if [ -e "$bad_out" ]; then
    printf 'FAIL invalid-%s: created the output directory before refusing\n' "$bad_case" >&2
    fail=1
  fi
done
if [ -s "$h2load_log" ] || [ -s "$server_log" ]; then
  printf 'FAIL invalid: invoked h2load or a server during validation refusal\n' >&2
  fail=1
fi
if [ "$fail" -eq "$phase_before" ]; then
  printf 'PASS invalid: nonzero refusals with messages, no meta/rows, no output directory, no invocation\n'
fi

# Phase: bounded tiny run.
phase_before=$fail
: >"$h2load_log"
: >"$server_log"
run_out="$(mktemp -d "${TMPDIR:-/tmp}/bench-paired-h2-out.XXXXXX")"
driver_log="$tmp_dir/driver.log"
driver_rc=0
run_driver 120 "$driver_log" \
  --mode "$mode_value" --workers "$workers_value" \
  --clients "$clients_value" --h2-streams "$streams_value" \
  --requests "$requests_value" --warmup "$warmup_value" --rounds "$rounds_value" \
  --server-a "$server_a_wrapper" --server-b "$server_b_wrapper" \
  --git-head-a "$git_head_a_value" --git-head-b "$git_head_b_value" \
  --leanin-a "$leanin_a_value" --leanin-b "$leanin_b_value" \
  --out "$run_out" || driver_rc=$?
if [ "$driver_rc" -ne 0 ]; then
  if [ "$driver_rc" -eq 124 ] || [ "$driver_rc" -eq 137 ]; then
    printf 'FAIL driver: timed out within the 120s bound\n' >&2
  else
    printf 'FAIL driver: exited %d within the 120s bound\n' "$driver_rc" >&2
  fi
  tail -n 30 "$driver_log" >&2 || true
  exit 1
fi
printf 'PASS driver: exit 0 within the 120s bound\n'

# Phase: metadata lines.
meta_rc=0
validate_meta "$driver_log" driver || meta_rc=$?
if [ "$meta_rc" -ne 0 ]; then
  fail=1
else
  printf 'PASS meta: 26 keyed lines present once with input bindings and construction notes\n'
fi

# Phase: h2paired rows.
rows_rc=0
validate_rows "$driver_log" driver || rows_rc=$?
if [ "$rows_rc" -ne 0 ]; then
  fail=1
else
  printf 'PASS rows: %d lines in alternating A/B round order with bound fields and clean counts\n' \
    "$((2 * rounds_value))"
fi

# Phase: raw files.
raw_before=$fail
for ((rnd = 1; rnd <= rounds_value; rnd++)); do
  for arm in A B; do
    raw="$run_out/$arm-r$rnd.txt"
    if [ ! -s "$raw" ]; then
      printf 'FAIL raw: missing or empty %s\n' "$raw" >&2
      fail=1
      continue
    fi
    if ! grep -Fq 'finished in' "$raw" || ! grep -Fq 'succeeded' "$raw"; then
      printf 'FAIL raw: %s does not carry h2load summary text\n' "$raw" >&2
      fail=1
    fi
  done
done
raw_count="$(find "$run_out" -maxdepth 1 -type f -print | wc -l)"
if [ "$raw_count" -ne $((2 * rounds_value)) ]; then
  printf 'FAIL raw: %d regular files in the output directory, expected exactly %d\n' \
    "$raw_count" "$((2 * rounds_value))" >&2
  fail=1
fi
if [ "$fail" -eq "$raw_before" ]; then
  printf 'PASS raw: %d non-empty raw files under the output directory\n' "$((2 * rounds_value))"
fi

# Phase: h2load wrapper argv and URL-port binding to the rows.
argv_before=$fail
row_ports=()
while IFS= read -r line; do
  case "$line" in
  "h2paired "*)
    if [[ $line =~ url_port=([0-9]+) ]]; then
      row_ports+=("${BASH_REMATCH[1]}")
    fi
    ;;
  esac
done <"$driver_log"
expected_invocations=$((2 + 2 * rounds_value))
inv_count=0
while IFS= read -r line; do
  [ -n "$line" ] || continue
  idx=$inv_count
  inv_count=$((inv_count + 1))
  read -r -a toks <<<"$line"
  if [ "${toks[0]:-}" != "argc=9" ]; then
    printf 'FAIL h2load-argv: invocation %d has %s, expected argc=9 in %s\n' \
      "$((idx + 1))" "${toks[0]:-<missing>}" "$line" >&2
    fail=1
    continue
  fi
  if [ "${toks[1]:-}" != "-n" ] || [ "${toks[3]:-}" != "-p" ] ||
    [ "${toks[4]:-}" != "h2c" ] || [ "${toks[5]:-}" != "-m" ] ||
    [ "${toks[7]:-}" != "-c" ]; then
    printf 'FAIL h2load-argv: invocation %d has unexpected flags: %s\n' "$((idx + 1))" "$line" >&2
    fail=1
    continue
  fi
  if [ "$idx" -lt 2 ]; then
    want_n="$warmup_value"
  else
    want_n="$requests_value"
  fi
  if [ "${toks[2]:-}" != "$want_n" ] || [ "${toks[6]:-}" != "$streams_value" ] ||
    [ "${toks[8]:-}" != "$clients_value" ]; then
    printf 'FAIL h2load-argv: invocation %d has -n/-m/-c %s/%s/%s, expected %s/%s/%s\n' \
      "$((idx + 1))" "${toks[2]:-}" "${toks[6]:-}" "${toks[8]:-}" \
      "$want_n" "$streams_value" "$clients_value" >&2
    fail=1
    continue
  fi
  url="${toks[9]:-}"
  if ! [[ $url =~ ^http://127\.0\.0\.1:([1-9][0-9]*)/$ ]]; then
    printf 'FAIL h2load-argv: invocation %d has unexpected target URL %s\n' "$((idx + 1))" "$url" >&2
    fail=1
    continue
  fi
  url_port="${BASH_REMATCH[1]}"
  if [ "$idx" -ge 2 ]; then
    row_idx=$((idx - 2))
    if [ "$row_idx" -ge "${#row_ports[@]}" ] || [ "$url_port" != "${row_ports[$row_idx]}" ]; then
      printf 'FAIL h2load-argv: invocation %d target port %s does not match row %d url_port %s\n' \
        "$((idx + 1))" "$url_port" "$((row_idx + 1))" "${row_ports[$row_idx]:-<missing>}" >&2
      fail=1
    fi
  fi
done <"$h2load_log"
if [ "$inv_count" -ne "$expected_invocations" ]; then
  printf 'FAIL h2load-argv: %d h2load invocations, expected exactly %d (2 warmup plus %d measured)\n' \
    "$inv_count" "$expected_invocations" "$((2 * rounds_value))" >&2
  fail=1
fi
if [ "$fail" -eq "$argv_before" ]; then
  printf 'PASS h2load-argv: %d invocations with warmup/measured -n counts and ports bound to rows\n' \
    "$inv_count"
fi

# Phase: server wrapper argv, FIFO stdin, and fresh-process order.
server_before=$fail
server_count=0
while IFS= read -r line; do
  [ -n "$line" ] || continue
  idx=$server_count
  server_count=$((server_count + 1))
  if [ "$((idx % 2))" -eq 0 ]; then want_label=A; else want_label=B; fi
  expected_line="label=$want_label stdin_fifo=1 argc=4 --mode $mode_value --workers $workers_value"
  if [ "$line" != "$expected_line" ]; then
    printf 'FAIL server-argv: invocation %d is %s, expected %s\n' \
      "$((idx + 1))" "$line" "$expected_line" >&2
    fail=1
  fi
done <"$server_log"
if [ "$server_count" -ne "$expected_invocations" ]; then
  printf 'FAIL server-argv: %d server invocations, expected exactly %d fresh processes\n' \
    "$server_count" "$expected_invocations" >&2
  fail=1
fi
if [ "$fail" -eq "$server_before" ]; then
  printf 'PASS server-argv: %d fresh server invocations alternating A/B with FIFO stdin and bound mode/workers\n' \
    "$server_count"
fi

# Phase: legacy mode alias acceptance maps to the canonical emitted labels,
# canonical meta/row mode, and canonical server-wrapper argv.
legacy_before=$fail
: >"$h2load_log"
: >"$server_log"
legacy_out="$(mktemp -d "${TMPDIR:-/tmp}/bench-paired-h2-legacy-out.XXXXXX")"
legacy_log="$tmp_dir/legacy.log"
legacy_rc=0
run_driver 120 "$legacy_log" \
  --mode "$legacy_mode_value" --workers "$workers_value" \
  --clients "$clients_value" --h2-streams "$streams_value" \
  --requests "$requests_value" --warmup "$warmup_value" --rounds "$rounds_value" \
  --server-a "$server_a_wrapper" --server-b "$server_b_wrapper" \
  --git-head-a "$git_head_a_value" --git-head-b "$git_head_b_value" \
  --leanin-a "$leanin_a_value" --leanin-b "$leanin_b_value" \
  --out "$legacy_out" || legacy_rc=$?
if [ "$legacy_rc" -ne 0 ]; then
  printf 'FAIL legacy-alias: driver exited %d, expected 0 for legacy --mode %s\n' \
    "$legacy_rc" "$legacy_mode_value" >&2
  tail -n 20 "$legacy_log" >&2 || true
  fail=1
else
  legacy_ok=1
  if ! validate_meta "$legacy_log" legacy-alias >/dev/null; then
    legacy_ok=0
  fi
  if ! validate_rows "$legacy_log" legacy-alias >/dev/null; then
    legacy_ok=0
  fi
  while IFS= read -r line; do
    [ -n "$line" ] || continue
    case "$line" in
    *" --mode $mode_value --workers $workers_value") ;;
    *)
      printf 'FAIL legacy-alias server-argv: %s does not bind canonical mode %s\n' \
        "$line" "$mode_value" >&2
      legacy_ok=0
      ;;
    esac
  done <"$server_log"
  if grep -Fq "h2paired-meta mode=$legacy_mode_value" "$legacy_log" ||
    grep -Eq "^h2paired .* mode=$legacy_mode_value " "$legacy_log"; then
    printf 'FAIL legacy-alias: legacy mode %s appeared in emitted labels\n' \
      "$legacy_mode_value" >&2
    legacy_ok=0
  fi
  if [ "$legacy_ok" -eq 1 ]; then
    printf 'PASS legacy-alias: --mode %s accepted and emits canonical %s labels\n' \
      "$legacy_mode_value" "$mode_value"
  else
    fail=1
  fi
  rm -rf "$legacy_out"
fi

# Phase: legacy mode alias h2-inline is accepted as input (reaches server
# binary validation rather than the --mode refusal).
inline_before=$fail
inline_log="$tmp_dir/inline-alias.log"
inline_out="$tmp_dir/inline-alias-out"
inline_rc=0
run_driver 60 "$inline_log" \
  --mode h2-inline \
  --server-a /nonexistent/bench-serving-a --server-b /nonexistent/bench-serving-b \
  --out "$inline_out" || inline_rc=$?
if [ "$inline_rc" -eq 0 ] || [ "$inline_rc" -eq 124 ] || [ "$inline_rc" -eq 137 ]; then
  printf 'FAIL legacy-inline: driver exited %d, expected a fast nonzero refusal for missing servers\n' \
    "$inline_rc" >&2
  fail=1
elif ! grep -Fq 'server A binary missing or not executable' "$inline_log" ||
  grep -Fq 'FAIL --mode expects' "$inline_log"; then
  printf 'FAIL legacy-inline: --mode h2-inline was refused before server binary validation\n' >&2
  tail -n 10 "$inline_log" >&2 || true
  fail=1
elif [ -e "$inline_out" ] || grep -Eq '^(h2paired-meta|h2paired) ' "$inline_log"; then
  printf 'FAIL legacy-inline: emitted metadata/rows or created output before server validation\n' >&2
  fail=1
elif [ "$fail" -eq "$inline_before" ]; then
  printf 'PASS legacy-inline: --mode h2-inline accepted as input alias before server binary validation\n'
fi

# Self-controls: the meta and row detectors must accept a clean synthetic log
# and reject a missing key or a row order break.
control_dir="$tmp_dir/control"
mkdir -p "$control_dir"
control_positive="$control_dir/positive.log"
cat >"$control_positive" <<EOF
h2paired-meta timestamp=2026-01-01T00:00:00Z
h2paired-meta h2load_version=h2load-control
h2paired-meta lean_version=Lean-control
h2paired-meta uname=Linux-control
h2paired-meta nproc=16
h2paired-meta cpu_model=control-cpu
h2paired-meta governor=unknown
h2paired-meta git_head_a=$git_head_a_value
h2paired-meta git_head_b=$git_head_b_value
h2paired-meta leanin_a=$leanin_a_value
h2paired-meta leanin_b=$leanin_b_value
h2paired-meta server_a=$server_a_wrapper
h2paired-meta server_b=$server_b_wrapper
h2paired-meta mode=$mode_value
h2paired-meta workers=$workers_value
h2paired-meta requests=$requests_value
h2paired-meta warmup=$warmup_value
h2paired-meta rounds=$rounds_value
h2paired-meta clients=$clients_value
h2paired-meta h2_max_concurrent_streams=$streams_value
h2paired-meta warmup_construction=one discard h2load -n <warmup> -p h2c -m <streams> -c <clients> run per arm (A then B) before round 1; warmup emits no h2paired row and writes no raw file
h2paired-meta order_construction=alternating A then B per round; h2paired order is the 1-based measured-run sequence across all rounds and excludes warmup
h2paired-meta wall_construction=wall_s is the elapsed seconds across the h2load process invocation measured with date +%s%N
h2paired-meta fresh_server=one fresh bench-serving process per arm per run (warmup and measured) started with FIFO-held stdin and --mode <mode> --workers <workers>
h2paired-meta pinning=none
h2paired-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted; canonical figures come from the leased reference gcloud instance
h2paired round=1 arm=A order=1 url_port=10001 mode=$mode_value workers=$workers_value clients=$clients_value streams=$streams_value completed=$requests_value failed=0 errored=0 timeout=0 req_s=100.0 p50=1.0ms p99=2.0ms wall_s=0.500 load_before=0.10 load_after=0.20 git_head=$git_head_a_value leanin_rev=$leanin_a_value server=$server_a_wrapper
h2paired round=1 arm=B order=2 url_port=10002 mode=$mode_value workers=$workers_value clients=$clients_value streams=$streams_value completed=$requests_value failed=0 errored=0 timeout=0 req_s=100.0 p50=1.0ms p99=2.0ms wall_s=0.500 load_before=0.10 load_after=0.20 git_head=$git_head_b_value leanin_rev=$leanin_b_value server=$server_b_wrapper
h2paired round=2 arm=A order=3 url_port=10003 mode=$mode_value workers=$workers_value clients=$clients_value streams=$streams_value completed=$requests_value failed=0 errored=0 timeout=0 req_s=100.0 p50=1.0ms p99=2.0ms wall_s=0.500 load_before=0.10 load_after=0.20 git_head=$git_head_a_value leanin_rev=$leanin_a_value server=$server_a_wrapper
h2paired round=2 arm=B order=4 url_port=10004 mode=$mode_value workers=$workers_value clients=$clients_value streams=$streams_value completed=$requests_value failed=0 errored=0 timeout=0 req_s=100.0 p50=1.0ms p99=2.0ms wall_s=0.500 load_before=0.10 load_after=0.20 git_head=$git_head_b_value leanin_rev=$leanin_b_value server=$server_b_wrapper
EOF
control_missing_meta="$control_dir/missing-meta.log"
grep -v '^h2paired-meta mode=' "$control_positive" >"$control_missing_meta"
control_bad_rows="$control_dir/bad-rows.log"
grep -v '^h2paired ' "$control_positive" >"$control_bad_rows"
cat >>"$control_bad_rows" <<EOF
h2paired round=1 arm=A order=1 url_port=10001 mode=$mode_value workers=$workers_value clients=$clients_value streams=$streams_value completed=$requests_value failed=0 errored=0 timeout=0 req_s=100.0 p50=1.0ms p99=2.0ms wall_s=0.500 load_before=0.10 load_after=0.20 git_head=$git_head_a_value leanin_rev=$leanin_a_value server=$server_a_wrapper
h2paired round=1 arm=B order=2 url_port=10002 mode=$mode_value workers=$workers_value clients=$clients_value streams=$streams_value completed=$requests_value failed=0 errored=0 timeout=0 req_s=100.0 p50=1.0ms p99=2.0ms wall_s=0.500 load_before=0.10 load_after=0.20 git_head=$git_head_b_value leanin_rev=$leanin_b_value server=$server_b_wrapper
h2paired round=2 arm=B order=3 url_port=10003 mode=$mode_value workers=$workers_value clients=$clients_value streams=$streams_value completed=$requests_value failed=0 errored=0 timeout=0 req_s=100.0 p50=1.0ms p99=2.0ms wall_s=0.500 load_before=0.10 load_after=0.20 git_head=$git_head_b_value leanin_rev=$leanin_b_value server=$server_b_wrapper
h2paired round=2 arm=A order=4 url_port=10004 mode=$mode_value workers=$workers_value clients=$clients_value streams=$streams_value completed=$requests_value failed=0 errored=0 timeout=0 req_s=100.0 p50=1.0ms p99=2.0ms wall_s=0.500 load_before=0.10 load_after=0.20 git_head=$git_head_a_value leanin_rev=$leanin_a_value server=$server_a_wrapper
EOF
control_err="$control_dir/detector.err"
control_ok=1
if ! validate_meta "$control_positive" control-positive >/dev/null 2>"$control_err"; then
  printf 'FAIL self-control: meta detector rejected the positive control\n' >&2
  cat "$control_err" >&2
  control_ok=0
fi
if ! validate_rows "$control_positive" control-positive >/dev/null 2>"$control_err"; then
  printf 'FAIL self-control: row detector rejected the positive control\n' >&2
  cat "$control_err" >&2
  control_ok=0
fi
if validate_meta "$control_missing_meta" control-negative >/dev/null 2>"$control_err"; then
  printf 'FAIL self-control: meta detector accepted a log missing h2paired-meta mode\n' >&2
  control_ok=0
elif ! grep -q 'key mode present 0 times' "$control_err"; then
  printf 'FAIL self-control: meta detector rejected the missing-mode fixture for the wrong reason\n' >&2
  cat "$control_err" >&2
  control_ok=0
fi
if validate_rows "$control_bad_rows" control-negative >/dev/null 2>"$control_err"; then
  printf 'FAIL self-control: row detector accepted a swapped round-2 A/B order\n' >&2
  control_ok=0
elif ! grep -q 'expected round=2 arm=A' "$control_err"; then
  printf 'FAIL self-control: row detector rejected the bad-order fixture for the wrong reason\n' >&2
  cat "$control_err" >&2
  control_ok=0
fi
if [ "$control_ok" -eq 1 ]; then
  printf 'PASS self-control: meta and row detectors accept clean and reject missing-key/order-break controls\n'
else
  fail=1
fi

exit "$fail"

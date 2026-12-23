#!/usr/bin/env bash
# Contract: the h2c serving routes' stage crossing counters under a fixed
# sequential h2load run, with no timing, latency, throughput, or Ir assertion.
#
# Actor: a caller running bench-serving from the repository root through the dev
# shell with a FIFO-held stdin and H2_STAGE_INSTRUMENT=<dump>|1 (sample rate 1),
# and a loopback sequential h2c client (`h2load -n 10 -c 1 -p h2c
# http://127.0.0.1:$port/`).
# Boundary: the bench-serving process boundary — its stdout `PORT <n>` line, its
# exit status, its 127.0.0.1 ephemeral listener, the H2_STAGE_INSTRUMENT dump
# file and its parsed `h2-stage` request records, and the raw h2load output.
# Nothing inside the routes, the runtime, or the harness is reached.
# Outcome: one fresh FIFO-held bench-serving process per row serves 10 sequential
# requests cleanly (h2load exits 0 with 10 succeeded, 0 failed, 10 2xx, and zero
# 3xx/4xx/5xx), exits 0 within a bounded wait after stdin EOF, and writes a
# non-empty dump of complete 23-field `h2-stage` request records (h2-stage,
# request, connection, stream, accept, read, decode, stream-open,
# handler-start, handler-done, response-encode, write-complete, spawns,
# channel, outcome-awaits, locks, waits, wake-alls, owner-stops,
# targeted-wakes, ring, sync-handlers, deferred-handlers). For the
# inline-direct-read-crossings rows (`--mode
# h2-carrier-group-pinned-streaming-inline` and `--mode
# h2-carrier-group-pinned-streaming-dispatch-inline`, default workers) every
# parsed request record reports spawns=0 and channel=0. For the
# mailbox-fallback-control row (`--mode h2-carrier-group-pinned-streaming`,
# default workers) every parsed request record reports spawns>=1 and channel>=1
# (the positive channel-crossing control). The
# server binary is BENCH_INLINE_OVERHEAD_SERVER_BIN when set, otherwise
# bench/.lake/build/bin/bench-serving under the repository root; this script
# never calls lake or nix. Run from the repository root through the dev shell:
#   nix develop "path:$PWD" -c bash bench/contracts/h2-inline-overhead.sh
set -u

port_wait_seconds=60
exit_wait_seconds=30
h2load_timeout_seconds=60

fail=0
tmp_dir=""
server_bin=""
server_pid=""
server_fd_open=0

stop_server() {
  if [ "$server_fd_open" -eq 1 ]; then
    exec 3>&-
    server_fd_open=0
  fi
  if [ -n "$server_pid" ]; then
    if kill -0 "$server_pid" 2>/dev/null; then
      kill "$server_pid" 2>/dev/null || true
    fi
    wait "$server_pid" 2>/dev/null || true
    server_pid=""
  fi
}

# shellcheck disable=SC2329 # invoked through the EXIT/INT/TERM traps below
cleanup() {
  stop_server
  if [ -n "$tmp_dir" ] && [ -d "$tmp_dir" ]; then
    rm -rf "$tmp_dir"
  fi
}

trap 'cleanup' EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

setup_fail() {
  printf 'FAIL setup: %s\n' "$*" >&2
  exit 2
}

row_fail() {
  printf 'FAIL %s %s: %s\n' "$1" "$2" "$3" >&2
  fail=1
}

wait_for_port() {
  # $1 = server pid, $2 = stdout capture; echoes the announced port or nothing.
  local pid="$1" capture="$2" i=0 port=""
  local max_ticks=$((port_wait_seconds * 10))
  while [ "$i" -lt "$max_ticks" ]; do
    kill -0 "$pid" 2>/dev/null || return 1
    port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$capture" 2>/dev/null | head -n 1)"
    if [ -n "$port" ]; then
      printf '%s\n' "$port"
      return 0
    fi
    i=$((i + 1))
    sleep 0.1
  done
  return 1
}

wait_for_exit() {
  # $1 = server pid; 0 when the process exited within the bounded wait.
  local pid="$1" i=0
  local max_ticks=$((exit_wait_seconds * 10))
  while [ "$i" -lt "$max_ticks" ] && kill -0 "$pid" 2>/dev/null; do
    i=$((i + 1))
    sleep 0.1
  done
  if kill -0 "$pid" 2>/dev/null; then
    return 1
  fi
  return 0
}

expected_keys=(
  request connection stream accept read decode stream-open handler-start
  handler-done response-encode write-complete spawns channel outcome-awaits
  locks waits wake-alls owner-stops targeted-wakes ring sync-handlers
  deferred-handlers
)

parse_dump() {
  # $1 = dump path, $2 = parsed output path, $3 = scenario, $4 = mode.
  # Rejects a dump whose records are not complete 23-token `h2-stage` lines
  # with every named field in order and a natural-number value. Writes one
  # line per record: request connection stream spawns channel outcome-awaits.
  local dump="$1" parsed="$2" scenario="$3" mode="$4"
  local line token key value i count=0
  local -a tokens=()
  : >"$parsed" || return 1
  if [ ! -s "$dump" ]; then
    printf 'FAIL %s %s: dump is missing or empty: %s\n' "$scenario" "$mode" "$dump" >&2
    return 1
  fi
  while IFS= read -r line || [ -n "$line" ]; do
    if [ -z "$line" ]; then
      printf 'FAIL %s %s: dump contains an empty record line\n' "$scenario" "$mode" >&2
      return 1
    fi
    read -r -a tokens <<<"$line"
    if [ "${#tokens[@]}" -ne 23 ]; then
      printf 'FAIL %s %s: h2-stage record has %d tokens, expected 23: %s\n' \
        "$scenario" "$mode" "${#tokens[@]}" "$line" >&2
      return 1
    fi
    if [ "${tokens[0]}" != "h2-stage" ]; then
      printf 'FAIL %s %s: record does not start with h2-stage: %s\n' \
        "$scenario" "$mode" "$line" >&2
      return 1
    fi
    for ((i = 0; i < ${#expected_keys[@]}; i++)); do
      key="${expected_keys[$i]}"
      token="${tokens[$((i + 1))]}"
      if [[ $token != "$key="* ]]; then
        printf 'FAIL %s %s: field %d expected %s=<n>, got %s\n' \
          "$scenario" "$mode" "$((i + 1))" "$key" "$token" >&2
        return 1
      fi
      value="${token#*=}"
      if ! [[ $value =~ ^[0-9]+$ ]]; then
        printf 'FAIL %s %s: field %s value is not a natural number: %s\n' \
          "$scenario" "$mode" "$key" "$value" >&2
        return 1
      fi
    done
    printf '%s %s %s %s %s %s\n' \
      "${tokens[1]#*=}" "${tokens[2]#*=}" "${tokens[3]#*=}" \
      "${tokens[12]#*=}" "${tokens[13]#*=}" "${tokens[14]#*=}" >>"$parsed"
    count=$((count + 1))
  done <"$dump"
  if [ "$count" -lt 1 ]; then
    printf 'FAIL %s %s: no complete h2-stage request records in %s\n' \
      "$scenario" "$mode" "$dump" >&2
    return 1
  fi
  return 0
}

run_row() {
  # $1 = scenario label, $2 = bench-serving mode, $3 = expectation (inline|mailbox).
  local scenario="$1" mode="$2" expectation="$3"
  local row_dir="$tmp_dir/$mode"
  local dump="$row_dir/dump.txt"
  local log="$row_dir/server.log"
  local h2out="$row_dir/h2load.log"
  local parsed="$row_dir/parsed.txt"
  local fifo="$row_dir/stdin.fifo"
  local port detail rc port_count succeeded failed codes c2xx c3xx c4xx c5xx
  local request connection stream spawns channel
  local record_count=0 spawns_bad=0 channel_bad=0 spawning=0 channeling=0
  local max_spawns=0 max_channel=0
  local first_spawn_violation="" first_channel_violation=""

  mkdir -p "$row_dir" || setup_fail "could not create row directory $row_dir"
  mkfifo "$fifo" || setup_fail "mkfifo failed for $fifo"

  H2_STAGE_INSTRUMENT="$dump|1" "$server_bin" --mode "$mode" \
    <"$fifo" >"$log" 2>&1 &
  server_pid=$!
  exec 3>"$fifo"
  server_fd_open=1

  if ! port="$(wait_for_port "$server_pid" "$log")" || [ -z "$port" ]; then
    detail="$(tail -n 5 "$log" 2>/dev/null | tr '\n' ' ')"
    row_fail "$scenario" "$mode" "no PORT line within ${port_wait_seconds}s (server output: ${detail:-empty})"
    stop_server
    return
  fi
  port_count="$(grep -c '^PORT [0-9]\{1,5\}$' "$log" 2>/dev/null || true)"
  if [ "$port_count" -ne 1 ]; then
    row_fail "$scenario" "$mode" "expected exactly one PORT line, got $port_count"
    stop_server
    return
  fi

  rc=0
  timeout --kill-after=5s "${h2load_timeout_seconds}s" \
    h2load -n 10 -c 1 -p h2c "http://127.0.0.1:$port/" \
    >"$h2out" 2>&1 || rc=$?
  if [ "$rc" -ne 0 ]; then
    detail="$(tail -n 5 "$h2out" 2>/dev/null | tr '\n' ' ')"
    row_fail "$scenario" "$mode" "h2load exited $rc against port $port: ${detail:-empty}"
    stop_server
    return
  fi

  succeeded="$(grep -oE '[0-9]+ succeeded' "$h2out" 2>/dev/null | head -n 1 | grep -oE '^[0-9]+' || true)"
  failed="$(grep -oE '[0-9]+ failed' "$h2out" 2>/dev/null | head -n 1 | grep -oE '^[0-9]+' || true)"
  codes="$(grep -oE 'status codes: [0-9]+ 2xx, [0-9]+ 3xx, [0-9]+ 4xx, [0-9]+ 5xx' "$h2out" 2>/dev/null | head -n 1 || true)"
  if [ -z "$succeeded" ] || [ -z "$failed" ] || [ -z "$codes" ]; then
    detail="$(tail -n 5 "$h2out" 2>/dev/null | tr '\n' ' ')"
    row_fail "$scenario" "$mode" "h2load summary not found (succeeded='${succeeded}' failed='${failed}' codes='${codes}'): ${detail:-empty}"
    stop_server
    return
  fi
  c2xx="$(printf '%s' "$codes" | sed -n 's/^status codes: \([0-9]*\) 2xx.*/\1/p')"
  c3xx="$(printf '%s' "$codes" | sed -n 's/.*, \([0-9]*\) 3xx.*/\1/p')"
  c4xx="$(printf '%s' "$codes" | sed -n 's/.*, \([0-9]*\) 4xx.*/\1/p')"
  c5xx="$(printf '%s' "$codes" | sed -n 's/.*, \([0-9]*\) 5xx.*/\1/p')"
  if [ "$succeeded" -ne 10 ] || [ "$failed" -ne 0 ] || [ "$c2xx" -ne 10 ] ||
    [ "$c3xx" -ne 0 ] || [ "$c4xx" -ne 0 ] || [ "$c5xx" -ne 0 ]; then
    row_fail "$scenario" "$mode" "h2load counters: $succeeded succeeded (expected 10), $failed failed (expected 0), status codes '$codes' (expected 10 2xx, 0 3xx, 0 4xx, 0 5xx)"
    stop_server
    return
  fi

  exec 3>&-
  server_fd_open=0
  if ! wait_for_exit "$server_pid"; then
    row_fail "$scenario" "$mode" "server did not exit within ${exit_wait_seconds}s after stdin EOF"
    stop_server
    return
  fi
  wait "$server_pid" 2>/dev/null
  rc=$?
  server_pid=""
  if [ "$rc" -ne 0 ]; then
    detail="$(tail -n 5 "$log" 2>/dev/null | tr '\n' ' ')"
    row_fail "$scenario" "$mode" "server exited $rc after stdin EOF: ${detail:-empty}"
    return
  fi

  if [ ! -s "$dump" ]; then
    detail="$(tail -n 5 "$log" 2>/dev/null | tr '\n' ' ')"
    row_fail "$scenario" "$mode" "dump missing or empty: $dump (server output: ${detail:-empty})"
    return
  fi
  if ! parse_dump "$dump" "$parsed" "$scenario" "$mode"; then
    fail=1
    return
  fi

  while read -r request connection stream spawns channel _; do
    record_count=$((record_count + 1))
    if [ "$expectation" = "inline" ]; then
      if [ "$spawns" -ne 0 ]; then
        spawns_bad=$((spawns_bad + 1))
        if [ -z "$first_spawn_violation" ]; then
          first_spawn_violation="request=$request connection=$connection stream=$stream spawns=$spawns channel=$channel"
        fi
      fi
      if [ "$channel" -ne 0 ]; then
        channel_bad=$((channel_bad + 1))
        if [ -z "$first_channel_violation" ]; then
          first_channel_violation="request=$request connection=$connection stream=$stream spawns=$spawns channel=$channel"
        fi
      fi
    else
      if [ "$spawns" -ge 1 ]; then
        spawning=$((spawning + 1))
      else
        spawns_bad=$((spawns_bad + 1))
        if [ -z "$first_spawn_violation" ]; then
          first_spawn_violation="request=$request connection=$connection stream=$stream spawns=$spawns channel=$channel"
        fi
      fi
      if [ "$channel" -ge 1 ]; then
        channeling=$((channeling + 1))
      else
        channel_bad=$((channel_bad + 1))
        if [ -z "$first_channel_violation" ]; then
          first_channel_violation="request=$request connection=$connection stream=$stream spawns=$spawns channel=$channel"
        fi
      fi
      if [ "$spawns" -gt "$max_spawns" ]; then
        max_spawns="$spawns"
      fi
      if [ "$channel" -gt "$max_channel" ]; then
        max_channel="$channel"
      fi
    fi
  done <"$parsed"

  if [ "$expectation" = "inline" ]; then
    if [ "$spawns_bad" -ne 0 ] || [ "$channel_bad" -ne 0 ]; then
      row_fail "$scenario" "$mode" "parsed $record_count complete h2-stage records; $spawns_bad report spawns!=0 (expected every record spawns=0); $channel_bad report channel!=0 (expected every record channel=0); first spawns violation: ${first_spawn_violation:-none}; first channel violation: ${first_channel_violation:-none}"
      return
    fi
    printf 'PASS %s %s: %d complete h2-stage records parsed; every record spawns=0 channel=0\n' \
      "$scenario" "$mode" "$record_count"
  else
    if [ "$spawns_bad" -ne 0 ] || [ "$channel_bad" -ne 0 ]; then
      row_fail "$scenario" "$mode" "parsed $record_count complete h2-stage records; $spawns_bad report spawns<1 (expected every record spawns>=1); $channel_bad report channel<1 (expected every record channel>=1); first spawns violation: ${first_spawn_violation:-none}; first channel violation: ${first_channel_violation:-none}"
      return
    fi
    printf 'PASS %s %s: %d complete h2-stage records parsed; %d report spawns>=1 (max_spawns=%d) and %d report channel>=1 (max_channel=%d)\n' \
      "$scenario" "$mode" "$record_count" "$spawning" "$max_spawns" "$channeling" "$max_channel"
  fi
}

if [ ! -f bench/lakefile.lean ] || [ ! -f bench/ServeBench.lean ]; then
  setup_fail "run from the repository root (bench/lakefile.lean and bench/ServeBench.lean not found under $PWD)"
fi

for tool in h2load mkfifo timeout grep sed head tail tr sleep; do
  command -v "$tool" >/dev/null 2>&1 ||
    setup_fail "required tool not found in dev shell: $tool"
done

if [ -n "${BENCH_INLINE_OVERHEAD_SERVER_BIN:-}" ]; then
  server_bin="$BENCH_INLINE_OVERHEAD_SERVER_BIN"
else
  server_bin="$PWD/bench/.lake/build/bin/bench-serving"
fi
if [ ! -f "$server_bin" ] || [ ! -x "$server_bin" ]; then
  setup_fail "bench-serving binary missing or not executable: $server_bin"
fi

tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/bench-h2-inline-overhead.XXXXXX")" ||
  setup_fail "could not create temporary directory"

run_row "inline-direct-read-crossings" "h2-carrier-group-pinned-streaming-inline" "inline"
run_row "inline-direct-read-crossings" "h2-carrier-group-pinned-streaming-dispatch-inline" "inline"
run_row "mailbox-fallback-control" "h2-carrier-group-pinned-streaming" "mailbox"

exit "$fail"

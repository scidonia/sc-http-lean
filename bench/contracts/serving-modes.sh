#!/usr/bin/env bash
# Contract: the bench serving executable serves every mode over loopback and
# exits cleanly when its stdin closes.
#
# Actor: a client (h2load from the dev shell) driving each mode of the
# bench-serving executable started with piped stdin.
# Boundary: the process boundary — the executable's stdout, its exit status,
# and h2load's report bound to the announced port. Nothing inside the routes,
# the runtime, or the harness is reached.
# Outcome: for each mode invocation (including the
# `h1-carrier-group-queued-buffered`,
# `h1-carrier-group-queued-buffered --workers 4`,
# `h1-carrier-group-pinned-buffered`,
# `h1-carrier-group-pinned-buffered --workers 4`,
# `h1-single-pinned-streaming`, `h1-single-queued-buffered`, and
# `h1-single-queued-buffered --workers 4` rows, plus the
# `h1-carrier-group-pinned-streaming` (default and `--workers 4`),
# `h1-single-pinned-buffered`,
# `h1-carrier-group-pinned-dispatch-inline-1`,
# `h1-carrier-group-pinned-dispatch-inline-4`,
# `h1-carrier-group-pinned-dispatch-mailbox`,
# `h2-carrier-group-pinned-streaming`,
# `h2-carrier-group-pinned-streaming --workers 4`,
# `h2-carrier-group-pinned-streaming-dispatch-inline`,
# `h2-carrier-group-pinned-streaming-dispatch-inline --workers 4`,
# `h2-carrier-group-pinned-streaming-inline`, and
# `h2-carrier-group-pinned-streaming-inline --workers 4` rows, plus legacy
# mode-alias rows for every renamed non-WebSocket mode, whose canonical emitted
# `mode=` labels are asserted; the `ws-serve` legacy alias, whose canonical
# emitted label is `h1-carrier-group-pinned-streaming-upgrade`, is covered by
# bench/contracts/websocket-shape.sh)
# the executable prints one `PORT <n>` line and one
# `serve-server mode=<canonical mode> runtime=leanin workers=<actual>
# declared_workers=<declared>` metadata line after the PORT line and before any
# `serve-carrier` row (with `workers` and `declared_workers` equal to the
# expected carrier count, which is `--workers 4` when supplied and otherwise
# the mode's default, 1 except `h1-carrier-group-pinned-dispatch-inline-4`
# which defaults to 4), serves a small h2load run against exactly the announced
# port (10 succeeded, 0 failed, 10 2xx, zero 3xx/4xx/5xx), and exits 0 within a
# bounded wait after its stdin closes. After the route returns it prints one
# `serve-carrier` row per carrier, in worker order, with
# the exact keys and cadence literal; the `h1-carrier-group-queued-buffered`,
# `h1-carrier-group-queued-buffered --workers 4`,
# `h1-carrier-group-pinned-buffered`,
# `h1-carrier-group-pinned-buffered --workers 4`,
# `h1-single-pinned-streaming`, `h1-single-queued-buffered`, and
# `h1-single-queued-buffered --workers 4` rows also print sorted
# `serve-connection` rows and one `serve-connection-total` row for the row's
# mode after the PORT and carrier rows, with per-loop connections summing to
# the total. The `h1-carrier-group-pinned-streaming` rows (including the
# default row and the legacy `h1-serve` alias) emit no `serve-connection` or
# `serve-connection-total` rows because the route exposes no `onAccepted?`
# observer. The metered `h2-carrier-group-pinned-streaming --metered`
# invocation emits its `serve-carrier` row beside the existing `serve-metrics`
# lines. Throughput, latency, and snapshot values are deliberately never
# asserted.
# Run from the repository root.
set -u

fail=0
cleanup_server() {
  # $1 = server pid, $2 = fifo, $3 = stdout capture; idempotent.
  exec 3>&-
  if kill -0 "$1" 2>/dev/null; then
    kill "$1" 2>/dev/null
  fi
  wait "$1" 2>/dev/null
  rm -f "$2" "$3"
}

wait_for_port() {
  # $1 = server pid, $2 = stdout capture; echoes the announced port or nothing.
  i=0
  while [ "$i" -lt 1800 ]; do
    kill -0 "$1" 2>/dev/null || return 1
    port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$2" | head -n 1)"
    if [ -n "$port" ]; then
      printf '%s\n' "$port"
      return 0
    fi
    i=$((i + 1))
    sleep 0.1
  done
  return 1
}

check_serve_carriers() {
  # $1 = invocation label, $2 = stdout capture, $3 = mode name,
  # $4 = expected row count, $5 = expected metered flag.
  local label="$1" out_file="$2" mode="$3" expected_n="$4" metered_flag="$5"
  local carrier_re line port_line lineno=0 total=0 seq=0 row_c row_w ok=1
  # The pattern is a fixed program constant, not an expression of this shell.
  # shellcheck disable=SC2016
  carrier_re="^serve-carrier mode=${mode} carrier=([0-9]+) worker_index=([0-9]+) park_count=[0-9]+ unpark_count=[0-9]+ queue_depth=[0-9]+ pinned_depth=[0-9]+ metered=${metered_flag} cadence=after-route-return-before-executor-stop\$"
  port_line="$(grep -n '^PORT [0-9]\{1,5\}$' "$out_file" | head -n 1 | cut -d: -f1)"
  while IFS= read -r line; do
    lineno=$((lineno + 1))
    case "$line" in
    serve-carrier*) ;;
    *) continue ;;
    esac
    total=$((total + 1))
    if ! [[ $line =~ $carrier_re ]]; then
      printf 'FAIL %s: malformed serve-carrier row %s\n' "$label" "$line" >&2
      ok=0
      fail=1
      continue
    fi
    row_c="${BASH_REMATCH[1]}"
    row_w="${BASH_REMATCH[2]}"
    if [ "$row_c" -ne "$seq" ] || [ "$row_w" -ne "$seq" ]; then
      printf 'FAIL %s: serve-carrier row %d has carrier=%s worker_index=%s, expected %d\n' \
        "$label" "$seq" "$row_c" "$row_w" "$seq" >&2
      ok=0
      fail=1
    fi
    seq=$((seq + 1))
    if [ -z "$port_line" ] || [ "$lineno" -le "$port_line" ]; then
      printf 'FAIL %s: serve-carrier row at line %d is not after the PORT line\n' "$label" "$lineno" >&2
      ok=0
      fail=1
    fi
  done <"$out_file"
  if [ "$total" -ne "$expected_n" ]; then
    printf 'FAIL %s: %d serve-carrier rows, expected exactly %d for mode %s (metered=%s)\n' \
      "$label" "$total" "$expected_n" "$mode" "$metered_flag" >&2
    ok=0
    fail=1
  fi
  if [ "$ok" -eq 1 ]; then
    printf 'PASS %s: %d serve-carrier rows, carrier 0..%d bound, after PORT\n' \
      "$label" "$total" "$((expected_n - 1))"
  fi
}

check_serve_server() {
  # $1 = invocation label, $2 = stdout capture, $3 = canonical mode name,
  # $4 = expected workers, $5 = expected declared workers.
  local label="$1" out_file="$2" mode="$3" workers="$4" declared="$5"
  local server_re line port_line first_carrier_line lineno=0 total=0 ok=1
  # The pattern is a fixed program grammar, not an expression of this shell.
  # shellcheck disable=SC2016
  server_re="^serve-server mode=${mode} runtime=leanin workers=${workers} declared_workers=${declared}\$"
  port_line="$(grep -n '^PORT [0-9]\{1,5\}$' "$out_file" | head -n 1 | cut -d: -f1)"
  first_carrier_line="$(grep -n '^serve-carrier ' "$out_file" | head -n 1 | cut -d: -f1)"
  while IFS= read -r line; do
    lineno=$((lineno + 1))
    case "$line" in
    serve-server*) ;;
    *) continue ;;
    esac
    total=$((total + 1))
    if ! [[ $line =~ $server_re ]]; then
      printf 'FAIL %s: malformed serve-server row %s (expected mode=%s workers=%s declared_workers=%s)\n' \
        "$label" "$line" "$mode" "$workers" "$declared" >&2
      ok=0
      fail=1
      continue
    fi
    if [ -z "$port_line" ] || [ "$lineno" -le "$port_line" ]; then
      printf 'FAIL %s: serve-server row at line %d is not after the PORT line\n' "$label" "$lineno" >&2
      ok=0
      fail=1
    fi
    if [ -n "$first_carrier_line" ] && [ "$lineno" -ge "$first_carrier_line" ]; then
      printf 'FAIL %s: serve-server row at line %d is not before the first serve-carrier row\n' \
        "$label" "$lineno" >&2
      ok=0
      fail=1
    fi
  done <"$out_file"
  if [ "$total" -ne 1 ]; then
    printf 'FAIL %s: %d serve-server rows, expected exactly 1 for mode %s (workers=%s declared_workers=%s)\n' \
      "$label" "$total" "$mode" "$workers" "$declared" >&2
    ok=0
    fail=1
  fi
  if [ "$ok" -eq 1 ]; then
    printf 'PASS %s: one serve-server row mode=%s runtime=leanin workers=%s declared_workers=%s, after PORT and before carriers\n' \
      "$label" "$mode" "$workers" "$declared"
  fi
}

check_no_serve_connections() {
  # $1 = invocation label, $2 = stdout capture.
  local label="$1" out_file="$2" total
  total="$(grep -c '^serve-connection' "$out_file" || true)"
  if [ "$total" -ne 0 ]; then
    printf 'FAIL %s: %d serve-connection rows, expected none for this mode\n' "$label" "$total" >&2
    fail=1
  else
    printf 'PASS %s: no serve-connection or serve-connection-total rows\n' "$label"
  fi
}

check_serve_connections() {
  # $1 = invocation label, $2 = stdout capture, $3 = mode name.
  local label="$1" out_file="$2" mode="$3"
  local line lineno=0 port_line=0 last_carrier_line=0
  local total_rows=0 total_value="" loop_rows=0 sum=0 ok=1 conn_re total_re
  local c_loop c_conn sortkey prev_sortkey=-2
  # The patterns bind the mode literal of the row being checked.
  conn_re="^serve-connection mode=${mode} accepted_loop=([0-9]+|none) connections=([0-9]+) cadence=after-route-return-before-executor-stop\$"
  total_re="^serve-connection-total mode=${mode} connections=([0-9]+) cadence=after-route-return-before-executor-stop\$"
  port_line="$(grep -n '^PORT [0-9]\{1,5\}$' "$out_file" | head -n 1 | cut -d: -f1)"
  last_carrier_line="$(grep -n '^serve-carrier ' "$out_file" | tail -n 1 | cut -d: -f1)"
  if [ -z "$last_carrier_line" ]; then
    printf 'FAIL %s: no serve-carrier rows in the capture before the connection rows\n' "$label" >&2
    ok=0
    fail=1
  fi
  while IFS= read -r line; do
    lineno=$((lineno + 1))
    case "$line" in
    serve-connection-total*)
      total_rows=$((total_rows + 1))
      if [[ $line =~ $total_re ]]; then
        total_value="${BASH_REMATCH[1]}"
        if [ -z "$port_line" ] || [ "$lineno" -le "$port_line" ] ||
          { [ -n "$last_carrier_line" ] && [ "$lineno" -le "$last_carrier_line" ]; }; then
          printf 'FAIL %s: serve-connection-total row at line %d is not after the PORT and serve-carrier rows\n' \
            "$label" "$lineno" >&2
          ok=0
          fail=1
        fi
      else
        printf 'FAIL %s: malformed serve-connection-total row %s\n' "$label" "$line" >&2
        ok=0
        fail=1
      fi
      ;;
    serve-connection*)
      if [[ $line =~ $conn_re ]]; then
        loop_rows=$((loop_rows + 1))
        c_loop="${BASH_REMATCH[1]}"
        c_conn="${BASH_REMATCH[2]}"
        if [ "$c_conn" -lt 1 ]; then
          printf 'FAIL %s: serve-connection row has connections=%s, expected a positive integer\n' \
            "$label" "$c_conn" >&2
          ok=0
          fail=1
        fi
        if [ "$c_loop" = none ]; then
          sortkey=-1
        else
          sortkey=$((10#$c_loop))
        fi
        if [ "$sortkey" -le "$prev_sortkey" ]; then
          printf 'FAIL %s: serve-connection accepted_loop=%s is not sorted strictly after the previous loop key\n' \
            "$label" "$c_loop" >&2
          ok=0
          fail=1
        fi
        prev_sortkey="$sortkey"
        sum=$((sum + c_conn))
        if [ -z "$port_line" ] || [ "$lineno" -le "$port_line" ] ||
          { [ -n "$last_carrier_line" ] && [ "$lineno" -le "$last_carrier_line" ]; }; then
          printf 'FAIL %s: serve-connection row at line %d is not after the PORT and serve-carrier rows\n' \
            "$label" "$lineno" >&2
          ok=0
          fail=1
        fi
      else
        printf 'FAIL %s: malformed serve-connection row %s\n' "$label" "$line" >&2
        ok=0
        fail=1
      fi
      ;;
    esac
  done <"$out_file"
  if [ "$total_rows" -ne 1 ]; then
    printf 'FAIL %s: %d serve-connection-total rows, expected exactly 1 for mode %s\n' \
      "$label" "$total_rows" "$mode" >&2
    ok=0
    fail=1
  fi
  if [ "$loop_rows" -lt 1 ]; then
    printf 'FAIL %s: no serve-connection rows for mode %s\n' "$label" "$mode" >&2
    ok=0
    fail=1
  fi
  if [ "$total_rows" -eq 1 ] && [ -n "$total_value" ]; then
    if [ "$total_value" -lt 1 ]; then
      printf 'FAIL %s: serve-connection-total connections=%s, expected at least 1\n' \
        "$label" "$total_value" >&2
      ok=0
      fail=1
    fi
    if [ "$sum" -ne "$total_value" ]; then
      printf 'FAIL %s: serve-connection rows sum to %d but serve-connection-total is %s\n' \
        "$label" "$sum" "$total_value" >&2
      ok=0
      fail=1
    fi
  fi
  if [ "$ok" -eq 1 ]; then
    printf 'PASS %s: %d serve-connection rows sum to total %s, after PORT and serve-carrier rows\n' \
      "$label" "$loop_rows" "$total_value"
  fi
}

canonical_mode() {
  case "$1" in
  h1-serve) printf 'h1-carrier-group-pinned-streaming\n' ;;
  h1-shared) printf 'h1-single-pinned-buffered\n' ;;
  h1-shared-group) printf 'h1-carrier-group-queued-buffered\n' ;;
  h1-pinned-buffered) printf 'h1-carrier-group-pinned-buffered\n' ;;
  h1-single-pinned) printf 'h1-single-pinned-streaming\n' ;;
  h1-single-queued) printf 'h1-single-queued-buffered\n' ;;
  h1-dispatched-1) printf 'h1-carrier-group-pinned-dispatch-inline-1\n' ;;
  h1-dispatched-n) printf 'h1-carrier-group-pinned-dispatch-inline-4\n' ;;
  h1-dispatched-mailbox) printf 'h1-carrier-group-pinned-dispatch-mailbox\n' ;;
  h2-serve) printf 'h2-carrier-group-pinned-streaming\n' ;;
  h2-inline) printf 'h2-carrier-group-pinned-streaming-dispatch-inline\n' ;;
  h2-shared) printf 'h2-carrier-group-pinned-streaming-inline\n' ;;
  ws-serve) printf 'h1-carrier-group-pinned-streaming-upgrade\n' ;;
  *) printf '%s\n' "$1" ;;
  esac
}

for row in \
  h1-carrier-group-pinned-streaming \
  "h1-carrier-group-pinned-streaming --workers 4" \
  h1-single-pinned-buffered \
  h1-carrier-group-queued-buffered \
  "h1-carrier-group-queued-buffered --workers 4" \
  h1-carrier-group-pinned-buffered \
  "h1-carrier-group-pinned-buffered --workers 4" \
  h1-single-pinned-streaming \
  h1-single-queued-buffered \
  "h1-single-queued-buffered --workers 4" \
  h1-carrier-group-pinned-dispatch-inline-1 \
  h1-carrier-group-pinned-dispatch-inline-4 \
  h1-carrier-group-pinned-dispatch-mailbox \
  h2-carrier-group-pinned-streaming \
  "h2-carrier-group-pinned-streaming --workers 4" \
  h2-carrier-group-pinned-streaming-dispatch-inline \
  "h2-carrier-group-pinned-streaming-dispatch-inline --workers 4" \
  h2-carrier-group-pinned-streaming-inline \
  "h2-carrier-group-pinned-streaming-inline --workers 4" \
  "h2-carrier-group-pinned-streaming --metered" \
  h1-serve \
  h1-shared \
  h1-shared-group \
  h1-pinned-buffered \
  h1-single-pinned \
  h1-single-queued \
  h1-dispatched-1 \
  h1-dispatched-n \
  h1-dispatched-mailbox \
  h2-serve \
  h2-inline \
  h2-shared; do
  read -r -a mode_args <<< "$row"
  input_mode="${mode_args[0]}"
  mode="$(canonical_mode "$input_mode")"
  canonical_row="${mode}${row#"$input_mode"}"
  expected_n=1
  metered_flag=false
  case "$canonical_row" in
  h1-carrier-group-pinned-dispatch-inline-4 | "h1-carrier-group-pinned-streaming --workers 4" | "h1-carrier-group-queued-buffered --workers 4" | "h1-carrier-group-pinned-buffered --workers 4" | "h1-single-queued-buffered --workers 4" | "h2-carrier-group-pinned-streaming --workers 4" | "h2-carrier-group-pinned-streaming-dispatch-inline --workers 4" | "h2-carrier-group-pinned-streaming-inline --workers 4") expected_n=4 ;;
  esac
  case "$row" in
  *--metered*) metered_flag=true ;;
  esac
  out_file="$(mktemp "${TMPDIR:-/tmp}/bench-serving-out.XXXXXX")"
  in_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-serving-in.XXXXXX")"
  mkfifo "$in_fifo"
  # The inner script is a program for that shell, not an expression of this one.
  # shellcheck disable=SC2016
  nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode "$@"' _ \
    "${mode_args[@]}" <"$in_fifo" >"$out_file" 2>&1 &
  server_pid=$!
  # Writer holds the FIFO open; this unblocks once the server opens its stdin.
  exec 3>"$in_fifo"

  port="$(wait_for_port "$server_pid" "$out_file")"
  if [ -z "$port" ]; then
    printf 'FAIL %s: no PORT line within the bounded wait\n' "$row" >&2
    fail=1
    cleanup_server "$server_pid" "$in_fifo" "$out_file"
    continue
  fi

  case "$mode" in
  h2-carrier-group-pinned-streaming | h2-carrier-group-pinned-streaming-dispatch-inline | h2-carrier-group-pinned-streaming-inline) proto_args=(-p h2c) ;;
  *) proto_args=(--h1) ;;
  esac
  if ! load_out="$(h2load -n 10 -c 1 "${proto_args[@]}" "http://127.0.0.1:$port/" 2>&1)"; then
    printf 'FAIL %s: h2load failed against the announced port %s\n' "$row" "$port" >&2
    fail=1
    cleanup_server "$server_pid" "$in_fifo" "$out_file"
    continue
  fi

  succeeded="$(printf '%s\n' "$load_out" | grep -oE '[0-9]+ succeeded' | head -n 1 | grep -oE '^[0-9]+')"
  failed="$(printf '%s\n' "$load_out" | grep -oE '[0-9]+ failed' | head -n 1 | grep -oE '^[0-9]+')"
  codes="$(printf '%s\n' "$load_out" | grep -oE 'status codes: [0-9]+ 2xx, [0-9]+ 3xx, [0-9]+ 4xx, [0-9]+ 5xx' | head -n 1)"
  if [ -z "$succeeded" ] || [ -z "$failed" ] || [ -z "$codes" ]; then
    printf 'FAIL %s: h2load summary not found\n' "$row" >&2
    fail=1
    cleanup_server "$server_pid" "$in_fifo" "$out_file"
    continue
  fi
  c2xx="$(printf '%s' "$codes" | sed -n 's/^status codes: \([0-9]*\) 2xx.*/\1/p')"
  c3xx="$(printf '%s' "$codes" | sed -n 's/.*, \([0-9]*\) 3xx.*/\1/p')"
  c4xx="$(printf '%s' "$codes" | sed -n 's/.*, \([0-9]*\) 4xx.*/\1/p')"
  c5xx="$(printf '%s' "$codes" | sed -n 's/.*, \([0-9]*\) 5xx.*/\1/p')"
  if [ "$succeeded" -ne 10 ] || [ "$failed" -ne 0 ] || [ "$c2xx" -ne 10 ] ||
    [ "$c3xx" -ne 0 ] || [ "$c4xx" -ne 0 ] || [ "$c5xx" -ne 0 ]; then
    printf 'FAIL %s: h2load %s succeeded, %s failed, codes %s\n' "$row" "$succeeded" "$failed" "$codes" >&2
    fail=1
    cleanup_server "$server_pid" "$in_fifo" "$out_file"
    continue
  fi

  exec 3>&-
  i=0
  while [ "$i" -lt 1800 ] && kill -0 "$server_pid" 2>/dev/null; do
    i=$((i + 1))
    sleep 0.1
  done
  if kill -0 "$server_pid" 2>/dev/null; then
    printf 'FAIL %s: server did not exit after stdin EOF within the bounded wait\n' "$row" >&2
    fail=1
    kill "$server_pid" 2>/dev/null
    wait "$server_pid" 2>/dev/null
  else
    wait "$server_pid" 2>/dev/null
    rc=$?
    if [ "$rc" -ne 0 ]; then
      printf 'FAIL %s: server exit status %d after stdin EOF\n' "$row" "$rc" >&2
      fail=1
    else
      printf 'PASS %s: port %s, h2load 10/0 2xx, clean exit\n' "$row" "$port"
      check_serve_carriers "$row" "$out_file" "$mode" "$expected_n" "$metered_flag"
      check_serve_server "$row" "$out_file" "$mode" "$expected_n" "$expected_n"
      case "$canonical_row" in
      h1-carrier-group-pinned-streaming | "h1-carrier-group-pinned-streaming --workers 4") check_no_serve_connections "$row" "$out_file" ;;
      h1-carrier-group-queued-buffered* | h1-carrier-group-pinned-buffered* | h1-single-pinned-streaming* | h1-single-queued-buffered*) check_serve_connections "$row" "$out_file" "$mode" ;;
      esac
      if [ "$metered_flag" = true ]; then
        if ! grep -Eq '^serve-metrics mode=h2-carrier-group-pinned-streaming ready=[0-9]+ parked=[0-9]+ carrier_count=[0-9]+ metered=true cadence=after-route-return-before-executor-stop$' "$out_file"; then
          printf 'FAIL %s: serve-metrics summary line missing from the metered capture\n' "$row" >&2
          fail=1
        else
          printf 'PASS %s: serve-metrics summary line present\n' "$row"
        fi
      fi
    fi
  fi
  rm -f "$in_fifo" "$out_file"
done
exit "$fail"

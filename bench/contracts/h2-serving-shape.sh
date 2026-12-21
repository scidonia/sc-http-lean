#!/usr/bin/env bash
# Contract: the bench serving executable exposes the H2 serving shapes over
# loopback and exits cleanly when its stdin closes, and its usage text names
# every supported mode, including `h1-carrier-group-queued-buffered`,
# `h1-carrier-group-pinned-buffered`, `h1-single-pinned-streaming`,
# `h1-single-queued-buffered`, and
# `h2-carrier-group-pinned-streaming-inline`, as the exact canonical 13-token
# set.
#
# Actor: a caller invoking bench-serving from the repository root through the
# dev shell with piped stdin (and, for the usage row, with no mode or an
# unknown mode), and an h2load client driving the announced loopback listener.
# Boundary: the process boundary of bench-serving — its stdout (`PORT <n>`,
# `serve-carrier ...` rows, `usage:` text), its exit status, and the
# 127.0.0.1 ephemeral listener it binds. Nothing inside the routes, the
# runtime, or the harness is reached.
# Outcome: `h2-carrier-group-pinned-streaming-dispatch-inline` serves with a
# default of 1 carrier and with `--workers 4` serves on 4;
# `h2-carrier-group-pinned-streaming-inline` serves with a default of 1 carrier
# and with `--workers 4` serves on 4;
# `h2-carrier-group-pinned-streaming` keeps its default 1-carrier and
# `--workers 4` 4-carrier shapes; legacy mode-alias rows `h2-inline`,
# `h2-shared`, `h2-serve`, and `h2-serve --workers 4` are accepted and emit
# their canonical `mode=` labels. Each serving row prints one `PORT <n>` line
# and exactly one `serve-server mode=<canonical mode> runtime=leanin
# workers=<expected_workers> declared_workers=<expected_declared>` metadata
# line after the PORT line and before any `serve-carrier` row, where `workers`
# and `declared_workers` follow the row's expected carrier count: default rows
# expect 1/1 and every `--workers 4` row (canonical or legacy alias) expects
# 4/4. Each serving row also serves a small h2load h2c run against exactly the
# announced port (10 succeeded, 0 failed, 10 2xx, zero 3xx/4xx/5xx), exits 0
# within a bounded wait after stdin closes, and prints exactly the expected
# number of bound `serve-carrier` rows after the PORT line with the canonical
# mode literal, worker order, `metered=false`, and the cadence literal. The usage row
# invokes with no mode and with an unknown mode, expects a nonzero exit and a
# `usage:` line whose mode alternation contains the exact supported canonical
# 13-token set (including `h1-carrier-group-queued-buffered`,
# `h1-carrier-group-pinned-buffered`, `h1-single-pinned-streaming`, and
# `h1-single-queued-buffered`), with
# `h2-carrier-group-pinned-streaming` and
# `h2-carrier-group-pinned-streaming-dispatch-inline` tokens as affirmative
# controls on the same detector. Throughput, latency, and snapshot values are
# deliberately never asserted.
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
  while [ "$i" -lt 600 ]; do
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

check_usage_tokens() {
  # $1 = invocation label, $2 = usage line.
  local label="$1" usage_line="$2"
  local alt got_count expected_count=0 missing=0 unexpected=0
  local expected_tokens=(h1-carrier-group-pinned-streaming h1-single-pinned-buffered \
    h1-carrier-group-queued-buffered h1-carrier-group-pinned-buffered \
    h1-single-pinned-streaming h1-single-queued-buffered \
    h1-carrier-group-pinned-dispatch-inline-1 h1-carrier-group-pinned-dispatch-inline-4 \
    h1-carrier-group-pinned-dispatch-mailbox h2-carrier-group-pinned-streaming \
    h2-carrier-group-pinned-streaming-dispatch-inline h2-carrier-group-pinned-streaming-inline \
    h1-carrier-group-pinned-streaming-upgrade)
  local got_tokens=() token
  local controls_ok=1

  alt="$(printf '%s\n' "$usage_line" | sed -n 's/.*--mode <\([^>]*\)>.*/\1/p')"
  if [ -z "$alt" ]; then
    printf 'FAIL usage (%s): no --mode <...> alternation in usage line\n' "$label" >&2
    fail=1
    return
  fi
  IFS='|' read -r -a got_tokens <<< "$alt"

  # Affirmative controls: the same token detector matches existing modes.
  token_has() {
    local needle="$1" candidate
    for candidate in "${got_tokens[@]}"; do
      if [ "$candidate" = "$needle" ]; then
        return 0
      fi
    done
    return 1
  }
  for token in h2-carrier-group-pinned-streaming h2-carrier-group-pinned-streaming-dispatch-inline; do
    if ! token_has "$token"; then
      printf 'FAIL usage (%s): affirmative control token %s missing\n' "$label" "$token" >&2
      controls_ok=0
      fail=1
    fi
  done
  if [ "$controls_ok" -eq 1 ]; then
    printf 'PASS usage (%s): affirmative control tokens h2-carrier-group-pinned-streaming and h2-carrier-group-pinned-streaming-dispatch-inline present\n' "$label"
  fi

  for token in "${expected_tokens[@]}"; do
    expected_count=$((expected_count + 1))
    if ! token_has "$token"; then
      printf 'FAIL usage: usage alternation missing token %s\n' "$token" >&2
      missing=$((missing + 1))
      fail=1
    fi
  done
  for token in "${got_tokens[@]}"; do
    local known=0 expected
    for expected in "${expected_tokens[@]}"; do
      if [ "$token" = "$expected" ]; then
        known=1
        break
      fi
    done
    if [ "$known" -eq 0 ]; then
      printf 'FAIL usage: usage alternation unexpected token %s\n' "$token" >&2
      unexpected=$((unexpected + 1))
      fail=1
    fi
  done
  got_count="${#got_tokens[@]}"
  if [ "$got_count" -ne "$expected_count" ]; then
    printf 'FAIL usage: usage alternation has %d tokens, expected exactly %d\n' \
      "$got_count" "$expected_count" >&2
    fail=1
  fi
  if [ "$missing" -eq 0 ] && [ "$unexpected" -eq 0 ] && [ "$got_count" -eq "$expected_count" ]; then
    printf 'PASS usage (%s): usage alternation lists the exact %d mode tokens\n' \
      "$label" "$expected_count"
  fi
}

check_usage() {
  local out_file rc usage_line inv
  for inv in no-mode unknown-mode; do
    out_file="$(mktemp "${TMPDIR:-/tmp}/bench-serving-usage.XXXXXX")"
    if [ "$inv" = no-mode ]; then
      nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving' \
        >"$out_file" 2>&1
      rc=$?
    else
      nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode no-such-mode' \
        >"$out_file" 2>&1
      rc=$?
    fi
    if [ "$rc" -eq 0 ]; then
      printf 'FAIL usage (%s): invocation exited 0, expected nonzero\n' "$inv" >&2
      fail=1
    else
      printf 'PASS usage (%s): nonzero exit %d\n' "$inv" "$rc"
    fi
    usage_line="$(grep -m 1 '^usage:' "$out_file" || true)"
    if [ -z "$usage_line" ]; then
      printf 'FAIL usage (%s): no usage: line in output\n' "$inv" >&2
      fail=1
    else
      check_usage_tokens "$inv" "$usage_line"
    fi
    rm -f "$out_file"
  done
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

canonical_mode() {
  case "$1" in
  h2-serve) printf 'h2-carrier-group-pinned-streaming\n' ;;
  h2-inline) printf 'h2-carrier-group-pinned-streaming-dispatch-inline\n' ;;
  h2-shared) printf 'h2-carrier-group-pinned-streaming-inline\n' ;;
  *) printf '%s\n' "$1" ;;
  esac
}

check_usage

for row in \
  h2-carrier-group-pinned-streaming-dispatch-inline \
  "h2-carrier-group-pinned-streaming-dispatch-inline --workers 4" \
  h2-carrier-group-pinned-streaming-inline \
  "h2-carrier-group-pinned-streaming-inline --workers 4" \
  h2-carrier-group-pinned-streaming \
  "h2-carrier-group-pinned-streaming --workers 4" \
  h2-inline \
  h2-shared \
  h2-serve \
  "h2-serve --workers 4"; do
  read -r -a mode_args <<< "$row"
  input_mode="${mode_args[0]}"
  mode="$(canonical_mode "$input_mode")"
  canonical_row="${mode}${row#"$input_mode"}"
  expected_n=1
  case "$canonical_row" in
  "h2-carrier-group-pinned-streaming-dispatch-inline --workers 4" | "h2-carrier-group-pinned-streaming-inline --workers 4" | "h2-carrier-group-pinned-streaming --workers 4") expected_n=4 ;;
  esac
  metered_flag=false
  out_file="$(mktemp "${TMPDIR:-/tmp}/bench-serving-h2-out.XXXXXX")"
  in_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-serving-h2-in.XXXXXX")"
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

  if ! load_out="$(h2load -n 10 -c 1 -p h2c "http://127.0.0.1:$port/" 2>&1)"; then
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
  while [ "$i" -lt 600 ] && kill -0 "$server_pid" 2>/dev/null; do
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
      check_serve_server "$row" "$out_file" "$mode" "$expected_n" "$expected_n"
      check_serve_carriers "$row" "$out_file" "$mode" "$expected_n" "$metered_flag"
    fi
  fi
  rm -f "$in_fifo" "$out_file"
done
exit "$fail"

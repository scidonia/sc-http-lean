#!/usr/bin/env bash
# Contract: the bench serving executable serves every mode over loopback and
# exits cleanly when its stdin closes.
#
# Actor: a client (h2load from the dev shell) driving each mode of the
# bench-serving executable started with piped stdin.
# Boundary: the process boundary — the executable's stdout, its exit status,
# and h2load's report bound to the announced port. Nothing inside the routes,
# the runtime, or the harness is reached.
# Outcome: for each mode invocation (including the `h2-serve --workers 4` row)
# the executable prints one `PORT <n>` line, serves a small h2load run against
# exactly the announced port (10 succeeded, 0 failed, 10 2xx, zero 3xx/4xx/5xx),
# and exits 0 within a bounded wait after its stdin closes. Throughput and
# latency figures are deliberately never asserted.
# Run from the repository root.
set -u

fail=0
cleanup_server() {
  # $1 = server pid, $2 = fifo, $3 = stdout capture; idempotent.
  exec 3>&- 2>/dev/null
  if kill -0 "$1" 2>/dev/null; then
    kill "$1" 2>/dev/null
  fi
  wait "$1" 2>/dev/null
  rm -f "$2" "$3"
}

wait_for_port() {
  # $1 = server pid, $2 = stdout capture; echoes the announced port or nothing.
  i=0
  while [ "$i" -lt 300 ]; do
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

for row in \
  h1-serve \
  h1-shared \
  h1-dispatched-1 \
  h1-dispatched-n \
  h1-dispatched-mailbox \
  h2-serve \
  "h2-serve --workers 4" \
  h2-inline; do
  read -r -a mode_args <<< "$row"
  mode="${mode_args[0]}"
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
  h2-serve | h2-inline) proto_args=(-p h2c) ;;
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

  exec 3>&- 2>/dev/null
  i=0
  while [ "$i" -lt 300 ] && kill -0 "$server_pid" 2>/dev/null; do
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
    fi
  fi
  rm -f "$in_fifo" "$out_file"
done
exit "$fail"

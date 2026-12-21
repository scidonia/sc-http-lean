#!/usr/bin/env bash
# Contract: each anchor server serves the byte-identical fixed body, announces
# its port, and exits cleanly when its stdin closes; the Node anchor accepts
# explicit single/cluster execution and worker-count options; the hyper server
# controls accept explicit runtime and worker-count options; both anchors
# refuse invalid combinations.
#
# Actor: a client (h2load and a body-digest client from the dev shell) driving
# each anchor server started with piped stdin, and a caller starting the Node
# anchor with execution/worker/proto options or the hyper server with
# runtime/worker options, against bench-serving as the body reference.
# Boundary: the process boundary — each anchor's stdout, its exit status,
# h2load's report, and the SHA-256 digest of the body served at `/`. Nothing
# inside the anchor servers or their frameworks is reached.
# Outcome: for each serving arm exactly one `PORT <n>` line; every arm requires
# exactly one `serve-server` line after `PORT`: Node single rows require
# `runtime=single workers=1 declared_workers=1`, Node cluster rows at N=1/2/4
# require `runtime=cluster workers=N declared_workers=N`, hyper rows require
# `runtime=<single|multi> workers=<n> declared_workers=<n|auto>` (`single`/`1`/`1`
# for `--runtime single`, `multi`/`N`/`N` for explicit
# `--runtime multi --tokio-workers N`, and `multi`/`workers>=1`/`auto` for the
# default unsized server); a 10-request h2load run against exactly the announced
# port (10 succeeded, 0 failed, 10 2xx); the anchor's body digest equals the
# reference digest from bench-serving; exit 0 within a bounded wait after stdin
# EOF. Invalid Node execution/worker/proto combinations and invalid hyper
# runtime/worker combinations exit nonzero promptly, print a `usage:` line, and
# announce no `PORT`. Figures are deliberately never asserted. Run from the
# repository root.
set -u

fail=0
reference_digest=""

cleanup_server() {
  exec 3>&-
  if kill -0 "$1" 2>/dev/null; then
    kill "$1" 2>/dev/null
  fi
  wait "$1" 2>/dev/null
  rm -f "$2" "$3"
}

wait_for_port() {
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

wait_for_serve_server() {
  i=0
  while [ "$i" -lt 100 ]; do
    if grep -q '^serve-server ' "$2" 2>/dev/null; then
      return 0
    fi
    kill -0 "$1" 2>/dev/null || return 1
    i=$((i + 1))
    sleep 0.1
  done
  return 1
}

# Digest of the body at `/`: fetch for h1 targets, node:http2 for h2c targets.
# The one-liners are fixed program constants, not expressions of this shell.
# shellcheck disable=SC2016
digest_h1='fetch(process.argv[1]).then(r=>r.arrayBuffer()).then(b=>{const c=require("node:crypto").createHash("sha256");c.update(Buffer.from(b));console.log(c.digest("hex"))})'
# shellcheck disable=SC2016
digest_h2='const http2=require("node:http2");const c=require("node:crypto").createHash("sha256");const s=http2.connect(process.argv[1]);const req=s.request({":path":"/"});req.on("data",d=>c.update(d));req.on("end",()=>{s.close();console.log(c.digest("hex"))});req.end()'

body_digest() {
  # $1 = target URL, $2 = proto (h1|h2); echoes the digest or nothing.
  case "$2" in
  h2) probe="$digest_h2" ;;
  *) probe="$digest_h1" ;;
  esac
  timeout 10s node -e "$probe" "$1" 2>/dev/null | head -n 1
}

# Build prerequisites when their binaries are absent, capturing each build log.
bench_serving_bin='bench/.lake/build/bin/bench-serving'
anchor_hyper_bin='bench/anchor-hyper/target/release/anchor-hyper'
bench_build_log="$(mktemp "${TMPDIR:-/tmp}/bench-serving-build.XXXXXX")"
hyper_build_log="$(mktemp "${TMPDIR:-/tmp}/anchor-hyper-build.XXXXXX")"
cleanup_build_logs() {
  rm -f -- "$bench_build_log" "$hyper_build_log"
}
trap cleanup_build_logs EXIT

if [ ! -x "$bench_serving_bin" ]; then
  bench_build_rc=0
  timeout --kill-after=10s 3600s \
    nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving' \
    >"$bench_build_log" 2>&1 || bench_build_rc=$?
  if [ "$bench_build_rc" -ne 0 ]; then
    if [ "$bench_build_rc" -eq 124 ] || [ "$bench_build_rc" -eq 137 ]; then
      printf 'FAIL setup: bench-serving build timed out within the 3600s bound\n' >&2
    else
      printf 'FAIL setup: bench-serving build exited %d\n' "$bench_build_rc" >&2
    fi
    tail -n 20 "$bench_build_log" >&2
    exit 1
  fi
fi
if [ ! -x "$bench_serving_bin" ]; then
  printf 'FAIL setup: built bench-serving missing or not executable at %s\n' "$bench_serving_bin" >&2
  tail -n 20 "$bench_build_log" >&2
  exit 1
fi

if [ ! -x "$anchor_hyper_bin" ]; then
  hyper_build_rc=0
  timeout --kill-after=10s 3600s \
    nix develop "path:$PWD" -c bash -c 'cd bench/anchor-hyper && cargo build --release --locked' \
    >"$hyper_build_log" 2>&1 || hyper_build_rc=$?
  if [ "$hyper_build_rc" -ne 0 ]; then
    if [ "$hyper_build_rc" -eq 124 ] || [ "$hyper_build_rc" -eq 137 ]; then
      printf 'FAIL setup: anchor-hyper build timed out within the 3600s bound\n' >&2
    else
      printf 'FAIL setup: anchor-hyper build exited %d\n' "$hyper_build_rc" >&2
    fi
    tail -n 20 "$hyper_build_log" >&2
    exit 1
  fi
fi
if [ ! -x "$anchor_hyper_bin" ]; then
  printf 'FAIL setup: built anchor-hyper missing or not executable at %s\n' "$anchor_hyper_bin" >&2
  tail -n 20 "$hyper_build_log" >&2
  exit 1
fi

# Reference body digest from bench-serving itself.
ref_out="$(mktemp "${TMPDIR:-/tmp}/bench-ref-out.XXXXXX")"
ref_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-ref-in.XXXXXX")"
mkfifo "$ref_fifo"
nix develop "path:$PWD" -c bash -c 'cd bench && lake exe bench-serving --mode h1-carrier-group-pinned-streaming' \
  <"$ref_fifo" >"$ref_out" 2>&1 &
ref_pid=$!
exec 3>"$ref_fifo"
ref_port="$(wait_for_port "$ref_pid" "$ref_out")"
if [ -z "$ref_port" ]; then
  printf 'FAIL reference: bench-serving printed no PORT line\n' >&2
  cleanup_server "$ref_pid" "$ref_fifo" "$ref_out"
  exit 1
fi
reference_digest="$(body_digest "http://127.0.0.1:$ref_port/" h1)"
cleanup_server "$ref_pid" "$ref_fifo" "$ref_out"
if ! [[ $reference_digest =~ ^[0-9a-f]{64}$ ]]; then
  printf 'FAIL reference: no body digest from bench-serving\n' >&2
  exit 1
fi
printf 'PASS reference: bench-serving body digest captured\n'

for spec in \
  "node-h1 h1 single node bench/anchor-node/server.mjs --proto h1" \
  "node-h2 h2 single node bench/anchor-node/server.mjs --proto h2" \
  "node-h1-cluster-1 h1 cluster-1 node bench/anchor-node/server.mjs --proto h1 --execution cluster --workers 1" \
  "node-h1-cluster-2 h1 cluster-2 node bench/anchor-node/server.mjs --proto h1 --execution cluster --workers 2" \
  "node-h1-cluster-4 h1 cluster-4 node bench/anchor-node/server.mjs --proto h1 --execution cluster --workers 4" \
  "node-h2-cluster-1 h2 cluster-1 node bench/anchor-node/server.mjs --proto h2 --execution cluster --workers 1" \
  "node-h2-cluster-2 h2 cluster-2 node bench/anchor-node/server.mjs --proto h2 --execution cluster --workers 2" \
  "node-h2-cluster-4 h2 cluster-4 node bench/anchor-node/server.mjs --proto h2 --execution cluster --workers 4" \
  "hyper-h1 h1 auto bench/anchor-hyper/target/release/anchor-hyper --proto h1" \
  "hyper-h2 h2 auto bench/anchor-hyper/target/release/anchor-hyper --proto h2" \
  "hyper-h1-single h1 single bench/anchor-hyper/target/release/anchor-hyper --proto h1 --runtime single" \
  "hyper-h2-single h2 single bench/anchor-hyper/target/release/anchor-hyper --proto h2 --runtime single" \
  "hyper-h1-multi-4 h1 multi-4 bench/anchor-hyper/target/release/anchor-hyper --proto h1 --runtime multi --tokio-workers 4" \
  "hyper-h2-multi-4 h2 multi-4 bench/anchor-hyper/target/release/anchor-hyper --proto h2 --runtime multi --tokio-workers 4"; do
  # shellcheck disable=SC2086
  set -- $spec
  arm="$1"
  proto="$2"
  metadata="$3"
  shift 3
  out_file="$(mktemp "${TMPDIR:-/tmp}/bench-anchor-out.XXXXXX")"
  in_fifo="$(mktemp -u "${TMPDIR:-/tmp}/bench-anchor-in.XXXXXX")"
  mkfifo "$in_fifo"
  "$@" <"$in_fifo" >"$out_file" 2>&1 &
  server_pid=$!
  exec 3>"$in_fifo"

  port="$(wait_for_port "$server_pid" "$out_file")"
  if [ -z "$port" ]; then
    printf 'FAIL %s: no PORT line within the bounded wait\n' "$arm" >&2
    fail=1
    cleanup_server "$server_pid" "$in_fifo" "$out_file"
    continue
  fi

  port_count="$(grep -c '^PORT ' "$out_file" || true)"
  if [ "$port_count" -ne 1 ]; then
    printf 'FAIL %s: expected exactly one PORT line, saw %s\n' "$arm" "$port_count" >&2
    fail=1
    cleanup_server "$server_pid" "$in_fifo" "$out_file"
    continue
  fi

  if [ "$metadata" != "none" ]; then
    if ! wait_for_serve_server "$server_pid" "$out_file"; then
      printf 'FAIL %s: no serve-server line within the bounded wait after PORT\n' "$arm" >&2
      fail=1
      cleanup_server "$server_pid" "$in_fifo" "$out_file"
      continue
    fi
    meta_count="$(grep -c '^serve-server ' "$out_file" || true)"
    if [ "$meta_count" -ne 1 ]; then
      printf 'FAIL %s: expected exactly one serve-server line, saw %s\n' "$arm" "$meta_count" >&2
      fail=1
      cleanup_server "$server_pid" "$in_fifo" "$out_file"
      continue
    fi
    port_line="$(grep -n '^PORT ' "$out_file" | head -n 1 | cut -d: -f1)"
    meta_line="$(grep -n '^serve-server ' "$out_file" | head -n 1 | cut -d: -f1)"
    if [ "$meta_line" -le "$port_line" ]; then
      printf 'FAIL %s: serve-server line does not follow the PORT line\n' "$arm" >&2
      fail=1
      cleanup_server "$server_pid" "$in_fifo" "$out_file"
      continue
    fi
    meta_text="$(grep '^serve-server ' "$out_file" | head -n 1)"
    case "$metadata" in
    auto)
      if ! printf '%s\n' "$meta_text" | grep -Eq '^serve-server runtime=multi workers=[1-9][0-9]* declared_workers=auto$'; then
        printf 'FAIL %s: serve-server %s does not match runtime=multi workers>=1 declared_workers=auto\n' "$arm" "$meta_text" >&2
        fail=1
        cleanup_server "$server_pid" "$in_fifo" "$out_file"
        continue
      fi
      workers="$(printf '%s\n' "$meta_text" | sed -n 's/^serve-server runtime=multi workers=\([1-9][0-9]*\) declared_workers=auto$/\1/p')"
      if [ -z "$workers" ] || [ "$workers" -lt 1 ]; then
        printf 'FAIL %s: serve-server workers %s is not a positive integer\n' "$arm" "$workers" >&2
        fail=1
        cleanup_server "$server_pid" "$in_fifo" "$out_file"
        continue
      fi
      ;;
    single)
      expected_meta='serve-server runtime=single workers=1 declared_workers=1'
      if [ "$meta_text" != "$expected_meta" ]; then
        printf 'FAIL %s: serve-server %s does not match %s\n' "$arm" "$meta_text" "$expected_meta" >&2
        fail=1
        cleanup_server "$server_pid" "$in_fifo" "$out_file"
        continue
      fi
      ;;
    multi-4)
      expected_meta='serve-server runtime=multi workers=4 declared_workers=4'
      if [ "$meta_text" != "$expected_meta" ]; then
        printf 'FAIL %s: serve-server %s does not match %s\n' "$arm" "$meta_text" "$expected_meta" >&2
        fail=1
        cleanup_server "$server_pid" "$in_fifo" "$out_file"
        continue
      fi
      ;;
    cluster-1|cluster-2|cluster-4)
      cluster_workers="${metadata#cluster-}"
      expected_meta="serve-server runtime=cluster workers=$cluster_workers declared_workers=$cluster_workers"
      if [ "$meta_text" != "$expected_meta" ]; then
        printf 'FAIL %s: serve-server %s does not match %s\n' "$arm" "$meta_text" "$expected_meta" >&2
        fail=1
        cleanup_server "$server_pid" "$in_fifo" "$out_file"
        continue
      fi
      ;;
    esac
  fi

  case "$proto" in
  h2) proto_args=(-p h2c) ;;
  *) proto_args=(--h1) ;;
  esac
  if ! load_out="$(h2load -n 10 -c 1 "${proto_args[@]}" "http://127.0.0.1:$port/" 2>&1)"; then
    printf 'FAIL %s: h2load failed against the announced port %s\n' "$arm" "$port" >&2
    fail=1
    cleanup_server "$server_pid" "$in_fifo" "$out_file"
    continue
  fi

  succeeded="$(printf '%s\n' "$load_out" | grep -oE '[0-9]+ succeeded' | head -n 1 | grep -oE '^[0-9]+')"
  failed="$(printf '%s\n' "$load_out" | grep -oE '[0-9]+ failed' | head -n 1 | grep -oE '^[0-9]+')"
  c2xx="$(printf '%s\n' "$load_out" | grep -oE '[0-9]+ 2xx' | head -n 1 | grep -oE '^[0-9]+')"
  if [ -z "$succeeded" ] || [ -z "$failed" ] || [ -z "$c2xx" ]; then
    printf 'FAIL %s: h2load summary not found\n' "$arm" >&2
    fail=1
    cleanup_server "$server_pid" "$in_fifo" "$out_file"
    continue
  fi
  if [ "$succeeded" -ne 10 ] || [ "$failed" -ne 0 ] || [ "$c2xx" -ne 10 ]; then
    printf 'FAIL %s: h2load %s succeeded, %s failed, %s 2xx\n' "$arm" "$succeeded" "$failed" "$c2xx" >&2
    fail=1
    cleanup_server "$server_pid" "$in_fifo" "$out_file"
    continue
  fi

  digest="$(body_digest "http://127.0.0.1:$port/" "$proto")"
  if ! [[ $digest =~ ^[0-9a-f]{64}$ ]]; then
    printf 'FAIL %s: no body digest\n' "$arm" >&2
    fail=1
    cleanup_server "$server_pid" "$in_fifo" "$out_file"
    continue
  fi
  if [ "$digest" != "$reference_digest" ]; then
    printf 'FAIL %s: body digest %s differs from the reference\n' "$arm" "$digest" >&2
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
    printf 'FAIL %s: server did not exit after stdin EOF within the bounded wait\n' "$arm" >&2
    fail=1
    kill "$server_pid" 2>/dev/null
    wait "$server_pid" 2>/dev/null
  else
    wait "$server_pid" 2>/dev/null
    rc=$?
    if [ "$rc" -ne 0 ]; then
      printf 'FAIL %s: server exit status %d after stdin EOF\n' "$arm" "$rc" >&2
      fail=1
    else
      printf 'PASS %s: port %s, h2load 10/0 2xx, body digest matches, clean exit\n' "$arm" "$port"
    fi
  fi
  rm -f "$in_fifo" "$out_file"
done

for spec in \
  "hyper-h1-single-workers-refused bench/anchor-hyper/target/release/anchor-hyper --proto h1 --runtime single --tokio-workers 4" \
  "hyper-h1-workers-without-runtime-refused bench/anchor-hyper/target/release/anchor-hyper --proto h1 --tokio-workers 2" \
  "hyper-h1-zero-workers-refused bench/anchor-hyper/target/release/anchor-hyper --proto h1 --runtime multi --tokio-workers 0" \
  "hyper-h2-single-workers-refused bench/anchor-hyper/target/release/anchor-hyper --proto h2 --runtime single --tokio-workers 4" \
  "hyper-h2-workers-without-runtime-refused bench/anchor-hyper/target/release/anchor-hyper --proto h2 --tokio-workers 2" \
  "hyper-h2-zero-workers-refused bench/anchor-hyper/target/release/anchor-hyper --proto h2 --runtime multi --tokio-workers 0"; do
  # shellcheck disable=SC2086
  set -- $spec
  arm="$1"
  shift
  out_file="$(mktemp "${TMPDIR:-/tmp}/bench-anchor-refusal-out.XXXXXX")"
  rc=0
  timeout --kill-after=5s 30s "$@" </dev/null >"$out_file" 2>&1 || rc=$?
  if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
    printf 'FAIL %s: invalid runtime/worker combination did not exit promptly\n' "$arm" >&2
    fail=1
    rm -f "$out_file"
    continue
  fi
  row_ok=1
  if [ "$rc" -eq 0 ]; then
    printf 'FAIL %s: invalid runtime/worker combination exited 0\n' "$arm" >&2
    fail=1
    row_ok=0
  fi
  if grep -q '^PORT ' "$out_file"; then
    printf 'FAIL %s: invalid runtime/worker combination printed a PORT line\n' "$arm" >&2
    fail=1
    row_ok=0
  fi
  if ! grep -q '^usage:' "$out_file"; then
    printf 'FAIL %s: invalid runtime/worker combination printed no usage line\n' "$arm" >&2
    fail=1
    row_ok=0
  fi
  if [ "$row_ok" -eq 1 ]; then
    printf 'PASS %s: refusal exited %d with usage and no PORT\n' "$arm" "$rc"
  fi
  rm -f "$out_file"
done

for spec in \
  "node-h1-single-workers-refused node bench/anchor-node/server.mjs --proto h1 --execution single --workers 4" \
  "node-h1-zero-workers-refused node bench/anchor-node/server.mjs --proto h1 --execution cluster --workers 0" \
  "node-h1-bogus-execution-refused node bench/anchor-node/server.mjs --proto h1 --execution bogus" \
  "node-missing-proto-refused node bench/anchor-node/server.mjs --execution single" \
  "node-invalid-proto-refused node bench/anchor-node/server.mjs --proto h3"; do
  # shellcheck disable=SC2086
  set -- $spec
  arm="$1"
  shift
  out_file="$(mktemp "${TMPDIR:-/tmp}/bench-anchor-refusal-out.XXXXXX")"
  rc=0
  timeout --kill-after=5s 30s "$@" </dev/null >"$out_file" 2>&1 || rc=$?
  if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
    printf 'FAIL %s: invalid node arguments did not exit promptly\n' "$arm" >&2
    fail=1
    rm -f "$out_file"
    continue
  fi
  row_ok=1
  if [ "$rc" -eq 0 ]; then
    printf 'FAIL %s: invalid node arguments exited 0\n' "$arm" >&2
    fail=1
    row_ok=0
  fi
  if grep -q '^PORT ' "$out_file"; then
    printf 'FAIL %s: invalid node arguments printed a PORT line\n' "$arm" >&2
    fail=1
    row_ok=0
  fi
  if ! grep -q '^usage:' "$out_file"; then
    printf 'FAIL %s: invalid node arguments printed no usage line\n' "$arm" >&2
    fail=1
    row_ok=0
  fi
  if [ "$row_ok" -eq 1 ]; then
    printf 'PASS %s: refusal exited %d with usage and no PORT\n' "$arm" "$rc"
  fi
  rm -f "$out_file"
done
exit "$fail"

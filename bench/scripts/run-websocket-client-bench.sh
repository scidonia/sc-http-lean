#!/usr/bin/env bash
# WebSocket client shape bench runner.
#
# Actor: a caller running this script from the repository root inside the dev shell. It builds
# `WebSocketLeanin`, compiles the loopback fixture peer `check/fixtures/nats-shape-peer.c` into a
# temporary directory, copies the driver template `bench/scripts/websocket-client-fixture.lean`
# into a unique per-run directory under the package build tree, and runs it with `lake env lean
# --run` over the package-local carrier loop.
#
# Boundary: the driver's stdout/stderr and exit status within the bounded wait, the peer's
# machine-readable stdout rows, the `--out` log copy, and temporary file cleanup. Nothing inside
# the client, the carrier, or the fixture peer is reached.
#
# Options:
#   --out DIR   write DIR/websocket-client.log byte-identical to stdout (via tee)
#   --help      print this usage
#
# The driver prints keyed `wsclient-bench scenario=...` rows in fixed order and a final summary
# row, and exits nonzero on any assertion failure.
set -u

out_dir=""
tmp_root=""
driver_dir=""
driver_timeout_seconds=90

usage() {
  printf 'usage: bash bench/scripts/run-websocket-client-bench.sh [--out DIR] [--help]\n' >&2
  printf 'defaults: no --out log; driver bounded at %ss\n' "$driver_timeout_seconds" >&2
}

fail() {
  printf 'FAIL %s\n' "$*" >&2
  exit 1
}

while [ "$#" -gt 0 ]; do
  case "$1" in
  --out)
    [ "$#" -ge 2 ] || fail "--out expects a directory"
    out_dir="$2"
    shift 2
    ;;
  --out=*)
    out_dir="${1#--out=}"
    shift
    ;;
  -h | --help)
    usage
    exit 0
    ;;
  *)
    usage
    fail "unknown argument $1"
    ;;
  esac
done

if ! [ -f packages/websocket-leanin/lakefile.lean ] ||
  ! [ -f packages/websocket-leanin/check/fixtures/nats-shape-peer.c ] ||
  ! [ -f bench/scripts/websocket-client-fixture.lean ]; then
  fail "run from the repository root (websocket-leanin package files not found under $PWD)"
fi
command -v cc >/dev/null 2>&1 || fail "cc not found; run inside the dev shell"
command -v lake >/dev/null 2>&1 || fail "lake not found; run inside the dev shell"
command -v timeout >/dev/null 2>&1 || fail "timeout not found; run inside the dev shell"

# shellcheck disable=SC2329 # invoked through the EXIT/INT/TERM traps below
cleanup() {
  if [ -n "${driver_dir:-}" ]; then
    rm -rf "$driver_dir"
  fi
  if [ -n "${tmp_root:-}" ]; then
    rm -rf "$tmp_root"
  fi
}
trap 'cleanup' EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

tmp_root="$(mktemp -d "${TMPDIR:-/tmp}/run-websocket-client-bench.XXXXXX")" ||
  fail "could not create a temporary directory"
tmp_root="$(cd "$tmp_root" && pwd)" || fail "could not resolve the temporary directory"
peer_bin="$tmp_root/nats-shape-peer"

cc -O2 -std=c11 -Wall -Wextra -o "$peer_bin" \
  packages/websocket-leanin/check/fixtures/nats-shape-peer.c ||
  fail "could not compile nats-shape-peer.c"

(cd packages/websocket-leanin && lake build WebSocketLeanin >&2) ||
  fail "lake build WebSocketLeanin failed"

driver_parent="packages/websocket-leanin/.lake/build/websocket-client-fixture"
mkdir -p "$driver_parent" || fail "could not create $driver_parent"
driver_dir="$(mktemp -d "$driver_parent/run.XXXXXX")" ||
  fail "could not create the per-run driver directory"
cp bench/scripts/websocket-client-fixture.lean "$driver_dir/Fixture.lean" ||
  fail "could not copy the driver template"
driver_rel=".lake/build/websocket-client-fixture/$(basename "$driver_dir")/Fixture.lean"

run_driver() {
  (
    cd packages/websocket-leanin || exit 1
    timeout --kill-after=1s "${driver_timeout_seconds}s" \
      lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run "$driver_rel" "$peer_bin"
  )
}

if [ -n "$out_dir" ]; then
  mkdir -p "$out_dir" || fail "could not create output directory $out_dir"
  out_log="$out_dir/websocket-client.log"
  run_driver | tee "$out_log"
  pipe_status=("${PIPESTATUS[@]}")
  driver_rc="${pipe_status[0]}"
  tee_rc="${pipe_status[1]}"
else
  run_driver
  driver_rc=$?
  tee_rc=0
fi

if [ "$driver_rc" -ne 0 ]; then
  if [ "$driver_rc" -eq 124 ] || [ "$driver_rc" -eq 137 ]; then
    fail "driver timed out within the ${driver_timeout_seconds}s bound (exit $driver_rc)"
  fi
  fail "driver exited $driver_rc"
fi
if [ "$tee_rc" -ne 0 ]; then
  fail "could not write the driver output to $out_log"
fi
exit 0

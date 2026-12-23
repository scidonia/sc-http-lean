#!/usr/bin/env bash
# Streaming proxy fixture benchmark runner.
#
# Actor: a caller running this script from the repository root inside the dev shell. It builds
# the bench fixture library `ProxyFixtureBench` and native driver `bench-proxy-streaming` (whose
# source-equivalent entrypoint template is `bench/scripts/proxy-streaming-fixture.lean`), and
# runs the driver against the Node loopback SSE upstream `bench/scripts/proxy-upstream.mjs`
# consuming `fixtures/proxy/sse-tokens.json`.
#
# Boundary: the driver's stdout/stderr and exit status within the bounded wait, the Node
# upstream's loopback announcements, the `--out` log copy, and temporary file cleanup. Nothing
# inside the proxy fixture, the client or the upstream internals is reached.
#
# Options:
#   --out DIR   write DIR/proxy-streaming.log byte-identical to stdout (via tee)
#   --help      print this usage
#
# The driver prints four keyed `proxy-streaming-bench scenario=proxy-streaming-fixture ...` rows
# in fixed cell order (`h1_to_h1`, `h1_to_h2`, `h2_to_h1`, `h2_to_h2`) and a final summary row,
# and exits nonzero on any failure.
set -u

out_dir=""
tmp_root=""
driver_timeout_seconds=120

usage() {
  printf 'usage: bash bench/scripts/run-proxy-streaming.sh [--out DIR] [--help]\n' >&2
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

if ! [ -f bench/lakefile.lean ] ||
  ! [ -f bench/scripts/proxy-streaming-fixture.lean ] ||
  ! [ -f bench/scripts/proxy-upstream.mjs ] ||
  ! [ -f fixtures/proxy/sse-tokens.json ]; then
  fail "run from the repository root (proxy bench files not found under $PWD)"
fi
command -v node >/dev/null 2>&1 || fail "node not found; run inside the dev shell"
command -v lake >/dev/null 2>&1 || fail "lake not found; run inside the dev shell"
command -v timeout >/dev/null 2>&1 || fail "timeout not found; run inside the dev shell"

# shellcheck disable=SC2329 # invoked through the EXIT/INT/TERM traps below
cleanup() {
  if [ -n "${tmp_root:-}" ]; then
    rm -rf "$tmp_root"
  fi
}
trap 'cleanup' EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

tmp_root="$(mktemp -d "${TMPDIR:-/tmp}/run-proxy-streaming.XXXXXX")" ||
  fail "could not create a temporary directory"
tmp_root="$(cd "$tmp_root" && pwd)" || fail "could not resolve the temporary directory"

(cd bench && lake build bench-proxy-fixture bench-proxy-streaming >&2) ||
  fail "lake build bench-proxy-streaming failed"
driver_bin="bench/.lake/build/bin/bench-proxy-streaming"
[ -x "$driver_bin" ] || fail "driver executable $driver_bin missing after build"

run_driver() {
  (
    cd bench || exit 1
    TMPDIR="$tmp_root" timeout --kill-after=1s "${driver_timeout_seconds}s" \
      .lake/build/bin/bench-proxy-streaming \
      "$(command -v node)" \
      scripts/proxy-upstream.mjs \
      ../fixtures/proxy/sse-tokens.json
  )
}

if [ -n "$out_dir" ]; then
  mkdir -p "$out_dir" || fail "could not create output directory $out_dir"
  out_log="$out_dir/proxy-streaming.log"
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

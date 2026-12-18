#!/usr/bin/env bash
# shellcheck disable=SC2016
# Contract: AGENTS.md's check inventory lists the benchmark surface's advisory
# checks without removing any existing entry.
#
# Actor: a reader of AGENTS.md's check inventory.
# Boundary: the document's bytes — the inventory's entries, the advisory
# statement, and the section anchors. Nothing else is reached.
# Outcome: each of the eleven benchmark contract commands (including the h1
# decomposition shape command and the WebSocket shape command) appears
# exactly once; the advisory (non-gating) statement and the PERFORMANCE.md
# pointer are present; the advisory block carries the WebSocket shape entry
# and the serving-modes ws-serve coverage statement; the inventory's existing
# anchors (the Checks heading, the Dependencies heading, and the last
# pre-existing check command) are intact; and the appended block carries no
# process vocabulary.
# Run from the repository root; an optional first argument names an alternative
# document.
set -u

fail=0
doc="${1:-AGENTS.md}"

if ! [ -f "$doc" ]; then
  printf 'FAIL doc: %s does not exist\n' "$doc" >&2
  exit 1
fi

for cmd in \
  bench/contracts/devshell-toolchains.sh \
  bench/contracts/microbench-structure.sh \
  bench/contracts/serving-modes.sh \
  bench/contracts/serving-matrix-shape.sh \
  bench/contracts/decomp-shape.sh \
  bench/contracts/anchor-servers.sh \
  bench/contracts/dispatcher-shape.sh \
  bench/contracts/performance-doc-shape.sh \
  bench/contracts/paired-h2-serve-4-shape.sh \
  bench/contracts/h1-decomp-shape.sh \
  bench/contracts/websocket-shape.sh; do
  n="$(grep -cF "$cmd" "$doc")"
  if [ "$n" -ne 1 ]; then
    printf 'FAIL inventory: %s appears %d times, expected exactly 1\n' "$cmd" "$n" >&2
    fail=1
  fi
done
block="$(sed -n '/^The benchmark surface has its own advisory/,/^## Dependencies$/{/^## Dependencies$/d;p}' "$doc")"
# shellcheck disable=SC2016
block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/paired-h2-serve-4-shape.sh' || true)"
if [ "${block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: paired-h2-serve-4-shape contract command appears %d times in the appended advisory block, expected exactly 1\n' "${block_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
h1_block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/h1-decomp-shape.sh' || true)"
if [ "${h1_block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: h1-decomp-shape contract command appears %d times in the appended advisory block, expected exactly 1\n' "${h1_block_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
ws_block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/websocket-shape.sh' || true)"
if [ "${ws_block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: websocket-shape contract command appears %d times in the appended advisory block, expected exactly 1\n' "${ws_block_command_count:-0}" >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS inventory: all eleven bench contract commands listed exactly once\n'
fi

require_block_fact() {
  if ! printf '%s\n' "$block" | grep -qF -- "$2"; then
    printf 'FAIL ws-advisory: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_block_fact ws-bullet '- WebSocket shape: asserts the WebSocket bench driver builds and runs'
require_block_fact ws-ws-serve '`bench-serving --mode ws-serve`'
require_block_fact ws-ceiling-peer '`bench/scripts/ws-ceiling-peer.c`'
require_block_fact ws-meta '`wsbench-meta`'
require_block_fact ws-validation '`wsbench validation <arm>=ok`'
require_block_fact ws-shape-only 'while asserting output shape only and never'
require_block_fact ws-executable '`bench-websocket`'
require_block_fact ws-driver '`bench/scripts/run-websocket-bench.sh`'
require_block_fact ws-serve-coverage 'the `ws-serve` upgrade mode is covered by the WebSocket shape contract'
if [ "$fail" -eq 0 ]; then
  printf 'PASS ws-advisory: WebSocket advisory bullet and serving-modes coverage present\n'
fi

require_fact() {
  if ! grep -qF -- "$2" "$doc"; then
    printf 'FAIL advisory: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_fact advisory-statement 'advisory (non-gating)'
require_fact measurement-tools 'measurement tools'
require_fact doc-pointer 'docs/PERFORMANCE.md'
if [ "$fail" -eq 0 ]; then
  printf 'PASS advisory: statement and pointer present\n'
fi

require_anchor() {
  if ! grep -qF -- "$2" "$doc"; then
    printf 'FAIL anchors: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_anchor checks-heading '## Checks'
require_anchor dependencies-heading '## Dependencies'
# shellcheck disable=SC2016
require_anchor last-base-check 'nix develop "path:$PWD" -c bash tests/interop/ws/run.sh'
if [ "$fail" -eq 0 ]; then
  printf 'PASS anchors: existing inventory entries intact\n'
fi

# Vocabulary guard, scoped to the appended advisory block (lead-in line through
# the Dependencies heading).
if grep -qF 'The benchmark surface has its own advisory' "$doc"; then
  if printf '%s\n' "$block" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal)\b'; then
    printf 'FAIL vocabulary: process vocabulary in the appended block\n' >&2
    fail=1
  fi
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS vocabulary: appended block clean\n'
fi

exit "$fail"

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
# exactly once; both paired shape contract commands (paired-serving-shape.sh
# and paired-dispatcher-shape.sh) appear exactly once in the document and in
# the advisory block; the advisory (non-gating) statement and the
# PERFORMANCE.md pointer are present; the advisory block carries the WebSocket
# shape entry, the serving-modes ws-serve coverage statement, and the two
# paired driver shape bullets; the dispatch and outbound mailbox behavior
# paragraphs, the outbound mailbox contract entry/command, the dispatch
# mailbox-lanehandoff contract command and description, and the inventory's
# existing anchors (the Checks heading, the Dependencies heading, and the last
# pre-existing check command) are intact; and the document carries no process
# or plan vocabulary, local paths, or escape artifacts.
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

doc_flat="$(tr '\n' ' ' <"$doc" | tr -s '[:space:]' ' ')"
block_flat="$(printf '%s\n' "$block" | tr '\n' ' ' | tr -s '[:space:]' ' ')"

# --- Paired shape contract commands in the inventory ---
group_fail=0
for cmd in \
  bench/contracts/paired-serving-shape.sh \
  bench/contracts/paired-dispatcher-shape.sh; do
  n="$(grep -cF "$cmd" "$doc")"
  if [ "$n" -ne 1 ]; then
    printf 'FAIL inventory-path: %s appears %d times in document, expected exactly 1\n' "$cmd" "$n" >&2
    fail=1
    group_fail=1
  fi
  bn="$(printf '%s\n' "$block" | grep -cF "$cmd" || true)"
  if [ "${bn:-0}" -ne 1 ]; then
    printf 'FAIL inventory-path: %s appears %d times in advisory block, expected exactly 1\n' "$cmd" "${bn:-0}" >&2
    fail=1
    group_fail=1
  fi
done
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS inventory-path: both paired shape contract commands listed exactly once\n'
fi

# --- Paired driver advisory bullets ---
group_fail=0
require_pair_block_fact() {
  if ! printf '%s' "$block_flat" | grep -qF -- "$2"; then
    printf 'FAIL paired-advisory: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_pair_block_fact paired-h2-bullet '- Paired `h2-serve-4` driver shape:'
require_pair_block_fact paired-serving-bullet '- Paired serving-arm shape:'
require_pair_block_fact paired-dispatcher-bullet '- Paired dispatcher shape:'
require_pair_block_fact paired-serving-driver 'bench/scripts/run-paired-serving.sh'
require_pair_block_fact paired-dispatcher-driver 'bench/scripts/run-paired-dispatcher.sh'
require_pair_block_fact paired-serving-meta 'pairsrv-meta'
require_pair_block_fact paired-serving-key 'pairsrv'
require_pair_block_fact paired-dispatcher-meta 'pairdisp-meta'
require_pair_block_fact paired-dispatcher-key 'pairdisp'
require_pair_block_fact paired-serving-alternation 'alternating A/B'
require_pair_block_fact paired-dispatcher-alternation 'alternating tree order'
require_pair_block_fact paired-dispatcher-pass-rows 'four pass rows'
require_pair_block_fact paired-values-never 'values never asserted'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS paired-advisory: paired driver advisory bullets and facts present\n'
fi

# --- Dispatch mailbox behavior facts ---
group_fail=0
require_dispatch_fact() {
  if ! printf '%s' "$doc_flat" | grep -qF -- "$2"; then
    printf 'FAIL dispatch-behavior: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_dispatch_fact dispatch-opaque 'opaque wrapper'
require_dispatch_fact dispatch-lanehandoff 'LeanIn.Runtime.LaneHandoff.Mpsc'
require_dispatch_fact dispatch-sharedwake 'SharedWake'
require_dispatch_fact dispatch-signature 'no public signature change'
require_dispatch_fact dispatch-rotation 'rotation'
require_dispatch_fact dispatch-withheld-reoffer 'withheld FIFO reoffer'
require_dispatch_fact dispatch-mailbox-fifo 'per-mailbox FIFO'
require_dispatch_fact dispatch-counts 'MailboxCounts'
require_dispatch_fact dispatch-waitfor 'waitFor'
require_dispatch_fact dispatch-lossless 'lossless drain/report'
require_dispatch_fact dispatch-closechannels 'closeChannels'
require_dispatch_fact dispatch-kept-shape 'kept the `Mpsc` + `SharedWake` shape'
require_dispatch_fact dispatch-initial-numbers '6038.18 to 6087.64 req/s (+0.82%, lower in 2/5 rounds)'
require_dispatch_fact dispatch-reverted-numbers '6547.75 to 6640.83 req/s (+1.42%, lower in 2/5 rounds)'
require_dispatch_fact dispatch-h2-initial-numbers '8825.72 to 9448.67 req/s (+7.06%)'
require_dispatch_fact dispatch-h2-reverted-numbers '10017.25 to 9961.20 req/s (-0.56%)'
dispatch_para="$(awk '
  /^- `serveDispatched` serves through a `DispatchSelection`/ {on=1; print; next}
  on && /^- / {exit}
  on {print}
' "$doc")"
if [ -z "$dispatch_para" ]; then
  printf 'FAIL dispatch-behavior: dispatch paragraph anchor missing (bounds: "- serveDispatched serves through a DispatchSelection" through the next bullet)\n' >&2
  fail=1
  group_fail=1
elif ! printf '%s' "$dispatch_para" | grep -qF -- 'LeanIn.Runtime.LaneHandoff.Mpsc'; then
  printf 'FAIL dispatch-behavior: positive control LeanIn.Runtime.LaneHandoff.Mpsc missing from dispatch paragraph\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS dispatch-behavior: dispatch mailbox behavior facts present\n'
fi

# --- Outbound CommandMailbox behavior facts ---
group_fail=0
require_outbound_fact() {
  if ! printf '%s' "$doc_flat" | grep -qF -- "$2"; then
    printf 'FAIL outbound-behavior: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_outbound_fact outbound-hand-rolled 'remains the base hand-rolled'
require_outbound_fact outbound-mutex 'Std.Mutex'
require_outbound_fact outbound-condvar 'Std.Condvar'
require_outbound_fact outbound-measured-rejected 'measured and rejected'
require_outbound_fact outbound-reverted-commit '599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5'
require_outbound_fact outbound-initial-baseline '5635.39 to 5355.00 streams/s (-4.98%)'
require_outbound_fact outbound-initial-contention '635.87 to 576.72 streams/s (-9.30%)'
require_outbound_fact outbound-reverted-baseline '5664.60 to 5785.89 streams/s (+2.14%)'
require_outbound_fact outbound-reverted-contention '648.36 to 663.17 streams/s (+2.28%)'
require_outbound_fact outbound-not-both 'not both crossings adopted'
outbound_para="$(awk '
  /^- `TransportLeanin\.H2\.Outbound` keeps its private `CommandMailbox`/ {on=1; print; next}
  on && /^- / {exit}
  on {print}
' "$doc")"
if [ -z "$outbound_para" ]; then
  printf 'FAIL outbound-behavior: outbound paragraph anchor missing (bounds: "- TransportLeanin.H2.Outbound keeps its private CommandMailbox" through the next bullet)\n' >&2
  fail=1
  group_fail=1
elif printf '%s' "$outbound_para" | grep -qF -- 'LeanIn.Runtime.LaneHandoff.Mpsc'; then
  printf 'FAIL outbound-behavior: outbound paragraph claims LeanIn.Runtime.LaneHandoff.Mpsc\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS outbound-behavior: outbound CommandMailbox behavior facts present\n'
fi

# --- Outbound mailbox contract entry and command ---
group_fail=0
require_outbound_contract_fact() {
  if ! printf '%s' "$doc_flat" | grep -qF -- "$2"; then
    printf 'FAIL outbound-contract: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_outbound_contract_fact outbound-contract-file 'OutboundMailboxContract.lean'
require_outbound_contract_fact outbound-contract-peer 'OutboundMailboxPeer.c'
require_outbound_contract_fact outbound-contract-capacity 'capacity-64 full refusal/FIFO'
require_outbound_contract_fact outbound-contract-wake 'cross-thread wake cycles'
require_outbound_contract_fact outbound-contract-body 'blocking body offer and close'
require_outbound_contract_fact outbound-contract-closed 'closed refusal/idempotence'
require_outbound_contract_fact outbound-contract-timeout '60-second'
require_outbound_contract_line() {
  if ! grep -qF -- "$1" "$doc"; then
    printf 'FAIL outbound-contract: missing command line %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_outbound_contract_line "nix develop \"path:\$PWD\" -c bash -c '"
require_outbound_contract_line 'cd packages/transport-leanin &&'
require_outbound_contract_line 'lake build TransportLeanin &&'
require_outbound_contract_line 'artifacts=$(mktemp -d /tmp/transport-leanin-mailbox.XXXXXX) &&'
require_outbound_contract_line 'trap "rm -rf \"$artifacts\"" EXIT &&'
require_outbound_contract_line 'cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/contracts/OutboundMailboxPeer.c &&'
backslash="$(printf '\134')"
require_outbound_contract_line "timeout --kill-after=1s 60s lake env lean ${backslash}"
require_outbound_contract_line "--load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_common.so ${backslash}"
require_outbound_contract_line "--load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_mpsc.so ${backslash}"
require_outbound_contract_line "--load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so ${backslash}"
require_outbound_contract_line "--load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so ${backslash}"
require_outbound_contract_line "--load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so ${backslash}"
require_outbound_contract_line "--run check/contracts/OutboundMailboxContract.lean \"\$artifacts/peer\"'"
common_count="$(grep -oF -- 'liblane_handoff_common.so' "$doc" | wc -l | tr -d ' ')"
if [ "$common_count" -ne 1 ]; then
  printf 'FAIL outbound-contract: liblane_handoff_common.so appears %s times, expected exactly 1\n' "$common_count" >&2
  fail=1
  group_fail=1
fi
mpsc_count="$(grep -oF -- 'liblane_handoff_mpsc.so' "$doc" | wc -l | tr -d ' ')"
if [ "$mpsc_count" -ne 1 ]; then
  printf 'FAIL outbound-contract: liblane_handoff_mpsc.so appears %s times, expected exactly 1\n' "$mpsc_count" >&2
  fail=1
  group_fail=1
fi
require_standalone_command() {
  local path="$1"
  local block_text
  block_text="$(awk -v p="$path" '
    /^[[:space:]]*```bash[[:space:]]*$/ {inblock=1; buf=""; next}
    inblock && /^[[:space:]]*```[[:space:]]*$/ {
      if (index(buf, p) > 0) print buf
      inblock=0; buf=""; next
    }
    inblock {buf=buf $0 "\n"}
  ' "$doc")"
  if [ -z "$block_text" ]; then
    printf 'FAIL outbound-contract: standalone command block for %s missing\n' "$path" >&2
    fail=1
    group_fail=1
    return
  fi
  for lib in \
    '--load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so' \
    '--load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so' \
    '--load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so'; do
    if ! printf '%s\n' "$block_text" | grep -qF -- "$lib"; then
      printf 'FAIL outbound-contract: standalone %s missing %s\n' "$path" "$lib" >&2
      fail=1
      group_fail=1
    fi
  done
  if printf '%s\n' "$block_text" | grep -qF -- 'liblane_handoff'; then
    printf 'FAIL outbound-contract: standalone %s gained a liblane_handoff dynlib\n' "$path" >&2
    fail=1
    group_fail=1
  fi
}
require_standalone_command 'OutboundPinnedRecvContract.lean'
require_standalone_command 'ConnectPlacementContract.lean'
require_standalone_command 'ConnectWakeKeyContract.lean'
require_standalone_command 'OwnerAffinityContract.lean'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS outbound-contract: outbound mailbox contract entry and command present\n'
fi

# --- Dispatch mailbox-lanehandoff contract command and description ---
dispatch_block="$(awk '
  /^[[:space:]]*```bash[[:space:]]*$/ {inblock=1; buf=""; next}
  inblock && /^[[:space:]]*```[[:space:]]*$/ {
    if (index(buf, "cd packages/http-server-leanin/check/contracts &&") > 0) print buf
    inblock=0; buf=""; next
  }
  inblock {buf=buf $0 "\n"}
' "$doc")"
group_fail=0
require_dispatch_contract_fact() {
  if ! printf '%s' "$doc_flat" | grep -qF -- "$2"; then
    printf 'FAIL dispatch-contract: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_dispatch_contract_fact dispatch-contract-type 'MailboxLaneHandoffContract'
require_dispatch_contract_fact dispatch-contract-rotation 'rotation'
require_dispatch_contract_fact dispatch-contract-withheld 'withheld FIFO re-offer'
require_dispatch_contract_fact dispatch-contract-counts 'MailboxCounts'
require_dispatch_contract_fact dispatch-contract-waitfor 'waitFor'
require_dispatch_contract_fact dispatch-contract-drain 'shutdown lossless drain and report'
require_dispatch_contract_fact dispatch-contract-closechannels 'closeChannels'
require_dispatch_contract_fact dispatch-contract-startup-close 'startup-error close'
require_dispatch_contract_fact dispatch-contract-no-network 'no external network'
require_dispatch_contract_fact dispatch-contract-timeout 'outer timeout'
require_dispatch_contract_fact dispatch-contract-c1-preserved 'The `c1-mailbox-contract` covers'
require_dispatch_contract_fact dispatch-contract-c3-preserved 'The `c3-mailbox-dispatch-contract` covers'
require_dispatch_contract_fact dispatch-contract-d1-preserved 'The `d1-drain-contract` covers'
new_dispatch_build='lake build http-server-leanin-mailbox-lanehandoff-contract &&'
new_dispatch_run='timeout --kill-after=1s 40s lake exe http-server-leanin-mailbox-lanehandoff-contract &&'
if ! printf '%s\n' "$dispatch_block" | grep -qF -- "$new_dispatch_build"; then
  printf 'FAIL dispatch-contract: missing dispatch block build line for mailbox-lanehandoff\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s\n' "$dispatch_block" | grep -qF -- "$new_dispatch_run"; then
  printf 'FAIL dispatch-contract: missing dispatch block run line for mailbox-lanehandoff\n' >&2
  fail=1
  group_fail=1
fi
block_line_no() {
  printf '%s\n' "$dispatch_block" | grep -nF -- "$1" | head -n 1 | cut -d: -f1
}
prev_line=0
for cmd in \
  'lake exe http-server-leanin-c1-mailbox-contract' \
  'lake exe http-server-leanin-c2-dispatch-inline-contract' \
  'lake exe http-server-leanin-c3-mailbox-dispatch-contract' \
  'lake exe http-server-leanin-c4-admission-contract' \
  'lake exe http-server-leanin-d1-drain-contract' \
  'lake exe http-server-leanin-server-pinned-recv-contract' \
  'lake exe http-server-leanin-h2-pinned-recv-contract'; do
  line_no="$(block_line_no "$cmd")"
  if [ -z "$line_no" ]; then
    printf 'FAIL dispatch-contract: missing existing dispatch command %s\n' "$cmd" >&2
    fail=1
    group_fail=1
  elif [ "$line_no" -le "$prev_line" ]; then
    printf 'FAIL dispatch-contract: existing dispatch command out of order: %s\n' "$cmd" >&2
    fail=1
    group_fail=1
  else
    prev_line="$line_no"
  fi
done
d1_line="$(block_line_no 'lake exe http-server-leanin-d1-drain-contract')"
server_line="$(block_line_no 'lake exe http-server-leanin-server-pinned-recv-contract')"
h2_line="$(block_line_no 'lake exe http-server-leanin-h2-pinned-recv-contract')"
new_build_line="$(block_line_no "$new_dispatch_build")"
new_run_line="$(block_line_no "$new_dispatch_run")"
if [ -z "$d1_line" ] || [ -z "$server_line" ] || [ -z "$new_build_line" ] || [ -z "$new_run_line" ]; then
  printf 'FAIL dispatch-contract: cannot verify mailbox-lanehandoff command placement\n' >&2
  fail=1
  group_fail=1
elif [ "$new_build_line" -le "$d1_line" ] || [ "$new_run_line" -le "$new_build_line" ] || [ "$new_run_line" -ge "$server_line" ]; then
  printf 'FAIL dispatch-contract: mailbox-lanehandoff lines not inserted after d1 and before server-pinned-recv\n' >&2
  fail=1
  group_fail=1
fi
last_exe_line="$(printf '%s\n' "$dispatch_block" | grep -nF -- 'lake exe ' | tail -n 1 | cut -d: -f1)"
if [ -z "$h2_line" ] || [ "$last_exe_line" != "$h2_line" ]; then
  printf 'FAIL dispatch-contract: h2-pinned-recv is not the last dispatch command\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS dispatch-contract: dispatch mailbox-lanehandoff contract entry and command present\n'
fi

# --- Whole-document guards ---
group_fail=0
if grep -qE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b' "$doc"; then
  printf 'FAIL guards-lh: forbidden process or plan vocabulary\n' >&2
  fail=1
  group_fail=1
fi
if grep -qF -- '/home/maren' "$doc"; then
  printf 'FAIL guards-lh: machine-local /home/maren path\n' >&2
  fail=1
  group_fail=1
fi
if grep -qF -- 'dag-v023' "$doc"; then
  printf 'FAIL guards-lh: workflow dag-v023 path\n' >&2
  fail=1
  group_fail=1
fi
if grep -qF -- 'scratch/' "$doc"; then
  printf 'FAIL guards-lh: scratch path\n' >&2
  fail=1
  group_fail=1
fi
if grep -qF -e '\u2014' -e '\u2192' "$doc"; then
  printf 'FAIL guards-lh: escape artifact in document\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-lh: no forbidden vocabulary, local paths, or escape artifacts\n'
fi

exit "$fail"

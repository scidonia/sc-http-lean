#!/usr/bin/env bash
# shellcheck disable=SC2016
# shellcheck disable=SC2329
# Contract: AGENTS.md's check inventory lists the benchmark surface's advisory
# checks without removing any existing entry.
#
# Actor: a reader of AGENTS.md's check inventory.
# Boundary: the document's bytes — the inventory's entries, the advisory
# statement, and the section anchors. Nothing else is reached.
# Outcome: each of the twenty-seven benchmark contract commands (including the h1
# decomposition shape command, the WebSocket shape command, the WebSocket client
# shape command, the focused
# scaling shape command, the paired HTTP/2 serving shape command, the gated
# HTTP/2 callgrind shape command, the anchor workload contract, the focused
# client performance harness shape command, the inline HTTP/2 connection
# overhead shape command, the client facade performance investigation shape
# command, the client scaling and cluster anchors shape command, the client
# fast-path paired harness shape command, the route-matrix shape command, the
# streaming proxy fixture shape command, the H3 client documentation and benchmark
# shape command, the HTTP/3 end-to-end client benchmark shape command, and the
# inventory shape command)
# appears
# exactly once; the focused scaling shape command appears exactly once in the
# document and in the advisory block; the paired HTTP/2 serving and gated
# HTTP/2 callgrind shape commands appear exactly once in the document and in
# the advisory block; both paired shape contract commands (paired-serving-shape.sh
# and paired-dispatcher-shape.sh) appear exactly once in the document and in
# the advisory block; the advisory (non-gating) statement and the
# PERFORMANCE.md pointer are present; the advisory block carries the WebSocket
# shape entry (including the 32 declared arms, the new meta keys, the
# `wsbench concurrent` lines and bindings, the new options and defaults, and
# both pinned and ordinary connection tasks lane-bound), the serving-modes
# ws-serve coverage statement, and the two paired driver shape bullets; the
# anchor workload contract advisory bullet (workload modes, loopback/FIFO/PORT,
# Node and hyper client anchors, keyed cperf-client row, stdin-EOF hold and
# exit 0, parser controls and help/refusals, measured values never asserted,
# and the unchanged fixed-body anchor server contract and Node server); the
# focused client performance harness advisory bullet (script path, builds,
# templates and cleanup, 13 arms, 8 workloads, fresh anchor-hyper peer and
# max-streams 8, 40-key meta, 28/30-key cperf and suffix, 29-key headroom rows
# with source_arm, raw 21/23-key rows, metadata.txt, alternating order,
# CPU/load/pinning, subsets/help/dry-run/cleanup/controls, the pending
# reference baseline and production 1024-frame/96 KiB prefix finding, the
# historical client-facade smoke preservation, the dry-run and shape contract
# commands, and the docs pointer); the client facade performance investigation
# advisory bullet (script path, profile/timing/compare modes, the two owned
# driver templates, the callgrind summarizer, fixed-order cinv row families,
# interpreted lake env lean --run versus native compiled --native execution
# with execution=interpreted|native metadata, shape-only output with measured
# values never asserted, the report section pointer, the advisory non-gating
# statement, and the shape contract command); the client scaling and cluster
# anchors advisory bullet (script path, direct LeanIn driver with per-lane
# offered-concurrency distribution, native scratch cache under untracked
# bench/results/client-scaling/native-build/leanin/ with provenance, binary,
# reuse and --no-build refusals, Node cluster wrapper, hyper single/multi
# runtime parity, fixed-order cscale-meta/cscale/cscale-child 53/46/24-key
# rows, declared versus observed connection distribution, delegated
# std-standalone timing and C1 backpressure rows, option/validation and cache
# refusals, issue #211 duplex refusal/stable-arm rules, raw campaign rows,
# bounded dry-run/cleanup shape with measured values never asserted, docs
# pointer under **Client scaling and cluster anchors (LeanIn v0.26.1)** and
# pending reference-instance selection, the advisory statement, and the exact
# shape contract command); the
# dispatch and outbound mailbox behavior
# paragraphs, the outbound mailbox contract entry/command, the dispatch
# mailbox-lanehandoff contract command and description, the focused scaling
# driver advisory bullet (fixed seventeen arms, queued buffered, pinned
# buffered, single-acceptor queued, and single-acceptor pinned streaming
# route/axis/count mappings, defaults, metadata, dry-run overrides, bounded
# shape-only assertions, and preserved historical matrix), the serving-modes
# and H2 serving shape updates, the `serveSharedGroup`,
# `servePinnedBufferedGroup`, `serveSingleQueuedBuffered` and
# `serveSinglePinnedStreaming` routes and package check entries, the
# `http-server-leanin-h2-inline-fastpath-contract` route-contract inventory and
# commands (its HTTP/2 route-contract build and timeout-exe lines in order, the
# package build entry, the route-contract count, and the
# `h2-inline-fastpath-contract` description facts), and the inventory's
# existing anchors (the Checks heading, the Dependencies heading, and the last
# pre-existing check command) are intact; the advisory block carries the
# inventory shape bullet, its scope facts, and its command exactly once; and
# the document carries no process or plan vocabulary, local paths, escape
# artifacts, or follow-on item names. The advisory block also carries the
# streaming proxy fixture shape entry (fixture/check/shape scope, four cells,
# no library proxy route/policy/config, H1 request streaming/limits, H2 bodyful
# deterministic finite 502/bodyless control, H2 request-body streaming/duplex
# unsupported, output shape only, measured values never asserted, command once);
# AGENTS Checks carries the fixture check command once; AGENTS/README/PERFORMANCE
# carry the approved fixture/sink sentences.
# The inventory also requires the final v0.26.0 verification pointers in
# AGENTS.md, README.md, and the package READMEs, and guards those documents
# against stale current-prose phrases and the transport-std benchmark passage,
# with same-run affirmative and negative detector controls.
# Run from the repository root; an optional first argument names an alternative
# document.
set -u

fail=0
doc="${1:-AGENTS.md}"

if ! [ -f "$doc" ]; then
  printf 'FAIL doc: %s does not exist\n' "$doc" >&2
  exit 1
fi

# --- Same-run affirmative controls for absence detectors ---
control_tmp="$(mktemp -d)"
cleanup_control_tmp() {
  rm -rf -- "$control_tmp"
}
trap cleanup_control_tmp EXIT
control_clean="$control_tmp/clean.md"
cp -- "$doc" "$control_clean"
control_fail=0

extract_block() {
  sed -n '/^The benchmark surface has its own advisory/,/^## Dependencies$/{/^## Dependencies$/d;p}' "$1"
}
guard_block_process_vocab() {
  local path="$1"
  if grep -qF 'The benchmark surface has its own advisory' "$path"; then
    extract_block "$path" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal)\b'
  else
    return 1
  fi
}
guard_outbound_misses_lanehandoff() {
  local path="$1" para
  para="$(awk '
    /^- `TransportLeanin\.H2\.Outbound` keeps its private `CommandMailbox`/ {on=1; print; next}
    on && /^- / {exit}
    on {print}
  ' "$path")"
  if [ -z "$para" ]; then
    return 0
  fi
  ! printf '%s' "$para" | grep -qF -- 'LeanIn.Runtime.LaneHandoff.Mpsc'
}
guard_standalone_command_old_dynlib() {
  local path="$1" contract="$2" block_text
  block_text="$(awk -v p="$contract" '
    /^[[:space:]]*```bash[[:space:]]*$/ {inblock=1; buf=""; next}
    inblock && /^[[:space:]]*```[[:space:]]*$/ {
      if (index(buf, p) > 0) print buf
      inblock=0; buf=""; next
    }
    inblock {buf=buf $0 "\n"}
  ' "$path")"
  printf '%s\n' "$block_text" | grep -qE 'liblane_handoff|libsync_core\.so|libnetuv\.so|libpinned_cell\.so'
}
guard_active_commands_old_dynlib() {
  local path="$1"
  awk '
    /^[[:space:]]*```bash[[:space:]]*$/ {inblock=1; next}
    inblock && /^[[:space:]]*```[[:space:]]*$/ {inblock=0; next}
    inblock {print}
  ' "$path" | grep -qE 'liblane_handoff|libsync_core\.so|libnetuv\.so|libpinned_cell\.so'
}
guard_invocations_bad_loader() {
  local path="$1"
  awk -v doc="$path" '
    function flat(s) {
      gsub(/[[:space:]]+/, " ", s)
      sub(/^ /, "", s)
      sub(/ $/, "", s)
      return s
    }
    function single_quote_count(s,   i, c, n) {
      n = 0
      for (i = 1; i <= length(s); i++) {
        c = substr(s, i, 1)
        if (c == sprintf("%c", 39)) n++
      }
      return n
    }
    function emit(inv,   flags, pkg, suite, tmp) {
      if (inv == "") return
      tmp = inv
      flags = gsub(/--load-dynlib/, "&", tmp)
      if (flags == 0) return
      tmp = inv
      pkg = gsub(/--load-dynlib=\.lake\/packages\/leanin\/\.lake\/build\/lib\/libleanin_LeanIn\.so/, "&", tmp)
      tmp = inv
      suite = gsub(/--load-dynlib=\.\.\/\.\.\/packages\/transport-leanin\/\.lake\/packages\/leanin\/\.lake\/build\/lib\/libleanin_LeanIn\.so/, "&", tmp)
      if (flags != 1 || pkg + suite != 1) {
        print doc "\t" flags "\t" (pkg + suite) "\t" flat(inv)
      }
    }
    /^[[:space:]]*```bash[[:space:]]*$/ {
      if (inblock && inv != "") emit(inv)
      inblock = 1; inv = ""; qopen = 0; next
    }
    /^[[:space:]]*```[[:space:]]*$/ {
      if (inblock) {
        if (inv != "") emit(inv)
        inblock = 0; inv = ""; qopen = 0; next
      }
    }
    !inblock { next }
    {
      line = $0
      if (inv == "") {
        if (line ~ /^[[:space:]]*$/) next
        inv = line
      } else {
        inv = inv "\n" line
      }
      if (single_quote_count(line) % 2 == 1) qopen = !qopen
      trimmed = line
      sub(/[[:space:]]+$/, "", trimmed)
      cont = (trimmed ~ /\\$/)
      if (!qopen && !cont) {
        emit(inv)
        inv = ""
      }
    }
    END {
      if (inblock && inv != "") emit(inv)
    }
  ' "$path"
}
guard_command_blocks_bad_loader() {
  local path="$1"
  [ -n "$(guard_invocations_bad_loader "$path")" ]
}
guard_active_doc_old_dynlib() {
  grep -qE 'liblane_handoff|libsync_core\.so|libnetuv\.so|libpinned_cell\.so' "$1"
}
report_active_doc_old_dynlib() {
  local label="$1" path="$2" matches
  matches="$(grep -nE 'liblane_handoff|libsync_core\.so|libnetuv\.so|libpinned_cell\.so' "$path" || true)"
  if [ -z "$matches" ]; then
    return 1
  fi
  printf 'FAIL active-doc-loader: %s: old LeanIn dynlib name present:\n%s\n' "$label" "$matches" >&2
  return 0
}
report_active_doc_loader_bad() {
  local label="$1" path="$2" out line flags exact inv
  out="$(guard_invocations_bad_loader "$path")"
  if [ -z "$out" ]; then
    return 1
  fi
  while IFS=$'\t' read -r line flags exact inv; do
    printf 'FAIL active-doc-loader: %s: offending invocation (%s --load-dynlib flags, %s accepted exact literals): %s\n' \
      "$label" "$flags" "$exact" "$inv" >&2
  done <<<"$out"
  return 0
}
guard_forbidden_vocab() {
  # The upstream LeanIn issue label "(#232 S2)" and the telemetry contract row prefixes
  # "CP-S1"/"CP-S2" are repository facts, not plan ids. Strip only those exact tokens before
  # scanning so other tokens on the same line stay checked.
  sed -E 's/\(#232 S2\)/(#232)/g; s/CP-S[12](-[A-Za-z0-9-]+)?/CP/g' "$1" |
    grep -qE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
guard_local_home_path() {
  grep -qF -- '/home/maren' "$1"
}
guard_dag_v023_path() {
  grep -qF -- 'dag-v023' "$1"
}
guard_scratch_path() {
  grep -qF -- 'scratch/' "$1"
}
guard_escape_artifacts() {
  grep -qF -e '\u2014' -e '\u2192' "$1"
}
guard_follow_on_item_names() {
  grep -qE '\bB[345]\b|#19[234]' "$1"
}

check_absence_control() {
  local name="$1" detector="$2" dirty="$3" clean="$4" ok=1
  shift 4
  if ! "$detector" "$dirty" "$@"; then
    printf 'FAIL self-control: %s detector did not reject dirty text\n' "$name" >&2
    ok=0
  fi
  if "$detector" "$clean" "$@"; then
    printf 'FAIL self-control: %s detector rejected clean text\n' "$name" >&2
    ok=0
  fi
  if [ "$ok" -eq 0 ]; then
    control_fail=1
    return 0
  fi
  printf 'PASS self-control: %s detector rejects dirty and accepts clean\n' "$name"
}

cp -- "$control_clean" "$control_tmp/dirty-process-vocab.md"
printf '\nplanner\n' >>"$control_tmp/dirty-process-vocab.md"
check_absence_control forbidden-process-vocabulary guard_forbidden_vocab "$control_tmp/dirty-process-vocab.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-plan-vocab.md"
printf '\nW13\n' >>"$control_tmp/dirty-plan-vocab.md"
check_absence_control forbidden-plan-vocabulary guard_forbidden_vocab "$control_tmp/dirty-plan-vocab.md" "$control_clean"

printf 'planner (#232 S2) remains deferred.\n' >"$control_tmp/dirty-exempt-line.md"
printf '(#232 S2) remains deferred.\n' >"$control_tmp/clean-exempt-line.md"
check_absence_control upstream-label-exemption guard_forbidden_vocab "$control_tmp/dirty-exempt-line.md" "$control_tmp/clean-exempt-line.md"

awk '/^## Dependencies$/{print "planner"; print; next} {print}' "$control_clean" >"$control_tmp/dirty-block-vocab.md"
check_absence_control appended-block-vocabulary guard_block_process_vocab "$control_tmp/dirty-block-vocab.md" "$control_clean"

awk '
  /^- `TransportLeanin\.H2\.Outbound` keeps its private `CommandMailbox`/ {on=1}
  on && /^- / && !/^- `TransportLeanin\.H2\.Outbound` keeps its private `CommandMailbox`/ {on=0}
  { if (on) gsub(/LeanIn\.Runtime\.LaneHandoff\.Mpsc/, "queue"); print }
' "$control_clean" >"$control_tmp/dirty-outbound-para.md"
check_absence_control outbound-paragraph-presence guard_outbound_misses_lanehandoff "$control_tmp/dirty-outbound-para.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-standalone.md"
{
  printf '\n```bash\n'
  printf 'echo OwnerAffinityContract.lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so\n'
  printf '```\n'
} >>"$control_tmp/dirty-standalone.md"
{
  printf '```bash\n'
  printf 'echo OwnerAffinityContract.lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so\n'
  printf '```\n'
} >"$control_tmp/clean-standalone.md"
check_absence_control standalone-command-old-dynlib guard_standalone_command_old_dynlib "$control_tmp/dirty-standalone.md" "$control_tmp/clean-standalone.md" 'OwnerAffinityContract.lean'

printf '%s\n' '```bash' 'lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so --run Check.lean' '```' >"$control_tmp/dirty-active-old-dynlib.md"
printf '%s\n' '```bash' 'lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run Check.lean' '```' >"$control_tmp/clean-active-loader.md"
check_absence_control active-command-old-dynlib guard_active_commands_old_dynlib "$control_tmp/dirty-active-old-dynlib.md" "$control_tmp/clean-active-loader.md"

printf '%s\n' '```bash' 'lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so --run Check.lean' '```' >"$control_tmp/dirty-active-multiple-loader.md"
check_absence_control active-command-single-loader guard_command_blocks_bad_loader "$control_tmp/dirty-active-multiple-loader.md" "$control_tmp/clean-active-loader.md"

printf '%s\n' '```bash' 'lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/sub/libleanin_LeanIn.so --run Check.lean' '```' >"$control_tmp/dirty-active-wrong-path-loader.md"
check_absence_control active-command-exact-loader guard_command_blocks_bad_loader "$control_tmp/dirty-active-wrong-path-loader.md" "$control_tmp/clean-active-loader.md"

printf '%s\n' '```bash' 'cd tests/suite && lake env lean --load-dynlib=../../packages/transport-leanin/.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run ../../packages/transport-std/check/ProtocolNegotiationContract.lean' '```' >"$control_tmp/clean-active-relative-loader.md"
check_absence_control active-command-relative-loader guard_command_blocks_bad_loader "$control_tmp/dirty-active-wrong-path-loader.md" "$control_tmp/clean-active-relative-loader.md"

cat >"$control_tmp/clean-package-loader-invocation.md" <<'EOF'
```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake env lean \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
    --run check/ClientVerificationContract.lean'
```
EOF
check_absence_control active-doc-clean-package-loader guard_command_blocks_bad_loader "$control_tmp/dirty-active-wrong-path-loader.md" "$control_tmp/clean-package-loader-invocation.md"

cat >"$control_tmp/clean-suite-loader-invocation.md" <<'EOF'
```bash
nix develop "path:$PWD" -c bash -c 'cd tests/suite && lake env lean --load-dynlib=../../packages/transport-leanin/.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run ../../packages/transport-std/check/ProtocolNegotiationContract.lean'
```
EOF
check_absence_control active-doc-clean-suite-loader guard_command_blocks_bad_loader "$control_tmp/dirty-active-wrong-path-loader.md" "$control_tmp/clean-suite-loader-invocation.md"

cat >"$control_tmp/clean-multi-loader-invocation.md" <<'EOF'
```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake env lean \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
    --run check/ContractOne.lean'

nix develop "path:$PWD" -c bash -c 'cd tests/suite && lake env lean --load-dynlib=../../packages/transport-leanin/.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run ../../packages/transport-std/check/ProtocolNegotiationContract.lean'
```
EOF
check_absence_control active-doc-clean-multi-loader guard_command_blocks_bad_loader "$control_tmp/dirty-active-wrong-path-loader.md" "$control_tmp/clean-multi-loader-invocation.md"

cat >"$control_tmp/dirty-old-dynlib-invocation.md" <<'EOF'
```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake env lean \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
    --run check/ClientVerificationContract.lean'
```
EOF
check_absence_control active-doc-old-dynlib guard_active_doc_old_dynlib "$control_tmp/dirty-old-dynlib-invocation.md" "$control_tmp/clean-package-loader-invocation.md"
check_absence_control active-doc-loader-old-dynlib guard_command_blocks_bad_loader "$control_tmp/dirty-old-dynlib-invocation.md" "$control_tmp/clean-package-loader-invocation.md"

printf '%s\n' '```bash' 'lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run Check.lean' '```' >"$control_tmp/dirty-multiple-flags-loader.md"
check_absence_control active-doc-dirty-multiple-flags guard_command_blocks_bad_loader "$control_tmp/dirty-multiple-flags-loader.md" "$control_tmp/clean-package-loader-invocation.md"

check_absence_control active-doc-dirty-wrong-path guard_command_blocks_bad_loader "$control_tmp/dirty-active-wrong-path-loader.md" "$control_tmp/clean-package-loader-invocation.md"

cat >"$control_tmp/dirty-mixed-multi-loader-invocation.md" <<'EOF'
```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake env lean \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
    --run check/ContractOne.lean'

nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake env lean \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/sub/libleanin_LeanIn.so \
    --run check/ContractTwo.lean'
```
EOF
check_absence_control active-doc-dirty-mixed-multi-loader guard_command_blocks_bad_loader "$control_tmp/dirty-mixed-multi-loader-invocation.md" "$control_tmp/clean-multi-loader-invocation.md"

cp -- "$control_clean" "$control_tmp/dirty-local-path.md"
printf '\n/home/maren/example\n' >>"$control_tmp/dirty-local-path.md"
check_absence_control local-machine-path guard_local_home_path "$control_tmp/dirty-local-path.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-dag-path.md"
printf '\ndag-v023\n' >>"$control_tmp/dirty-dag-path.md"
check_absence_control dag-v023-path guard_dag_v023_path "$control_tmp/dirty-dag-path.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-scratch-path.md"
printf '\nscratch/example\n' >>"$control_tmp/dirty-scratch-path.md"
check_absence_control scratch-path guard_scratch_path "$control_tmp/dirty-scratch-path.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-escape-u2014.md"
printf '%s\n' '\u2014' >>"$control_tmp/dirty-escape-u2014.md"
check_absence_control escape-artifact-u2014 guard_escape_artifacts "$control_tmp/dirty-escape-u2014.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-escape-u2192.md"
printf '%s\n' '\u2192' >>"$control_tmp/dirty-escape-u2192.md"
check_absence_control escape-artifact-u2192 guard_escape_artifacts "$control_tmp/dirty-escape-u2192.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-follow-on-item.md"
printf '\nB3\n' >>"$control_tmp/dirty-follow-on-item.md"
check_absence_control follow-on-item-name guard_follow_on_item_names "$control_tmp/dirty-follow-on-item.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-follow-on-issue.md"
printf '\n#193\n' >>"$control_tmp/dirty-follow-on-issue.md"
check_absence_control follow-on-issue-ref guard_follow_on_item_names "$control_tmp/dirty-follow-on-issue.md" "$control_clean"

if [ "$control_fail" -ne 0 ]; then
  printf 'FAIL self-control: absence detector control failed\n' >&2
  exit 1
fi
rm -rf -- "$control_tmp"
trap - EXIT

for cmd in \
  bench/contracts/devshell-toolchains.sh \
  bench/contracts/microbench-structure.sh \
  bench/contracts/serving-modes.sh \
  bench/contracts/serving-matrix-shape.sh \
  bench/contracts/matched-worker-matrix-shape.sh \
  bench/contracts/decomp-shape.sh \
  bench/contracts/anchor-servers.sh \
  bench/contracts/dispatcher-shape.sh \
  bench/contracts/performance-doc-shape.sh \
  bench/contracts/paired-h2-serve-4-shape.sh \
  bench/contracts/h1-decomp-shape.sh \
  bench/contracts/websocket-shape.sh \
  bench/contracts/websocket-client-shape.sh \
  bench/contracts/shared-scaling-shape.sh \
  bench/contracts/paired-h2-serving-shape.sh \
  bench/contracts/h2-callgrind-shape.sh \
  bench/contracts/anchor-workloads.sh \
  bench/contracts/client-perf-shape.sh \
  bench/contracts/h2-inline-overhead.sh \
  bench/contracts/client-investigation-shape.sh \
  'nix develop "path:$PWD" -c bash bench/contracts/client-scaling-shape.sh' \
  bench/contracts/client-fastpath-shape.sh \
  bench/contracts/route-matrix-shape.sh \
  'nix develop "path:$PWD" -c bash bench/contracts/proxy-streaming-shape.sh' \
  bench/contracts/h3-client-shape.sh \
  bench/contracts/h3-client-bench-shape.sh \
  bench/contracts/agents-inventory.sh; do
  n="$(grep -cF "$cmd" "$doc")"
  if [ "$n" -ne 1 ]; then
    printf 'FAIL inventory: %s appears %d times, expected exactly 1\n' "$cmd" "$n" >&2
    fail=1
  fi
done
block="$(extract_block "$doc")"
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
# shellcheck disable=SC2016
ws_client_block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/websocket-client-shape.sh' || true)"
if [ "${ws_client_block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: websocket-client-shape contract command appears %d times in the appended advisory block, expected exactly 1\n' "${ws_client_block_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
ws_client_doc_command_count="$(grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/websocket-client-shape.sh' "$doc" || true)"
if [ "${ws_client_doc_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: websocket-client-shape contract command appears %d times in the document, expected exactly 1\n' "${ws_client_doc_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
proxy_streaming_block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/proxy-streaming-shape.sh' || true)"
if [ "${proxy_streaming_block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: proxy-streaming-shape contract command appears %d times in the appended advisory block, expected exactly 1\n' "${proxy_streaming_block_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
proxy_streaming_doc_command_count="$(grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/proxy-streaming-shape.sh' "$doc" || true)"
if [ "${proxy_streaming_doc_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: proxy-streaming-shape contract command appears %d times in the document, expected exactly 1\n' "${proxy_streaming_doc_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
shared_scaling_block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/shared-scaling-shape.sh' || true)"
if [ "${shared_scaling_block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: shared-scaling-shape contract command appears %d times in the appended advisory block, expected exactly 1\n' "${shared_scaling_block_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
shared_scaling_doc_command_count="$(grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/shared-scaling-shape.sh' "$doc" || true)"
if [ "${shared_scaling_doc_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: shared-scaling-shape contract command appears %d times in the document, expected exactly 1\n' "${shared_scaling_doc_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
paired_h2_block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/paired-h2-serving-shape.sh' || true)"
if [ "${paired_h2_block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: paired-h2-serving-shape contract command appears %d times in the appended advisory block, expected exactly 1\n' "${paired_h2_block_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
paired_h2_doc_command_count="$(grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/paired-h2-serving-shape.sh' "$doc" || true)"
if [ "${paired_h2_doc_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: paired-h2-serving-shape contract command appears %d times in the document, expected exactly 1\n' "${paired_h2_doc_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
h2_callgrind_block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/h2-callgrind-shape.sh' || true)"
if [ "${h2_callgrind_block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: h2-callgrind-shape contract command appears %d times in the appended advisory block, expected exactly 1\n' "${h2_callgrind_block_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
h2_callgrind_doc_command_count="$(grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/h2-callgrind-shape.sh' "$doc" || true)"
if [ "${h2_callgrind_doc_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: h2-callgrind-shape contract command appears %d times in the document, expected exactly 1\n' "${h2_callgrind_doc_command_count:-0}" >&2
  fail=1
fi
for cmd in \
  bench/contracts/anchor-workloads.sh \
  bench/contracts/client-perf-shape.sh \
  bench/contracts/client-investigation-shape.sh; do
  bn="$(printf '%s\n' "$block" | grep -cF -- "$cmd" || true)"
  if [ "${bn:-0}" -ne 1 ]; then
    printf 'FAIL inventory: %s appears %d times in the appended advisory block, expected exactly 1\n' "$cmd" "${bn:-0}" >&2
    fail=1
  fi
done
# shellcheck disable=SC2016
h2_inline_overhead_block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/h2-inline-overhead.sh' || true)"
if [ "${h2_inline_overhead_block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: h2-inline-overhead contract command appears %d times in the appended advisory block, expected exactly 1\n' "${h2_inline_overhead_block_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
h2_inline_overhead_doc_command_count="$(grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/h2-inline-overhead.sh' "$doc" || true)"
if [ "${h2_inline_overhead_doc_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: h2-inline-overhead contract command appears %d times in the document, expected exactly 1\n' "${h2_inline_overhead_doc_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
client_investigation_doc_command_count="$(grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/client-investigation-shape.sh' "$doc" || true)"
if [ "${client_investigation_doc_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: client-investigation-shape contract command appears %d times in the document, expected exactly 1\n' "${client_investigation_doc_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
client_investigation_block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/client-investigation-shape.sh' || true)"
if [ "${client_investigation_block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: client-investigation-shape contract command appears %d times in the appended advisory block, expected exactly 1\n' "${client_investigation_block_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
client_scaling_doc_command_count="$(grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/client-scaling-shape.sh' "$doc" || true)"
if [ "${client_scaling_doc_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: client-scaling-shape contract command appears %d times in the document, expected exactly 1\n' "${client_scaling_doc_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
client_scaling_block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/client-scaling-shape.sh' || true)"
if [ "${client_scaling_block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: client-scaling-shape contract command appears %d times in the appended advisory block, expected exactly 1\n' "${client_scaling_block_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
h3_shape_block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/h3-client-shape.sh' || true)"
if [ "${h3_shape_block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: h3-client-shape contract command appears %d times in the appended advisory block, expected exactly 1\n' "${h3_shape_block_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
h3_bench_shape_block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/h3-client-bench-shape.sh' || true)"
if [ "${h3_bench_shape_block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: h3-client-bench-shape contract command appears %d times in the appended advisory block, expected exactly 1\n' "${h3_bench_shape_block_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
h3_bench_shape_doc_command_count="$(grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/h3-client-bench-shape.sh' "$doc" || true)"
if [ "${h3_bench_shape_doc_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: h3-client-bench-shape contract command appears %d times in the document, expected exactly 1\n' "${h3_bench_shape_doc_command_count:-0}" >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS inventory: all twenty-seven bench contract commands listed exactly once\n'
fi

route_matrix_block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/route-matrix-shape.sh' || true)"
if [ "${route_matrix_block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: route-matrix-shape contract command appears %d times in the appended advisory block, expected exactly 1\n' "${route_matrix_block_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
route_matrix_doc_command_count="$(grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/route-matrix-shape.sh' "$doc" || true)"
if [ "${route_matrix_doc_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: route-matrix-shape contract command appears %d times in the document, expected exactly 1\n' "${route_matrix_doc_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
matched_worker_block_command_count="$(printf '%s\n' "$block" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/matched-worker-matrix-shape.sh' || true)"
if [ "${matched_worker_block_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: matched-worker-matrix-shape contract command appears %d times in the appended advisory block, expected exactly 1\n' "${matched_worker_block_command_count:-0}" >&2
  fail=1
fi
# shellcheck disable=SC2016
matched_worker_doc_command_count="$(grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/matched-worker-matrix-shape.sh' "$doc" || true)"
if [ "${matched_worker_doc_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: matched-worker-matrix-shape contract command appears %d times in the document, expected exactly 1\n' "${matched_worker_doc_command_count:-0}" >&2
  fail=1
fi

# --- Route-matrix shape advisory bullet facts ---
group_fail=0
route_matrix_block_flat="$(printf '%s\n' "$block" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
require_route_matrix_block_fact() {
  if ! printf '%s' "$route_matrix_block_flat" | grep -qF -- "$2"; then
    printf 'FAIL route-matrix-advisory: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_route_matrix_block_fact bullet '- Route matrix shape:'
require_route_matrix_block_fact glossary 'route-matrix glossary'
require_route_matrix_block_fact route-matrix 'canonical route matrix'
require_route_matrix_block_fact counts 'count conventions'
require_route_matrix_block_fact mapping 'old-to-new mapping'
require_route_matrix_block_fact compat 'compatibility and deprecation'
require_route_matrix_block_fact leanin 'LeanIn upstream mapping'
require_route_matrix_block_fact upstream-decision 'upstream-issue decision'
require_route_matrix_block_fact history-policy 'historical-name annotation policy'
require_route_matrix_block_fact doc-pointers 'doc inventory pointers'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS route-matrix-advisory: route-matrix shape bullet and scope facts present\n'
fi

require_block_fact() {
  if ! printf '%s\n' "$block" | grep -qF -- "$2"; then
    printf 'FAIL ws-advisory: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_block_fact ws-bullet '- WebSocket shape: asserts the WebSocket bench driver builds and runs'
require_block_fact ws-ws-serve '`bench-serving --mode h1-carrier-group-pinned-streaming-upgrade`'
require_block_fact ws-ceiling-peer '`bench/scripts/ws-ceiling-peer.c`'
require_block_fact ws-meta '`wsbench-meta`'
require_block_fact ws-validation '`wsbench validation <arm>=ok`'
require_block_fact ws-shape-only 'while asserting output shape only and never'
require_block_fact ws-executable '`bench-websocket`'
require_block_fact ws-driver '`bench/scripts/run-websocket-bench.sh`'
require_block_fact ws-serve-coverage 'the `h1-carrier-group-pinned-streaming-upgrade` upgrade mode is covered by the WebSocket shape contract'
require_block_fact ws-arms 'covers 32 declared arms (22 existing plus 10 concurrent), the wrapper and driver options'
require_block_fact ws-meta-connections 'the keyed `wsbench-meta` lines with required keys once (including `connections`, `in_flight`,'
require_block_fact ws-meta-concurrent '`workers`, and `concurrent_construction`), one `wsbench validation <arm>=ok` line per declared'
require_block_fact ws-measured-concurrent 'arm, and the measured upgrade, echo, concurrent, socket, and ceiling lines in declared arm'
require_block_fact ws-concurrent-lines 'order across rounds with their `peer` bindings (including the `wsbench concurrent` lines with'
require_block_fact ws-concurrent-bindings 'their `size`, `connections`, `in_flight`, `messages`, and `peer` bindings), while asserting output shape only and never'
require_block_fact ws-options '`--connections`, `--in-flight`, and `--workers` (each defaulting to `4`), both pinned and ordinary connection tasks'
require_block_fact ws-lane-bound 'bound to their starting carrier lane, `bench-websocket`, `bench/scripts/run-websocket-bench.sh`, and the `h1-carrier-group-pinned-streaming-upgrade`'
require_block_fact ws-client-bullet '- WebSocket client shape: asserts the WebSocket client shape contract runs'
require_block_fact ws-client-runner '`bench/scripts/run-websocket-client-bench.sh`'
require_block_fact ws-client-fixture '`bench/scripts/websocket-client-fixture.lean`'
require_block_fact ws-client-peer '`packages/websocket-leanin/check/fixtures/nats-shape-peer.c`'
require_block_fact ws-client-loopback 'loopback `127.0.0.1` with `--out` writing a byte-identical `websocket-client.log`'
require_block_fact ws-client-rows 'the six declared `wsclient-bench scenario=...` rows'
require_block_fact ws-client-summary '`wsclient-bench summary scenarios=6 ok=6 fail=0` row, asserting output shape only and never measured values'
require_block_fact proxy-streaming-bullet '- Streaming proxy fixture shape: asserts'
require_block_fact proxy-streaming-check '`tests/proxy/ProxyStreamingFixtureCheck.lean`'
require_block_fact proxy-streaming-runner '`bench/scripts/run-proxy-streaming.sh`'
require_block_fact proxy-streaming-upstream '`bench/scripts/proxy-upstream.mjs`'
require_block_fact proxy-streaming-shape '`bench/contracts/proxy-streaming-shape.sh`'
require_block_fact proxy-streaming-cell-h1h1 '`h1_to_h1`'
require_block_fact proxy-streaming-cell-h1h2 '`h1_to_h2`'
require_block_fact proxy-streaming-cell-h2h1 '`h2_to_h1`'
require_block_fact proxy-streaming-cell-h2h2 '`h2_to_h2`'
require_block_fact proxy-streaming-no-library-route 'no library proxy route, policy, or configuration'
require_block_fact proxy-streaming-h1-request 'H1 request streaming/'
require_block_fact proxy-streaming-h2-bodyful 'H2 bodyful deterministic finite 502'
require_block_fact proxy-streaming-bodyless-control 'bodyless control'
require_block_fact proxy-streaming-h2-unsupported 'H2 request-body streaming/duplex as unsupported'
require_block_fact proxy-streaming-parser-controls 'parser self-controls'
require_block_fact proxy-streaming-bounded-runner 'bounded 180s runner'
require_block_fact proxy-streaming-stdout-out-identity 'stdout/`--out` identity'
require_block_fact proxy-streaming-output-shape 'output shape only with measured values never asserted'
require_block_fact proxy-streaming-command 'nix develop "path:$PWD" -c bash bench/contracts/proxy-streaming-shape.sh'
require_block_fact h3bench-bullet '- HTTP/3 end-to-end client benchmark shape:'
require_block_fact h3bench-runner '`bench/scripts/run-h3-client-bench.sh`'
require_block_fact h3bench-executable '`transport-quic-bench`'
require_block_fact h3bench-rows '`h3bench-meta`'
require_block_fact h3bench-peer '`h3bench-peer`'
require_block_fact h3bench-grammar 'keyed `h3bench` row grammar'
require_block_fact h3bench-loopback 'loopback'
require_block_fact h3bench-no-values 'never asserting measured values'
require_block_fact h3bench-command 'nix develop "path:$PWD" -c bash bench/contracts/h3-client-bench-shape.sh'
if [ "$fail" -eq 0 ]; then
  printf 'PASS ws-advisory: WebSocket advisory bullet and serving-modes coverage present\n'
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS proxy-streaming-advisory: streaming proxy fixture shape bullet, four-cell and shape-contract facts, and command present\n'
fi
proxy_streaming_fixture_cmd="nix develop \"path:\$PWD\" -c bash -c 'cd tests/proxy && lake build proxy-streaming-fixture-check && timeout --kill-after=1s 180s lake exe proxy-streaming-fixture-check'"
proxy_streaming_fixture_doc_command_count="$(grep -cF -- "$proxy_streaming_fixture_cmd" "$doc" || true)"
if [ "${proxy_streaming_fixture_doc_command_count:-0}" -ne 1 ]; then
  printf 'FAIL inventory: streaming proxy fixture check command appears %d times in the document, expected exactly 1\n' "${proxy_streaming_fixture_doc_command_count:-0}" >&2
  fail=1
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
require_fact websocket-contract-heading 'The eighteen contract files under'
for contract_name in \
  CloseAdmissionContract CloseTimeoutContract CloseWhileReadContract \
  ConcurrentWritersContract SocketCloseCodeContract SocketConnectContract \
  SocketDeferredPongContract SocketEmptyMessageContract SocketEofNoCloseContract \
  SocketMixedUseContract SocketParkedCloseContract SocketStreamRecvContract \
  SocketWriteAfterPeerCloseContract StreamErrorMappingContract \
  SendQueueViewContract ClientReceiveConfigContract SendMailboxContract PumpContract; do
  require_fact "websocket-contract-$contract_name" "$contract_name"
done
require_fact websocket-contract-pure-run 'lake env lean --run packages/websocket-leanin/check/SendQueueViewContract.lean'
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
if guard_block_process_vocab "$doc"; then
  printf 'FAIL vocabulary: process vocabulary in the appended block\n' >&2
  fail=1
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
require_dispatch_fact dispatch-canonical-route 'serveH1CarrierGroupPinnedDispatch'
require_dispatch_fact dispatch-canonical-with-report 'serveH1CarrierGroupPinnedDispatchWithReport'
dispatch_para="$(awk '
  /^- `serveH1CarrierGroupPinnedDispatch` serves through a `DispatchSelection`/ {on=1; print; next}
  on && /^- / {exit}
  on {print}
' "$doc")"
if [ -z "$dispatch_para" ]; then
  printf 'FAIL dispatch-behavior: dispatch paragraph anchor missing (bounds: "- serveH1CarrierGroupPinnedDispatch serves through a DispatchSelection" through the next bullet)\n' >&2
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
require_outbound_fact outbound-lanehandoff 'LeanIn.Runtime.LaneHandoff.Mpsc'
require_outbound_fact outbound-capacity 'data ring of capacity 64'
require_outbound_fact outbound-control 'control ring of capacity 1'
require_outbound_fact outbound-attach 'PinnedConn.attachWake'
require_outbound_fact outbound-attachowner 'Mpsc.attachOwner'
require_outbound_fact outbound-awaitleaf 'PinnedConn.awaitLeaf'
require_outbound_fact outbound-awaitowner 'Mpsc.awaitOwner'
require_outbound_fact outbound-offerwaiting 'offerWaiting'
require_outbound_fact outbound-destroy 'destroys the queue idempotently'
require_outbound_fact outbound-reverted-commit '599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5'
require_outbound_fact outbound-current-commit '8d792e64bd8b7317572a7424904734a4f15c26b7'
require_outbound_fact outbound-baseline '5492.42 to 5613.73 streams/s (+2.21%'
require_outbound_fact outbound-contention '597.81 to 703.68 streams/s (+17.71%'
require_outbound_fact outbound-h2-guard '5552.63 to 7116.74 req/s (+28.17%'
require_outbound_fact outbound-h1-guard '5546.67 to 5673.20 req/s (+2.28%'
require_outbound_fact outbound-new-contract 'H2OutboundLaneHandoffContract'
outbound_para="$(awk '
  /^- `TransportLeanin\.H2\.Outbound` keeps its private `CommandMailbox`/ {on=1; print; next}
  on && /^- / {exit}
  on {print}
' "$doc")"
if [ -z "$outbound_para" ]; then
  printf 'FAIL outbound-behavior: outbound paragraph anchor missing (bounds: "- TransportLeanin.H2.Outbound keeps its private CommandMailbox" through the next bullet)\n' >&2
  fail=1
  group_fail=1
elif guard_outbound_misses_lanehandoff "$doc"; then
  printf 'FAIL outbound-behavior: outbound paragraph does not name LeanIn.Runtime.LaneHandoff.Mpsc\n' >&2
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
require_outbound_contract_line "--load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so ${backslash}"
require_outbound_contract_line "--run check/contracts/OutboundMailboxContract.lean \"\$artifacts/peer\"'"
if guard_active_commands_old_dynlib "$doc"; then
  printf 'FAIL outbound-contract: active AGENTS command block still names an old LeanIn dynlib (liblane_handoff/libsync_core/libnetuv/libpinned_cell)\n' >&2
  fail=1
  group_fail=1
fi
if guard_command_blocks_bad_loader "$doc"; then
  printf 'FAIL outbound-contract: an active AGENTS command block does not carry exactly one self-contained libleanin_LeanIn.so --load-dynlib flag\n' >&2
  fail=1
  group_fail=1
fi
require_standalone_command() {
  local path="$1"
  local block_text single_loader='--load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so'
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
  if ! printf '%s\n' "$block_text" | grep -qF -- "$single_loader"; then
    printf 'FAIL outbound-contract: standalone %s missing %s\n' "$path" "$single_loader" >&2
    fail=1
    group_fail=1
  fi
  local dynlib_count
  dynlib_count="$(printf '%s\n' "$block_text" | grep -oF -- '--load-dynlib' | wc -l | tr -d ' ')"
  if [ "$dynlib_count" -ne 1 ]; then
    printf 'FAIL outbound-contract: standalone %s carries %s --load-dynlib flags, expected exactly 1\n' "$path" "$dynlib_count" >&2
    fail=1
    group_fail=1
  fi
  if printf '%s\n' "$block_text" | grep -qE 'liblane_handoff|libsync_core\.so|libnetuv\.so|libpinned_cell\.so'; then
    printf 'FAIL outbound-contract: standalone %s names an old LeanIn dynlib\n' "$path" >&2
    fail=1
    group_fail=1
  fi
}
require_standalone_command 'OutboundPinnedRecvContract.lean'
require_standalone_command 'ConnectPlacementContract.lean'
require_standalone_command 'ConnectWakeKeyContract.lean'
require_standalone_command 'OwnerAffinityContract.lean'
require_standalone_command 'ClientStreamPolicyContract.lean'
require_standalone_command 'ClientStreamingContract.lean'
require_standalone_command 'ClientVerificationContract.lean'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS outbound-contract: outbound mailbox contract entry and command present\n'
fi

# --- Outbound lane-handoff wake contract entry and command ---
group_fail=0
require_lane_contract_fact() {
  if ! printf '%s' "$doc_flat" | grep -qF -- "$2"; then
    printf 'FAIL lane-contract: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_lane_contract_fact lane-contract-file 'H2OutboundLaneHandoffContract.lean'
require_lane_contract_fact lane-contract-peer 'OutboundMailboxPeer.c'
require_lane_contract_fact lane-contract-read-row 'outbound-lane-wake-while-read-parked'
require_lane_contract_fact lane-contract-close-row 'outbound-lane-close-wakes-parked-owner'
require_lane_contract_fact lane-contract-req-lines '["REQ 0", "REQ 1"]'
require_lane_contract_fact lane-contract-timeout '60-second'
require_lane_contract_line() {
  if ! grep -qF -- "$1" "$doc"; then
    printf 'FAIL lane-contract: missing command line %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_lane_contract_line 'artifacts=$(mktemp -d /tmp/transport-leanin-lane-handoff.XXXXXX) &&'
require_lane_contract_line 'cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/contracts/OutboundMailboxPeer.c &&'
require_lane_contract_line "--load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so ${backslash}"
require_lane_contract_line "--run check/H2OutboundLaneHandoffContract.lean \"\$artifacts/peer\"'"
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS lane-contract: outbound lane-handoff wake contract entry and command present\n'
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
require_dispatch_contract_fact route-matrix-api-contract 'canonical route and handler/contract names with deprecated legacy aliases'
new_dispatch_build='lake build http-server-leanin-mailbox-lanehandoff-contract &&'
new_dispatch_run='timeout --kill-after=1s 40s lake exe http-server-leanin-mailbox-lanehandoff-contract &&'
api_build='lake build http-server-leanin-route-matrix-api-contract &&'
api_run='timeout --kill-after=1s 40s lake exe http-server-leanin-route-matrix-api-contract &&'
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
if ! printf '%s\n' "$dispatch_block" | grep -qF -- "$api_build"; then
  printf 'FAIL dispatch-contract: missing dispatch block build line for route-matrix-api-contract\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s\n' "$dispatch_block" | grep -qF -- "$api_run"; then
  printf 'FAIL dispatch-contract: missing dispatch block run line for route-matrix-api-contract\n' >&2
  fail=1
  group_fail=1
fi
api_build_count="$(grep -cF -- "$api_build" "$doc" || true)"
if [ "${api_build_count:-0}" -ne 1 ]; then
  printf 'FAIL dispatch-contract: route-matrix-api-contract build line appears %s times in document, expected exactly 1\n' "${api_build_count:-0}" >&2
  fail=1
  group_fail=1
fi
api_run_count="$(grep -cF -- "$api_run" "$doc" || true)"
if [ "${api_run_count:-0}" -ne 1 ]; then
  printf 'FAIL dispatch-contract: route-matrix-api-contract run line appears %s times in document, expected exactly 1\n' "${api_run_count:-0}" >&2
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
api_build_line="$(block_line_no "$api_build")"
api_run_line="$(block_line_no "$api_run")"
if [ -z "$d1_line" ] || [ -z "$server_line" ] || [ -z "$new_build_line" ] || [ -z "$new_run_line" ]; then
  printf 'FAIL dispatch-contract: cannot verify mailbox-lanehandoff command placement\n' >&2
  fail=1
  group_fail=1
elif [ "$new_build_line" -le "$d1_line" ] || [ "$new_run_line" -le "$new_build_line" ] || [ "$new_run_line" -ge "$server_line" ]; then
  printf 'FAIL dispatch-contract: mailbox-lanehandoff lines not inserted after d1 and before server-pinned-recv\n' >&2
  fail=1
  group_fail=1
fi
if [ -z "$api_build_line" ] || [ -z "$api_run_line" ] || [ -z "$h2_line" ]; then
  printf 'FAIL dispatch-contract: cannot verify route-matrix-api-contract command placement\n' >&2
  fail=1
  group_fail=1
elif [ "$api_build_line" -le "$h2_line" ] || [ "$api_run_line" -le "$api_build_line" ]; then
  printf 'FAIL dispatch-contract: route-matrix-api-contract lines not inserted after h2-pinned-recv with build before run\n' >&2
  fail=1
  group_fail=1
fi
last_exe_line="$(printf '%s\n' "$dispatch_block" | grep -nF -- 'lake exe ' | tail -n 1 | cut -d: -f1)"
if [ -z "$api_run_line" ] || [ "$last_exe_line" != "$api_run_line" ]; then
  printf 'FAIL dispatch-contract: route-matrix-api-contract is not the last dispatch command\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS dispatch-contract: dispatch mailbox-lanehandoff and route-matrix-api-contract entries and commands present\n'
fi

# --- Focused scaling driver advisory bullet and package route/check facts ---
group_fail=0
require_scaling_block_fact() {
  if ! printf '%s' "$block_flat" | grep -qF -- "$2"; then
    printf 'FAIL scaling-advisory: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_scaling_block_fact scaling-bullet '- Focused scaling driver shape: asserts `bench/scripts/run-shared-scaling.sh`'
require_scaling_block_fact scaling-arms '`h1-carrier-group-queued-buffered-1`, `h1-carrier-group-queued-buffered-2`, `h1-carrier-group-queued-buffered-4`, `h1-carrier-group-queued-buffered-8`, `h1-carrier-group-pinned-buffered-1`, `h1-carrier-group-pinned-buffered-2`, `h1-carrier-group-pinned-buffered-4`, `h1-carrier-group-pinned-buffered-8`, `h1-single-queued-buffered-1`, `h1-single-queued-buffered-2`, `h1-single-queued-buffered-4`, `h1-single-queued-buffered-8`, `h1-single-pinned-streaming-1`, `h2-carrier-group-pinned-streaming-inline-1`, `h2-carrier-group-pinned-streaming-inline-2`, `h2-carrier-group-pinned-streaming-inline-4`, `h2-carrier-group-pinned-streaming-inline-8`'
require_scaling_block_fact scaling-sixteen-arms 'runs the fixed seventeen arms'
require_scaling_block_fact scaling-odd-even 'odd rounds declared order, even rounds exact reverse'
require_scaling_block_fact scaling-h1-map '`bench-serving --mode h1-carrier-group-queued-buffered --workers n` to `serveH1CarrierGroupQueuedBuffered` (carrier-group/queued/buffered/h1)'
require_scaling_block_fact scaling-h1-pinned-buffered-map '`h1-carrier-group-pinned-buffered-n` through `bench-serving --mode h1-carrier-group-pinned-buffered --workers n` to `serveH1CarrierGroupPinnedBuffered` (carrier-group/pinned/buffered/h1)'
require_scaling_block_fact scaling-h1-single-queued-map '`h1-single-queued-buffered-n` through `bench-serving --mode h1-single-queued-buffered --workers n` to `serveH1SingleQueuedBuffered` (single/queued/buffered/h1, one dedicated acceptor on the caller-owned loop plus `n` queued pool workers, `acceptors = 1`)'
require_scaling_block_fact scaling-h1-single-pinned-map '`h1-single-pinned-streaming-1` through `bench-serving --mode h1-single-pinned-streaming --workers 1` to `serveH1SinglePinnedStreaming` (single/pinned/streaming/h1, 1 acceptor on the caller-owned loop and worker 0 on that loop, `acceptors = 1`)'
require_scaling_block_fact scaling-h2-map '`bench-serving --mode h2-carrier-group-pinned-streaming-inline --workers n` to `serveH2CarrierGroupPinnedStreamingInline` (carrier-group/pinned/streaming/h2)'
require_scaling_block_fact scaling-count 'count convention `n` workers = `n` carriers = `n` acceptors with `workers` and `acceptors` fields'
require_scaling_block_fact scaling-single-queued-count '`h1-single-queued-buffered-n` convention of 1 dedicated acceptor on the caller-owned loop + `n` queued pool workers with `acceptors = 1`'
require_scaling_block_fact scaling-single-pinned-count '`h1-single-pinned-streaming-1` convention of 1 acceptor on the caller-owned loop and worker 0 on that loop with `acceptors = 1`'
require_scaling_block_fact scaling-defaults 'defaults to 5 rounds, 2 s discard warmup and 10 s measured window in h2load duration mode'
require_scaling_block_fact scaling-defaults-80 '5 rounds across the seventeen arms = 85 measured runs'
require_scaling_block_fact scaling-metadata 'runtime `nproc`/`nproc --all`/`lscpu`/online CPU mask/affinity/thread env, server/client CPU, load before and after, connection count and accepted-loop distribution rows, raw per-arm/round files and `metadata.txt`'
require_scaling_block_fact scaling-dryrun 'bounded short-window dry-run with the documented overrides'
require_scaling_block_fact scaling-shape-only 'while asserting output shape and bindings only and never measured values'
require_scaling_block_fact scaling-historical '`h1-single-pinned-buffered`/`serveH1SinglePinnedBuffered` is preserved for the historical 20-arm matrix (legacy `h1-shared`/`serveShared`)'
require_scaling_block_fact scaling-h2shared-not-arm '`serveH1SinglePinnedBuffered` and `serveH2SinglePinnedStreaming` are single shapes and are not scaling arms'
require_scaling_block_fact scaling-historical-matrix 'historical 20-arm list, order, and recorded rows remain unchanged'
require_scaling_block_fact serving-modes-h1-shared-group 'also drives the `h1-carrier-group-queued-buffered` and `h1-carrier-group-queued-buffered --workers 4` rows and the `h1-carrier-group-pinned-buffered` and `h1-carrier-group-pinned-buffered --workers 4` rows with sorted `serve-connection` rows and one `serve-connection-total` row for the row'"'"'s mode'
require_scaling_block_fact serving-modes-h1-pinned-buffered 'the `h1-carrier-group-pinned-buffered` and `h1-carrier-group-pinned-buffered --workers 4` rows'
require_scaling_block_fact serving-modes-h1-single-queued 'also the `h1-single-queued-buffered` and `h1-single-queued-buffered --workers 4` rows with sorted `serve-connection` rows and one `serve-connection-total` row for the row'"'"'s mode'
require_scaling_block_fact serving-modes-h1-single-pinned 'the `h1-single-pinned-streaming` row with sorted `serve-connection` rows and one `serve-connection-total` row for the row'"'"'s mode'
require_scaling_block_fact h2-shape-token 'with the usage/help line listing the thirteen supported mode tokens including `h2-carrier-group-pinned-streaming-inline`, `h1-carrier-group-queued-buffered`, `h1-carrier-group-pinned-buffered`, `h1-single-queued-buffered` and `h1-single-pinned-streaming`'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS scaling-advisory: focused scaling driver bullet and updated serving/h2 shape facts present\n'
fi

# --- Matched-worker matrix shape advisory bullet and serving/anchor entry updates ---
group_fail=0
require_matched_advisory_fact() {
  if ! printf '%s' "$block_flat" | grep -qF -- "$2"; then
    printf 'FAIL matched-advisory: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_matched_advisory_fact serving-modes-attestation 'each driven HTTP serving mode also emits one truthful'
require_matched_advisory_fact serving-modes-attestation-shape '`serve-server mode=<canonical mode> runtime=leanin workers=<actual> declared_workers=<declared>`'
require_matched_advisory_fact serving-modes-placement 'line after `PORT <n>` and before its `serve-carrier` rows'
require_matched_advisory_fact serving-modes-pinned-workers '`h1-carrier-group-pinned-streaming` honors `--workers N` (default 1) and emits N carrier rows and no `serve-connection` rows'
require_matched_advisory_fact serving-matrix-fields 'every `matrix` row carries `workers`, `runtime`, and `max`'
require_matched_advisory_fact serving-matrix-server 'each `matrix` row is immediately preceded by a validated `matrix-server` attestation'
require_matched_advisory_fact serving-matrix-connections 'observer Lean arms forward `matrix-connection`/`matrix-connection-total` rows summed to the total, anchors and warmup emit none'
require_matched_advisory_fact serving-matrix-meta 'meta carries `profile=default`, keyed `server_workers`, and `construction`'
require_matched_advisory_fact anchor-node 'covers the Node single-process (`--execution single --workers 1`) and cluster (`--execution cluster --workers N`) anchors'
require_matched_advisory_fact anchor-hyper 'hyper server `--runtime single|multi` and `--tokio-workers N` controls'
require_matched_advisory_fact anchor-metadata '`serve-server runtime=<token> workers=<N> declared_workers=<N|auto>` metadata row after `PORT <n>`'
require_matched_advisory_fact anchor-refusals 'refusal of invalid worker/runtime combinations with usage text and no `PORT`'
require_matched_advisory_fact anchor-structural 'structural assertions only, never measured values'
require_matched_advisory_fact matched-bullet '- Matched-worker matrix shape:'
require_matched_advisory_fact matched-driver 'asserts `bench/scripts/run-serving-matrix.sh --profile matched`'
require_matched_advisory_fact matched-arms 'runs the fixed 26 matched-worker arms in declared order'
require_matched_advisory_fact matched-axis 'Node cluster, hyper single/explicit-multi, and Lean carrier-group workers at 1/2/4/8 for H1 and H2'
require_matched_advisory_fact matched-worker-matching 'worker-count matching by attested server workers (Node cluster worker processes, hyper runtime threads, Lean carrier workers) rather than CPU budget'
require_matched_advisory_fact matched-diagnostic 'unmatched-thread comparisons diagnostic-only, never headline or acceptance evidence'
require_matched_advisory_fact matched-attestation 'validated `serve-server` attestation'
require_matched_advisory_fact matched-server-row 'one `matrix-server` row before each `matrix` row'
require_matched_advisory_fact matched-row-fields '`workers`/`runtime`/`max` fields'
require_matched_advisory_fact matched-connection 'Lean accepted-loop `matrix-connection` distribution rows for every matched Lean arm and none for anchors'
require_matched_advisory_fact matched-carriers '60 `matrix-carrier` rows'
require_matched_advisory_fact matched-raw '52 raw files'
require_matched_advisory_fact matched-meta 'meta `profile=matched` and keyed `server_workers`'
require_matched_advisory_fact matched-refusals 'refusal controls for unknown profile and missing values'
require_matched_advisory_fact matched-never 'snapshot values never asserted'
matched_bullet_count="$(grep -cF -- '- Matched-worker matrix shape:' "$doc" || true)"
if [ "${matched_bullet_count:-0}" -ne 1 ]; then
  printf 'FAIL matched-advisory: matched-worker matrix shape bullet appears %s times in document, expected exactly 1\n' "${matched_bullet_count:-0}" >&2
  fail=1
  group_fail=1
fi
matched_block_bullet_count="$(printf '%s\n' "$block" | grep -cF -- '- Matched-worker matrix shape:' || true)"
if [ "${matched_block_bullet_count:-0}" -ne 1 ]; then
  printf 'FAIL matched-advisory: matched-worker matrix shape bullet appears %s times in advisory block, expected exactly 1\n' "${matched_block_bullet_count:-0}" >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matched-advisory: matched-worker matrix shape entry and updated serving-modes/matrix/anchor facts present, command listed once\n'
fi

# --- Anchor workload contract advisory bullet facts ---
group_fail=0
require_anchor_workload_block_fact() {
  if ! printf '%s' "$block_flat" | grep -qF -- "$2"; then
    printf 'FAIL anchor-workload-advisory: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_anchor_workload_block_fact anchor-workload-bullet '- Anchor workload contract: asserts the `anchor-workloads.sh` contract exercises the'
require_anchor_workload_block_fact anchor-workload-modes '`anchor-hyper` server workload modes (`bodyless`, `small`, `upload`, `streaming`, `duplex`, `subscription`, `backpressure`)'
require_anchor_workload_block_fact anchor-workload-anchors 'the Node `bench/anchor-node/client.mjs` and `anchor-hyper --role client` single-process/single/multi-runtime anchors on loopback `127.0.0.1` with FIFO-held stdin, announced `PORT`, status/body/digest/chunk validation, H2 advertised max concurrent streams, one keyed `cperf-client` row per client run, stdin-EOF hold and exit 0, parser controls for malformed rows, refused arguments, and `--help`'
require_anchor_workload_block_fact anchor-workload-never 'measured values are never asserted'
require_anchor_workload_block_fact anchor-workload-unchanged 'the existing fixed-body anchor server contract and Node server remain unchanged'
require_anchor_workload_block_fact anchor-workload-command 'nix develop "path:$PWD" -c bash bench/contracts/anchor-workloads.sh'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS anchor-workload-advisory: Anchor workload contract bullet and facts present\n'
fi

# --- Focused client performance harness advisory bullet facts ---
group_fail=0
require_focused_client_block_fact() {
  if ! printf '%s' "$block_flat" | grep -qF -- "$2"; then
    printf 'FAIL client-perf-advisory: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_focused_client_block_fact client-perf-bullet '- Focused client performance harness: asserts `bench/scripts/run-client-perf.sh` runs from the'
require_focused_client_block_fact client-perf-root-devshell 'runs from the repository root inside one dev-shell invocation'
require_focused_client_block_fact client-perf-builds 'builds `TransportLeanin`, `TransportStd`, and the `anchor-hyper` release binary once, copies the owned templates `bench/scripts/client-perf-leanin-driver.lean` and `bench/scripts/client-perf-std-driver.lean` into the package `.lake/build/client-perf/` directories and removes them on exit'
require_focused_client_block_fact client-perf-arms 'runs the declared 13 arms (`lean-client-n1`, `lean-client-n2`, `lean-client-n4`, `lean-client-n8`, `lean-standalone`, `lean-originpool`, `std-standalone`, `node-h1`, `node-h2`, `hyper-h1-single`, `hyper-h1-multi`, `hyper-h2-single`, `hyper-h2-multi`)'
require_focused_client_block_fact client-perf-workloads 'over the 8 workloads (`bodyless`, `small`, `upload`, `streaming`, `duplex`, `subscription`, `handshake`, `backpressure`)'
require_focused_client_block_fact client-perf-peer 'with one fresh `anchor-hyper` loopback `127.0.0.1` peer per job (FIFO-held stdin, `PORT`, workload modes, H2 `--max-streams 8`)'
require_focused_client_block_fact client-perf-meta 'It validates the leading 40-key `cperf-meta` block, per-job 40-key `cperf` rows (28 legacy core keys plus 12 standardized tail keys after `peer_port`; 42-key for LeanIn H2 backpressure with `backpressure_prefix_bytes=98304` and `backpressure_cancel=true` last after `cpu_construction`), 41-key `cperf-headroom` rows after each `hyper-h1-multi`/ `hyper-h2-multi` row with `source_arm=hyper-<proto>-multi` last, raw `cperf-client` rows in per-job `.row` files under `--out` (legacy 21-key/22-token rows for `std-standalone`, Node, and hyper; 30-key/31-token LeanIn rows appending `window_cpu_s pre_window_cpu_s total_cpu_s total_wall_s max_ns sampler_kind sampler_buckets task_count lane_loops` after `p99_ns`; and 32-key/33-token LeanIn H2 backpressure rows with the suffix last), `metadata.txt`'
require_focused_client_block_fact client-perf-runtime 'alternating round order, topology, standardized timing fields (`wall_s` measured-window wall, `client_cpu_s` equal to `window_cpu_s` measured-window process CPU, `pre_window_cpu_s` process start through warmup, `total_cpu_s` at measure end, `total_wall_s` driver entry to row), `cpu_construction` (`client-window-self`, `client-window-child-sum`, `loadgen-window-proc-tree`, or `std-invocation-proc-tree`), `server_cpu_s` peer process-tree with `server_cpu_construction=peer-proc-tree-invocation`, opt-in `ANCHOR_METRICS_DIR` sidecar (`window_cpu_s pre_window_cpu_s total_cpu_s total_wall_s measure_wall_s`) with the default 21-key anchor stdout row unchanged, `client_process_model`, `client_role=client-vs-anchor`, `server_construction` from the peer `serve-server` line, `match_class=diagnostic-only`, `matched_against=none`, `diagnostic_reason=focused-client-harness`, bounded 514-bucket `bounded-log-histogram` sampling (`sampler_buckets=514`, `task_count`, `lane_loops`), separate warmup and measure phases with strict `completed>0` retained (the earlier `completed=0` observation under issue #225 came from warmup in-flight work consuming the measure window and is fixed by the separate phases), load before and after, pinning via `--server-cpus`/`--client-cpus`, `--arms`/`--workloads` subsets, `--help`, a bounded short-window dry-run, and prompt cleanup, with same-run parser controls and measured values never asserted'
require_focused_client_block_fact client-perf-backpressure 'It documents the LeanIn H2 backpressure validated 96 KiB prefix plus cancel finding, the pending canonical reference-instance baseline, and the final v0.26.0 workstation development-loop verification rows (including paired client fast-path and client scaling rows) in `docs/PERFORMANCE.md` under **Focused client performance harness** and **Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)**.'
require_focused_client_block_fact client-perf-1024-frame '1024-frame'
require_focused_client_block_fact client-perf-historical 'The historical `bench/contracts/client-facade-bench.sh` remains preserved as workstation development-loop smoke and history'
require_focused_client_block_fact client-perf-dry-run-command '--rounds 1 --warmup-seconds 0 --measure-seconds 0.1 --out bench/results/client-perf-dry'
require_focused_client_block_fact client-perf-shape-command 'nix develop "path:$PWD" -c bash bench/contracts/client-perf-shape.sh'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS client-perf-advisory: Focused client performance harness bullet and facts present\n'
fi

# --- Client facade performance investigation advisory bullet facts ---
group_fail=0
require_client_investigation_block_fact() {
  if ! printf '%s' "$block_flat" | grep -qF -- "$2"; then
    printf 'FAIL client-investigation-advisory: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_client_investigation_block_fact ci-bullet '- Client facade performance investigation: asserts the client investigation harness'
require_client_investigation_block_fact ci-script '`bench/scripts/run-client-investigation.sh` with `profile`, `timing`, and `compare` modes'
require_client_investigation_block_fact ci-drivers 'its owned templates `bench/scripts/client-investigation-leanin-driver.lean` and `bench/scripts/client-investigation-std-driver.lean`'
require_client_investigation_block_fact ci-summarizer '`bench/scripts/client-callgrind-summarize.py`'
require_client_investigation_block_fact ci-rows 'fixed-order `cinv-meta`/`cinv-event`/`cinv-client`/'
require_client_investigation_block_fact ci-rows-rest '`cinv-timing`/`cinv-meter`/`cinv-cg` rows'
require_client_investigation_block_fact ci-execution 'default interpreted `lake env lean --run` execution measured separately from native compiled `--native` execution'
require_client_investigation_block_fact ci-metadata 'all metadata and rows record `execution=interpreted|native`'
require_client_investigation_block_fact ci-shape-only 'asserting output shape only and never asserting measured values'
require_client_investigation_block_fact ci-pointer 'in `docs/PERFORMANCE.md` under **Client facade per-request performance investigation (LeanIn v0.26.1)**'
require_client_investigation_block_fact ci-advisory 'This is an advisory, non-gating benchmark entry consistent with the benchmark surface statement above:'
require_client_investigation_block_fact ci-command 'nix develop "path:$PWD" -c bash bench/contracts/client-investigation-shape.sh'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS client-investigation-advisory: Client facade performance investigation bullet and facts present\n'
fi

# --- Client scaling and cluster anchors advisory bullet facts ---
group_fail=0
require_client_scaling_block_fact() {
  if ! printf '%s' "$block_flat" | grep -qF -- "$2"; then
    printf 'FAIL client-scaling-advisory: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_client_scaling_block_fact cs-bullet '- Client scaling and cluster anchors: asserts the client scaling harness'
require_client_scaling_block_fact cs-script '`bench/scripts/run-client-scaling.sh`'
require_client_scaling_block_fact cs-driver '`bench/scripts/client-scaling-leanin-driver.lean` with per-lane offered-concurrency distribution'
require_client_scaling_block_fact cs-cache 'native scratch cache under untracked `bench/results/client-scaling/native-build/leanin/` (`Main.lean`, generated `lakefile.lean` and `lake-manifest.json`, `lean-toolchain`, materialized `leanin`/`sc_tls`, `.lake/cscale-provenance`, `.lake/build/bin/cscale_leanin_driver`, cache reuse, and `--no-build` provenance/binary/dependency refusals)'
require_client_scaling_block_fact cs-node-cluster 'the Node cluster wrapper `bench/scripts/node-cluster-client.mjs`'
require_client_scaling_block_fact cs-hyper 'hyper single/multi runtime parity'
require_client_scaling_block_fact cs-rows 'fixed-order `cscale-meta` (56 keys with `cpu_quota_source`, `matrix_profile`, and `matched_construction` before `caveat`), `cscale` (57 keys with the 11 standardized tail keys after `source_row` and the optional LeanIn H2 delegated backpressure suffix last after `diagnostic_reason`), and `cscale-child` (24 keys) rows plus the 46-key wrapper `cscale` prefix grammar'
require_client_scaling_block_fact cs-arms '35 declared arms including `loadgen-anchor-h1`/`loadgen-anchor-h2`, `--matrix default|matched` (the matched profile selects 24 matched reference/ceiling arms at bodyless and concurrency 8, producing 26 matched-reference rows plus 2 ceiling-reference rows across both protocols)'
require_client_scaling_block_fact cs-metrics 'standardized timing and CPU constructions (`wall_s`, `client_cpu_s` equal to `window_cpu_s`, `pre_window_cpu_s`, `total_cpu_s`, `total_wall_s`, `client-window-self`, `client-window-child-sum`, `loadgen-window-proc-tree`, or `std-invocation-proc-tree`, and `server_cpu_s` peer process-tree with `server_cpu_construction=peer-proc-tree-invocation`)'
require_client_scaling_block_fact cs-roles 'role and match classification (`client_role=client-vs-anchor|loadgen-anchor-server-ceiling`, `match_class=matched-reference|diagnostic-only|ceiling-reference`, `server_construction`, `matched_against`, `diagnostic_reason`), opt-in `ANCHOR_METRICS_DIR` sidecars with the default 21-key anchor stdout row unchanged'
require_client_scaling_block_fact cs-quota-225 '`cpu_quota=unavailable` accepted with `cpu_quota_source=none`, bounded 514-bucket histogram sampling, separate warmup and measure phases with strict `completed>0` (issue #225), loadgen ceiling rows distinct from the serving-matrix server-side h2load rows'
require_client_scaling_block_fact cs-declared 'declared versus observed connection distribution'
require_client_scaling_block_fact cs-delegated 'delegated `std-standalone` timing and C1 backpressure rows'
require_client_scaling_block_fact cs-options 'option/validation and cache provenance/binary/dependency refusals'
require_client_scaling_block_fact cs-211 'issue #211 duplex refusal/stable-arm rules'
require_client_scaling_block_fact cs-raw 'raw campaign rows under untracked `bench/results/client-scaling/`'
require_client_scaling_block_fact cs-shape-only 'bounded dry-run/cleanup shape, asserting shape and construction only and never measured values'
require_client_scaling_block_fact cs-pointer 'Construction, commands, recorded workstation rows, limits, and the pending reference-instance selection are in `docs/PERFORMANCE.md` under **Client scaling and cluster anchors (LeanIn v0.26.1)**.'
require_client_scaling_block_fact cs-contract 'Its shape contract is `bench/contracts/client-scaling-shape.sh`.'
require_client_scaling_block_fact cs-advisory 'This is an advisory, non-gating benchmark entry consistent with the benchmark surface statement above:'
require_client_scaling_block_fact cs-command 'nix develop "path:$PWD" -c bash bench/contracts/client-scaling-shape.sh'
client_scaling_bullet_count="$(grep -cF -- '- Client scaling and cluster anchors:' "$doc" || true)"
if [ "${client_scaling_bullet_count:-0}" -ne 1 ]; then
  printf 'FAIL client-scaling-advisory: bullet appears %s times in document, expected exactly 1\n' "${client_scaling_bullet_count:-0}" >&2
  fail=1
  group_fail=1
fi
client_scaling_block_bullet_count="$(printf '%s\n' "$block" | grep -cF -- '- Client scaling and cluster anchors:' || true)"
if [ "${client_scaling_block_bullet_count:-0}" -ne 1 ]; then
  printf 'FAIL client-scaling-advisory: bullet appears %s times in advisory block, expected exactly 1\n' "${client_scaling_block_bullet_count:-0}" >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS client-scaling-advisory: Client scaling and cluster anchors bullet, facts, docs pointer, advisory statement, and command present once\n'
fi

group_fail=0
require_package_route_fact() {
  if ! printf '%s' "$doc_flat" | grep -qF -- "$2"; then
    printf 'FAIL package-route: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_package_route_fact serve-shared-group-bullet '`serveH1CarrierGroupQueuedBuffered` serves buffered HTTP/1 on LeanIn'"'"'s carrier-group route with queued connection placement'
require_package_route_fact serve-shared-group-topology 'Topology is `carrier-group` with `p` workers = `p` carriers = `p` acceptors'
require_package_route_fact serve-shared-group-placement 'placement is `queued`'
require_package_route_fact serve-shared-group-handler 'handler contract is `buffered`'
require_package_route_fact serve-shared-group-protocol 'protocol is `h1`'
require_package_route_fact serve-shared-group-alias '`BufferedHandler Context`'
require_package_route_fact serve-shared-group-onbodyfailure 'required `onBodyFailure` callback'
require_package_route_fact serve-shared-group-onaccepted 'optional `onAccepted?` observer'
require_package_route_fact serve-shared-group-p1 '`p = 1` is one worker = one carrier = one acceptor'
require_package_route_fact serve-shared-preserved 'Existing `serveH1SinglePinnedBuffered` remains single/pinned/buffered/h1'
require_package_route_fact serve-shared-group-contract '`HttpServerLeanin.serveH1CarrierGroupQueuedBuffered` route over check-owned loopback'
require_package_route_fact serve-shared-group-p1-instance '`p = 1` one-worker = one-carrier = one-acceptor instance'
require_package_route_fact serve-shared-group-pass-rows '242 PASS across rows R1–R6 and G1'
require_package_route_fact serve-shared-group-rehome 'placement is `queued` with rehome'
require_package_route_fact serve-shared-group-rehome-conn 'rehomed through public `Conn.rehome` to a target'
require_package_route_fact serve-shared-group-direct-slot 'direct-slot counts record `hits=0 fallbacks=0`'
require_package_route_fact serve-shared-group-g1 'G1 `queued-carrier-rehome-placement` pins target-lane placement'
require_package_route_fact serve-pinned-buffered-bullet '`serveH1CarrierGroupPinnedBuffered` serves buffered HTTP/1 on LeanIn'"'"'s pinned carrier-group route'
require_package_route_fact serve-pinned-buffered-axes 'On the five axes it is carrier-group/pinned/buffered/h1'
require_package_route_fact serve-pinned-buffered-runtime '`Runtime.serveGroupCarriers` (`PinnedConn → Pinned Unit`)'
require_package_route_fact serve-pinned-buffered-pinned-placement 'no queued placement, no shared inject, no cross-carrier migration and no route-owned blocking pool'
require_package_route_fact serve-pinned-buffered-compiled 'The connection loop runs directly in `Pinned` on the owner lane (not a compiled `recvWith?`/`sendAsync` machine)'
require_package_route_fact serve-pinned-buffered-recv 'reads through `PinnedConn.recvWithPinned` under the resolved `ReadControls` and per-call controls'
require_package_route_fact serve-pinned-buffered-send 'writes response chunks through `PinnedConn.sendOnDeliverRoute` or one coalesced `PinnedConn.sendAllOnDeliverRoute` batch'
require_package_route_fact serve-pinned-buffered-owner-context 'binds its handler owner context once per connection'
require_package_route_fact serve-pinned-buffered-cell 'keeps per-connection state in one unpublished `OwnerLaneCell` with `PinnedConn.liftIO` bookkeeping'
require_package_route_fact serve-pinned-buffered-no-direct 'has no raw `Conn`/direct-view slot table'
require_package_route_fact serve-pinned-buffered-containment 'the exact `IO.Error` is reported once to the required `onBodyFailure`'
require_package_route_fact serve-pinned-buffered-postsettlement 'becomes the route'"'"'s exact `.error` without calling `onBodyFailure`'
require_package_route_fact serve-pinned-buffered-blocking-drain 'blocking response-body producer occupies its accepting carrier'
require_package_route_fact serve-pinned-buffered-contract-row '`HttpServerLeanin.serveH1CarrierGroupPinnedBuffered` route over check-owned loopback'
require_package_route_fact serve-pinned-buffered-pass-rows '178 PASS across rows R1–R7'
require_package_route_fact serve-pinned-buffered-contract-bullet 'The contract `http-server-leanin-h1-pinned-buffered-group-contract` pins its behavior in 178 PASS assertions across rows R1–R7 with no measured values asserted.'
require_package_route_fact serve-single-queued-bullet '`serveH1SingleQueuedBuffered` serves buffered HTTP/1 on the single-topology queued route'
require_package_route_fact serve-single-queued-axes 'On the five axes it is single/queued/buffered/h1: topology is `single` with one dedicated acceptor on the caller-owned loop, placement is `queued`, handler contract is `buffered` (complete request body before dispatch, response body drained before the head declares its size), protocol is `h1`, and the count is `n` queued pool workers.'
require_package_route_fact serve-single-queued-acceptor 'The acceptor is dedicated rather than one of the `n` pool workers because the caller-owned loop owner must keep driving the loop; running handler callbacks on the acceptor thread or parking the loop would stall it.'
require_package_route_fact serve-single-queued-bind 'The route binds its listener on the caller-owned loop with `Listener.bind`, announces once, runs one accept loop on a route-owned single-worker acceptor executor through `Runtime.runOn`, starts `n` pool carriers at worker indices `0..n-1` on the caller'"'"'s executor through `Runtime.startCarriersFrom`'
require_package_route_fact serve-single-queued-spawn 'rehomes it to that worker'"'"'s carrier loop before any I/O through `Conn.rehome`, and places its body task on that target worker'"'"'s owner lane through `Spawn.spawnOn`'
require_package_route_fact serve-single-queued-direct-view 'installs a direct view when one qualifies, and drives the existing buffered connection machine inline'
require_package_route_fact serve-single-queued-machine 'Request and response semantics reuse `serveH1SinglePinnedBuffered`'"'"'s `serveSharedConnectionMachine`/ `handleConnectionBuffered` machine'
require_package_route_fact serve-single-queued-refusals 'machine: refusals (`431` head/trailer, `400` malformed/duplicate framing, `413` fixed body over cap, `501` unsupported final coding) close before the handler runs'
require_package_route_fact serve-single-queued-101 'informational `101` refused before any response byte as a contained connection error reported once to `onBodyFailure` with the exact user error `the response status 101 is informational; this route writes one final response` and zero response bytes'
require_package_route_fact serve-single-queued-containment 'A per-connection failure (handler throw, response preparation failure, malformed body, transport failure) is contained to that connection: it closes with zero bytes when before a response, the exact `IO.Error` is reported once to the required `onBodyFailure`, and the route keeps serving with result `.ok ()`; a failure raised by `onBodyFailure` becomes the route'"'"'s exact error and stops accepting'
require_package_route_fact serve-single-queued-controls 'When `onAccepted?` is `some observe`, the accepting carrier calls public `Conn.acceptedLoopId?` once on the acceptor thread before any rehome and invokes `observe` with that cached value once on its pool body worker; `none` performs no observation call and changes no serving semantics. `count?` bounds admits, `announce` reports the bound address and listener route once, and `n = 0`, `n` greater than the executor'"'"'s worker count, an absent carrier loop, or a loop owned by another thread are rejected with named `IO.userError`s before bind, announce or carrier start.'
require_package_route_fact serve-single-queued-lifecycle 'The route stops and joins its pool carriers, stops the acceptor executor, drains every admitted body, closes its listener once, and returns the stopped `Carriers cap` capability with the serving outcome.'
require_package_route_fact serve-single-queued-no-server-context 'No `ServerContext` or client pool is exposed: the handler uses the caller'"'"'s generic `Context` and may run on any pool worker, so a blocking handler occupies one pool worker rather than the acceptor (`n = 1` is one dedicated acceptor plus one pool worker; `n >= 2` distributes accepted connection bodies across the pool workers).'
require_package_route_fact serve-single-queued-post-terminal 'Post-terminal raw throws are not separately claimed beyond the existing machine behavior.'
require_package_route_fact serve-single-queued-contract-bullet 'The contract `http-server-leanin-h1-single-queued-contract` pins its behavior in 215 PASS assertions across rows R1–R7 with no measured values asserted.'
require_package_route_fact serve-single-queued-contract-row 'The H1 single-queued contract drives the public `HttpServerLeanin.serveH1SingleQueuedBuffered` route over check-owned loopback for single/queued/buffered/h1'
require_package_route_fact serve-single-queued-pass-rows '215 PASS across rows R1–R7'
require_package_route_fact serve-single-pinned-bullet '`serveH1SinglePinnedStreaming` serves streaming HTTP/1 on the single-topology pinned route'
require_package_route_fact serve-single-pinned-axes 'On the five axes it is single/pinned/streaming/h1: topology is `single` with one acceptor on the caller-owned loop and worker `0` on that same loop and thread (`n = 1`), placement is `pinned`, handler contract is `streaming` over `PinnedStreamingHandler Context` with a live `PinnedRequest` and incremental `PinnedBodyReader` cursor plus an optional streamed response body source, and protocol is `h1`.'
require_package_route_fact serve-single-pinned-runtime 'The route adopts LeanIn'"'"'s public `Runtime.servePinned`: the caller loop and executor are checked before any bind, the listener is bound and announced on that loop, each accepted connection launches non-blockingly as a `PinnedConn` body on worker `0`'"'"'s owner lane, and the runtime owns typed pre-start refusals (`.nonOwner`, `.unregisteredThread`, `.stoppedLane`), stop-safe drain and listener close-once.'
require_package_route_fact serve-single-pinned-no-group 'No carrier group, carriers, queued placement (`Runtime.spawnShared`, `Runtime.startCarriersFrom` and `serveGroupCarriers` are not used), `ServerContext` or caller client pool is created or exposed; the route starts no loop and stops no executor.'
require_package_route_fact serve-single-pinned-lanes 'Connection, request, body, handler, framing and send work stay on the owner lane: request reads use `PinnedConn.recvWithPinned` and writes use `PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`. A bodyless request takes the lazy `.empty afterHead` cursor whose next observation is `.end` without allocating a body cursor or owner-lane bookkeeping, an exact attested eager fixed response sends its head and body in one coalesced `PinnedConn.sendAllOnDeliverRoute` batch on the owner lane without opening a reader or using the blocking pool, and a generic, mismatched, unknown-length, chunked or close-delimited response source runs its `openReader` and `next` pulls on the route-owned width-4 blocking pool.'
require_package_route_fact serve-single-pinned-refusals 'Request limits and refusals (`431` head/field count, `400` malformed/duplicate framing, `413` fixed body over cap before dispatch, `501` unsupported final coding, and streaming chunked body/trailer caps), keep-alive reuse and response policy are `serveH1CarrierGroupPinnedStreaming`'"'"'s.'
require_package_route_fact serve-single-pinned-containment 'A connection-scoped failure is contained to its connection: it writes no response byte before commitment, closes the connection through `PinnedConn.serve`'"'"'s close-on-exit lifetime, reports the exact `IO.Error` once to the required `onBodyFailure` on the owner lane, and the route keeps serving with result `.ok ()`; a throw from `onBodyFailure` stops accepting and returns `.error (.failed callbackError)`, and a throw from `onAccepted?` returns `.error (.failed observeError)`.'
require_package_route_fact serve-single-pinned-stop 'When an executor stop closes an awaited operation in flight, that closed-settlement error is contained and reported once to `onBodyFailure`, and the route still returns `.ok ()` after draining when no other error was recorded.'
require_package_route_fact serve-single-pinned-pool 'Blocking-pool shutdown runs once after `Runtime.servePinned` returns or throws and its failure is never swallowed; with a successful shutdown the runtime'"'"'s result returns unchanged.'
require_package_route_fact serve-single-pinned-controls '`count?` bounds accepts, `announce` reports the bound address and listener route once, `onAccepted? := some observe` calls `PinnedConn.acceptedLoopId?` once per accepted connection on its owner lane (`none` makes no observation call), and `readControls` governs the head and live body reads with an empty default using the route'"'"'s own live clock, no per-read deadline and no stop arm.'
require_package_route_fact serve-single-pinned-contract-bullet 'The contract `http-server-leanin-h1-single-pinned-streaming-contract` pins its behavior in 346 PASS assertions across rows R1–R8 with no measured values asserted; R8 covers the streaming-response-sink route owner-lane affinity, typed refusals, containment and stop-drain.'
require_package_route_fact serve-single-pinned-check-description 'The H1 single-pinned streaming contract drives the public `HttpServerLeanin.serveH1SinglePinnedStreaming` route over check-owned loopback for single/pinned/streaming/h1'
require_package_route_fact serve-single-pinned-pass-rows '346 PASS across rows R1–R8'
require_package_route_fact import-closure-single-pinned 'the H1 single-queued contract, the H1 single-pinned streaming contract, the H1 fast-path adoption contract'
require_package_route_fact route-count-eight-core 'fourteen canonical serving routes plus six streaming-response-sink sibling entry points and three trailer-aware H2 sibling entry points (23 named serving entry points)'
require_package_route_fact route-count-twenty-five '25 named serving entry points in total'
require_package_route_fact route-count-twelve-http1 'twelve HTTP/1.1 serving routes (the nine core routes, the two IP H1 streaming-response-sink siblings'
require_package_route_fact route-list-eight-core '`serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1SinglePinnedBuffered`, `serveH1CarrierGroupQueuedBuffered`, `serveH1CarrierGroupPinnedBuffered`, `serveH1SingleQueuedBuffered`, `serveH1SinglePinnedStreaming`, `serveH1CarrierGroupPinnedDispatch`, `serveH1CarrierGroupPinnedDispatchWithReport`, `serveH1CarrierGroupPinnedStreamingSink`, `serveH1SinglePinnedStreamingSink` and `serveH1SinglePinnedStreamingSinkUnix`'
require_package_route_fact streaming-sink-routes 'The six streaming-response-sink sibling entry points `serveH1CarrierGroupPinnedStreamingSink`, `serveH1SinglePinnedStreamingSink`, `serveH2CarrierGroupPinnedStreamingSink`, `serveH2CarrierGroupPinnedStreamingInlineSink`, `serveH2SinglePinnedStreamingSink` and the separate Unix-domain H1 sibling `serveH1SinglePinnedStreamingSinkUnix` reuse the five corresponding route-matrix cells'
require_package_route_fact unix-route-name 'HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix'
require_package_route_fact unix-admission-facts 'HttpServerLeanin.Admission.ConnectionFacts'
require_package_route_fact unix-peer-error 'HttpServerLeanin.Admission.peerCredentialsError'
require_package_route_fact unix-peer-error-unsupported 'Unix peer credentials are unsupported on this host'
require_package_route_fact unix-peer-error-unavailable 'Unix peer credentials are unavailable: {cause}'
require_package_route_fact unix-context-option 'connectionContext? : Option (ConnectionFacts → Context → IO Context)'
require_package_route_fact unix-on-connection-failure 'onConnectionFailure : IO.Error → IO Unit'
require_package_route_fact unix-on-body-failure 'onBodyFailure'
require_package_route_fact unix-credential-reader 'credentialReader?'
require_package_route_fact unix-fail-closed 'fails closed: zero response bytes, no head or request parse'
require_package_route_fact unix-fail-closed-no-lifecycle 'no request or limit lifecycle'
require_package_route_fact unix-fail-closed-callback '`.error (.failed callbackError)` after drain'
require_package_route_fact unix-no-address 'no IP address or port is queried or fabricated'
require_package_route_fact unix-telemetry-no-address '`ServerTelemetry` carries no address or port fields'
require_package_route_fact unix-contract-target 'http-server-leanin-unix-streaming-sink-contract'
require_package_route_fact unix-contract-rows '324 assertions across rows R1–R11'
require_package_route_fact unix-contract-no-clock 'no wall-clock/elapsed assertion'
require_package_route_fact unix-contract-linux-only 'Linux-only'
require_package_route_fact unix-contract-non-default 'non-default Lake target'
require_package_route_fact unix-contract-not-default-gate 'not part of the default build or gate'
require_package_route_fact unix-carrier-module 'TransportLeanin.Unix'
require_package_route_fact unix-fixed-authority 'FixedAuthority.of?'
require_package_route_fact unix-host-header 'FixedAuthority.hostHeader'
require_package_route_fact unix-carrier 'Unix.carrier'
require_package_route_fact unix-session-transport 'Unix.sessionTransport'
require_package_route_fact unix-exchange-over-transport 'TransportLeanin.exchangeOverTransport'
require_package_route_fact unix-send-bounded 'sendBounded?'
require_package_route_fact unix-error-unsupported-scheme 'unsupportedScheme'
require_package_route_fact unix-error-invalid-url 'invalidUrl'
require_package_route_fact unix-error-invalid-host 'invalidHost'
require_package_route_fact unix-carrier-contract-target 'transport-leanin-unix-carrier-contract'
require_package_route_fact unix-carrier-contract-rows 'rows UNIX1–UNIX10'
require_package_route_fact unix-carrier-non-default-gate 'non-default target, not part of the default build or gate'
require_package_route_fact unix-carrier-no-tls 'no TLS (the scheme is always `http`), HTTP/2 or WebSocket over Unix'
require_package_route_fact unix-carrier-filesystem-only 'filesystem path only (no abstract namespace)'
require_package_route_fact streaming-sink-contract-target 'http-server-leanin-proxy-streaming-sink-contract'
require_package_route_fact streaming-sink-contract-count '1316 PASS assertions across rows PS1–PS10'
require_package_route_fact streaming-sink-types '`Http.Server.StreamingResponseHead` and `Http.Server.ResponseSinkStatus`'
require_package_route_fact streaming-sink-h1-types '`HttpServerLeanin.ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status`) over `PinnedResponsePlan`, `ResponsePlan`, `PinnedResponsePlanHandler`, `PinnedStreamingRequest`, `PinnedBodyRead` and `PinnedStreamingBodyReader`'
require_package_route_fact streaming-sink-h2-types '`HttpServerLeanin.H2ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status` EAsync operations) over `H2ResponsePlan`, `H2ResponsePlanResult` and `H2ResponsePlanHandler`'
require_package_route_fact streaming-sink-semantics 'commit/flush a response head before their producer, provide backpressured ready/write pieces, end/trailers and waitClosed/cancel observation'
require_package_route_fact streaming-sink-no-pool 'capacity-1 `StreamJob` paths on both dispatch selections with no blocking-pool worker pinned per idle or gated stream'
require_package_route_fact streaming-sink-p4-fixture 'The test-only consumer fixture `tests/proxy/ProxyStreamingFixtureCheck.lean` and the matched four-cell fixture benchmark under `bench/proxy` with `bench/contracts/proxy-streaming-shape.sh` compose the public streaming-sink and streaming-client primitives directly in application-shaped fixture code; they cover H1 request streaming/limits and the H2 bodyful deterministic finite 502 refusal with a bodyless control, report H2 request-body streaming/duplex as unsupported over the public primitives, ship no library proxy route, policy, or configuration, and the shape contract covers fixture/bench output only with measured values never asserted.'
require_package_route_fact h1-fastpath-1135 '1135 assertions including R6 finite streaming-response-sink route parity'
require_package_route_fact h1p-adoption-heading 'H1P owner-lane adoption on LeanIn `v0.30.0`'
require_package_route_fact h1p-criterion 'the owner-lane eager/ready fast path is lock-free (no per-request route/runtime mutex, condvar, global registry, stop-table lock or wake-all)'
require_package_route_fact h1p-targets 'attested eager/fixed response sources, already-buffered or parse-pending bodyless requests, and ready owner-lane send/receive'
require_package_route_fact h1p-handoff 'bounded targeted handoff only for gated or off-owner sources'
require_package_route_fact h1p-recv-send 'Pinned streaming reads via `PinnedConn.recvWithPinned` and sends via `PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`'
require_package_route_fact h1p-buffered-loop 'uses a direct owner-lane `Pinned` loop with the owner context bound once per connection'
require_package_route_fact h1p-inline-fused 'dispatch inline selection fuses owner-lane bookkeeping'
require_package_route_fact h1p-mailbox-deferred 'dispatch mailbox selection remains the merged base implementation deferred on `#298`/`#302`/`#316`, not claimed lock-free or faster'
require_package_route_fact h1p-p2-preserved 'P2 `ResponseSink`/`StreamJob`/`PinnedResponsePlan` routes are preserved'
require_package_route_fact h1p-residual 'Sequential empty-buffer keep-alive fallback remains documented residual `#319`'
require_package_route_fact h1p-basemutex '`std::mutex`/`lean_io_basemutex` lock `5.000/req` group streaming and `8.015/req` single streaming (`5.000/req` dispatch inline)'
require_package_route_fact h1p-watch '`Leaf.watchCancel` observer lock `8.000/req` wrapper-inclusive'
require_package_route_fact h1p-pinned '`pinnedTaken` `2/req`'
require_package_route_fact h1p-cancel 'dispatch inline `Task.Cancel.new` allocating `2.000/req` `Std.Mutex` cells downstream'
require_package_route_fact h1p-stop-table 'one stop-table registration/commit (`3.000/req`)'
require_package_route_fact h1p-adverse 'pipelined group streaming Ir `+6.3%` and alloc `+11.5%`, pipelined single streaming Ir `+6.4%` and alloc `+11.6%`, and dispatch inline pipelined throughput `-22.9%`'
require_package_route_fact h1p-ratios '`1.042x` group streaming, `1.043x` single streaming, `1.366x` dispatch inline, `1.230x` dispatch mailbox (deferred baseline) and `1.962x` pinned buffered'
require_package_route_fact h1p-callgrind 'callgrind sequential Ir `-26.9%`/`-27.5%`/`-49.1%`'
require_package_route_fact h1p-contract 'records 412 assertions (`412 PASS / 0 FAIL`) with base `c8f963d` red on its own `pinnedTaken` assertions'
require_package_route_fact h1p-deltas 'final steady deltas `16/16` bound `16` for single/group streaming, `16/16` pinned buffered and `16/16` dispatch inline'
require_package_route_fact h1p-broadcast '`pinnedBroadcasts` delta `0`'
require_package_route_fact h1p-paired-params 'h2load `-n 2000 -c 4`, 3 rounds, warmup 500, workers=1'
require_package_route_fact h1p-pipelined-client 'pipelined external Node client `N=10000`'
require_package_route_fact h1p-performance-pointer 'Recorded H1P owner-lane adoption (LeanIn v0.30.0)'
require_package_route_fact h1p-adoption-contract-check 'records 412 assertions (`412 PASS / 0 FAIL`) with base `c8f963d` red on its own `pinnedTaken` assertions, prints one `PASS`/`FAIL` line per assertion'
require_package_route_fact h2-credit-h2k6 'H2K6 adds streaming-sink zero-window credit-bound write-slice/resume rows and H2K7 streaming-sink reset-during-credit-wait rows on both `.inline` and `.mailbox` dispatch'
require_package_route_fact h2-credit-198 '198 PASS assertions across rows H2K1–H2K7'
require_package_route_fact h2-reset-h2r3 'H2R3/H2R4 cover streaming-sink reset/GOAWAY cancellation, `.closed` operations, no late frames and sibling completion on both dispatch selections'
require_package_route_fact h2-reset-86 '86 PASS assertions across rows H2R1–H2R4'
package_check_block="$(awk '
  /^[[:space:]]*```bash[[:space:]]*$/ {inblock=1; buf=""; next}
  inblock && /^[[:space:]]*```[[:space:]]*$/ {
    if (index(buf, "http-server-leanin-h1-shared-group-contract") > 0) print buf
    inblock=0; buf=""; next
  }
  inblock {buf=buf $0 "\n"}
' "$doc")"
if [ -z "$package_check_block" ]; then
  printf 'FAIL package-check: block containing h1-shared-group contract missing\n' >&2
  fail=1
  group_fail=1
else
  for line in \
    'lake build http-server-leanin-h1-shared-group-contract &&' \
    'lake exe http-server-leanin-h1-shared-group-contract &&' \
    'lake build http-server-leanin-h1-pinned-buffered-group-contract &&' \
    'lake exe http-server-leanin-h1-pinned-buffered-group-contract &&' \
    'lake build http-server-leanin-h1-single-queued-contract &&' \
    'lake exe http-server-leanin-h1-single-queued-contract &&' \
    'lake build http-server-leanin-h1-single-pinned-streaming-contract &&' \
    'lake exe http-server-leanin-h1-single-pinned-streaming-contract &&' \
    'lake build http-server-leanin-h1-route-fastpath-contract &&' \
    'lake exe http-server-leanin-h1-route-fastpath-contract &&' \
    'lake build http-server-leanin-proxy-streaming-sink-contract &&' \
    'lake exe http-server-leanin-proxy-streaming-sink-contract &&'; do
    if ! printf '%s\n' "$package_check_block" | grep -qF -- "$line"; then
      printf 'FAIL package-check: missing line %s\n' "$line" >&2
      fail=1
      group_fail=1
    fi
  done
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS package-route: serveH1CarrierGroupQueuedBuffered route description and package check entries present\n'
fi

# --- Unix-domain Linux-only contract commands and check-inventory facts ---
group_fail=0
unix_checks_section="$(sed -n '/^## Checks$/,/^## Dependencies$/p' "$doc")"
unix_server_command='nix develop "path:$PWD" -c bash -c '"'"'cd packages/http-server-leanin && lake build http-server-leanin-unix-streaming-sink-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-unix-streaming-sink-contract'"'"''
unix_transport_command='nix develop "path:$PWD" -c bash -c '"'"'cd packages/transport-leanin && lake build transport-leanin-unix-carrier-contract && lake exe transport-leanin-unix-carrier-contract'"'"''
for spec in \
  "unix-server-command|$unix_server_command" \
  "unix-transport-command|$unix_transport_command"; do
  unix_label="${spec%%|*}"
  unix_command="${spec#*|}"
  unix_doc_count="$(grep -cF -- "$unix_command" "$doc" || true)"
  if [ "${unix_doc_count:-0}" -ne 1 ]; then
    printf 'FAIL unix-contract-commands: %s appears %s times in %s, expected exactly 1\n' "$unix_label" "${unix_doc_count:-0}" "$doc" >&2
    fail=1
    group_fail=1
  fi
  unix_checks_count="$(printf '%s\n' "$unix_checks_section" | grep -cF -- "$unix_command" || true)"
  if [ "${unix_checks_count:-0}" -ne 1 ]; then
    printf 'FAIL unix-contract-commands: %s appears %s times in Checks, expected exactly 1\n' "$unix_label" "${unix_checks_count:-0}" >&2
    fail=1
    group_fail=1
  fi
done
for fact in \
  'http-server-leanin` Unix-domain H1 streaming-sink contract. The Linux-only' \
  'transport-leanin` Unix-domain carrier contract. The Linux-only' \
  'target is a non-default Lake target and is not' \
  'part of the default build or gate; it is not in the package default build/check block above.' \
  'target is a non-default Lake target and is not part of' \
  'the default build or gate. It drives the public `TransportLeanin.Unix` entries' \
  'on a check-owned temporary filesystem socket path' \
  'rows R1–R11 (324 PASS, 0 FAIL), no wall-clock/elapsed assertion, and one optional injected' \
  'It runs on Linux only under an outer timeout:' \
  'peer on a temporary filesystem socket path inside `Runtime.withCarrierLoop`' \
  'It prints one `PASS UNIX<n>` or' \
  'FAIL UNIX<n>: detail` line per row (rows UNIX1–UNIX10) and exits nonzero when any assertion' \
  'Unix-domain route and admission surface add public shape descriptors API4.S78 `ConnectionFacts`,' \
  'API4.S79 `peerCredentialsError` and API4.S80 `serveH1SinglePinnedStreamingSinkUnix`, mutation' \
  'controls API4.C11 (ConnectionFacts path binder type) and API4.C12 (removed Unix route' \
  'connectionContext?` default), and presence rows API5.N1–N3 beside the existing API5.C0' \
  'command, recording 294 passed rows including API4.S78–S80, API4.C11–C12 and API5.N1–N3, with the' \
  'existing 286 rows unchanged.'; do
  if ! printf '%s' "$doc_flat" | grep -qF -- "$fact"; then
    printf 'FAIL unix-contract-facts: missing %s\n' "$fact" >&2
    fail=1
    group_fail=1
  fi
done
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS unix-contract-commands: Linux-only Unix contract commands, row/assertion facts, non-default/not-default-gate statements, and route-matrix API extension present\n'
fi

# --- Paired HTTP/2 serving and gated callgrind driver advisory facts ---
group_fail=0
require_h2fp_block_fact() {
  if ! printf '%s' "$block_flat" | grep -qF -- "$2"; then
    printf 'FAIL h2fp-advisory: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_h2fp_block_fact paired-bullet '- Paired HTTP/2 serving driver shape: asserts `bench/scripts/run-paired-h2-serving.sh`'
require_h2fp_block_fact paired-meta 'keyed `h2paired-meta` metadata bound to the inputs'
require_h2fp_block_fact paired-rows 'alternating A/B `h2paired` rows for `h2-carrier-group-pinned-streaming-inline` and `h2-carrier-group-pinned-streaming-dispatch-inline`'
require_h2fp_block_fact paired-fresh 'one fresh server process per arm per run (FIFO-held stdin)'
require_h2fp_block_fact paired-warmup 'one discard warmup run per arm before round 1'
require_h2fp_block_fact paired-h2load '`h2load -n <requests> -p h2c -m <streams> -c <clients>` on loopback'
require_h2fp_block_fact paired-raw 'raw per-(round, arm) files'
require_h2fp_block_fact paired-opt-mode '`--mode h2-carrier-group-pinned-streaming-inline|h2-carrier-group-pinned-streaming-dispatch-inline`'
require_h2fp_block_fact paired-opt-workers '`--workers N`'
require_h2fp_block_fact paired-opt-clients '`--clients N`'
require_h2fp_block_fact paired-opt-streams '`--h2-streams N`'
require_h2fp_block_fact paired-opt-requests '`--requests N`'
require_h2fp_block_fact paired-opt-warmup '`--warmup N`'
require_h2fp_block_fact paired-opt-rounds '`--rounds N`'
require_h2fp_block_fact paired-opt-server-a '`--server-a PATH`'
require_h2fp_block_fact paired-opt-server-b '`--server-b PATH`'
require_h2fp_block_fact paired-opt-git-a '`--git-head-a REV`'
require_h2fp_block_fact paired-opt-git-b '`--git-head-b REV`'
require_h2fp_block_fact paired-opt-leanin-a '`--leanin-a REV`'
require_h2fp_block_fact paired-opt-leanin-b '`--leanin-b REV`'
require_h2fp_block_fact paired-opt-out '`--out DIR`'
require_h2fp_block_fact paired-defaults '`--mode h2-carrier-group-pinned-streaming-inline --workers 1 --clients 4 --h2-streams 8 --requests 4000 --warmup 1000 --rounds 3`'
require_h2fp_block_fact paired-shape-only 'shape only, with measured values never asserted'
require_h2fp_block_fact callgrind-bullet '- Gated HTTP/2 callgrind driver shape: asserts `bench/scripts/run-h2-callgrind.sh`'
require_h2fp_block_fact callgrind-gate 'refuses missing host `valgrind`, `callgrind_control`, `taskset`, `node` or `python3` tools before any build, run or output directory with exit status 2 and a named `callgrind-tooling-unavailable` diagnostic'
require_h2fp_block_fact callgrind-entry-validation 'validates `--arm h2-carrier-group-pinned-streaming-inline|h2-carrier-group-pinned-streaming-dispatch-inline` and `--workers` before the gate'
require_h2fp_block_fact callgrind-valgrind '`valgrind --tool=callgrind --instr-atstart=no`'
require_h2fp_block_fact callgrind-control '`callgrind_control -i on` before `GO` and `-i off` after `DONE` validated while the connection stays open'
require_h2fp_block_fact callgrind-requests '200 sequential keep-alive `GET /bench` requests on one loopback connection with disjoint `taskset` CPUs'
require_h2fp_block_fact callgrind-meta-events '20 ordered `cg-meta` keys, nine ordered monotonic `cg-event` boundary lines'
require_h2fp_block_fact callgrind-rows 'summarizer `cg` rows (`Ir`, five categories, `alloc`, `call`, symbol rows)'
require_h2fp_block_fact callgrind-opt-arm '`--arm`, `--workers`, `--requests`, `--path`, `--server-cpu`, `--client-cpu`, `--out`, `--server-bin`, `--valgrind`, `--callgrind-control`, and `--no-build`'
require_h2fp_block_fact callgrind-shape-only 'shape only and never asserts measured values'
require_h2fp_block_fact doc-shape-section 'recorded workstation development-loop HTTP/2 inline response fast-path measurement section before Reproducing'
require_h2fp_block_fact doc-shape-facts 'paired throughput construction, raw rows, median/min-max/delta table, gated callgrind construction, Ir/alloc/category summary tables and ratio unit/construction cells, limits, and cadence facts'
require_h2fp_block_fact driver-intro 'The paired HTTP/2 serving and gated callgrind drivers'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS h2fp-advisory: paired HTTP/2 serving and gated callgrind driver bullets, usage, defaults, and doc-shape facts present\n'
fi

# --- HTTP/2 inline fast-path route-contract inventory and commands ---
group_fail=0
h2_inline_route_block="$(awk '
  /^[[:space:]]*```bash[[:space:]]*$/ {inblock=1; buf=""; next}
  inblock && /^[[:space:]]*```[[:space:]]*$/ {
    if (index(buf, "http-server-leanin-h2-inline-fastpath-contract") > 0 && index(buf, "timeout --kill-after=1s 40s lake exe http-server-leanin-h2-inline-fastpath-contract &&") > 0) print buf
    inblock=0; buf=""; next
  }
  inblock {buf=buf $0 "\n"}
' "$doc")"
h2_inline_build='lake build http-server-leanin-h2-inline-fastpath-contract &&'
h2_inline_run='timeout --kill-after=1s 40s lake exe http-server-leanin-h2-inline-fastpath-contract &&'
if [ -z "$h2_inline_route_block" ]; then
  printf 'FAIL route-contract: HTTP/2 route-contract block containing h2-inline-fastpath-contract missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s\n' "$h2_inline_route_block" | grep -qF -- "$h2_inline_build"; then
  printf 'FAIL route-contract: HTTP/2 route-contract block missing build line for h2-inline-fastpath-contract\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s\n' "$h2_inline_route_block" | grep -qF -- "$h2_inline_run"; then
  printf 'FAIL route-contract: HTTP/2 route-contract block missing timeout exe line for h2-inline-fastpath-contract\n' >&2
  fail=1
  group_fail=1
fi
h2_inline_build_line="$(printf '%s\n' "$h2_inline_route_block" | grep -nF -- "$h2_inline_build" | head -n 1 | cut -d: -f1)"
h2_inline_run_line="$(printf '%s\n' "$h2_inline_route_block" | grep -nF -- "$h2_inline_run" | head -n 1 | cut -d: -f1)"
if [ -z "$h2_inline_build_line" ] || [ -z "$h2_inline_run_line" ] || [ "$h2_inline_build_line" -ge "$h2_inline_run_line" ]; then
  printf 'FAIL route-contract: h2-inline-fastpath-contract build line does not precede its timeout exe line in the route-contract block\n' >&2
  fail=1
  group_fail=1
fi
h2_inline_package_block="$(awk '
  /^[[:space:]]*```bash[[:space:]]*$/ {inblock=1; buf=""; next}
  inblock && /^[[:space:]]*```[[:space:]]*$/ {
    if (index(buf, "lake exe http-server-leanin-import-closure-check") > 0) print buf
    inblock=0; buf=""; next
  }
  inblock {buf=buf $0 "\n"}
' "$doc")"
if [ -z "$h2_inline_package_block" ]; then
  printf 'FAIL route-contract: package build block containing import-closure check missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s\n' "$h2_inline_package_block" | grep -qF -- "$h2_inline_build"; then
  printf 'FAIL route-contract: package build block missing build line for h2-inline-fastpath-contract\n' >&2
  fail=1
  group_fail=1
fi
require_route_contract_fact() {
  if ! printf '%s' "$doc_flat" | grep -qF -- "$2"; then
    printf 'FAIL route-contract: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_route_contract_fact server-core-nine 'The pure server-core contract and the nine route contracts'
require_route_contract_fact nine-share 'The nine route contracts share the check-owned raw-HTTP/2'
require_route_contract_fact inline-description 'The `h2-inline-fastpath-contract` covers the shared inline response fast path'
require_route_contract_fact inline-limit '`h2InlineResponseBufferLimit`, 4096'
require_route_contract_fact h2fp1 'H2FP1'
require_route_contract_fact h2fp7 'H2FP7'
require_route_contract_fact h2fp19 'H2FP19'
require_route_contract_fact route-intro 'the HTTP/2 inline fast-path, shared-serve and caller-owned serve contracts'
require_route_contract_fact outer-timeout 'credit, reset-drain, dispatch, inline fast-path, failure, shared-serve, caller-owned serve and pinned raw-op commands run under the outer `timeout`'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS route-contract: HTTP/2 inline fast-path route-contract inventory, commands, counts, and description facts present\n'
fi

# --- HTTP/2 inline response prefetch option and revised route/bench facts ---
group_fail=0
require_prefetch_fact() {
  if ! printf '%s' "$doc_flat" | grep -qF -- "$2"; then
    printf 'FAIL prefetch: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_prefetch_fact option-h2 '`H2Options.inlineResponsePrefetch : Bool := false`'
require_prefetch_fact option-h2inline '`H2InlineOptions.inlineResponsePrefetch : Bool := false`'
require_prefetch_fact default-streaming 'With the default `false`, every non-attested inline response body source streams through the generic streaming machine: `HEADERS` is written on the owner lane before the source is opened or pulled, an owner-lane response pump pulls the source to its terminal `.end` through `BlockingPool.spawnBlockingDirect` continuations returning to the owner lane and feeds every non-empty piece as non-final DATA plus one empty final DATA with `END_STREAM` under the response pending credit bound, including known-small sources gated at `openReader` or first pull, and the owner observes a peer reset during a live response.'
require_prefetch_fact opt-in-attestation '`true` is the caller'"'"'s attestation that response body sources on the route are safe to pre-read'
require_prefetch_fact mailbox-ignored '`inlineResponsePrefetch` is ignored under `.mailbox` for non-attested response sources, whose generic streaming response machine uses the same credit-bounded uniform framing.'
require_prefetch_fact mapping '`serveH2CarrierGroupPinnedStreamingInline` and `serveH2SinglePinnedStreaming` map `H2InlineOptions.inlineResponsePrefetch` into inline delivery'
require_prefetch_fact signatures 'the public route signatures are unchanged except for the two additive option fields'
require_prefetch_fact bench-arms '`h2-carrier-group-pinned-streaming-dispatch-inline` and `h2-carrier-group-pinned-streaming-inline` arms set `inlineResponsePrefetch := true` in `bench/ServeBench.lean`'
require_prefetch_fact bench-default 'default routes (`inlineResponsePrefetch := false`) stream non-attested inline sources and ignore the option on non-attested `.mailbox` sources'
require_prefetch_fact bench-mailbox '`h2-carrier-group-pinned-streaming` sends the attested response as one response batch event and uses the direct worker for bodyless requests'
require_prefetch_fact contract-default-gated 'known-small sources gated at `openReader` or at first pull that deliver `HEADERS` while the gate is held then complete with terminal `.end`'
require_prefetch_fact contract-mailbox 'the `serveH2CarrierGroupPinnedStreaming` `.mailbox` control with `inlineResponsePrefetch := true` keeps the streaming machine and drains to `.end`'
require_prefetch_fact doc-shape-opt-in 'its opt-in arm statement that `bench/ServeBench.lean`'"'"'s `h2-carrier-group-pinned-streaming-dispatch-inline` and `h2-carrier-group-pinned-streaming-inline` arms set `inlineResponsePrefetch := true` while default routes remain streaming'
require_prefetch_fact doc-shape-materialization 'per-tree `lake update` materialization, pinned checkout, rev-parse verification, and before/after build commands'
require_prefetch_fact backpressure-bounded-fast-path 'Under peer flow-control backpressure, such as a zero or small initial stream send window, an eligible opted-in response remains on the bounded fast path: it drains only its declared body of at most `4096` octets, buffers that bounded body in the pure core response body, writes `HEADERS`, and withholds `DATA` until a peer `WINDOW_UPDATE` supplies send credit, preserving header and body order with no loss; core flow control is never bypassed.'
require_prefetch_fact source-backpressure-streaming 'Source-side gated or backpressured sources stay on the streaming machine under the default `inlineResponsePrefetch := false` and in ineligible-shape fallback'
require_prefetch_fact no-window-bypass 'no send window is bypassed'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS prefetch: H2 inline response prefetch option, default streaming, bench and contract facts present\n'
fi

# --- Inline HTTP/2 connection overhead advisory bullet ---
group_fail=0
require_inline_overhead_block_fact() {
  if ! printf '%s' "$block_flat" | grep -qF -- "$2"; then
    printf 'FAIL inline-overhead-advisory: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_inline_overhead_block_fact bullet '- Inline HTTP/2 connection overhead shape: asserts the focused inline HTTP/2 structural contract'
require_inline_overhead_block_fact root-invocation 'runs `bench-serving` from the repository root inside a dev-shell invocation with FIFO-held stdin and `H2_STAGE_INSTRUMENT=<dump>|1`'
require_inline_overhead_block_fact h2load-sequence 'serves sequential `h2c` `h2load -n 10 -c 1` requests cleanly for every row'
require_inline_overhead_block_fact h2-stage-records 'parses non-empty `h2-stage` request records'
require_inline_overhead_block_fact inline-crossings '`inline-direct-read-crossings` rows (`--mode h2-carrier-group-pinned-streaming-inline` and `--mode h2-carrier-group-pinned-streaming-dispatch-inline`) report `spawns=0` and `channel=0`'
require_inline_overhead_block_fact mailbox-control '`mailbox-fallback-control` row (`--mode h2-carrier-group-pinned-streaming`) reports `spawns>=1`'
require_inline_overhead_block_fact structural-only 'asserting structural crossings only with no timing, throughput, or Ir assertion'
h2io_inventory_block="$(awk '
  /^[[:space:]]*```bash[[:space:]]*$/ {inblock=1; buf=""; next}
  inblock && /^[[:space:]]*```[[:space:]]*$/ {
    if (index(buf, "bench/contracts/h2-inline-overhead.sh") > 0) print buf
    inblock=0; buf=""; next
  }
  inblock {buf=buf $0 "\n"}
' "$doc")"
if [ -z "$h2io_inventory_block" ]; then
  printf 'FAIL inline-overhead-advisory: inline overhead bullet command block missing\n' >&2
  fail=1
  group_fail=1
else
  # shellcheck disable=SC2016
  if ! printf '%s\n' "$h2io_inventory_block" | grep -qF -- 'nix develop "path:$PWD" -c bash bench/contracts/h2-inline-overhead.sh'; then
    printf 'FAIL inline-overhead-advisory: missing command line in inline overhead bullet command block\n' >&2
    fail=1
    group_fail=1
  fi
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS inventory-inline-overhead-bullet: inline overhead shape bullet, structural facts, and command present\n'
fi

# --- Paired harness options and performance doc-shape advisory facts ---
group_fail=0
require_paired_harness_block_fact() {
  if ! printf '%s' "$block_flat" | grep -qF -- "$2"; then
    printf 'FAIL paired-harness-advisory: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_paired_harness_block_fact paired-mode 'paired mode (`--server-a PATH` and `--server-b PATH` together, requiring both and skipping the build)'
require_paired_harness_block_fact paired-accepts 'accepts `--arms CSV` (a subset of the fixed seventeen declared arms), `--git-head-a REV`, `--git-head-b REV`, `--leanin-a REV`, and `--leanin-b REV`'
require_paired_harness_block_fact paired-fresh-rounds 'runs one fresh server process per (arm, side, round) with odd rounds side A then side B and even rounds side B then side A'
require_paired_harness_block_fact paired-rows 'emits `scaling-pair` rows carrying `side=A|B` and `scaling-connection` rows carrying `side`'
require_paired_harness_block_fact paired-raw-files 'names raw files `<arm>-<side>-r<round>.txt`'
require_paired_harness_block_fact stage-options 'and the stage decomposition driver `bench/scripts/run-stage-decomposition.sh` accepts `--server-bin PATH`, `--no-build`, and `--git-head REV` with its defaults unchanged'
require_paired_harness_block_fact doc-shape-inline-section 'and the recorded workstation development-loop HTTP/2 inline connection overhead measurement section before Reproducing with its host and `systemd-run` scope metadata'
require_paired_harness_block_fact doc-shape-inline-facts 'callgrind/stage/ scaling construction and tables, ratio unit/construction cells, paired options, limits, cadence, and focused structural-contract facts'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS inventory-paired-harness-facts: paired scaling/stage options and performance doc-shape bullet facts present\n'
fi

# --- Advisory bullet counts and performance doc-shape facts ---
group_fail=0
for bullet in \
  '- Inline HTTP/2 connection overhead shape:' \
  '- Performance doc shape:'; do
  doc_bullet_count="$(grep -cF -- "$bullet" "$doc" || true)"
  if [ "${doc_bullet_count:-0}" -ne 1 ]; then
    printf 'FAIL doc-shape-advisory: advisory bullet %s appears %s times in document, expected exactly 1\n' "$bullet" "${doc_bullet_count:-0}" >&2
    fail=1
    group_fail=1
  fi
  block_bullet_count="$(printf '%s\n' "$block" | grep -cF -- "$bullet" || true)"
  if [ "${block_bullet_count:-0}" -ne 1 ]; then
    printf 'FAIL doc-shape-advisory: advisory bullet %s appears %s times in advisory block, expected exactly 1\n' "$bullet" "${block_bullet_count:-0}" >&2
    fail=1
    group_fail=1
  fi
done
if ! printf '%s' "$block_flat" | grep -qF -- 'and the recorded workstation development-loop HTTP/2 inline connection overhead measurement section before Reproducing with its host and `systemd-run` scope metadata'; then
  printf 'FAIL doc-shape-advisory: performance doc shape bullet missing inline overhead measurement section fact\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS inventory-doc-shape-facts: inline overhead and performance doc-shape bullets appear exactly once with the recorded section facts\n'
fi

# --- Inline HTTP/2 direct-read, stage-counter, and retained-limitation route facts ---
group_fail=0
require_inline_route_fact() {
  if ! printf '%s' "$doc_flat" | grep -qF -- "$2"; then
    printf 'FAIL inline-overhead-route: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_inline_route_fact direct-read-inline "Under \`.inline\` (\`serveH2CarrierGroupPinnedStreaming\` with \`.inline\` dispatch, \`serveH2CarrierGroupPinnedStreamingInline\`, and \`serveH2SinglePinnedStreaming\`), owner-lane synchronous delivery and bookkeeping actions (\`dispatchHeadIO\`, \`dispatchBodyIO\`, \`dispatchTrailersIO\`, \`publishStreamIO\`, inline work consumption, and failure bookkeeping) run in step in the compiled connection machine with no stop registration, machine crossing or carrier wake. Under \`.mailbox\` dispatch, a compiled reader child spawned on the connection's owner lane awaits \`PinnedConn.recvWith?\` under the route's clock and read controls and forwards octets through the connection's event channel; under \`.inline\`, a Pinned-native owner-lane connection loop reads directly through \`PinnedConn.recvOnDeliverRoute\` (default) or \`PinnedConn.recvWithPinned\` (caller read controls) with the LeanIn v0.30 eager first take and unchanged fallback, and writes through \`PinnedConn.send\`/\`sendAll\`; inline handlers still run one at a time on the owner lane until return, while a non-fast inline streaming response's body pump runs as an owner-lane \`BlockingPool.spawnBlockingDirect\` continuation returning to the owner so the owner observes a peer reset during a live response, with no fixed/eager reader child or event channel (only off-owner completions lazily create the bounded targeted \`LaneHandoff.Mpsc\` handoff ring and its reader child)."
require_inline_route_fact lazy-cursor 'The inline request body cursor is lazy: a bodyless `initialEndStream` cursor holds no progress ref and reports `.end` directly'
require_inline_route_fact lazy-copies 'inline consumption advances by a head index without array copies, and buffer append/drop avoid copies when the buffer is empty or wholly consumed'
require_inline_route_fact stage-counters 'The diagnostic `H2_STAGE_INSTRUMENT` writes one 23-field `h2-stage` record per sampled request: `request`, `connection`, `stream`, `accept`, `read`, `decode`, `stream-open`, `handler-start`, `handler-done`, `response-encode`, `write-complete`, `spawns`, `channel`, `outcome-awaits`, `locks`, `waits`, `wake-alls`, `owner-stops`, `targeted-wakes`, `ring`, `sync-handlers`, `deferred-handlers`. The `spawns` and `channel` fields are structural crossing counts: an attested eager or head-only inline request sample reports `spawns=0` and `channel=0`, and a non-attested inline streaming response keeps `spawns=0` and `channel=0` through its owner-lane pump, with `outcome-awaits`/`ring`/`targeted-wakes` reporting blocking-pool continuations and handoff wakes where they occur; `locks`, `waits` and `wake-alls` count H2 route-level lock/condition-variable/wake-all operations instrumented by the route (not LeanIn-internal runtime work, which is measured externally) and report zero on the eager inline path; `owner-stops` counts connection owner-lane stop/handoff registrations made by route deferred handoffs, `targeted-wakes` counts owner-lane targeted handoff completions, `ring` counts entries placed through the connection'"'"'s bounded targeted handoff queue and blocking-completion handoffs, and `sync-handlers`/`deferred-handlers` count inline handlers completing on their first synchronous step or suspending into the bounded owner-lane handoff. A `.mailbox` bodyless request sample records `spawns=1` and `channel=1` when its response is an eligible attested eager source, `spawns=4` and `channel=5` for a non-attested streaming response, `spawns=0` and `channel=0` when reset retires it before its worker starts, `spawns=1` and `channel=0` for a reset after handler start or an active-stream `failAll` row, `spawns=1` and `channel=1` for a bodyless handler failure, and a bodyful mailbox control records `spawns>=1` and `channel>=1`.'
require_inline_route_fact retained-limitations "The non-attested response path still runs response body sources on the route's H2 blocking pool at width \`serveH2SharedPoolWidth\` (16) (one blocking-pool action for an eligible opted-in \`inlineResponsePrefetch := true\` response, per-pull streaming otherwise), while an eligible strict attested eager response is delivered from its attested bytes without a reader open or blocking-pool hop. The inline path adopts LeanIn v0.30.0's eager owner-lane read (\`recvOnDeliverRoute\` default, \`recvWithPinned\` with caller controls), \`PinnedConn.state\` sticky snapshot, and direct owner-lane sends; \`readEvent\` is not used for the default read because its fallback delegates to \`recvAsync\`'s mutex/condvar arbiter, and the inline bounded handoff ring remains \`LaneHandoff.Mpsc\` rather than the single-producer \`StreamJob\`, while P2 keeps its per-stream capacity-1 \`StreamJob\` sink queue. The approved inline owner-lane acceptance scope is the eager/ready fast path: attested eager/fixed response sources, already-buffered or bodyless requests, and ready owner-lane send/receive carry no per-request route/runtime mutex, condvar, global registry/stop-table lock, or wake-all, with bounded owner-targeted handoff only for gated/off-owner work. Sequential empty-buffer receive fallback remains a documented residual (#319): stop-registration/commit basemutex ~5/req, global \`Leaf.watchCancel\` observer locks (3/req, 8 wrapper-inclusive), \`pinnedTaken\` 2/req, and downstream inline \`Task.Cancel.new\` token-mint allocations (2 \`Std.Mutex\` allocs/req, downstream); H2 non-eager \`pthread_mutex\` and \`CarrierLoop.notePoll\` costs remain (\`pthread_mutex_lock\` increment 0.381/req; \`CarrierLoop.notePoll\` increment 0.127/req, floor 3). Adverse rows are disclosed: inline allocator calls/req 1138.93→1195.36 and dispatch-inline 1151.93→1195.05 (with Ir/req 196,155.1→141,093.3 and 198,503.8→141,050.6). Mailbox route adoption and speedups remain deferred (#302/#298/#316) and are not claimed lock-free. No strict lock-free sequential-empty-buffer, zero-allocation, or speedup claim is made. The awaited handler computation, blocking-pool response action and controlled \`PinnedConn.recvWithPinned\` reads remain pinned route awaits with LeanIn \`v0.30.0\` stop registration and carrier wake."
require_inline_route_fact direct-read-reader 'The Pinned-native owner-lane connection loop, writer, body cursors, failure policy, non-attested blocking-pool response sources, stage instrument and startup controls are `serveH2CarrierGroupPinnedStreaming`'"'"'s unchanged, with the owner-lane loop reading through `PinnedConn.recvOnDeliverRoute` or `PinnedConn.recvWithPinned`'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS inline-overhead-route: direct-read inline path, lazy cursor/copy, stage-counter, and retained-limitation facts present\n'
fi

# --- Current HTTP/2 response reader, framing, credit, pool, and trailer contract facts ---
group_fail=0
require_h2_contract_fact() {
  if ! printf '%s' "$doc_flat" | grep -qF -- "$2"; then
    printf 'FAIL h2-contract: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_h2_contract_fact reader-child-both 'Under `.mailbox`, a compiled reader child spawned on that lane awaits `PinnedConn.recvWith?` under the route'"'"'s clock and read controls and forwards octets into the connection'"'"'s event channel'
require_h2_contract_fact inline-owner-lane-pump 'After a handler returns a non-fast streaming response under `.inline`, its owner-lane response pump opens and pulls the source through `BlockingPool.spawnBlockingDirect` continuations returning to the owner lane'
require_h2_contract_fact uniform-framing 'Every non-head-only trailer-free response on both dispatch selections uses uniform framing: each non-empty source piece is emitted immediately as non-final DATA (zero-sized pieces skipped, no one-piece lookahead) and completion emits one empty final DATA with `END_STREAM`'
require_h2_contract_fact response-credit-bound 'Every route response pump is credit-bounded by `Http.H2.Server.maxResponsePendingBytes` (`65536`)'
require_h2_contract_fact trailers-core 'The core adds `Event.responseTrailers` and `encodeResponseTrailers`, framing trailing headers as a trailing HEADERS/CONTINUATION block carrying `END_STREAM` after every buffered body DATA octet drains under flow control'
require_h2_contract_fact head-only-trailer-refusal 'a head-only response with nonempty trailers is a pre-byte stream-local failure'
require_h2_contract_fact h2-pool-width 'the route'"'"'s H2 blocking pool at width `serveH2SharedPoolWidth` (16)'
for fact in \
  'H2Response' \
  'H2TrailerStreamingHandler' \
  'serveH2CarrierGroupPinnedStreamingTrailers' \
  'serveH2CarrierGroupPinnedStreamingInlineTrailers' \
  'serveH2SinglePinnedStreamingTrailers' \
  'State.responsePendingBytes' \
  'State.responseCredit'; do
  require_h2_contract_fact "name-$fact" "$fact"
done
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS h2-contract: current HTTP/2 reader, framing, credit, pool, trailer, and public API facts present\n'
fi

# --- H1 verification advisory canonical facts ---
group_fail=0
require_h1_advisory_fact() {
  if ! printf '%s' "$block_flat" | grep -qF -- "$2"; then
    printf 'FAIL h1-advisory: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_h1_advisory_fact canonical-arm 'h1-single-pinned-buffered'
require_h1_advisory_fact canonical-route 'serveH1SinglePinnedBuffered'
require_h1_advisory_fact canonical-callgrind '--arm h1-single-pinned-buffered'
require_h1_advisory_fact canonical-command 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered'
require_h1_advisory_fact legacy-alias-policy-deprecated 'deprecated'
require_h1_advisory_fact legacy-alias-policy-legacy 'legacy'
require_h1_advisory_fact legacy-alias-policy-input 'input alias'
require_h1_advisory_fact h1-compat-kept 'h1-compat'
require_h1_advisory_fact h1-compat-not-matrix 'not a matrix route cell'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS h1-advisory: H1 verification canonical arm, route, command, and legacy alias facts present\n'
fi

# --- Whole-document guards ---
group_fail=0
if guard_forbidden_vocab "$doc"; then
  printf 'FAIL guards-lh: forbidden process or plan vocabulary\n' >&2
  fail=1
  group_fail=1
fi
if guard_local_home_path "$doc"; then
  printf 'FAIL guards-lh: machine-local /home/maren path\n' >&2
  fail=1
  group_fail=1
fi
if guard_dag_v023_path "$doc"; then
  printf 'FAIL guards-lh: workflow dag-v023 path\n' >&2
  fail=1
  group_fail=1
fi
if guard_scratch_path "$doc"; then
  printf 'FAIL guards-lh: scratch path\n' >&2
  fail=1
  group_fail=1
fi
if guard_escape_artifacts "$doc"; then
  printf 'FAIL guards-lh: escape artifact in document\n' >&2
  fail=1
  group_fail=1
fi
if guard_follow_on_item_names "$doc"; then
  printf 'FAIL guards-lh: follow-on item name present\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-lh: no forbidden vocabulary, local paths, or escape artifacts\n'
fi

# --- S5 client fast-path paired harness advisory, performance-doc-shape and ClientFacade facts ---
ai_flat_doc() {
  tr '\n' ' ' <"$1" | tr -s '[:space:]' ' '
}
ai_fastpath_bullet() {
  awk '
    /^- Client fast-path paired harness:/ {on=1; print; next}
    on && /^## / {exit}
    on && /^- / {exit}
    on {print}
  ' "$1"
}
ai_flat_fastpath_bullet() {
  ai_fastpath_bullet "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
ai_perf_doc_bullet() {
  awk '
    /^- Performance doc shape:/ {on=1; print; next}
    on && /^## / {exit}
    on && /^- / {exit}
    on {print}
  ' "$1"
}
ai_flat_perf_doc_bullet() {
  ai_perf_doc_bullet "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
ai_check_fastpath_command() {
  local path="$1" block_text doc_n block_n bad=0
  block_text="$(extract_block "$path")"
  doc_n="$(grep -cF -- 'bench/contracts/client-fastpath-shape.sh' "$path" || true)"
  block_n="$(printf '%s\n' "$block_text" | grep -cF -- 'bench/contracts/client-fastpath-shape.sh' || true)"
  if [ "${doc_n:-0}" -ne 1 ]; then
    printf 'FAIL inventory-fastpath-command: bench/contracts/client-fastpath-shape.sh appears %s times in document, expected 1\n' "${doc_n:-0}" >&2
    bad=1
  fi
  if [ "${block_n:-0}" -ne 1 ]; then
    printf 'FAIL inventory-fastpath-command: bench/contracts/client-fastpath-shape.sh appears %s times in advisory block, expected 1\n' "${block_n:-0}" >&2
    bad=1
  fi
  return "$bad"
}
ai_check_fastpath_bullet() {
  local path="$1" flat bad=0 line label needle bullet_count cmd_count
  bullet_count="$(grep -c '^- Client fast-path paired harness:' "$path" || true)"
  if [ "${bullet_count:-0}" -ne 1 ]; then
    printf 'FAIL fastpath-advisory: new advisory bullet appears %s times, expected 1\n' "${bullet_count:-0}" >&2
    bad=1
  fi
  flat="$(ai_flat_fastpath_bullet "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL fastpath-advisory: new advisory bullet missing\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if [[ $flat != *"$needle"* ]]; then
      printf 'FAIL fastpath-advisory: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<'EOF'
script-modes@@@`bench/scripts/run-client-fastpath-ab.sh` exposes `canonical`, `timing`, and `profile` modes
archive-env@@@extracts the nominated base revision with `git archive`, unsets `GIT_*`
deps@@@validates and materializes the pinned LeanIn/sc_tls dependencies
trees@@@builds the base and optimized trees sequentially
subprocess@@@invokes `bench/scripts/run-client-perf.sh` and `bench/scripts/run-client-investigation.sh` as subprocesses in alternating base/optimized order per round, accepts both legacy 28/30-key `cperf` rows and standardized 40/42-key rows (pairing mixed legacy-base/standardized-optimized runs) and both legacy 44-key and standardized 50-key `cinv-timing` rows with the six-key sampler tail before `server_cpu_s`
rows@@@emits fixed-order 34-key `cfab-meta`, ordered `cfab-event`, and `cfab-pair` rows with row-local `unit`/`construction` and `ratio_opt_over_base` fields
refusals@@@refuses invalid selections and `#211` `lean-client-n4`/`n8` H2 duplex
raw-cleanup@@@writes raw logs/rows/metadata under `--out` while removing its temporary base tree
shape-count@@@wrapper shape contract reports fourteen phase `PASS` lines plus the summary `PASS` line (15 `PASS` lines total)
shape-controls@@@help/validation/host-gate/repository-base-dependency-provenance refusals, legacy, standardized, mixed-schema and real new-schema row coverage, canonical/timing/profile parser controls, paired-row and metadata checks, cleanup, and same-run affirmative controls
never-measured@@@while asserting output shape only and never asserting measured values
docs-pointer@@@in `docs/PERFORMANCE.md` under **Client fast-path implementation and paired measurements (LeanIn v0.26.1)**
advisory-statement@@@This is an advisory, non-gating benchmark entry consistent with the benchmark surface statement above
EOF
  cmd_count="$(printf '%s\n' "$(ai_fastpath_bullet "$path")" | grep -cF 'nix develop "path:$PWD" -c bash bench/contracts/client-fastpath-shape.sh' || true)"
  if [ "${cmd_count:-0}" -ne 1 ]; then
    printf 'FAIL fastpath-advisory: shape contract command appears %s times in new bullet, expected 1\n' "${cmd_count:-0}" >&2
    bad=1
  fi
  return "$bad"
}
ai_check_perf_doc_bullet() {
  local path="$1" flat bad=0 line label needle
  flat="$(ai_flat_perf_doc_bullet "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL doc-shape-new-section: Performance doc shape bullet missing\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if [[ $flat != *"$needle"* ]]; then
      printf 'FAIL doc-shape-new-section: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<'EOF'
section-pointer@@@the client fast-path implementation and paired measurements section before Reproducing with its host/toolchain/revision/raw-path/ command facts
fastpaths-contracts@@@implemented fast paths and fallbacks, 36-row ClientFacadeContract and CV/CSP/std/shape contract preservation
tables-limits@@@HTTP/1.1 behavior correction, native and canonical paired tables with row-local unit/construction cells, `#211` limits, out-of-scope asks, and cadence facts
matched-client-section@@@the recorded workstation development-loop matched-client reference matrix section after the matched-worker section before the v0.29.0 pin adoption section with its date, git head, metadata timestamp, host/toolchain, matched-client construction, loadgen ceiling role separation, standardized metric definitions, 514-bucket histogram and profile concurrency parity, #225 status, exact command, 28-row recorded table, and limits/cadence facts
EOF
  return "$bad"
}
ai_check_facade_rows() {
  local path="$1" flat bad=0 line label needle name count
  if grep -qF -- 'Its 24 rows are' "$path"; then
    printf 'FAIL facade-rows: stale 24-row ClientFacadeContract count remains\n' >&2
    bad=1
  fi
  flat="$(ai_flat_doc "$path")"
  if [[ $flat != *'Its 36 rows are `CF1` multi-worker `Client` partition and owner resolution'* ]]; then
    printf 'FAIL facade-rows: updated 36-row count and CF1 description missing\n' >&2
    bad=1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if [[ $flat != *"$needle"* ]]; then
      printf 'FAIL facade-rows: missing preserved row fact %s\n' "$label" >&2
      bad=1
    fi
  done <<'EOF'
cf2@@@`CF2` HTTP/2 single connection and stream-limit queue
cf3@@@`CF3` HTTP/1.1 default queue, typed `busy` and cancelled waiter
cf4@@@`CF4` HTTP/1.1 lazy growth and reuse
cf5@@@`CF5` HTTP/1.1 backpressure, body bound and stream laziness
cf6@@@`CF6` per-standalone negotiation
cf7@@@`CF7` HTTP/2 flow-control backpressure and consumer-gated `WINDOW_UPDATE`
cf8@@@`CF8` default-retry GOAWAY replay and no-replay controls
cf9@@@`CF9` GOAWAY drain deadline
cf10@@@`CF10` default-retry transport loss and failed-open controls
cf11@@@`CF11` HTTP/2 close lifecycle
cf11-client@@@`CF11-client` multi-worker `Client.close` and worker-stop outcomes
cf12@@@`CF12` `OriginPool` refcount, compatibility key and closing
cf13@@@`CF13` and `CF13-h2` standalone worker binding and no registry
cf14@@@`CF14`, `CF14-client` and `CF14-h2` owner-bound stream handles
cf15-profile@@@`CF15-profile` defaults, redirects and body bound
cf15-signer@@@`CF15-signer` signing per attempt and hop
cf15-retry@@@`CF15-retry` retry policy semantics
cf15-retry-buffered@@@`CF15-retry-buffered` buffered started-body retry/redirect control
cf16@@@`CF16` owner observation and pinned lifecycle
cf17@@@`CF17-preserve` a compile-time preservation control
cf18-desc@@@`CF18-fastpath-h2-buffered` HTTP/2 buffered fast-path control
cf19-desc@@@`CF19-fastpath-h2-fallback` HTTP/2 fallback body-source and stream controls
cf20-desc@@@`CF20-fastpath-h2-failures` HTTP/2 buffered completion-latch failure and queue controls
cf21-desc@@@`CF21-fastpath-h1-pool` HTTP/1.1 idle-slot reuse, non-reusable close, lazy growth, queueing, cancellation and opening-reservation controls
cf22-desc@@@`CF22-fastpath-h1-stream-fallback` HTTP/1.1 buffered/stream fallback and body-source controls
cf23-desc@@@`CF23-fastpath-h1-close-ordering` HTTP/1.1 close-during-connect, close-command priority and queued-waiter FIFO controls
cf24-desc@@@`CF24-fastpath-h2-stream-pull` HTTP/2 streaming, fragmentation, interleaving and fallback controls
cf25-desc@@@`CF25-fastpath-h2-stream-failures` HTTP/2 buffered-frame failure, loss, reset, GOAWAY and stream-queueing controls
cf26-desc@@@`CF26-h2-handle-reuse` bounded handle-table reuse and stale-token isolation
cf27-desc@@@`CF27-h2-cancel-goaway-close` cancel/deadline, GOAWAY/connection-loss and close lifecycle controls
cf28-desc@@@`CF28-h2-handle-release` open-failure, policy retry/redirect supersession and upload/duplex/subscription release controls
cf29-desc@@@`CF29-h2-long-run` fixed-count segmented steady-state CPU/RSS regression over buffered and `openStream` paths
correction@@@`CF21` and `CF23` pin the corrected HTTP/1.1 opening-reservation capacity accounting and close ordering at the existing public pool boundary, with `CF22` as the preserved control
unchanged@@@The existing `Pool` and `H2` surfaces and the root `Http` import closure are unchanged
EOF
  for name in \
    CF18-fastpath-h2-buffered \
    CF19-fastpath-h2-fallback \
    CF20-fastpath-h2-failures \
    CF21-fastpath-h1-pool \
    CF22-fastpath-h1-stream-fallback \
    CF23-fastpath-h1-close-ordering \
    CF24-fastpath-h2-stream-pull \
    CF25-fastpath-h2-stream-failures \
    CF26-h2-handle-reuse \
    CF27-h2-cancel-goaway-close \
    CF28-h2-handle-release \
    CF29-h2-long-run; do
    count="$(grep -oF -- "$name" "$path" | wc -l || true)"
    if [ "${count:-0}" -ne 1 ]; then
      printf 'FAIL facade-rows: %s appears %s times in AGENTS.md, expected exactly 1\n' "$name" "${count:-0}" >&2
      bad=1
    fi
  done
  return "$bad"
}
ai_check_fastpath_guards() {
  local path="$1" text bad=0
  text="$(ai_fastpath_bullet "$path")"
  if [ -z "$text" ]; then
    printf 'FAIL guards-fastpath: client fast-path advisory bullet missing\n' >&2
    return 1
  fi
  if printf '%s\n' "$text" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal)\b'; then
    printf 'FAIL guards-fastpath: process vocabulary in client fast-path advisory bullet\n' >&2
    bad=1
  fi
  if printf '%s\n' "$text" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/'; then
    printf 'FAIL guards-fastpath: local or scratch path in client fast-path advisory bullet\n' >&2
    bad=1
  fi
  if printf '%s\n' "$text" | grep -qF -e '\u2014' -e '\u2192'; then
    printf 'FAIL guards-fastpath: escape artifact in client fast-path advisory bullet\n' >&2
    bad=1
  fi
  return "$bad"
}

ai_real_ok=1
group_fail=0
ai_check_fastpath_command "$doc" || {
  fail=1
  group_fail=1
  ai_real_ok=0
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS inventory-fastpath-command: client-fastpath-shape.sh appears exactly once in AGENTS.md and the advisory block\n'
fi
group_fail=0
ai_check_fastpath_bullet "$doc" || {
  fail=1
  group_fail=1
  ai_real_ok=0
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS fastpath-advisory: client fast-path paired harness bullet appears once with wrapper, shape, refusal, cleanup, 11-PASS, docs-pointer and never-measured facts\n'
fi
group_fail=0
ai_check_perf_doc_bullet "$doc" || {
  fail=1
  group_fail=1
  ai_real_ok=0
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS doc-shape-new-section: Performance doc shape bullet records the new section pointer, fast-path/fallback contracts, tables, limits, scope and cadence facts\n'
fi
group_fail=0
ai_check_facade_rows "$doc" || {
  fail=1
  group_fail=1
  ai_real_ok=0
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facade-rows: ClientFacadeContract 36-row count, preserved CF1-CF17 facts, CF18-CF29 names/descriptions and CF21/CF23 correction are recorded once\n'
fi
group_fail=0
ai_check_fastpath_guards "$doc" || {
  fail=1
  group_fail=1
  ai_real_ok=0
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-fastpath: client fast-path advisory bullet clean of process vocabulary, local paths and escape artifacts\n'
fi

ai_control_tmp="$(mktemp -d)"
ai_control_clean="$ai_control_tmp/clean.md"
cp -- "$doc" "$ai_control_clean"
ai_control_fail=0
ai_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = "dirty-fail" ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then ok=0; fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then ok=0; fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-fastpath: %s detector result unexpected\n' "$name" >&2
    ai_control_fail=1
    return 0
  fi
  printf 'PASS self-control-fastpath: %s\n' "$name"
}
if [ "$ai_real_ok" -eq 1 ]; then
  ai_control_check clean-facade-rows ai_check_facade_rows "$ai_control_clean" "$ai_control_clean" clean-pass
  ai_control_check clean-fastpath-bullet ai_check_fastpath_bullet "$ai_control_clean" "$ai_control_clean" clean-pass
  ai_control_check clean-perf-doc-bullet ai_check_perf_doc_bullet "$ai_control_clean" "$ai_control_clean" clean-pass
  ai_control_check clean-fastpath-guards ai_check_fastpath_guards "$ai_control_clean" "$ai_control_clean" clean-pass
fi
sed 's/Its 36 rows are/Its 24 rows are/' "$doc" >"$ai_control_tmp/dirty-stale-24.md"
ai_control_check stale-24-rows ai_check_facade_rows "$ai_control_tmp/dirty-stale-24.md" "$ai_control_clean" dirty-fail
cp -- "$doc" "$ai_control_tmp/dirty-duplicate-cf18.md"
printf '\nCF18-fastpath-h2-buffered duplicate row\n' >>"$ai_control_tmp/dirty-duplicate-cf18.md"
ai_control_check duplicate-cf18-row ai_check_facade_rows "$ai_control_tmp/dirty-duplicate-cf18.md" "$ai_control_clean" dirty-fail
sed '/CF20-fastpath-h2-failures/d' "$doc" >"$ai_control_tmp/dirty-missing-cf20.md"
ai_control_check missing-cf20-row ai_check_facade_rows "$ai_control_tmp/dirty-missing-cf20.md" "$ai_control_clean" dirty-fail
sed 's#\*\*Client fast-path implementation and paired measurements (LeanIn v0.26.1)\*\*#**Wrong client fast-path section heading**#' "$doc" >"$ai_control_tmp/dirty-wrong-pointer.md"
ai_control_check wrong-docs-pointer ai_check_fastpath_bullet "$ai_control_tmp/dirty-wrong-pointer.md" "$ai_control_clean" dirty-fail
awk '/^- Client fast-path paired harness:/ {print; print "synthetic planner note in advisory bullet"; next} {print}' "$doc" >"$ai_control_tmp/dirty-fastpath-vocab.md"
ai_control_check fastpath-guard-vocab ai_check_fastpath_guards "$ai_control_tmp/dirty-fastpath-vocab.md" "$ai_control_clean" dirty-fail
awk '/^- Client fast-path paired harness:/ {print; print "synthetic path /home/maren/example"; next} {print}' "$doc" >"$ai_control_tmp/dirty-fastpath-path.md"
ai_control_check fastpath-guard-path ai_check_fastpath_guards "$ai_control_tmp/dirty-fastpath-path.md" "$ai_control_clean" dirty-fail
awk '/^- Client fast-path paired harness:/ {print; print "synthetic escape \\u2014 marker"; next} {print}' "$doc" >"$ai_control_tmp/dirty-fastpath-escape.md"
ai_control_check fastpath-guard-escape ai_check_fastpath_guards "$ai_control_tmp/dirty-fastpath-escape.md" "$ai_control_clean" dirty-fail
rm -rf -- "$ai_control_tmp"
if [ "$ai_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-fastpath: client fast-path advisory/facade detector controls failed\n' >&2
  fail=1
fi

# --- S4 inventory shape, final v0.26.0 pointers, stale-prose and transport-std guards ---
s4_flat() {
  tr '\n' ' ' <"$1" | tr -s '[:space:]' ' '
}
s4_needle_list() {
  case "$1" in
  agents-final)
    cat <<'EOF'
final-heading@@@Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)
recorded-heading@@@Recorded v0.26.0 final verification (LeanIn v0.26.1)
measured-code-state@@@measured code state `0537c96`
shared-scaling-incomplete@@@shared-scaling rows are incomplete under issue #217
canonical-pending@@@canonical reference-instance rows remain pending
client-facade-pointer@@@The final v0.26.0 workstation development-loop verification rows are recorded in `docs/PERFORMANCE.md` under **Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)** and in `bench/scripts/H1-VERIFICATION.md` under **Recorded v0.26.0 final verification (LeanIn v0.26.1)**; canonical reference-instance rows remain pending.
client-scaling-pointer@@@The final v0.26.0 workstation development-loop client scaling rows are recorded under **Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)**; canonical reference-instance rows remain pending.
h1-verification-fragment@@@the final v0.26.0 workstation development-loop verification rows at LeanIn `v0.26.1` are recorded in `docs/PERFORMANCE.md` under **Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)** and in `bench/scripts/H1-VERIFICATION.md` under **Recorded v0.26.0 final verification (LeanIn v0.26.1)**
perf-doc-shape-section@@@final v0.26.0 workstation development-loop verification section before Historical benchmark naming
perf-doc-shape-scaling@@@incomplete shared-scaling rows under issue #217 (two 9-row round-1 tables, no complete 17-arm median or stability claim)
perf-doc-shape-h1@@@27-row H1 old-shape and 4-row callgrind summary with deltas
perf-doc-shape-h2@@@2-row H2 callgrind and 3-row stage attribution
perf-doc-shape-client@@@7-row canonical representative and 3-round timing paired client tables with multiplier ratio units
perf-doc-shape-cscale@@@19-row client scaling table
perf-doc-shape-limits@@@limitations/reference-instance-pending/#211/#214 and cadence facts
perf-doc-shape-stale-fixes@@@stale current-prose fixes with historical-table preservation
EOF
    ;;
  readme-final)
    cat <<'EOF'
h1p-criterion@@@The H1P owner-lane adoption on LeanIn `v0.30.0` satisfies the approved revision-11 acceptance criterion
h1p-residual@@@Sequential empty-buffer keep-alive fallback remains documented residual `#319`
h1p-contract@@@412 assertions (`412 PASS / 0 FAIL`) with base `c8f963d` red on its own `pinnedTaken` assertions
h1p-pointer@@@Recorded H1P owner-lane adoption (LeanIn v0.30.0)
h1p-buffered-loop@@@The connection loop runs directly in `Pinned` on the owner lane
h1p-mailbox-deferred@@@dispatch mailbox selection remains the merged base implementation
h1p-send@@@PinnedConn.sendAllOnDeliverRoute
historical-eight-arm@@@The recorded reference-instance baseline rows cover only the historical eight-arm run.
partial-round-one@@@partial round-1 rows for all four `h1-carrier-group-queued-buffered-n`, all four `h1-carrier-group-pinned-buffered-n`, and `h1-single-queued-buffered-1` arms
incomplete-issue-217@@@incomplete under issue #217
no-medians-claimed@@@no complete 17-arm medians are claimed
canonical-pending@@@Canonical reference-instance rows remain pending.
focused-client-driver@@@focused client measurement driver used for the pre-optimization baseline and the paired fast-path campaign
bounded-selection@@@bounded canonical reference-instance baseline selection
leased-instance-pending@@@remains pending on the leased reference instance and is not recorded by this verification
verification-pointer@@@shared-scaling incomplete under issue #217, H1 old-shape and callgrind rows, H2 callgrind and stage attribution, paired client fast-path and client scaling rows
recorded-h1-pointer@@@under **Recorded v0.26.0 final verification (LeanIn v0.26.1)**
canonical-rows-pending@@@canonical reference-instance rows remain pending
paired-client-pointer@@@The final v0.26.0 workstation development-loop paired client fast-path rows are recorded under **Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)**
focused-schema@@@40-key `cperf` rows (28 legacy core keys plus the 12 standardized tail keys after `peer_port`, with the optional LeanIn H2 backpressure suffix last for 42 keys)
focused-metrics@@@`client_cpu_s` equal to `window_cpu_s` measured-window process CPU, `pre_window_cpu_s` process start through warmup, `total_cpu_s` at measure end, `total_wall_s` driver entry to row
focused-sidecar@@@opt-in `ANCHOR_METRICS_DIR` sidecars with the default 21-key anchor stdout row unchanged
focused-225@@@the earlier `completed=0` observation under issue #225 is fixed by the separate phases
scaling-schema@@@fixed-order 56-key `cscale-meta` (with `cpu_quota_source`, `matrix_profile`, and `matched_construction` before `caveat`), 57-key `cscale` rows (11 standardized tail keys after `source_row`, optional LeanIn H2 delegated backpressure suffix last after `diagnostic_reason`)
matched-client-readme@@@The matched-client reference matrix is the `--matrix matched` profile of the client scaling harness
matched-client-recorded@@@**Recorded workstation development-loop matched-client reference matrix (2026-12-22)**
fastpath-schema-readme@@@accepts both legacy 28/30-key `cperf` rows and standardized 40/42-key rows (including mixed legacy-base/standardized-optimized runs) and both legacy 44-key and standardized 50-key `cinv-timing` rows
fastpath-new-schema@@@`bench/contracts/client-fastpath-shape.sh` covers real new-schema rows
preserved-glossary@@@Route-matrix glossary
preserved-package-readme@@@packages/http-server-leanin/README.md
EOF
    ;;
  httpserver-final)
    cat <<'EOF'
h1p-adoption@@@H1P owner-lane adoption on this pin
h1p-criterion@@@the owner-lane eager/ready fast path is lock-free (no per-request route/runtime mutex, condvar, global registry, stop-table lock or wake-all)
h1p-residual@@@Sequential empty-buffer keep-alive fallback remains documented residual `#319`
h1p-contract@@@records 412 assertions (`412 PASS / 0 FAIL`) with base `c8f963d` red on its own `pinnedTaken` assertions
h1p-pointer@@@Recorded H1P owner-lane adoption (LeanIn v0.30.0)
h1p-buffered-loop@@@connection loop runs directly in `Pinned` on the owner lane (not a compiled `recvWith?`/`sendAsync` machine)
h1p-send@@@PinnedConn.sendAllOnDeliverRoute
h1p-p2@@@The P2 streaming-response-sink routes (`ResponseSink`, `StreamJob`, `PinnedResponsePlan`) are preserved unchanged.
final-verification@@@The final v0.26.0 workstation development-loop verification at LeanIn `v0.26.1`
incomplete-shared-scaling@@@incomplete shared-scaling rows under issue #217
recorded-h1-pointer@@@Recorded v0.26.0 final verification (LeanIn v0.26.1)
canonical-rows-pending@@@canonical reference-instance rows remain pending
EOF
    ;;
  transport-leanin-final)
    cat <<'EOF'
final-verification@@@The final v0.26.0 workstation development-loop verification at LeanIn `v0.26.1`, including paired client fast-path and client scaling rows, is recorded under **Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)**
canonical-rows-pending@@@canonical reference-instance rows remain pending
final-client-scaling-pointer@@@The final v0.26.0 workstation development-loop client scaling rows are recorded under **Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)**; canonical reference-instance rows remain pending.
canonical-baseline@@@canonical reference-instance baseline
EOF
    ;;
  transport-std-final)
    cat <<'EOF'
final-verification@@@The final v0.26.0 workstation development-loop verification at LeanIn `v0.26.1` is recorded under **Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)**
canonical-rows-pending@@@canonical reference-instance rows remain pending
final-rows-pointer@@@The final v0.26.0 workstation development-loop rows are recorded under **Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)**; canonical reference-instance rows remain pending.
EOF
    ;;
  inventory-facts)
    cat <<'EOF'
inventory-inventory@@@`AGENTS.md`'s benchmark check inventory
inventory-once@@@lists every benchmark contract command exactly once
inventory-selected@@@selected commands in the appended advisory block
inventory-advisory@@@advisory statement
inventory-pointer@@@`docs/PERFORMANCE.md` pointer
inventory-controls@@@same-run absence detector controls
EOF
    ;;
  *)
    printf 'FAIL self-control-s4: unknown needle list %s\n' "$1" >&2
    return 1
    ;;
  esac
}
s4_check_flat_needles() {
  local path="$1" tag="$2" list="$3" flat bad=0 line label needle
  flat="$(s4_flat "$path")"
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if [[ $flat != *"$needle"* ]]; then
      printf 'FAIL %s: missing %s\n' "$tag" "$label" >&2
      bad=1
    fi
  done < <(s4_needle_list "$list")
  return "$bad"
}
s4_check_agents_final() {
  s4_check_flat_needles "$1" s4-agents agents-final
}
s4_check_agents_inventory() {
  local path="$1" block block_flat bad=0 bullet_count block_bullet_count
  local doc_command_count block_command_count line label needle
  block="$(extract_block "$path")"
  block_flat="$(printf '%s\n' "$block" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  bullet_count="$(grep -cF -- '- Inventory shape:' "$path" || true)"
  block_bullet_count="$(printf '%s\n' "$block" | grep -cF -- '- Inventory shape:' || true)"
  if [ "${bullet_count:-0}" -ne 1 ]; then
    printf 'FAIL s4-inventory-bullet: - Inventory shape: bullet appears %s times in document, expected 1\n' "${bullet_count:-0}" >&2
    bad=1
  fi
  if [ "${block_bullet_count:-0}" -ne 1 ]; then
    printf 'FAIL s4-inventory-bullet: - Inventory shape: bullet appears %s times in advisory block, expected 1\n' "${block_bullet_count:-0}" >&2
    bad=1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$block_flat" | grep -qF -- "$needle"; then
      printf 'FAIL s4-inventory-bullet: missing %s\n' "$label" >&2
      bad=1
    fi
  done < <(s4_needle_list inventory-facts)
  doc_command_count="$(grep -cF -- 'nix develop "path:$PWD" -c bash bench/contracts/agents-inventory.sh' "$path" || true)"
  block_command_count="$(printf '%s\n' "$block" | grep -cF -- 'nix develop "path:$PWD" -c bash bench/contracts/agents-inventory.sh' || true)"
  if [ "${doc_command_count:-0}" -ne 1 ]; then
    printf 'FAIL s4-inventory-bullet: agents-inventory shape command appears %s times in document, expected 1\n' "${doc_command_count:-0}" >&2
    bad=1
  fi
  if [ "${block_command_count:-0}" -ne 1 ]; then
    printf 'FAIL s4-inventory-bullet: agents-inventory shape command appears %s times in advisory block, expected 1\n' "${block_command_count:-0}" >&2
    bad=1
  fi
  return "$bad"
}
s4_check_readme() {
  s4_check_flat_needles "$1" s4-readme readme-final
}
s4_check_readme_p4() {
  local path="$1" flat bad=0 cmd cmd_count shape_count
  flat="$(s4_flat "$path")"
  cmd="nix develop \"path:\$PWD\" -c bash -c 'cd tests/proxy && lake build proxy-streaming-fixture-check && timeout --kill-after=1s 180s lake exe proxy-streaming-fixture-check'"
  cmd_count="$(grep -cF -- "$cmd" "$path" || true)"
  if [ "${cmd_count:-0}" -ne 1 ]; then
    printf 'FAIL s4-readme: streaming proxy fixture check command appears %s times in README, expected exactly 1\n' "${cmd_count:-0}" >&2
    bad=1
  fi
  if ! printf '%s' "$flat" | grep -qF -- 'The test-only consumer fixture `tests/proxy/ProxyStreamingFixtureCheck.lean` and the matched four-cell fixture benchmark under `bench/proxy` with `bench/contracts/proxy-streaming-shape.sh` compose the public streaming-sink and streaming-client primitives directly in application-shaped fixture code; they cover H1 request streaming/limits and the H2 bodyful deterministic finite 502 refusal with a bodyless control, report H2 request-body streaming/duplex as unsupported over the public primitives, ship no library proxy route, policy, or configuration, and the shape contract covers fixture/bench output only with measured values never asserted.'; then
    printf 'FAIL s4-readme: missing approved streaming-sink fixture sentence\n' >&2
    bad=1
  fi
  if ! printf '%s' "$flat" | grep -qF -- 'reports H2 request-body streaming/duplex as unsupported over the public primitives'; then
    printf 'FAIL s4-readme: missing fixture check H2 request-body streaming/duplex unsupported statement\n' >&2
    bad=1
  fi
  shape_count="$(printf '%s' "$flat" | grep -oF -- 'bench/contracts/proxy-streaming-shape.sh' | wc -l | tr -d '[:space:]')"
  if [ "${shape_count:-0}" -ne 1 ]; then
    printf 'FAIL s4-readme: streaming proxy shape contract reference appears %s times in README, expected exactly 1\n' "${shape_count:-0}" >&2
    bad=1
  fi
  return "$bad"
}
s4_check_httpserver() {
  local path="$1" bad=0 heading heading_count
  if ! s4_check_flat_needles "$path" s4-httpserver httpserver-final; then
    bad=1
  fi
  for heading in \
    '### Serving-matrix arms (20 arms)' \
    '### Focused scaling arms (17 arms)'; do
    heading_count="$(grep -cF -- "$heading" "$path" || true)"
    if [ "${heading_count:-0}" -ne 1 ]; then
      printf 'FAIL s4-httpserver: heading %s appears %s times, expected 1\n' "$heading" "${heading_count:-0}" >&2
      bad=1
    fi
  done
  return "$bad"
}
s4_check_transport_leanin() {
  s4_check_flat_needles "$1" s4-transport-leanin transport-leanin-final
}
s4_check_transport_std() {
  s4_check_flat_needles "$1" s4-transport-std transport-std-final
}
s4_guard_readme_stale() {
  local flat
  flat="$(s4_flat "$1")"
  printf '%s' "$flat" | grep -qF \
    -e 'no baseline is recorded for the added' \
    -e 'will be finalized and recorded with its canonical rows' \
    -e 'later documentation commit' \
    -e 'is the pre-optimization client measurement driver'
}
s4_guard_transport_leanin_stale() {
  local flat
  flat="$(s4_flat "$1")"
  printf '%s' "$flat" | grep -qF -- 'pending canonical pre-optimization reference baseline'
}
s4_guard_transport_std_stale() {
  local flat
  flat="$(s4_flat "$1")"
  printf '%s' "$flat" | grep -qF -- 'pending canonical pre-optimization reference baseline'
}
s4_guard_transport_std_bench() {
  grep -qE 'bench-serving|--mode (h1|h2)-|h1-shared|h2-serve|h2-shared|h2-inline' "$1"
}
s4_remove_literal() {
  local needle="$1" src="$2" dst="$3"
  awk -v needle="$needle" '
    {
      line = $0
      out = ""
      while ((idx = index(line, needle)) > 0) {
        out = out substr(line, 1, idx - 1) "S4-MISSING"
        line = substr(line, idx + length(needle))
      }
      print out line
    }
  ' "$src" >"$dst"
}
s4_tmp="$(mktemp -d)"
s4_clean="$s4_tmp/clean-s4.md"
{
  printf 'The benchmark surface has its own advisory (non-gating) checks synthetic fixture.\n'
  cat <<'EOF'
- Inventory shape: asserts `AGENTS.md`'s benchmark check inventory lists every benchmark contract command exactly once (with selected commands in the appended advisory block), keeps the advisory statement, `docs/PERFORMANCE.md` pointer, and route/check facts, and guards against forbidden vocabulary, local paths, escape artifacts, and follow-on item names, with same-run absence detector controls:

```bash
nix develop "path:$PWD" -c bash bench/contracts/agents-inventory.sh
```
EOF
  for list in \
    agents-final \
    readme-final \
    httpserver-final \
    transport-leanin-final \
    transport-std-final; do
    while IFS= read -r line; do
      [ -z "$line" ] && continue
      printf '%s\n' "${line#*@@@}"
    done < <(s4_needle_list "$list")
  done
  printf '### Serving-matrix arms (20 arms)\n'
  printf '### Focused scaling arms (17 arms)\n'
  printf '## Dependencies\n'
} >"$s4_clean"

s4_control_fail=0
s4_control_presence_clean() {
  local detector="$1" name="$2"
  if "$detector" "$s4_clean"; then
    printf 'PASS self-control-s4: %s accepts clean fixture\n' "$name"
  else
    printf 'FAIL self-control-s4: %s rejected clean fixture\n' "$name" >&2
    s4_control_fail=1
  fi
}
s4_control_presence_list() {
  local detector="$1" list="$2" clean="$3" dirty="$s4_tmp/dirty-presence.md" line label needle
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    s4_remove_literal "$needle" "$clean" "$dirty"
    if "$detector" "$dirty" >/dev/null 2>&1; then
      printf 'FAIL self-control-s4: %s did not reject missing %s\n' "$detector" "$label" >&2
      s4_control_fail=1
    else
      printf 'PASS self-control-s4: %s rejects missing %s\n' "$detector" "$label"
    fi
  done < <(s4_needle_list "$list")
}
s4_control_presence_drop() {
  local detector="$1" name="$2" needle="$3" clean="$4"
  local dirty="$s4_tmp/dirty-presence.md"
  s4_remove_literal "$needle" "$clean" "$dirty"
  if "$detector" "$dirty" >/dev/null 2>&1; then
    printf 'FAIL self-control-s4: %s did not reject missing %s\n' "$detector" "$name" >&2
    s4_control_fail=1
  else
    printf 'PASS self-control-s4: %s rejects missing %s\n' "$detector" "$name"
  fi
}
s4_control_presence_duplicate() {
  local detector="$1" name="$2" text="$3" clean="$4"
  local dirty="$s4_tmp/dirty-presence-duplicate.md"
  cp -- "$clean" "$dirty"
  printf '\n%s\n' "$text" >>"$dirty"
  if "$detector" "$dirty" >/dev/null 2>&1; then
    printf 'FAIL self-control-s4: %s did not reject duplicate %s\n' "$detector" "$name" >&2
    s4_control_fail=1
  else
    printf 'PASS self-control-s4: %s rejects duplicate %s\n' "$detector" "$name"
  fi
}
s4_check_absence_control() {
  local name="$1" detector="$2" dirty="$3" clean="$4" ok=1
  if ! "$detector" "$dirty"; then
    printf 'FAIL self-control-s4: %s detector did not reject dirty text\n' "$name" >&2
    ok=0
  fi
  if "$detector" "$clean"; then
    printf 'FAIL self-control-s4: %s detector rejected clean text\n' "$name" >&2
    ok=0
  fi
  if [ "$ok" -eq 0 ]; then
    s4_control_fail=1
    return 0
  fi
  printf 'PASS self-control-s4: %s detector rejects dirty and accepts clean\n' "$name"
}

s4_control_presence_clean s4_check_agents_final agents-final
s4_control_presence_clean s4_check_agents_inventory agents-inventory
s4_control_presence_clean s4_check_readme readme
s4_control_presence_clean s4_check_httpserver httpserver
s4_control_presence_clean s4_check_transport_leanin transport-leanin
s4_control_presence_clean s4_check_transport_std transport-std
s4_control_presence_list s4_check_agents_final agents-final "$s4_clean"
s4_control_presence_list s4_check_agents_inventory inventory-facts "$s4_clean"
s4_control_presence_list s4_check_readme readme-final "$s4_clean"
s4_control_presence_list s4_check_httpserver httpserver-final "$s4_clean"
s4_control_presence_list s4_check_transport_leanin transport-leanin-final "$s4_clean"
s4_control_presence_list s4_check_transport_std transport-std-final "$s4_clean"
s4_control_presence_drop s4_check_agents_inventory inventory-shape-bullet '- Inventory shape:' "$s4_clean"
s4_control_presence_drop s4_check_agents_inventory inventory-shape-command 'nix develop "path:$PWD" -c bash bench/contracts/agents-inventory.sh' "$s4_clean"
s4_control_presence_drop s4_check_httpserver serving-matrix-heading '### Serving-matrix arms (20 arms)' "$s4_clean"
s4_control_presence_drop s4_check_httpserver focused-scaling-heading '### Focused scaling arms (17 arms)' "$s4_clean"
s4_control_presence_duplicate s4_check_agents_inventory inventory-shape-bullet '- Inventory shape:' "$s4_clean"
s4_control_presence_duplicate s4_check_agents_inventory inventory-shape-command 'nix develop "path:$PWD" -c bash bench/contracts/agents-inventory.sh' "$s4_clean"
s4_control_presence_duplicate s4_check_httpserver serving-matrix-heading '### Serving-matrix arms (20 arms)' "$s4_clean"
s4_control_presence_duplicate s4_check_httpserver focused-scaling-heading '### Focused scaling arms (17 arms)' "$s4_clean"

for spec in \
  'readme-stale-no-baseline@@@no baseline is recorded for the added' \
  'readme-stale-finalized@@@will be finalized and recorded with its canonical rows' \
  'readme-stale-later-commit@@@later documentation commit' \
  'readme-stale-measurement-driver@@@is the pre-optimization client measurement driver'; do
  name="${spec%%@@@*}"
  phrase="${spec#*@@@}"
  cp -- "$s4_clean" "$s4_tmp/dirty-absence.md"
  printf '\n%s\n' "$phrase" >>"$s4_tmp/dirty-absence.md"
  s4_check_absence_control "$name" s4_guard_readme_stale "$s4_tmp/dirty-absence.md" "$s4_clean"
done
cp -- "$s4_clean" "$s4_tmp/dirty-transport-leanin-stale.md"
printf '\npending canonical pre-optimization reference baseline\n' >>"$s4_tmp/dirty-transport-leanin-stale.md"
s4_check_absence_control transport-leanin-stale s4_guard_transport_leanin_stale "$s4_tmp/dirty-transport-leanin-stale.md" "$s4_clean"
cp -- "$s4_clean" "$s4_tmp/dirty-transport-std-stale.md"
printf '\npending canonical pre-optimization reference baseline\n' >>"$s4_tmp/dirty-transport-std-stale.md"
s4_check_absence_control transport-std-stale s4_guard_transport_std_stale "$s4_tmp/dirty-transport-std-stale.md" "$s4_clean"
for token in \
  'bench-serving' \
  '--mode h1-carrier' \
  '--mode h2-carrier' \
  'h1-shared' \
  'h2-serve' \
  'h2-shared' \
  'h2-inline'; do
  cp -- "$s4_clean" "$s4_tmp/dirty-transport-std-bench.md"
  printf '\n%s\n' "$token" >>"$s4_tmp/dirty-transport-std-bench.md"
  s4_check_absence_control "transport-std-bench-$token" s4_guard_transport_std_bench "$s4_tmp/dirty-transport-std-bench.md" "$s4_clean"
done
rm -rf -- "$s4_tmp"
if [ "$s4_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-s4: S4 presence/absence detector controls failed\n' >&2
  fail=1
fi

s4_repo_root="$(cd -- "$(dirname -- "$0")/../.." && pwd)"
s4_readme="$s4_repo_root/README.md"
s4_http_server_readme="$s4_repo_root/packages/http-server-leanin/README.md"
s4_transport_leanin_readme="$s4_repo_root/packages/transport-leanin/README.md"
s4_transport_std_readme="$s4_repo_root/packages/transport-std/README.md"
s4_real_ok=1

group_fail=0
if s4_check_agents_final "$doc"; then
  printf 'PASS s4-agents: final v0.26.0 inventory pointers and facts present\n'
else
  fail=1
  group_fail=1
  s4_real_ok=0
fi
if s4_check_agents_inventory "$doc"; then
  printf 'PASS s4-inventory-bullet: Inventory shape bullet, scope facts, and command appear once\n'
else
  fail=1
  group_fail=1
  s4_real_ok=0
fi
if [ ! -f "$s4_readme" ]; then
  printf 'FAIL s4-readme: missing %s\n' "$s4_readme" >&2
  fail=1
  group_fail=1
  s4_real_ok=0
else
  if s4_check_readme "$s4_readme"; then
    printf 'PASS s4-readme: final README current-prose pointers and facts present\n'
  else
    fail=1
    group_fail=1
    s4_real_ok=0
  fi
  if s4_check_readme_p4 "$s4_readme"; then
    printf 'PASS s4-readme-p4: streaming proxy fixture pointer, sink sentence, and command counts present\n'
  else
    fail=1
    group_fail=1
    s4_real_ok=0
  fi
  if s4_guard_readme_stale "$s4_readme"; then
    printf 'FAIL s4-readme: stale current-prose phrase present\n' >&2
    fail=1
    group_fail=1
    s4_real_ok=0
  else
    printf 'PASS s4-readme-stale: stale current-prose phrases absent\n'
  fi
fi
if [ ! -f "$s4_http_server_readme" ]; then
  printf 'FAIL s4-httpserver: missing %s\n' "$s4_http_server_readme" >&2
  fail=1
  group_fail=1
  s4_real_ok=0
else
  if s4_check_httpserver "$s4_http_server_readme"; then
    printf 'PASS s4-httpserver: final pointer facts and unchanged 20/17-arm headings present\n'
  else
    fail=1
    group_fail=1
    s4_real_ok=0
  fi
fi
if [ ! -f "$s4_transport_leanin_readme" ]; then
  printf 'FAIL s4-transport-leanin: missing %s\n' "$s4_transport_leanin_readme" >&2
  fail=1
  group_fail=1
  s4_real_ok=0
else
  if s4_check_transport_leanin "$s4_transport_leanin_readme"; then
    printf 'PASS s4-transport-leanin: final pointers, client-scaling pointer, and baseline wording present\n'
  else
    fail=1
    group_fail=1
    s4_real_ok=0
  fi
  if s4_guard_transport_leanin_stale "$s4_transport_leanin_readme"; then
    printf 'FAIL s4-transport-leanin: stale canonical pre-optimization phrase present\n' >&2
    fail=1
    group_fail=1
    s4_real_ok=0
  else
    printf 'PASS s4-transport-leanin-stale: stale canonical pre-optimization phrase absent\n'
  fi
fi
if [ ! -f "$s4_transport_std_readme" ]; then
  printf 'FAIL s4-transport-std: missing %s\n' "$s4_transport_std_readme" >&2
  fail=1
  group_fail=1
  s4_real_ok=0
else
  if s4_check_transport_std "$s4_transport_std_readme"; then
    printf 'PASS s4-transport-std: final pointers and rows pointer present\n'
  else
    fail=1
    group_fail=1
    s4_real_ok=0
  fi
  if s4_guard_transport_std_stale "$s4_transport_std_readme"; then
    printf 'FAIL s4-transport-std: stale canonical pre-optimization phrase present\n' >&2
    fail=1
    group_fail=1
    s4_real_ok=0
  else
    printf 'PASS s4-transport-std-stale: stale canonical pre-optimization phrase absent\n'
  fi
  if s4_guard_transport_std_bench "$s4_transport_std_readme"; then
    printf 'FAIL s4-transport-std: forbidden benchmark passage token present\n' >&2
    fail=1
    group_fail=1
    s4_real_ok=0
  else
    printf 'PASS s4-transport-std-guard: no forbidden benchmark token\n'
  fi
fi
if [ "$s4_real_ok" -eq 1 ] && [ "$group_fail" -eq 0 ]; then
  printf 'PASS s4-inventory: final v0.26.0 inventory, README/package pointers, stale-prose and transport-std guards pass\n'
fi

# --- v0.27.0 recorded-section pointers, scope rulings, and blanket-claim guards ---
ai_v027_repo_root="$(cd -- "$(dirname -- "$0")/../.." && pwd)"
ai_v027_guard_blanket_lockfree() {
  grep -qiE 'strictly lock-free on every path|all routes are lock-free|every path is lock-free|no locks anywhere|strict sequential lock-free (is )?(guaranteed|claimed as achieved)' "$1"
}
ai_v027_guard_library_proxy() {
  grep -qiE 'shipped library proxy route|provides a library proxy route|library proxy route is shipped|ships a library proxy (route|policy|config)|library proxy policy is (provided|shipped)' "$1"
}
ai_v027_docs=(
  "$ai_v027_repo_root/docs/PERFORMANCE.md"
  "$ai_v027_repo_root/README.md"
  "$ai_v027_repo_root/AGENTS.md"
  "$ai_v027_repo_root/packages/http-server-leanin/README.md"
  "$ai_v027_repo_root/packages/transport-leanin/README.md"
  "$ai_v027_repo_root/packages/transport-std/README.md"
  "$ai_v027_repo_root/packages/websocket-leanin/README.md"
)
ai_v027_guard_fail=0
ai_v027_control_tmp="$(mktemp -d)"
ai_v027_control_clean="$ai_v027_control_tmp/clean.md"
printf '%s\n' 'no strict lock-free claim is made; the test-only fixture ships no library proxy route, policy, or configuration.' >"$ai_v027_control_clean"
printf '%s\n' 'every path is lock-free' >"$ai_v027_control_tmp/dirty-lockfree.md"
if ! ai_v027_guard_blanket_lockfree "$ai_v027_control_tmp/dirty-lockfree.md" || ai_v027_guard_blanket_lockfree "$ai_v027_control_clean"; then
  printf 'FAIL self-control-v027: blanket-lockfree detector unexpected result\n' >&2
  ai_v027_guard_fail=1
else
  printf 'PASS self-control-v027: blanket-lockfree detector rejects dirty and accepts clean\n'
fi
printf '%s\n' 'provides a library proxy route' >"$ai_v027_control_tmp/dirty-proxy.md"
if ! ai_v027_guard_library_proxy "$ai_v027_control_tmp/dirty-proxy.md" || ai_v027_guard_library_proxy "$ai_v027_control_clean"; then
  printf 'FAIL self-control-v027: library-proxy detector unexpected result\n' >&2
  ai_v027_guard_fail=1
else
  printf 'PASS self-control-v027: library-proxy detector rejects dirty and accepts clean\n'
fi
rm -rf -- "$ai_v027_control_tmp"
if [ "$ai_v027_guard_fail" -ne 0 ]; then
  fail=1
fi
group_fail=0
for ai_v027_path in "${ai_v027_docs[@]}"; do
  if ai_v027_guard_blanket_lockfree "$ai_v027_path"; then
    printf 'FAIL guards-v027: blanket strict-lock-free claim in %s\n' "$ai_v027_path" >&2
    fail=1
    group_fail=1
  fi
  if ai_v027_guard_library_proxy "$ai_v027_path"; then
    printf 'FAIL guards-v027: positive library proxy route/policy/config claim in %s\n' "$ai_v027_path" >&2
    fail=1
    group_fail=1
  fi
done
ai_v027_perf_doc="$ai_v027_repo_root/docs/PERFORMANCE.md"
ai_v027_h1_doc="$ai_v027_repo_root/bench/scripts/H1-VERIFICATION.md"
for ai_v027_h in \
  '## Recorded H2A inline owner-lane adoption (LeanIn v0.30.0)' \
  '## Recorded H1Q queued placement and rehome (LeanIn v0.30.0)' \
  '## Recorded v0.27.0 streaming proxy primitives and fixture (LeanIn v0.30.0)' \
  '## Recorded v0.27.0 WebSocket client surface (LeanIn v0.30.0)' \
  '## Recorded v0.27.0 client work (LeanIn v0.30.0)' \
  '## Scope rulings and open follow-ups' \
  '## Recorded v0.27.0 matched-thread reference instance (LeanIn v0.34.0)'; do
  if ! grep -qxF -- "$ai_v027_h" "$ai_v027_perf_doc"; then
    printf 'FAIL v027-sections: missing heading %s\n' "$ai_v027_h" >&2
    fail=1
    group_fail=1
  fi
done
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-v027: new recorded-section headings present and no blanket-lockfree or positive library-proxy claim in active documents\n'
fi
group_fail=0
ai_v027_ref_heading='Recorded v0.27.0 matched-thread reference instance (LeanIn v0.34.0)'
for ai_v027_ref_doc in "${ai_v027_docs[@]}" "$ai_v027_h1_doc"; do
  ai_v027_ref_flat="$(s4_flat "$ai_v027_ref_doc")"
  if [[ $ai_v027_ref_flat != *"$ai_v027_ref_heading"* ]]; then
    printf 'FAIL v027-reference: missing reference-instance heading pointer in %s\n' "$ai_v027_ref_doc" >&2
    fail=1
    group_fail=1
  fi
done
if ! grep -qxF -- '## Recorded v0.27.0 reference-instance H1 verification (LeanIn v0.34.0)' "$ai_v027_h1_doc"; then
  printf 'FAIL v027-reference: missing H1 reference-instance verification heading\n' >&2
  fail=1
  group_fail=1
fi
ai_v027_guard_stale_reference_prose() {
  grep -qF -e 'will be added after the reference run' -e 'no v0.27.0 reference rows are claimed' -e 'the focused client performance harness baseline is prepared but not yet recorded' "$1"
}
ai_v027_stale_tmp="$(mktemp -d)"
printf '%s\n' 'recorded under **Recorded v0.27.0 matched-thread reference instance (LeanIn v0.34.0)**.' >"$ai_v027_stale_tmp/clean.md"
printf '%s\n' 'the v0.27.0 matched-thread reference record will be added after the reference run' >"$ai_v027_stale_tmp/dirty.md"
if ! ai_v027_guard_stale_reference_prose "$ai_v027_stale_tmp/dirty.md" || ai_v027_guard_stale_reference_prose "$ai_v027_stale_tmp/clean.md"; then
  printf 'FAIL self-control-v027-reference: stale-reference-prose detector unexpected result\n' >&2
  fail=1
  group_fail=1
fi
for ai_v027_ref_doc in "${ai_v027_docs[@]}"; do
  if ai_v027_guard_stale_reference_prose "$ai_v027_ref_doc"; then
    printf 'FAIL v027-reference: stale pending reference prose in %s\n' "$ai_v027_ref_doc" >&2
    fail=1
    group_fail=1
  fi
done
rm -rf -- "$ai_v027_stale_tmp"
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS v027-reference: active documents carry the reference-instance heading and pointer, H1 verification heading present, and stale pending reference prose absent with clean detector control\n'
fi

# --- Active-document per-invocation loader and old-dynlib guards ---
loader_repo_root="$(cd -- "$(dirname -- "$0")/../.." && pwd)"
loader_doc_fail=0
for loader_spec in \
  "$doc|$doc" \
  "README.md|$loader_repo_root/README.md" \
  "packages/transport-leanin/README.md|$loader_repo_root/packages/transport-leanin/README.md" \
  "packages/transport-std/README.md|$loader_repo_root/packages/transport-std/README.md" \
  "packages/http-server-leanin/README.md|$loader_repo_root/packages/http-server-leanin/README.md" \
  "packages/websocket-leanin/README.md|$loader_repo_root/packages/websocket-leanin/README.md"; do
  loader_label="${loader_spec%%|*}"
  loader_path="${loader_spec#*|}"
  if [ ! -f "$loader_path" ]; then
    printf 'FAIL active-doc-loader: %s: missing document %s\n' "$loader_label" "$loader_path" >&2
    loader_doc_fail=1
    continue
  fi
  if report_active_doc_old_dynlib "$loader_label" "$loader_path"; then
    loader_doc_fail=1
  fi
  if report_active_doc_loader_bad "$loader_label" "$loader_path"; then
    loader_doc_fail=1
  fi
done
if [ "$loader_doc_fail" -eq 0 ]; then
  printf 'PASS active-doc-loader: all six active documents carry one accepted self-contained LeanIn loader per runner invocation and no old dynlib names\n'
else
  fail=1
fi

exit "$fail"

#!/usr/bin/env bash
# shellcheck disable=SC2016
# shellcheck disable=SC2329
# Contract: the reader-facing route matrix, glossary, count conventions,
# old-to-new mapping, compatibility policy, LeanIn upstream mapping, and
# historical-row annotation policy are present across the server, repository,
# and benchmark documents.
#
# Actor: a reader of README.md, AGENTS.md, the package READMEs,
# docs/PERFORMANCE.md, and bench/scripts/H1-VERIFICATION.md.
# Boundary: the documents' bytes — headings, glossary definitions, route and
# handler tables, mapping tables, compatibility policy, annotations, and
# absence guards. Nothing else is reached.
# Outcome: packages/http-server-leanin/README.md carries the canonical route
# matrix, glossary, count conventions, dispatch-separated note, handler/type
# table, old-to-new mapping tables, compatibility/deprecation policy, LeanIn
# upstream primitive/semantics mapping including the package servePinned versus
# Runtime.servePinned distinction, the upstream-issue decision, and the
# historical-row annotation policy; README.md, AGENTS.md, docs/PERFORMANCE.md,
# and bench/scripts/H1-VERIFICATION.md carry the pointers and facts; the
# transport READMEs carry the updated client-facade mode vocabulary or no
# matching benchmark passage; and every checked document is free of forbidden
# process vocabulary, local paths, escape artifacts, and follow-on item names.
# Run from the repository root.
set -u

fail=0
package_readme='packages/http-server-leanin/README.md'
root_readme='README.md'
agents='AGENTS.md'
performance='docs/PERFORMANCE.md'
h1_verification='bench/scripts/H1-VERIFICATION.md'
transport_leanin='packages/transport-leanin/README.md'
transport_std='packages/transport-std/README.md'

for doc_file in \
  "$package_readme" "$root_readme" "$agents" "$performance" "$h1_verification" \
  "$transport_leanin" "$transport_std"; do
  if [ ! -f "$doc_file" ]; then
    printf 'FAIL setup: %s does not exist\n' "$doc_file" >&2
    exit 1
  fi
done

# --- Absence detectors and their same-run controls ---
control_tmp="$(mktemp -d)"
cleanup_control_tmp() {
  rm -rf -- "$control_tmp"
}
trap cleanup_control_tmp EXIT
control_clean="$control_tmp/clean.md"
cp -- "$package_readme" "$control_clean"
control_fail=0

guard_process_vocab() {
  local path="$1"
  sed 's/(#232 S2)/(#232)/g' "$path" |
    grep -qE '\b(planner|coder|reviewer|conductor|ledger|journal)\b'
}
guard_plan_vocab() {
  local path="$1"
  sed 's/(#232 S2)/(#232)/g' "$path" |
    grep -qE '\b(W13|S1|S2|S3b|S3|S4)\b'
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
guard_transport_std_bench() {
  grep -qE 'bench-serving|--mode (h1|h2)-|h1-shared|h2-serve|h2-shared|h2-inline' "$1"
}

check_absence_control() {
  local name="$1" detector="$2" dirty="$3" clean="$4" ok=1
  if ! "$detector" "$dirty"; then
    printf 'FAIL self-control: %s detector did not reject dirty text\n' "$name" >&2
    ok=0
  fi
  if "$detector" "$clean"; then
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
check_absence_control process-vocabulary guard_process_vocab "$control_tmp/dirty-process-vocab.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-plan-vocab.md"
printf '\nW13\n' >>"$control_tmp/dirty-plan-vocab.md"
check_absence_control plan-vocabulary guard_plan_vocab "$control_tmp/dirty-plan-vocab.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-local-path.md"
printf '\n/home/maren/example\n' >>"$control_tmp/dirty-local-path.md"
check_absence_control local-machine-path guard_local_home_path "$control_tmp/dirty-local-path.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-dag-v023.md"
printf '\ndag-v023\n' >>"$control_tmp/dirty-dag-v023.md"
check_absence_control dag-v023-path guard_dag_v023_path "$control_tmp/dirty-dag-v023.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-scratch.md"
printf '\nscratch/example\n' >>"$control_tmp/dirty-scratch.md"
check_absence_control scratch-path guard_scratch_path "$control_tmp/dirty-scratch.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-u2014.md"
printf '%s\n' '\u2014' >>"$control_tmp/dirty-u2014.md"
check_absence_control escape-artifact-u2014 guard_escape_artifacts "$control_tmp/dirty-u2014.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-u2192.md"
printf '%s\n' '\u2192' >>"$control_tmp/dirty-u2192.md"
check_absence_control escape-artifact-u2192 guard_escape_artifacts "$control_tmp/dirty-u2192.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-follow-on-item.md"
printf '\nB3\n' >>"$control_tmp/dirty-follow-on-item.md"
check_absence_control follow-on-item-name guard_follow_on_item_names "$control_tmp/dirty-follow-on-item.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-follow-on-issue.md"
printf '\n#193\n' >>"$control_tmp/dirty-follow-on-issue.md"
check_absence_control follow-on-issue-ref guard_follow_on_item_names "$control_tmp/dirty-follow-on-issue.md" "$control_clean"

printf 'TransportStd README has no benchmark passage.\n' >"$control_tmp/clean-transport-std.md"
printf 'bench-serving --mode h1-shared\n' >"$control_tmp/dirty-transport-std.md"
check_absence_control transport-std-bench-passage guard_transport_std_bench \
  "$control_tmp/dirty-transport-std.md" "$control_tmp/clean-transport-std.md"

if [ "$control_fail" -ne 0 ]; then
  printf 'FAIL self-control: absence detector control failed\n' >&2
  exit 1
fi

require_file_fact() {
  local file="$1" group="$2" name="$3" text="$4"
  if ! grep -qF -- "$text" "$file"; then
    printf 'FAIL %s: missing %s in %s (%s)\n' "$group" "$name" "$file" "$text" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
require_file_match() {
  local file="$1" group="$2" name="$3" regex="$4"
  if ! grep -qE -- "$regex" "$file"; then
    printf 'FAIL %s: missing %s in %s (pattern %s)\n' "$group" "$name" "$file" "$regex" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
require_file_line() {
  local file="$1" group="$2" name="$3" line="$4"
  if ! grep -Fqx -- "$line" "$file"; then
    printf 'FAIL %s: missing exact line %s in %s (%s)\n' "$group" "$name" "$file" "$line" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
require_same_line() {
  local file="$1" group="$2" name="$3" first="$4" second="$5"
  if ! awk -v a="$first" -v b="$second" 'index($0, a) && index($0, b) {found=1; exit} END {exit(found ? 0 : 1)}' "$file"; then
    printf 'FAIL %s: missing %s in %s (line binding %s and %s)\n' "$group" "$name" "$file" "$first" "$second" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
require_same_line3() {
  local file="$1" group="$2" name="$3" first="$4" second="$5" third="$6"
  if ! awk -v a="$first" -v b="$second" -v c="$third" 'index($0, a) && index($0, b) && index($0, c) {found=1; exit} END {exit(found ? 0 : 1)}' "$file"; then
    printf 'FAIL %s: missing %s in %s (line binding %s, %s and %s)\n' "$group" "$name" "$file" "$first" "$second" "$third" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
require_same_line_ident() {
  local file="$1" group="$2" name="$3" ident="$4" token="$5"
  if ! awk -v a="$ident" -v b="$token" '
    {
      line = $0
      if (index(line, b) == 0) next
      start = 1
      len = length(a)
      while (start <= length(line)) {
        p = index(substr(line, start), a)
        if (p == 0) break
        pos = start + p - 1
        before = (pos == 1) ? "" : substr(line, pos - 1, 1)
        after = substr(line, pos + len, 1)
        if (before !~ /[A-Za-z0-9_]/ && after !~ /[A-Za-z0-9_]/) {found=1; exit}
        start = pos + 1
      }
    }
    END {exit(found ? 0 : 1)}' "$file"; then
    printf 'FAIL %s: missing %s in %s (line binding %s and %s)\n' "$group" "$name" "$file" "$ident" "$token" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}

# --- Route-matrix glossary and count conventions (package README) ---
group_fail=0
require_file_fact "$package_readme" matrix-glossary glossary-heading 'Route-matrix glossary'
require_file_fact "$package_readme" matrix-glossary protocol-axis 'protocol'
require_file_fact "$package_readme" matrix-glossary protocol-h1 '`h1`'
require_file_fact "$package_readme" matrix-glossary protocol-h2 '`h2`'
require_file_fact "$package_readme" matrix-glossary topology-axis 'topology'
require_file_fact "$package_readme" matrix-glossary topology-single '`single`'
require_file_fact "$package_readme" matrix-glossary topology-carrier-group '`carrier-group`'
require_file_fact "$package_readme" matrix-glossary placement-axis 'placement'
require_file_fact "$package_readme" matrix-glossary placement-pinned '`pinned`'
require_file_fact "$package_readme" matrix-glossary placement-queued '`queued`'
require_file_fact "$package_readme" matrix-glossary handler-contract-axis 'handler contract'
require_file_fact "$package_readme" matrix-glossary handler-streaming '`streaming`'
require_file_fact "$package_readme" matrix-glossary handler-buffered '`buffered`'
require_file_fact "$package_readme" matrix-glossary dispatch-separate 'dispatch is separate'
require_file_fact "$package_readme" matrix-glossary count-term 'count convention'
require_file_fact "$package_readme" matrix-glossary acceptor-term 'acceptor'
require_file_fact "$package_readme" matrix-glossary worker-term 'worker'
require_file_fact "$package_readme" matrix-glossary carrier-term 'carrier'
require_file_fact "$package_readme" matrix-glossary single-owner 'single-owner'
require_file_fact "$package_readme" matrix-glossary direct-view 'direct-view'
require_file_fact "$package_readme" matrix-glossary group-bound-listener 'group-bound listener'
require_file_fact "$package_readme" matrix-glossary blocking-pool 'blocking pool'
require_file_fact "$package_readme" matrix-glossary carrier-group-count 'workers = carriers = acceptors'
require_file_fact "$package_readme" matrix-glossary carrier-group-one-per-worker 'one acceptor on each worker/carrier'
require_file_fact "$package_readme" matrix-glossary carrier-group-p-one 'p = 1'
require_file_fact "$package_readme" matrix-glossary single-pinned-streaming-acceptor '1 acceptor on the caller-owned `CarrierLoop`'
require_file_fact "$package_readme" matrix-glossary single-pinned-streaming-worker 'worker `0` on that same loop'
require_file_fact "$package_readme" matrix-glossary single-pinned-streaming-n 'n = 1'
require_file_fact "$package_readme" matrix-glossary single-pinned-streaming-no-group 'no carrier group and no queued pool'
require_file_fact "$package_readme" matrix-glossary single-pinned-buffered '1 acceptor and 1 worker'
require_file_fact "$package_readme" matrix-glossary single-pinned-buffered-server-context '`ServerContext`'
require_file_fact "$package_readme" matrix-glossary single-queued-dedicated '1 dedicated acceptor'
require_file_fact "$package_readme" matrix-glossary single-queued-not-pool 'not one of the pool workers'
require_file_fact "$package_readme" matrix-glossary single-queued-pool-workers 'queued pool workers'
require_file_fact "$package_readme" matrix-glossary single-queued-indices '0..n-1'
require_file_fact "$package_readme" matrix-glossary compat-caller-bound 'caller-bound listener'
require_file_fact "$package_readme" matrix-glossary compat-worker-zero 'worker `0`'
require_file_fact "$package_readme" matrix-glossary dispatch-count 'p workers = carriers = acceptors'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-glossary: glossary definitions and count conventions present\n'
fi

# --- Canonical route matrix table (package README) ---
group_fail=0
require_file_match "$package_readme" matrix-routes grammar 'serve<Protocol><Topology><Placement><HandlerContract>'
require_file_fact "$package_readme" matrix-routes canonical-route-header 'Canonical route'
require_file_fact "$package_readme" matrix-routes axes-header 'Axes'
require_same_line "$package_readme" matrix-routes table-header 'Canonical route' 'Axes'
require_file_fact "$package_readme" matrix-routes count-header 'Count'
require_same_line "$package_readme" matrix-routes count-acceptor-header 'Count' 'acceptor'
require_file_fact "$package_readme" matrix-routes old-name-header 'Old name'
require_file_fact "$package_readme" matrix-routes helper-not-route 'not a matrix route'
require_file_fact "$package_readme" matrix-routes low-level-helper 'low-level'
require_file_fact "$package_readme" matrix-routes dispatch-adjacent 'dispatch-adjacent'

route_matrix_pairs=(
  'HttpServerLeanin.serveH1CarrierGroupPinnedStreaming|HttpServerLeanin.serve'
  'HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade|HttpServerLeanin.serveUpgrade'
  'HttpServerLeanin.serveH1CarrierGroupPinnedBuffered|HttpServerLeanin.servePinnedBufferedGroup'
  'HttpServerLeanin.serveH1CarrierGroupQueuedBuffered|HttpServerLeanin.serveSharedGroup'
  'HttpServerLeanin.serveH1CarrierGroupPinnedDispatch|HttpServerLeanin.serveDispatched'
  'HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport|HttpServerLeanin.serveDispatchedWithReport'
  'HttpServerLeanin.serveH1SinglePinnedBuffered|HttpServerLeanin.serveShared'
  'HttpServerLeanin.serveH1SinglePinnedStreaming|HttpServerLeanin.serveSinglePinnedStreaming'
  'HttpServerLeanin.serveH1SingleQueuedBuffered|HttpServerLeanin.serveSingleQueuedBuffered'
  'HttpServerLeanin.serveH2CarrierGroupPinnedStreaming|HttpServerLeanin.serveH2'
  'HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline|HttpServerLeanin.serveH2Inline'
  'HttpServerLeanin.serveH2SinglePinnedStreaming|HttpServerLeanin.serveH2Shared'
  'HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming|HttpServerLeanin.StdHandler.serve'
  'HttpServerLeanin.Compat.serveH1SinglePinnedBuffered|HttpServerLeanin.Compat.serve'
  'HttpServerLeanin.serveGroupCarriersPinned|HttpServerLeanin.servePinned'
)
for pair in "${route_matrix_pairs[@]}"; do
  canonical="${pair%%|*}"
  old="${pair#*|}"
  require_file_fact "$package_readme" matrix-routes "route-${canonical##*.}" "$canonical"
  require_same_line "$package_readme" matrix-routes "route-row-${canonical##*.}" "$canonical" "\`$old\`"
done
route_axes=(
  'serveH1CarrierGroupPinnedStreaming|h1 carrier-group pinned streaming'
  'serveH1CarrierGroupPinnedStreamingUpgrade|h1 carrier-group pinned streaming'
  'serveH1CarrierGroupPinnedBuffered|h1 carrier-group pinned buffered'
  'serveH1CarrierGroupQueuedBuffered|h1 carrier-group queued buffered'
  'serveH1CarrierGroupPinnedDispatch|h1 carrier-group pinned'
  'serveH1CarrierGroupPinnedDispatchWithReport|h1 carrier-group pinned'
  'serveH1SinglePinnedBuffered|h1 single pinned buffered'
  'serveH1SinglePinnedStreaming|h1 single pinned streaming'
  'serveH1SingleQueuedBuffered|h1 single queued buffered'
  'serveH2CarrierGroupPinnedStreaming|h2 carrier-group pinned streaming'
  'serveH2CarrierGroupPinnedStreamingInline|h2 carrier-group pinned streaming'
  'serveH2SinglePinnedStreaming|h2 single pinned streaming'
  'StdHandler.serveH1SinglePinnedStreaming|h1 single pinned streaming'
  'Compat.serveH1SinglePinnedBuffered|h1 single pinned buffered'
)
for spec in "${route_axes[@]}"; do
  route="${spec%%|*}"
  axes="${spec#*|}"
  for axis in $axes; do
    require_same_line_ident "$package_readme" matrix-routes "axes-$route-$axis" "$route" "$axis"
  done
done
require_file_fact "$package_readme" matrix-routes handover-variant 'handover'
require_file_fact "$package_readme" matrix-routes dispatch-report-variant '`DispatchReport`'
require_file_fact "$package_readme" matrix-routes h2-default-dispatch '`H2Options.dispatch`'
require_file_fact "$package_readme" matrix-routes h2-default-mailbox 'default `.mailbox`'
require_file_fact "$package_readme" matrix-routes h2-inline-options '`H2InlineOptions`'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-routes: canonical route matrix rows and aliases present\n'
fi

# --- Dispatch-adjacent table and handler/contract type table (package README) ---
group_fail=0
for fact in \
  'Dispatch-adjacent' \
  '`DispatchSelection`' \
  '`DispatchOptions`' \
  '`DispatchRequest`' \
  '`DispatchBody`' \
  '`DispatchHandler`' \
  '`MailboxHandler`' \
  '`RequestMailbox`' \
  '`DispatchReport`' \
  '`Mailbox`' \
  '`DispatchBody.live`' \
  '`BufferedRequest.body : ByteArray`' \
  'streamed response' \
  '`Dispatch.*`' \
  '`H2Options.dispatch`' \
  '`serveH2CarrierGroupPinnedStreaming`' \
  '`serveH2CarrierGroupPinnedStreamingInline`' \
  '`serveH2SinglePinnedStreaming`'; do
  require_file_fact "$package_readme" matrix-dispatch "dispatch-$fact" "$fact"
done
require_file_fact "$package_readme" matrix-dispatch inline-streaming '`.inline`'
require_file_fact "$package_readme" matrix-dispatch mailbox-buffered '`.mailbox`'
require_file_fact "$package_readme" matrix-dispatch handler-table 'Handler'
require_file_fact "$package_readme" matrix-dispatch buffered-vs-core '`Http.Server.BufferedHandler`'
require_file_fact "$package_readme" matrix-dispatch buffered-package '`HttpServerLeanin.BufferedHandler`'
require_file_fact "$package_readme" matrix-dispatch distinct-note 'distinct'
handler_type_pairs=(
  'BufferedHandler|SharedHandler'
  'PinnedStreamingHandler|PinnedHandler'
  'PinnedStreamingUpgradeHandler|PinnedUpgradeHandler'
  'H2StreamingHandler|H2Handler'
  'ReadControls|PinnedReadControls'
)
for pair in "${handler_type_pairs[@]}"; do
  canonical="${pair%%|*}"
  old="${pair#*|}"
  require_same_line "$package_readme" matrix-dispatch "handler-row-$canonical" "\`$canonical\`" "\`$old\`"
done
for unchanged_type in \
  '`RequestLimits`' \
  '`PinnedRequest`' \
  '`PinnedBodyReader`' \
  '`PinnedHandover`' \
  '`PinnedHandlerResult`' \
  '`UpgradeChannel`' \
  '`HandoverRefusal`' \
  '`H2Failure`' \
  '`H2Request`' \
  '`H2BodyReader`' \
  '`H2BodyRead`' \
  '`H2WorkItem`' \
  '`h2InlineResponseBufferLimit`' \
  '`ServerContext`' \
  '`ClientPool`'; do
  require_file_fact "$package_readme" matrix-dispatch "unchanged-$unchanged_type" "$unchanged_type"
done
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-dispatch: dispatch-adjacent and handler/contract type facts present\n'
fi

# --- Old-to-new benchmark vocabulary and focused-driver mapping (package README) ---
group_fail=0
mode_pairs=(
  'h1-serve|h1-carrier-group-pinned-streaming'
  'h1-shared|h1-single-pinned-buffered'
  'h1-shared-group|h1-carrier-group-queued-buffered'
  'h1-pinned-buffered|h1-carrier-group-pinned-buffered'
  'h1-single-pinned|h1-single-pinned-streaming'
  'h1-single-queued|h1-single-queued-buffered'
  'h1-dispatched-1|h1-carrier-group-pinned-dispatch-inline-1'
  'h1-dispatched-n|h1-carrier-group-pinned-dispatch-inline-4'
  'h1-dispatched-mailbox|h1-carrier-group-pinned-dispatch-mailbox'
  'h2-serve|h2-carrier-group-pinned-streaming'
  'h2-inline|h2-carrier-group-pinned-streaming-dispatch-inline'
  'h2-shared|h2-carrier-group-pinned-streaming-inline'
  'ws-serve|h1-carrier-group-pinned-streaming-upgrade'
)
for pair in "${mode_pairs[@]}"; do
  old="${pair%%|*}"
  canonical="${pair#*|}"
  require_same_line "$package_readme" matrix-mapping "mode-row-$old" "\`$old\`" "\`$canonical\`"
done
focused_pairs=(
  'h1-carrier-group-queued-buffered|serveH1CarrierGroupQueuedBuffered'
  'h1-carrier-group-pinned-buffered|serveH1CarrierGroupPinnedBuffered'
  'h1-single-queued-buffered|serveH1SingleQueuedBuffered'
  'h1-single-pinned-streaming|serveH1SinglePinnedStreaming'
  'h2-carrier-group-pinned-streaming-inline|serveH2CarrierGroupPinnedStreamingInline'
)
for pair in "${focused_pairs[@]}"; do
  canonical_arm="${pair%%|*}"
  route="${pair#*|}"
  require_file_fact "$package_readme" matrix-mapping "focused-arm-$canonical_arm" "$canonical_arm"
  require_file_fact "$package_readme" matrix-mapping "focused-route-$route" "$route"
done
for arm_token in \
  'h1-carrier-group-pinned-streaming' \
  'h1-single-pinned-buffered' \
  'h1-carrier-group-pinned-buffered' \
  'h1-carrier-group-queued-buffered' \
  'h1-single-pinned-streaming' \
  'h1-single-queued-buffered' \
  'h1-carrier-group-pinned-dispatch-inline-1' \
  'h1-carrier-group-pinned-dispatch-inline-4' \
  'h1-carrier-group-pinned-dispatch-mailbox' \
  'h2-carrier-group-pinned-streaming' \
  'h2-carrier-group-pinned-streaming-m1' \
  'h2-carrier-group-pinned-streaming-4' \
  'h2-carrier-group-pinned-streaming-dispatch-inline' \
  'h2-carrier-group-pinned-streaming-dispatch-inline-m1' \
  'h2-carrier-group-pinned-streaming-dispatch-inline-4' \
  'h2-carrier-group-pinned-streaming-inline' \
  'h2-carrier-group-pinned-streaming-inline-m1' \
  'h2-carrier-group-pinned-streaming-inline-4' \
  'h1-carrier-group-pinned-streaming-upgrade' \
  'h1-carrier-group-queued-buffered-1' \
  'h1-carrier-group-queued-buffered-2' \
  'h1-carrier-group-queued-buffered-4' \
  'h1-carrier-group-queued-buffered-8' \
  'h1-carrier-group-pinned-buffered-1' \
  'h1-single-queued-buffered-1' \
  'h1-single-pinned-streaming-1' \
  'h2-carrier-group-pinned-streaming-inline-1'; do
  require_file_fact "$package_readme" matrix-mapping "arm-$arm_token" "$arm_token"
done
require_same_line3 "$package_readme" matrix-mapping disambiguation-matrix-arm '`h1-shared`' '`h1-single-pinned-buffered`' '`serveH1SinglePinnedBuffered`'
require_same_line3 "$package_readme" matrix-mapping disambiguation-focused-arm '`h1-shared-n`' '`h1-carrier-group-queued-buffered`' '`serveH1CarrierGroupQueuedBuffered`'
require_file_fact "$package_readme" matrix-mapping h1-old-shape-driver 'run-h1-old-shape.sh'
require_file_fact "$package_readme" matrix-mapping h1-compat-driver 'not a matrix route cell'
require_file_fact "$package_readme" matrix-mapping h1-callgrind-driver 'run-h1-callgrind.sh'
require_file_fact "$package_readme" matrix-mapping h2-callgrind-driver 'run-h2-callgrind.sh'
require_file_fact "$package_readme" matrix-mapping paired-h2-driver 'run-paired-h2-serving.sh'
require_file_fact "$package_readme" matrix-mapping paired-serving-driver 'run-paired-serving.sh'
require_file_fact "$package_readme" matrix-mapping paired-serving-default 'h1-carrier-group-pinned-dispatch-mailbox'
require_file_fact "$package_readme" matrix-mapping websocket-driver 'run-websocket-bench.sh'
require_file_fact "$package_readme" matrix-mapping client-facade-driver 'client-facade-bench.sh'
require_file_fact "$package_readme" matrix-mapping client-perf-out-of-scope 'out of scope'
require_same_line "$package_readme" matrix-mapping legacy-alias-policy 'deprecated' 'input alias'
require_same_line "$package_readme" matrix-mapping legacy-alias-policy-canonical 'canonical' 'emit'
require_file_fact "$package_readme" matrix-mapping legacy-alias-legacy 'legacy'
require_file_fact "$package_readme" matrix-mapping filenames-stable 'Script, contract and executable filenames stay unchanged'
require_file_fact "$package_readme" matrix-mapping anchor-arms 'node-h1'
require_file_fact "$package_readme" matrix-mapping anchor-hyper 'hyper-h1'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-mapping: benchmark vocabulary and focused-driver mapping present\n'
fi

# --- Compatibility/deprecation policy, LeanIn mapping, annotation policy ---
group_fail=0
for fact in \
  '@[deprecated' \
  'same namespace' \
  'supported for this release' \
  'later major-version cleanup' \
  'tests/suite' \
  'bench/H1Decompose.lean' \
  'warnings are acceptable' \
  'telescope'; do
  require_file_fact "$package_readme" matrix-compat "compat-$fact" "$fact"
done
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-compat: compatibility and deprecation policy present\n'
fi

group_fail=0
for fact in \
  'Runtime.serveGroupCarriers' \
  'serveGroupCarriersWithReport' \
  'serveGroupCarriersShared' \
  'Runtime.serveSingleOwner' \
  'Runtime.servePinned' \
  'serveUntilStopped' \
  'startCarriersFrom' \
  'spawnShared' \
  'Conn.serveBody' \
  'LeanIn/Http' \
  'v0.10.1' \
  'v0.26.1' \
  '`serveGroupCarriersPinned`' \
  'no LeanIn upstream rename issue is warranted' \
  'LeanIn.Http' \
  'runtime names unchanged'; do
  require_file_fact "$package_readme" matrix-leanin "leanin-$fact" "$fact"
done
require_same_line_ident "$package_readme" matrix-leanin package-serve-pinned-distinction 'servePinned' 'Runtime.servePinned'
require_same_line_ident "$package_readme" matrix-leanin old-helper-wrapped 'servePinned' 'Runtime.serveGroupCarriers'
require_same_line "$package_readme" matrix-leanin canonical-helper-wrapped 'serveGroupCarriersPinned' 'Runtime.serveGroupCarriers'
leanin_route_pairs=(
  'serveH1SinglePinnedBuffered|Runtime.serveSingleOwner'
  'serveH1SinglePinnedStreaming|Runtime.servePinned'
  'serveH2SinglePinnedStreaming|Runtime.servePinned'
  'serveH1CarrierGroupPinnedStreaming|Runtime.serveGroupCarriers'
  'serveH1CarrierGroupPinnedStreamingUpgrade|Runtime.serveGroupCarriers'
  'serveH1CarrierGroupPinnedBuffered|Runtime.serveGroupCarriers'
  'serveH1CarrierGroupPinnedDispatch|Runtime.serveGroupCarriersWithReport'
  'serveH1CarrierGroupPinnedDispatchWithReport|serveGroupCarriersWithReport'
  'serveH2CarrierGroupPinnedStreaming|Runtime.serveGroupCarriers'
  'serveH2CarrierGroupPinnedStreamingInline|Runtime.serveGroupCarriers'
  'serveH1CarrierGroupQueuedBuffered|serveGroupCarriersShared'
  'StdHandler|Runtime.serveUntilStopped'
  'Compat|Runtime.serveUntilStopped'
)
for pair in "${leanin_route_pairs[@]}"; do
  route="${pair%%|*}"
  primitive="${pair#*|}"
  require_same_line_ident "$package_readme" matrix-leanin "leanin-map-$route" "$route" "$primitive"
done
queued_single_route='serveH1SingleQueuedBuffered'
for primitive in 'Listener.bind' 'startCarriersFrom' 'spawnShared' 'Conn.serveBody'; do
  require_same_line_ident "$package_readme" matrix-leanin "leanin-map-$queued_single_route-$primitive" "$queued_single_route" "$primitive"
done
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-leanin: LeanIn upstream primitive mapping and issue decision present\n'
fi

group_fail=0
for fact in \
  'Historical benchmark naming' \
  'historical records' \
  'do not rewrite' \
  'host metadata' \
  'section headings' \
  'command lines' \
  'accepted legacy input' \
  'current/prospective' \
  'canonical tokens and canonical route names'; do
  require_file_fact "$package_readme" matrix-history "policy-$fact" "$fact"
done
require_file_fact "$package_readme" matrix-history performance-doc 'docs/PERFORMANCE.md'
require_file_fact "$package_readme" matrix-history h1-doc 'bench/scripts/H1-VERIFICATION.md'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS matrix-history: historical-row annotation policy present\n'
fi

# --- Document inventory pointers and cross-document facts ---
group_fail=0
require_file_fact "$root_readme" docs-new-names glossary-pointer 'Route-matrix glossary'
require_file_fact "$root_readme" docs-new-names package-pointer 'packages/http-server-leanin/README.md'
for route in \
  'serveH1CarrierGroupPinnedStreaming' \
  'serveH1CarrierGroupPinnedStreamingUpgrade' \
  'serveH1CarrierGroupPinnedBuffered' \
  'serveH1CarrierGroupQueuedBuffered' \
  'serveH1CarrierGroupPinnedDispatch' \
  'serveH1CarrierGroupPinnedDispatchWithReport' \
  'serveH1SinglePinnedBuffered' \
  'serveH1SinglePinnedStreaming' \
  'serveH1SingleQueuedBuffered' \
  'serveH2CarrierGroupPinnedStreaming' \
  'serveH2CarrierGroupPinnedStreamingInline' \
  'serveH2SinglePinnedStreaming'; do
  require_file_fact "$root_readme" docs-new-names "root-route-$route" "$route"
done
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS docs-new-names: root README route names and glossary pointer present\n'
fi

group_fail=0
require_file_fact "$agents" docs-agents glossary-pointer 'Route-matrix glossary'
require_file_fact "$agents" docs-agents package-pointer 'packages/http-server-leanin/README.md'
require_file_fact "$agents" docs-agents history-policy 'Historical benchmark naming'
agents_behavior="$(awk '$0 == "## Behavior" {on=1; next} on && /^## / {exit} on' "$agents")"
agents_checks="$(awk '$0 == "## Checks" {on=1; next} on && /^## / {exit} on' "$agents")"
require_agents_behavior_fact() {
  local name="$1" text="$2"
  if ! printf '%s\n' "$agents_behavior" | grep -qF -- "$text"; then
    printf 'FAIL docs-agents: missing %s in Behavior (%s)\n' "$name" "$text" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
require_agents_checks_fact() {
  local name="$1" text="$2"
  if ! printf '%s\n' "$agents_checks" | grep -qF -- "$text"; then
    printf 'FAIL docs-agents: missing %s in Checks (%s)\n' "$name" "$text" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
}
for route in \
  'serveH1CarrierGroupPinnedStreaming' \
  'serveH1CarrierGroupPinnedBuffered' \
  'serveH1CarrierGroupQueuedBuffered' \
  'serveH1SinglePinnedBuffered' \
  'serveH1SinglePinnedStreaming' \
  'serveH1SingleQueuedBuffered' \
  'serveH2CarrierGroupPinnedStreaming' \
  'serveH2CarrierGroupPinnedStreamingInline' \
  'serveH2SinglePinnedStreaming'; do
  require_agents_behavior_fact "agents-behavior-route-$route" "$route"
done
for handler in \
  'BufferedHandler' \
  'PinnedStreamingHandler' \
  'H2StreamingHandler' \
  'ReadControls'; do
  require_agents_behavior_fact "agents-behavior-handler-$handler" "$handler"
done
for route in \
  'serveH1CarrierGroupPinnedBuffered' \
  'serveH1CarrierGroupQueuedBuffered' \
  'serveH1SinglePinnedBuffered' \
  'serveH1SinglePinnedStreaming' \
  'serveH1SingleQueuedBuffered' \
  'serveH2CarrierGroupPinnedStreaming' \
  'serveH2CarrierGroupPinnedStreamingInline' \
  'serveH2SinglePinnedStreaming'; do
  require_agents_checks_fact "agents-checks-route-$route" "$route"
done
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS docs-agents: AGENTS.md route matrix pointer and canonical descriptions present\n'
fi

group_fail=0
require_file_fact "$performance" docs-performance glossary-pointer 'packages/http-server-leanin/README.md'
require_file_fact "$performance" docs-performance history-policy 'Historical benchmark naming'
for mode in \
  'h1-single-pinned-buffered' \
  'h1-carrier-group-queued-buffered' \
  'h1-carrier-group-pinned-buffered' \
  'h1-single-queued-buffered' \
  'h1-single-pinned-streaming' \
  'h1-carrier-group-pinned-streaming' \
  'h1-carrier-group-pinned-dispatch-mailbox' \
  'h1-carrier-group-pinned-streaming-upgrade' \
  'h2-carrier-group-pinned-streaming' \
  'h2-carrier-group-pinned-streaming-inline' \
  'h2-carrier-group-pinned-streaming-dispatch-inline'; do
  require_file_fact "$performance" docs-performance "performance-mode-$mode" "$mode"
done
require_file_fact "$performance" docs-performance historical-old-row '| h1-shared | d1 | 1 | 216820 | 5000.0 | 43364.20 | req/s = requests * 1000 / elapsed_ms |'
require_file_fact "$performance" docs-performance historical-old-meta 'oldshape-meta arms=h1-shared,h1-compat,node-h1'
require_file_fact "$performance" docs-performance historical-old-command 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS docs-performance: PERFORMANCE route matrix pointer, annotation, and historical anchors present\n'
fi

group_fail=0
require_file_fact "$h1_verification" docs-h1 glossary-pointer 'packages/http-server-leanin/README.md'
require_file_fact "$h1_verification" docs-h1 history-policy 'Historical benchmark naming'
for fact in \
  'h1-single-pinned-buffered' \
  'serveH1SinglePinnedBuffered' \
  'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered' \
  'h1-compat' \
  'not a matrix route cell'; do
  require_file_fact "$h1_verification" docs-h1 "h1-$fact" "$fact"
done
require_same_line "$h1_verification" docs-h1 legacy-alias-policy-deprecated 'deprecated' 'input alias'
require_same_line "$h1_verification" docs-h1 legacy-alias-policy-legacy 'legacy' 'input alias'
require_file_fact "$h1_verification" docs-h1 historical-old-row '| h1-shared | d1 | 1 | 68375 | 5000.5 | 13673.62 |'
require_file_fact "$h1_verification" docs-h1 historical-old-command 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS docs-h1: H1-VERIFICATION route matrix pointer, canonical current prose, annotation, and historical anchors present\n'
fi

group_fail=0
require_file_fact "$transport_leanin" docs-transport "client-facade-mode-h2" 'h2-carrier-group-pinned-streaming'
require_file_fact "$transport_leanin" docs-transport "client-facade-mode-h1" 'h1-single-pinned-buffered'
require_file_fact "$transport_leanin" docs-transport client-facade-legacy 'h2-serve'
require_file_fact "$transport_leanin" docs-transport client-facade-legacy-h1 'h1-shared'
require_file_fact "$transport_leanin" docs-transport client-facade-alias-policy 'legacy'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS docs-transport: transport-leanin README canonical client-facade modes present\n'
fi

# --- Whole-document guards ---
group_fail=0
for checked_doc in \
  "$package_readme" "$root_readme" "$agents" "$performance" \
  "$h1_verification" "$transport_leanin" "$transport_std"; do
  if guard_process_vocab "$checked_doc"; then
    printf 'FAIL guards: process vocabulary in %s\n' "$checked_doc" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
  if guard_local_home_path "$checked_doc"; then
    printf 'FAIL guards: local path in %s\n' "$checked_doc" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
  if guard_dag_v023_path "$checked_doc"; then
    printf 'FAIL guards: dag-v023 path in %s\n' "$checked_doc" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
  if guard_scratch_path "$checked_doc"; then
    printf 'FAIL guards: scratch path in %s\n' "$checked_doc" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
  if guard_escape_artifacts "$checked_doc"; then
    printf 'FAIL guards: escape artifact in %s\n' "$checked_doc" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
  if guard_follow_on_item_names "$checked_doc"; then
    printf 'FAIL guards: follow-on item name in %s\n' "$checked_doc" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
done
for plan_doc in "$agents" "$performance" "$h1_verification"; do
  if guard_plan_vocab "$plan_doc"; then
    printf 'FAIL guards: plan vocabulary in %s\n' "$plan_doc" >&2
    fail=$((fail + 1))
    group_fail=1
  fi
done
if guard_transport_std_bench "$transport_std"; then
  printf 'FAIL guards: stale benchmark passage in %s\n' "$transport_std" >&2
  fail=$((fail + 1))
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards: no forbidden vocabulary, local paths, escape artifacts, or stale transport-std bench passage\n'
fi

if [ "$fail" -ne 0 ]; then
  exit 1
fi
exit 0

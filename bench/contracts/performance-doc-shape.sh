#!/usr/bin/env bash
# shellcheck disable=SC2016
# shellcheck disable=SC2329
# Contract: the performance document carries the recorded baseline with its
# construction, fairness rule, cadence, and reproduction commands.
#
# Actor: a reader of docs/PERFORMANCE.md — the repository's first performance
# record and the documented entry point for reproducing it.
# Boundary: the document's bytes — headings, required facts, reproduction
# commands, vocabulary. Recorded documentation facts are asserted — the
# recorded LaneHandoff figures, the final H1 verification facts, the final
# client facade benchmark and verification facts, and the preserved historical
# H1-adoption and client facade lines — while bench driver shape/behavior and
# all other bench baseline values are never asserted.
# Outcome: the document exists, is mdformat-clean, carries the required
# headings and facts (the byte-identical body digest, the verified TCP_NODELAY
# symmetry citation, the reference-instance cadence, the hyper runtime-model
# gap framing, the workstation-baseline caveat, the carrier-snapshot
# Construction corroboration and cadence), carries the paired workstation
# section heading and its construction facts, the W14 machine-line attribution
# section heading with its section-scoped construction, attribution,
# measurement, residual, and limits facts, names the real reproduction
# commands including both paired commands and the three-arm paired command,
# keeps the historical cross-run note with its old figures and commits,
# contains no superseded busy-spin figures, no process vocabulary, and no
# cross-run two-column h2-serve-4 headline row. It also carries the WebSocket
# echo and throughput section heading and construction facts, the updated
# 32-arm WebSocket Construction bullet facts, the Reference instance cadence
# concurrent trigger, the Reproducing WebSocket option/default and concurrent
# command facts, the WebSocket concurrent echo section heading and its caveat,
# construction, median, raw-table, limits, and cadence facts, the Paired
# LaneHandoff mailbox run heading, its construction bullet and intro mention,
# its raw tables, medians, decision/attribution, limits and cadence facts, its
# reproducing commands, the final H1 verification section heading and its
# section-scoped construction, host, command, recorded metadata and table,
# callgrind summary with row-local ratio unit/construction cells and numeric
# ratio relation checks, ratio unit and construction definitions, limits, and
# cadence facts, the final client facade benchmark and verification section
# heading and its construction, host, commands, script hash, recorded
# metadata, raw and summary tables with row-local ratio unit/construction
# cells, ratio unit and construction definition,
# verification commands and row outcomes, limits, and cadence facts,
# preserving the earlier H1 adoption and historical client facade sections,
# the H1 verification fixture reproduction commands, and the added
# whole-document guards. It also carries the focused carrier-group scaling
# harness section with its seventeen-arm construction, route/axis mapping,
# metadata, dry-run, baseline-preservation, and command facts, the
# single-queued and single-pinned route and contract facts, and the
# whole-document guards. It also carries the focused client performance harness
# section with its heading order, construction, arm and workload definitions,
# backpressure limit, metadata, commands, pending reference baseline, limits,
# and cadence facts, asserts that section records no reference-instance baseline
# rows, and carries the section's no-baseline-row and whole-document guards. It
# also carries the LeanIn H2 duplex receive-cancellation finding subsection with
# its issue #211 production race evidence, symptoms, stability, server strace,
# pre-optimization finding/limit, stable-arm bounded-contract scope and exact
# n4/n8 H2 duplex exemptions, full harness/matrix selectability, pending
# canonical baseline stable-arm choice/limitation, and revisit-after-fix facts.
# Run from the repository root.
set -u

fail=0
doc="docs/PERFORMANCE.md"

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

guard_busy_spin() {
  grep -qi 'busy-spin' "$1"
}
guard_early_process_vocab() {
  grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal)\b' "$1"
}
guard_historical_cross_run_row() {
  grep -qF -- '| `h2-serve-4` | 7450.125 (7128.55–7771.70) | 4183.57' "$1"
}
guard_v021_h2_row() {
  local section
  section="$(sed -n '/^## Recorded workstation development-loop run at LeanIn v0\.21\.0$/,/^## Paired workstation run:/{/^## Paired workstation run:/d;p}' "$1")"
  printf '%s\n' "$section" | grep -qE '^\| `h2-serve-4` \|'
}
guard_focused_client_baseline_rows() {
  local path="$1" section
  section="$(awk '/^## Focused client performance harness$/ {on=1; next} on && /^## / {exit} on' "$path")"
  if [ -z "$section" ]; then
    return 1
  fi
  if printf '%s\n' "$section" | grep -qE '^\|.*(req/s|median|p50|p99|round[[:space:]]+[0-9]|TBD|TODO|placeholder|<pending>).*\|[[:space:]]*$'; then
    return 0
  fi
  printf '%s\n' "$section" | grep -qE '^\|.*(`?(bodyless|small|upload|streaming|duplex|subscription|handshake|backpressure)`?).*\|[[:space:]]*[0-9]+\.[0-9]+[[:space:]]*\|'
}
guard_end_forbidden_vocab() {
  grep -qE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b' "$1"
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
guard_callgrind_separator_row() {
  printf '%s\n' "$1" | grep -qE '^\|[[:space:]]*:?-+:?[[:space:]]*(\|[[:space:]]*:?-+:?[[:space:]]*){8}\|$'
}
guard_harness_owner_pinned() {
  grep -qF -e 'owner-pinned carrier-group buffered h1 shape is not an arm' -e 'owner-pinned carrier-group buffered h1 shape are not arms' "$1"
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

cp -- "$control_clean" "$control_tmp/dirty-busy-spin.md"
printf '\nbusy-spin\n' >>"$control_tmp/dirty-busy-spin.md"
check_absence_control busy-spin guard_busy_spin "$control_tmp/dirty-busy-spin.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-early-vocab.md"
printf '\nplanner\n' >>"$control_tmp/dirty-early-vocab.md"
check_absence_control early-process-vocabulary guard_early_process_vocab "$control_tmp/dirty-early-vocab.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-end-vocab.md"
printf '\nW13\n' >>"$control_tmp/dirty-end-vocab.md"
check_absence_control end-plan-vocabulary guard_end_forbidden_vocab "$control_tmp/dirty-end-vocab.md" "$control_clean"

cp -- "$control_clean" "$control_tmp/dirty-cross-run-row.md"
printf '\n| `h2-serve-4` | 7450.125 (7128.55–7771.70) | 4183.57\n' >>"$control_tmp/dirty-cross-run-row.md"
check_absence_control cross-run-two-column-row guard_historical_cross_run_row "$control_tmp/dirty-cross-run-row.md" "$control_clean"

awk '/^## Recorded workstation development-loop run at LeanIn v0\.21\.0$/ {print; print "| `h2-serve-4` | 1 | 2 |"; next} {print}' "$control_clean" >"$control_tmp/dirty-v021-row.md"
check_absence_control v021-section-h2-row guard_v021_h2_row "$control_tmp/dirty-v021-row.md" "$control_clean"

printf '%s\n' 'synthetic clean carrier-group control text' >"$control_tmp/clean-owner-pinned.md"
printf '%s\n' 'owner-pinned carrier-group buffered h1 shape is not an arm' >"$control_tmp/dirty-owner-pinned-singular.md"
check_absence_control stale-owner-pinned-singular guard_harness_owner_pinned "$control_tmp/dirty-owner-pinned-singular.md" "$control_tmp/clean-owner-pinned.md"
printf '%s\n' 'owner-pinned carrier-group buffered h1 shape are not arms' >"$control_tmp/dirty-owner-pinned-plural.md"
check_absence_control stale-owner-pinned-plural guard_harness_owner_pinned "$control_tmp/dirty-owner-pinned-plural.md" "$control_tmp/clean-owner-pinned.md"

printf '## Focused client performance harness\n\nNo baseline rows.\n\n## Reproducing\n' >"$control_tmp/clean-focused-client-baseline.md"
printf '%s\n' \
  '## Focused client performance harness' \
  '' \
  '| Arm | Workload | Median req/s | p50 | p99 |' \
  '| --- | --- | --- | --- | --- |' \
  '| `lean-client-n1` | `bodyless` | 1234.56 | 1000 | 2000 |' \
  '' \
  '## Reproducing' >"$control_tmp/dirty-focused-client-baseline.md"
check_absence_control focused-client-baseline-rows guard_focused_client_baseline_rows "$control_tmp/dirty-focused-client-baseline.md" "$control_tmp/clean-focused-client-baseline.md"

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

callgrind_sep_ok=1
if ! guard_callgrind_separator_row '| --- | --- | --- | --- | --- | --- | --- | --- | --- |'; then
  printf 'FAIL self-control: callgrind-separator detector rejected nine-cell delimiter\n' >&2
  callgrind_sep_ok=0
fi
if guard_callgrind_separator_row '| --- | --- | --- | --- | --- | --- | --- | --- |'; then
  printf 'FAIL self-control: callgrind-separator detector accepted eight-cell delimiter\n' >&2
  callgrind_sep_ok=0
fi
if guard_callgrind_separator_row '| arm | side | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | unit | unit |'; then
  printf 'FAIL self-control: callgrind-separator detector accepted non-delimiter pipe row\n' >&2
  callgrind_sep_ok=0
fi
if [ "$callgrind_sep_ok" -eq 1 ]; then
  printf 'PASS self-control: callgrind-separator detector accepts nine-cell delimiter and rejects malformed rows\n'
else
  printf 'FAIL self-control: callgrind-separator detector accepts nine-cell delimiter and rejects malformed rows\n' >&2
  control_fail=1
fi

if [ "$control_fail" -ne 0 ]; then
  printf 'FAIL self-control: absence detector control failed\n' >&2
  exit 1
fi
rm -rf -- "$control_tmp"
trap - EXIT

if ! nix develop "path:$PWD" -c treefmt --ci "$doc" >/dev/null 2>&1; then
  printf 'FAIL doc: not mdformat-clean\n' >&2
  fail=1
else
  printf 'PASS doc: mdformat-clean\n'
fi

require_heading() {
  if ! grep -qxF "$2" "$doc"; then
    printf 'FAIL headings: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_heading performance '# Performance'
require_heading construction '## Construction'
require_heading reference '## Reference instance'
require_heading fairness '## Fairness'
require_heading headline '## Headline rows'
require_heading serving '### Serving routes'
require_heading dispatcher '### Outbound dispatcher'
require_heading micro '### Pure-core microbenchmarks'
require_heading reproducing '## Reproducing'
require_heading paired '## Paired workstation run: h2-serve-4 (LeanIn v0.20.0 vs v0.21.0)'
if [ "$fail" -eq 0 ]; then
  printf 'PASS headings: all required headings present\n'
fi

require_fact() {
  if ! grep -qF -- "$2" "$doc"; then
    printf 'FAIL facts: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_fact body-digest '9b91e8309abf484f604c37fc6794310bb18cd8e554d45a26316104d903e312e2'
require_fact netuv-citation 'netuv.c:2459'
require_fact reference-instance 'The canonical figures come from a leased reference gcloud instance'
require_fact reference-cadence 'the next run on the leased reference gcloud instance'
require_fact runtime-model-gap "Lean's runtime model"
require_fact not-http-work 'not HTTP work'
require_fact no-rivalry 'no rivalry is claimed'
require_fact workstation-caveat 'workstation development-loop baselines'
require_fact byte-identical 'byte-identical'
require_fact parse-slice 'parseRequestHead'
require_fact carrier-bullet 'Carrier snapshot rows (diagnostic, never asserted).'
require_fact carrier-api '`Executor.carrierSnapshot`/`Executor.carrierSnapshots`'
require_fact carrier-api-version 'plain-executor snapshot API (LeanIn `v0.21.0`, upstream #212)'
require_fact carrier-row-serve 'serve-carrier'
require_fact carrier-row-dispatcher 'dispatcher-carrier'
require_fact carrier-row-matrix 'matrix-carrier'
require_fact carrier-field-worker-index 'worker_index'
require_fact carrier-field-park-count 'park_count'
require_fact carrier-field-unpark-count 'unpark_count'
require_fact carrier-field-queue-depth 'queue_depth'
require_fact carrier-field-pinned-depth 'pinned_depth'
require_fact carrier-independent-read 'independent approximate read at snapshot time'
require_fact carrier-not-atomic 'not one atomic view'
require_fact carrier-no-clock 'no clock is read'
require_fact carrier-plain-and-metered 'available on plain and metered executors alike'
require_fact carrier-metrics-untouched 'leaves the metered `Metrics.carriers` counters untouched'
require_fact carrier-never-metered-only 'never confined to a metered-only run'
require_fact carrier-diagnostic-corroboration 'diagnostic corroboration of CPU'
require_fact carrier-burn-vs-parked 'burn versus parked waiting per carrier, never headline throughput'
require_fact carrier-values-never 'their values are never'
require_fact carrier-cadence-serving 'cadence=after-route-return-before-executor-stop'
require_fact carrier-cadence-dispatcher 'cadence=after-pass-before-executor-stop'
require_fact carrier-dispatcher-warmup 'including the discard warmup baseline pass 0'
require_fact carrier-dispatcher-adjacency 'immediately before its `dispatcher <arm> <pass>` summary line'
require_fact carrier-matrix-adjacency "immediately after that arm's \`matrix\` row"
require_fact carrier-anchors-warmup-none 'anchors and warmup rounds emit none'
if [ "$fail" -eq 0 ]; then
  printf 'PASS facts: required construction facts present\n'
fi

paired_section="$(awk '/^## Paired workstation run: h2-serve-4 \(LeanIn v0\.20\.0 vs v0\.21\.0\)$/ {on=1; next} on && /^## / {exit} on' "$doc")"
require_paired_fact() {
  if ! printf '%s\n' "$paired_section" | grep -qF -- "$2"; then
    printf 'FAIL paired-facts: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_paired_fact paired-commit-a '397cca4896bb801d9da01a222d12e454639e60c8'
require_paired_fact paired-commit-b '028bf276b7141a1f05ea0bdd4460bb70129289a7'
require_paired_fact paired-leanin-pin-a 'b9ec88b8493b9e88fd1b176dc33f65e44a869aac'
require_paired_fact paired-leanin-pin-b '65072940b3526cebdc3ae7163676362059f760ce'
require_paired_fact paired-sctls-pin 'bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_paired_fact paired-same-session 'Construction: one session'
require_paired_fact paired-alternation 'on the same host, alternating A then B'
require_paired_fact paired-rounds 'three rounds (A B A B A B)'
require_paired_fact paired-h2load 'h2load -n 4000 -p h2c -m 8 -c 4'
require_paired_fact paired-warmup 'one discard 1000-request warmup runs on each arm'
require_paired_fact paired-loadavg '`/proc/loadavg`, first field'
require_paired_fact paired-load-columns '| Load before | Load after |'
require_paired_fact paired-higher-arm 'Arm A recorded the higher req/s in'
require_paired_fact paired-higher-all-rounds-no-causal 'all three rounds; no causal attribution beyond the recorded paired numbers is claimed.'
if [ "$fail" -eq 0 ]; then
  printf 'PASS paired-facts: paired heading and construction facts present\n'
fi

require_command() {
  if ! grep -qF -- "$2" "$doc"; then
    printf 'FAIL reproducing: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_command matrix-driver 'bench/scripts/run-serving-matrix.sh'
require_command dispatcher 'lake exe bench-dispatcher'
require_command decomp 'lake exe bench-h2-decomp'
require_command micro-h1 'lake exe bench-h1-head-parse'
require_command micro-frames 'lake exe bench-h2-frame-decode'
require_command micro-encode 'lake exe bench-hpack-encode'
require_command micro-decode 'lake exe bench-hpack-decode'
require_command contract-toolchains 'bench/contracts/devshell-toolchains.sh'
require_command contract-microbench 'bench/contracts/microbench-structure.sh'
require_command contract-serving 'bench/contracts/serving-modes.sh'
require_command contract-matrix 'bench/contracts/serving-matrix-shape.sh'
require_command contract-anchors 'bench/contracts/anchor-servers.sh'
require_command contract-dispatcher 'bench/contracts/dispatcher-shape.sh'
if [ "$fail" -eq 0 ]; then
  printf 'PASS reproducing: real invocations named\n'
fi

require_reproducing_command() {
  if ! sed -n '/^## Reproducing$/,$p' "$doc" | grep -qF -- "$2"; then
    printf 'FAIL reproducing-paired: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_reproducing_command paired-driver 'bench/scripts/run-paired-h2-serve-4.sh'
require_reproducing_command contract-paired 'bench/contracts/paired-h2-serve-4-shape.sh'
if [ "$fail" -eq 0 ]; then
  printf 'PASS reproducing-paired: paired driver and contract named\n'
fi

if guard_busy_spin "$doc"; then
  printf 'FAIL supersession: busy-spin construction or figures present\n' >&2
  fail=1
fi
if guard_early_process_vocab "$doc"; then
  printf 'FAIL vocabulary: process vocabulary present\n' >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS guards: no superseded figures, no process vocabulary\n'
fi

require_historical_fact() {
  if ! grep -qF -- "$2" "$doc"; then
    printf 'FAIL historical: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_historical_fact historical-label 'Historical note: the earlier cross-run `h2-serve-4` pair'
require_historical_fact historical-v020-figure '7450.125 req/s (7128.55–7771.70)'
require_historical_fact historical-v021-figure '4183.57 req/s (3631.57–4735.56)'
require_historical_fact historical-v020-commit ' at `397cca4`'
require_historical_fact historical-v021-commit '`028bf27` (pinned-route event awaits'

if guard_historical_cross_run_row "$doc"; then
  printf 'FAIL supersession: cross-run two-column h2-serve-4 row present as headline\n' >&2
  fail=1
fi
if guard_v021_h2_row "$doc"; then
  printf 'FAIL supersession: v0.21.0 section still carries a headline h2-serve-4 row\n' >&2
  fail=1
fi
if [ "$fail" -eq 0 ]; then
  printf 'PASS paired-guards: historical note present, cross-run two-column row absent\n'
fi

require_heading h1-decomp '## Recorded workstation development-loop HTTP/1.1 serving-cost decomposition'

h1_section="$(awk '/^## Recorded workstation development-loop HTTP\/1\.1 serving-cost decomposition$/ {on=1; next} on && /^## / {exit} on' "$doc")"
require_h1_fact() {
  if ! printf '%s\n' "$h1_section" | grep -qF -- "$2"; then
    printf 'FAIL h1-facts: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_h1_fact h1-caveat-no-attribution 'canonical reference-instance rows and the historical sections above are unchanged; no cross-run'
require_h1_fact h1-construction 'Construction: recorded by `bench-h1-decomp` run'
require_h1_fact h1-peer 'against a `bench-serving --mode h1-shared` peer (1 carrier, fixed 200-byte body) on loopback'
require_h1_fact h1-peer-exit 'the instrument exited 0 and the peer exited 0 after stdin EOF.'
require_h1_fact h1-inmemory-mirror 'The four component rows are in-memory mirrors over public surfaces over the fixed workload: a'
require_h1_fact h1-request-workload 'bodyless `GET /` with the four fixed request headers (`Host`, `User-Agent`, `Accept`,'
require_h1_fact h1-small-allocs-heartbeat 'Each row also reports `small-allocs/op` from `IO.getNumHeartbeats` reads taken'
require_h1_fact h1-cycle-carrier "The cycle is client-observed through the repository's public persistent HTTP/1.1 carrier"
require_h1_fact h1-warm-connection 'one warm persistent keep-alive connection to the same'
require_h1_fact h1-warmup-excluded 'discard warmup requests excluded before the'
require_h1_fact h1-timed-sequential 'timed requests, then 1000 timed requests strictly one at a time on that same warm connection.'
require_h1_fact h1-connect-excluded 'TCP connect/accept and connection close are excluded from timing. For each timed request the'
require_h1_fact h1-remainder-computation "computed per pass as that pass's cycle \`ns/op\` minus the same pass's in-memory \`parse-head\`,"
require_h1_fact h1-remainder-socket '`handler`, and `response-encode` `ns/op` values; the `socket-write` row is reported alongside'
require_h1_fact h1-response-encode-mirror-public 'a bench-side mirror of the private `HttpServerLeanin.Server.writeResponseBuffered` path over public `Http.Server.Response`, `Http.Header`, and `Http.H1.encodeResponseHead`, isolated from the socket:'
require_h1_fact h1-limits-single-connection '**Limits:** the cycle is a single warm persistent keep-alive connection with one outstanding'
require_h1_fact h1-limits-exclusions 'sequential client request at a time; it excludes connection accept/connect, connection close,'
require_h1_fact h1-not-h2load-matrix 'It is not the four-client `h2load` serving-matrix construction, so its'
require_h1_fact h1-mirror-not-route 'mirrors and the route itself is not instrumented. The `response-encode` row mirrors the private'
require_h1_fact h1-response-encode-limits '`writeResponseBuffered` validation, filtering, drain, and encode path over public surfaces and'
require_h1_fact h1-response-encode-excludes "excludes the socket send and the route's connection-reuse decision."
require_h1_fact h1-parse-head-limit "the four-header microbenchmark heads while the cycle's rendered request head differs. The"
require_h1_fact h1-socket-write-alongside '`socket-write` row is a one-way loopback response write reported alongside and not subtracted'
require_h1_fact h1-remainder-contents 'the server route read/framing/body/reuse dispatch and `ServerContext`/blocking-pool crossings,'
if [ "$fail" -eq 0 ]; then
  printf 'PASS h1-facts: h1 decomposition section facts present\n'
fi

baseline_para="$(printf '%s\n' "$h1_section" | awk '/^\*\*Baseline provenance:\*\*/ {on=1} on && /^$/ {exit} on')"
require_baseline_fact() {
  if ! printf '%s\n' "$baseline_para" | grep -qF -- "$2"; then
    printf 'FAIL h1-baseline: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_baseline_fact baseline-workstation-rows 'parse share refer to the recorded workstation development-loop baseline rows in this document:'
require_baseline_fact baseline-h1-shared '`h1-shared`'
require_baseline_fact baseline-h1-head-parse '`bench-h1-head-parse`'
require_baseline_fact baseline-reference-rows 'reference-instance canonical rows'
require_baseline_fact baseline-not-mixed 'Pure-core microbenchmarks — come from a different machine and run and are not mixed with the'
require_baseline_fact baseline-own-attribution "The new instrument's own paired per-pass measurements attribute its own"
require_baseline_fact baseline-not-throughput 'while these cycle latencies are not the'
if [ "$fail" -eq 0 ]; then
  printf 'PASS h1-baseline: baseline provenance facts present\n'
fi

require_h1_alloc_fact() {
  if ! printf '%s\n' "$h1_section" | grep -qF -- "$2"; then
    printf 'FAIL h1-allocations: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_h1_alloc_fact allocations-heading '**Allocations:** `small-allocs/op` is the `IO.getNumHeartbeats` per-thread small-object'
require_h1_alloc_fact allocations-excludes 'It excludes `lean_alloc_object` allocations (arrays, strings, byte'
require_h1_alloc_fact allocations-no-bytes 'arrays, closures) and exposes no allocation bytes; no complete allocation count and no proxy is'
require_h1_alloc_fact allocations-h2-scope 'Lean toolchain exposes no per-op allocation counter — remains accurate for a complete per-op'
if [ "$fail" -eq 0 ]; then
  printf 'PASS h1-allocations: allocation statement facts present\n'
fi

require_fact h1-construction-bullet '**HTTP/1.1 serving-cost decomposition rows (ns/op, p50/p99 latency, and small-allocs/op).**'
require_fact h1-intro 'recorded under **Recorded workstation development-loop HTTP/1.1 serving-cost decomposition**.'
if [ "$fail" -eq 0 ]; then
  printf 'PASS h1-doc-facts: construction bullet and intro mention present\n'
fi

require_command h1-decomp 'lake exe bench-h1-decomp'
require_command h1-contract 'bench/contracts/h1-decomp-shape.sh'
require_reproducing_h1_command() {
  if ! sed -n '/^## Reproducing$/,$p' "$doc" | grep -qF -- "$2"; then
    printf 'FAIL reproducing-h1: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_reproducing_h1_command h1-peer 'lake exe bench-serving --mode h1-single-pinned-buffered'
require_reproducing_h1_command h1-decomp-run 'lake exe bench-h1-decomp --port'
require_reproducing_h1_command h1-contract 'bench/contracts/h1-decomp-shape.sh'
if [ "$fail" -eq 0 ]; then
  printf 'PASS reproducing-h1: h1 peer, instrument, and contract named\n'
fi

require_heading w14 '## Paired workstation run: h2-serve-4 machine-line attribution and fix measurement'
require_heading w14-factorial '### 2x2 factorial attribution'
require_heading w14-fix '### Same-session three-arm fix measurement'
if [ "$fail" -eq 0 ]; then
  printf 'PASS headings-w14: w14 heading and subsections present\n'
fi

w14_section="$(awk '/^## Paired workstation run: h2-serve-4 machine-line attribution and fix measurement$/ {on=1; next} on && /^## / {exit} on' "$doc")"
require_w14_fact() {
  if ! printf '%s\n' "$w14_section" | grep -qF -- "$2"; then
    printf 'FAIL w14-facts: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_w14_fact w14-caveat 'workstation development-loop run, carrying the caveat'
require_w14_fact w14-canonical-unchanged 'historical, paired `v0.20.0`/`v0.21.0` and HTTP/1.1'
require_w14_fact w14-sections-unchanged 'serving-cost decomposition sections above are unchanged.'
require_w14_fact w14-factorial-not-rederived 'sourced from the earlier factorial records and is not'
require_w14_fact w14-factorial-not-rederived-here 're-derived here.'
require_w14_fact w14-arm-a 'A `397cca4`'
require_w14_fact w14-arm-a-leanin-pin 'b9ec88b8493b9e88fd1b176dc33f65e44a869aac'
require_w14_fact w14-arm-b 'B `b09aa43`'
require_w14_fact w14-arm-c 'C `a90b7cb`'
require_w14_fact w14-arm-cd-leanin-pin '65072940b3526cebdc3ae7163676362059f760ce'
require_w14_fact w14-arm-d 'D `028bf27`'
require_w14_fact w14-arm-c-only-pin 'only pin files differ from B.'
require_w14_fact w14-arm-d-only-h2 'only `H2.lean` differs from'
require_w14_fact w14-c-vs-d-result 'D slower in 9/9 rounds across three sessions; median drop ~35% / ~23% / ~26%'
require_w14_fact w14-pin-bump-pair 'pin bump `v0.20.0` -> `v0.21.0` at identical source, retention both'
require_w14_fact w14-pin-bump-no-drop 'pin bump shows no throughput drop'
require_w14_fact w14-ownerpush-not-implicated 'ownerPush route is not'
require_w14_fact w14-leanin-231-closed '`leanin#231` was closed as not-LeanIn'
require_w14_fact w14-causal-flip 'the machine-line flip of `recvEvent`/`sendEventPinned` is the causal factor.'
require_w14_fact w14-caveat-host-not-idle 'Factorial caveats: the host was not idle'
require_w14_fact w14-caveat-no-v020-flip 'no `v0.20.0`+flip arm exists'
require_w14_fact w14-caveat-timeouts 'two intermittent 120s `h2load` timeouts occurred'
require_w14_fact w14-caveat-no-rederivation 'No re-derivation is claimed.'
require_w14_fact w14-fix-timestamp '2026-12-18T00:10:43Z'
require_w14_fact w14-fix-arm-a-commit 'Arm A is commit `a90b7cb`'
require_w14_fact w14-fix-arm-b-commit 'arm B is commit `028bf27`'
require_w14_fact w14-fix-arm-c-commit '4452bc993ea9e28e735420d2730e02fe8196d49d'
require_w14_fact w14-fix-shared-leanin 'All three pin LeanIn'
require_w14_fact w14-fix-shared-sctls 'bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_w14_fact w14-fix-warmup 'one discard 1000-request warmup'
require_w14_fact w14-fix-rounds 'then 10 measured rounds'
require_w14_fact w14-fix-rotation 'arm order rotated per round'
require_w14_fact w14-fix-rotation-abc 'round 1 A B'
require_w14_fact w14-fix-rotation-bca-cab 'C, round 2 B C A, round 3 C A B, repeating).'
require_w14_fact w14-fix-h2load 'h2load -n 4000 -p h2c -m 8 -c 4'
require_w14_fact w14-fix-workers 'bench-serving --mode h2-serve --workers 4'
require_w14_fact w14-fix-all-30-clean 'All 30 measured runs completed 4000 succeeded of'
require_w14_fact w14-fix-clean-fields '4000 with 0 failed, 0 errored and 0 timeout, and server exit 0.'
require_w14_fact w14-headline-median 'Headline: median req/s across the 10 rounds (midpoint of the two central values) with min–max.'
require_w14_fact w14-headline-arm-a 'Arm A retention median req/s (min–max)'
require_w14_fact w14-headline-arm-b 'Arm B flip median req/s (min–max)'
require_w14_fact w14-headline-arm-c 'Arm C fix median req/s (min–max)'
require_w14_fact w14-headline-raw-note 'Rounds are shown raw below and never averaged.'
require_w14_fact w14-raw-header '| Round | Arm | req/s | p50 | p99 | Load before | Load after |'
require_w14_fact w14-observed-9-of-10 'fix arm C beat the pre-fix flip arm B in 9 of the 10'
require_w14_fact w14-observed-36-percent 'alternating rounds, with a median gain of ~36% over the flip'
require_w14_fact w14-observed-5-percent 'C trails the median by ~5%'
require_w14_fact w14-no-causal 'No causal attribution beyond these paired numbers is claimed.'
require_w14_fact w14-residual-heading '**Residual and upstream ask:**'
require_w14_fact w14-residual-route-awaitop '`route.awaitOp` stop-registration and'
require_w14_fact w14-residual-owner-lane 'owner-lane commit per machine await'
require_w14_fact w14-residual-pinned-only-send 'Pinned-only send constraint'
require_w14_fact w14-residual-writer-bridge 'persistent `Pinned` writer bridge costs one'
require_w14_fact w14-residual-channel-join '`Channel` offer/`Join` completion crossing'
require_w14_fact w14-residual-posted-123 'posted on #123 and reported upstream to the LeanIn'
require_w14_fact w14-residual-upstream-ask 'with the upstream ask: a machine-awaitable pinned send alongside `recvWith?` and/or'
require_w14_fact w14-residual-lower-cost-await 'lower-cost pinned-body await.'
require_w14_fact w14-multicarrier-heading '**Multi-carrier reproduction:**'
require_w14_fact w14-multicarrier-workers '`workers=1`, `workers=2`, `workers=4` and'
require_w14_fact w14-multicarrier-workers-warmup '`workers=8` ran 10 consecutive fresh server processes with FIFO-held stdin under'
require_w14_fact w14-multicarrier-h2load '`timeout --kill-after=1s 10s h2load -n 200 -p h2c -m 8 -c 4`'
require_w14_fact w14-multicarrier-40-clean 'all 40/40 runs were clean'
require_w14_fact w14-multicarrier-40-fields 'succeeded, 0 failed, 0 errored, 0 timeout, server exit 0).'
require_w14_fact w14-multicarrier-workers4-bar 'The `workers=4` set is 10 consecutive'
require_w14_fact w14-multicarrier-workers4-bar-complete 'clean runs, covering the `>=10` consecutive clean runs bar'
require_w14_fact w14-limits-heading '**Limits:** these are workstation development-loop numbers on a shared host with background'
require_w14_fact w14-limits-no-pinning 'no CPU pinning and ambient noise'
require_w14_fact w14-limits-rounds 'the paired session has 10 measured rounds per arm and each median is the midpoint of the two'
require_w14_fact w14-limits-no-cross-run-causal 'no cross-run causal attribution beyond the paired numbers is claimed'
require_w14_fact w14-limits-production-bytes 'the production bytes are fixed at'
require_w14_fact w14-limits-later-docs 'later bench/docs changes do not alter `H2.lean`.'
if [ "$fail" -eq 0 ]; then
  printf 'PASS w14-facts: w14 section facts present\n'
fi

require_w14_doc_fact() {
  if ! grep -qF -- "$2" "$doc"; then
    printf 'FAIL w14-doc-facts: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_w14_doc_fact w14-construction-bullet '**Three-arm paired h2-serve-4 rows (req/s).**'
require_w14_doc_fact w14-intro 'a same-session paired `h2-serve-4` machine-line attribution and fix measurement is'
require_w14_doc_fact w14-intro-heading 'recorded under **Paired workstation run: h2-serve-4 machine-line attribution and fix'
if [ "$fail" -eq 0 ]; then
  printf 'PASS w14-doc-facts: construction bullet and intro mention present\n'
fi

two_arm_repro="$(awk '
  /^## Reproducing$/ {inrep=1; next}
  inrep && /^## / {exit}
  inrep && /^- Paired `h2-serve-4` run/ {on=1}
  on && /^- Three-arm paired/ {exit}
  on {print}
' "$doc")"
require_two_arm_repro_fact() {
  if ! printf '%s\n' "$two_arm_repro" | grep -qF -- "$2"; then
    printf 'FAIL reproducing-paired: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_two_arm_repro_fact two-arm-driver 'bench/scripts/run-paired-h2-serve-4.sh'
require_two_arm_repro_fact two-arm-rounds '--rounds 3 --nrequests 4000 --warmup 1000'
require_two_arm_repro_fact two-arm-out '--out bench/results/paired-h2-serve-4'
if [ "$fail" -eq 0 ]; then
  printf 'PASS reproducing-paired-command: two-arm command preserved\n'
fi

three_arm_repro="$(awk '
  /^## Reproducing$/ {inrep=1; next}
  inrep && /^## / {exit}
  inrep && /^- Three-arm paired `h2-serve-4` run/ {on=1}
  on && /^- Serving matrix/ {exit}
  on {print}
' "$doc")"
require_three_arm_repro_fact() {
  if ! printf '%s\n' "$three_arm_repro" | grep -qF -- "$2"; then
    printf 'FAIL reproducing-w14: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_three_arm_repro_fact three-arm-driver 'bench/scripts/run-paired-h2-serve-4.sh'
require_three_arm_repro_fact three-arm-server-a '--server-a "$TREE_RETENTION/bench/.lake/build/bin/bench-serving"'
require_three_arm_repro_fact three-arm-server-b '--server-b "$TREE_FLIP/bench/.lake/build/bin/bench-serving"'
require_three_arm_repro_fact three-arm-server-c '--server-c "$TREE_FIX/bench/.lake/build/bin/bench-serving"'
require_three_arm_repro_fact three-arm-git-head-c '--git-head-c 4452bc993ea9e28e735420d2730e02fe8196d49d'
require_three_arm_repro_fact three-arm-leanin-c '--leanin-c 65072940b3526cebdc3ae7163676362059f760ce'
require_three_arm_repro_fact three-arm-rounds '--rounds 10 --nrequests 4000 --warmup 1000'
require_three_arm_repro_fact three-arm-out '--out bench/results/paired-h2-serve-4-w14'
require_three_arm_repro_fact three-arm-tree-retention '$TREE_RETENTION'
require_three_arm_repro_fact three-arm-tree-flip '$TREE_FLIP'
require_three_arm_repro_fact three-arm-tree-fix '$TREE_FIX'
if [ "$fail" -eq 0 ]; then
  printf 'PASS reproducing-w14: three-arm invocation facts present\n'
fi

# --- WebSocket workstation document facts ---
require_heading ws-section '## Recorded workstation development-loop WebSocket echo and throughput'
if [ "$fail" -eq 0 ]; then
  printf 'PASS headings-ws: WebSocket section heading present\n'
fi

group_fail=0
require_ws_doc_fact() {
  if ! grep -qF -- "$2" "$doc"; then
    printf 'FAIL ws-doc-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_ws_doc_fact ws-intro 'a recorded workstation development-loop WebSocket echo and throughput run is'
require_ws_doc_fact ws-intro-heading 'recorded under **Recorded workstation development-loop WebSocket echo and throughput**, and a'
require_ws_doc_fact ws-intro-concurrent 'A recorded workstation development-loop WebSocket concurrent'
require_ws_doc_fact ws-intro-concurrent-heading 'echo run is recorded under **Recorded workstation development-loop WebSocket concurrent echo**.'

construction_section="$(awk '/^## Construction$/ {on=1; next} on && /^## / {exit} on' "$doc")"
ws_bullet="$(printf '%s\n' "$construction_section" | awk '
  /^- \*\*WebSocket echo and throughput rows/ {on=1}
  on && /^- \*\*/ && !/^- \*\*WebSocket echo and throughput rows/ {exit}
  on {print}
')"
if [ -z "$construction_section" ]; then
  printf 'FAIL ws-bullet-facts: Construction section extraction empty\n' >&2
  fail=1
  group_fail=1
fi
if [ -z "$ws_bullet" ]; then
  printf 'FAIL ws-bullet-facts: WebSocket Construction bullet extraction empty\n' >&2
  fail=1
  group_fail=1
fi
require_ws_bullet_fact() {
  if ! printf '%s\n' "$ws_bullet" | grep -qF -- "$2"; then
    printf 'FAIL ws-bullet-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_ws_bullet_fact ws-construction-bullet '**WebSocket echo and throughput rows (msgs/s and p50/p99 latency).**'
require_ws_bullet_fact ws-bullet-peer '`bench-serving --mode h1-carrier-group-pinned-streaming-upgrade` over `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade`'
require_ws_bullet_fact ws-bullet-validate 'handshake validated by `validateServerRequest` and echo continuation over `UpgradeChannel`).'
require_ws_bullet_fact ws-bullet-client '(`sendBinary`/`receive?`) on `TransportLeanin.Config.clientKind` pinned and ordinary, the socket'
require_ws_bullet_fact ws-bullet-socket 'arms through `WebSocketLeanin.Socket.connect` + `Socket.write` + `Socket.stream` +'
require_ws_bullet_fact ws-bullet-bufreader '`LeanIn.Net.BufReader` pinned, the upgrade arms as fresh-connection'
require_ws_bullet_fact ws-bullet-ceiling '`bench/scripts/ws-ceiling-peer.c`, a raw TCP `127.0.0.1` octet echo peer using the same'
require_ws_bullet_fact ws-bullet-no-upgrade 'masked-frame encode/write/read/decode loop per size, with no HTTP upgrade and no `serveH1CarrierGroupPinnedStreamingUpgrade`'
require_ws_bullet_fact ws-bullet-sizes 'route. Sizes are `16`, `64`, `256`, `512`, and `65536` bytes across 32 declared arms: the 22'
require_ws_bullet_fact ws-bullet-order 'original upgrade, sequential message, socket, and ceiling arms plus 10 concurrent arms'
require_ws_bullet_fact ws-bullet-order-insert '`concurrent-ordinary-65536`) inserted after the sequential message arms and before the socket'
require_ws_bullet_fact ws-bullet-rounds 'arms; each round runs all 32 arms in declared order (upgrade, sequential echo, concurrent,'
require_ws_bullet_fact ws-bullet-rounds-tail 'socket, ceiling). Echo, socket, and ceiling arms open one fresh connection per'
require_ws_bullet_fact ws-bullet-warmup '(arm, round), discard 20 warmup echoes, then run 500 sequential one-in-flight echoes validating'
require_ws_bullet_fact ws-bullet-load 'each echoed payload byte-for-byte. Host load is the first field of `/proc/loadavg`, read before'
require_ws_bullet_fact ws-bullet-percentiles "and after every pass. p50 and p99 are nearest-rank percentiles over the pass's samples, and"
require_ws_bullet_fact ws-bullet-rate '`msgs_s` is messages divided by elapsed time; no CPU pinning is used. These are workstation'
require_ws_bullet_fact ws-bullet-caveat 'development-loop baselines whose values are never asserted in contracts.'
require_ws_bullet_fact ws-bullet-concurrent-options '`--connections` (default `4`), `--in-flight` (default `4`), and `--workers` (default `4`); each'
require_ws_bullet_fact ws-bullet-concurrent-executor 'concurrent arm pass spawns 4 fresh connections as concurrent connection tasks on one shared'
require_ws_bullet_fact ws-bullet-concurrent-lanes 'executor with 4 worker lanes, with both pinned and ordinary connection tasks bound to the'
require_ws_bullet_fact ws-bullet-concurrent-lane-bound 'carrier lane where they start, discards 20 warmup echoes per connection, runs 500 messages per'
require_ws_bullet_fact ws-bullet-concurrent-batches 'connection in batches of 4 in-flight sends-then-receives with byte-for-byte echo validation,'
require_ws_bullet_fact ws-bullet-concurrent-total 'and closes cleanly. For concurrent arms `messages` is the total across connections (4 × 500 ='
require_ws_bullet_fact ws-bullet-concurrent-total-value '2000), per-message send-to-validation latency runs from each send to its echo validation,'
require_ws_bullet_fact ws-bullet-concurrent-elapsed '`msgs_s` is total messages over global elapsed from the earliest first send start to the'
require_ws_bullet_fact ws-bullet-concurrent-percentiles 'latest last echo completion, and p50/p99 are nearest-rank percentiles over all per-message'
require_ws_bullet_fact ws-bullet-concurrent-never 'samples across all connections. Host load is read before and after every pass and the values'
require_ws_bullet_fact ws-bullet-concurrent-meta-label '`concurrent_construction` meta line states: `one shared executor with worker lanes; each concurrent arm pass opens fresh connections as concurrent connection tasks on that executor, with both pinned and ordinary connection tasks bound to the carrier lane where they start, discards per-connection warmup echoes, runs each connection'
require_ws_bullet_fact ws-bullet-concurrent-meta-rest 's message loop in batches of at most in_flight sends followed by receives with byte-for-byte echo validation, closes cleanly, and reports messages as the total connections x messages across all connections`.'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS ws-doc-facts: WebSocket construction bullet and intro mention present\n'
fi

reference_section="$(awk '/^## Reference instance$/ {on=1; next} on && /^## / {exit} on' "$doc")"
require_ws_reference_fact() {
  if ! printf '%s\n' "$reference_section" | grep -qF -- "$2"; then
    printf 'FAIL ws-reference-cadence: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_ws_reference_fact ws-reference-cadence-route 'the serveUpgrade WebSocket upgrade route/handover or `UpgradeChannel`, the WebSocket frame'
require_ws_reference_fact ws-reference-cadence-codec 'codec/handshake, the `WebSocketLeanin` client or `Socket` view, or the `TransportLeanin` client'
require_ws_reference_fact ws-reference-cadence-transport 'path/`openStream`/`takeover?` for WebSocket rows; or'
require_ws_reference_fact ws-reference-cadence-concurrent 'for WebSocket rows; or the concurrent arm'
require_ws_reference_fact ws-reference-cadence-concurrent-path 'connection-task/executor-worker/scheduling path; or'
if [ "$fail" -eq 0 ]; then
  printf 'PASS ws-reference-cadence: WebSocket row cadence trigger present\n'
fi

ws_section="$(awk '/^## Recorded workstation development-loop WebSocket echo and throughput$/ {on=1; next} on && /^## / {exit} on' "$doc")"
require_ws_fact() {
  if ! printf '%s\n' "$ws_section" | grep -qF -- "$2"; then
    printf 'FAIL ws-facts: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_ws_fact ws-caveat 'This is a workstation development-loop run, carrying the caveat: these are workstation'
require_ws_fact ws-caveat-baselines 'development-loop baselines; canonical figures come from the leased reference instance. The'
require_ws_fact ws-unchanged 'canonical reference-instance rows and the historical sections above are unchanged; no cross-run'
require_ws_fact ws-construction 'Construction: recorded by `bench-websocket` run'
require_ws_fact ws-construction-peer 'against a `bench-serving --mode ws-serve` peer and the `ws-ceiling-peer` raw TCP octet echo peer on'
require_ws_fact ws-construction-exit 'driven by `bench/scripts/run-websocket-bench.sh`, which exited 0.'
require_ws_fact ws-construction-load '`/proc/loadavg`, first field) observed between'
require_ws_fact ws-command 'nix develop "path:$PWD" -c bash bench/scripts/run-websocket-bench.sh --rounds 3 --messages 500 --upgrades 100 --warmup 20 --out bench/results/websocket'
require_ws_fact ws-serve-peer 'The `ws-serve` peer serves over `HttpServerLeanin.serveUpgrade` on 1 pinned carrier with an'
require_ws_fact ws-handshake 'RFC 6455 handshake validated by `validateServerRequest` and an echo continuation over'
require_ws_fact ws-upgrade-channel '`UpgradeChannel`. `bench-websocket` drives the message arms through `WebSocketLeanin.connect`'
require_ws_fact ws-message-client '(`sendBinary`/`receive?`) on `TransportLeanin.Config.clientKind` pinned and ordinary, the socket'
require_ws_fact ws-socket-view 'arms through `WebSocketLeanin.Socket.connect` + `Socket.write` + `Socket.stream` +'
require_ws_fact ws-bufreader '`LeanIn.Net.BufReader` pinned, the upgrade arms as fresh-connection'
require_ws_fact ws-upgrade-latency 'connect-to-validated-handshake latency (1 discard warmup connection then 100 measured fresh'
require_ws_fact ws-ceiling-control '`bench/scripts/ws-ceiling-peer.c`, a raw TCP `127.0.0.1` octet echo peer using the same'
require_ws_fact ws-no-upgrade 'masked-frame encode/write/read/decode loop per size with no HTTP upgrade and no `serveUpgrade`'
require_ws_fact ws-sizes 'route. Sizes are `16`, `64`, `256`, `512`, and `65536` bytes across 22 declared arms; each of the'
require_ws_fact ws-rounds 'three rounds runs all 22 arms in declared order. Bounds and payload validation match the'
require_ws_fact ws-fresh-connection 'Construction bullet: echo, socket, and ceiling arms open one fresh connection per (arm, round),'
require_ws_fact ws-warmup 'discard 20 warmup echoes, then run 500 sequential one-in-flight echoes validating each echoed'
require_ws_fact ws-load 'payload byte-for-byte. Host load is the first field of `/proc/loadavg`, read before and after'
require_ws_fact ws-percentiles 'every pass; p50 and p99 are nearest-rank percentiles, and `msgs_s` is messages divided by elapsed'
require_ws_fact ws-no-pinning 'time. No CPU pinning is used, and these workstation development-loop baseline values are never'
require_ws_fact ws-values-never 'asserted in contracts.'
require_ws_fact ws-median-raw-note 'Median across the three rounds (the middle value sorted) with min–max; rounds are shown raw below'
require_ws_fact ws-never-averaged 'and never averaged.'
require_ws_fact ws-label-upgrade 'Upgrade latency:'
require_ws_fact ws-label-echo 'Echo message arms:'
require_ws_fact ws-label-socket 'Socket view arms:'
require_ws_fact ws-label-ceiling 'Ceiling control arms:'
require_ws_fact ws-table-upgrade-header '| Arm | Median p50 (min–max) | Median p99 (min–max) |'
require_ws_fact ws-table-median-header '| Arm | Median msgs/s (min–max) | Median p50 (min–max) | Median p99 (min–max) |'
require_ws_fact ws-table-ceiling-header '| Size | `pinned` share | `ordinary` share | `socket` share | Ceiling median msgs/s |'
require_ws_fact ws-table-raw-upgrade-header '| Round | Arm | Upgrades | p50 | p99 | Load before | Load after |'
require_ws_fact ws-table-raw-echo-header '| Round | Arm | Kind | Size | Messages | msgs/s | p50 | p99 | Load before | Load after | Peer |'
require_ws_fact ws-server-bound-heading '**Server-bound evidence:** comparing each WebSocket arm against the same-invocation ceiling'
require_ws_fact ws-server-bound-size 'control at the same size, with each arm at its own recorded host load (an arm and its ceiling'
require_ws_fact ws-server-bound-below 'counterpart are not load-matched): every WebSocket arm is below the raw TCP octet echo ceiling.'
require_ws_fact ws-server-bound-bounds 'echo with no HTTP upgrade and no server WebSocket codec, it bounds the generator'
require_ws_fact ws-server-bound-lower-rates "encode/decode and loopback exchange; the WebSocket arms' lower rates show the generator ceiling"
require_ws_fact ws-server-bound-reading 'sits above the measured server routes, supporting a server-bound reading for these arms.'
require_ws_fact ws-server-bound-no-attribution 'per-event attribution is claimed, and the ceiling is a bench control, not a route.'
require_ws_fact ws-limits-heading '**Limits:** these are workstation development-loop baselines on a shared host with background'
require_ws_fact ws-limits-no-pinning 'load; no CPU pinning was used; each arm runs a single connection with one message in flight at a'
require_ws_fact ws-limits-single-frame 'time and a sequential single binary-frame workload (65536 bytes uses the 64-bit extended length'
require_ws_fact ws-limits-reassembly 'and reassembly across reads, with no fragmented-message sequence); the raw TCP octet echo ceiling'
require_ws_fact ws-limits-ceiling-scope 'is a bench measurement control, not a route claim and not a WebSocket server; the measured values'
require_ws_fact ws-limits-values-never 'are never asserted in contracts; host metadata varies between runs and is recorded from the run'
require_ws_fact ws-relation-heading '**#123/#124 relation:** the `ws-serve` echo continuation runs one `UpgradeChannel.recv`/send pair'
require_ws_fact ws-relation-per-frame 'per echoed frame on the pinned owner lane. This run measured whole round-trip latency and'
require_ws_fact ws-relation-no-isolation 'throughput only; it did not isolate a per-event machine or await cost pattern like #123, so no'
require_ws_fact ws-relation-no-causal 'such pattern was observed in this measurement and no #123/#124 causal claim is made. No route or'
require_ws_fact ws-relation-no-workaround 'source workaround was applied.'
require_ws_fact ws-cadence-heading '**Re-measure cadence:** per row, the event that produces its re-measurement is whichever comes'
require_ws_fact ws-cadence-route 'first: any change to the `serveUpgrade` WebSocket upgrade route/handover or `UpgradeChannel`, the'
require_ws_fact ws-cadence-codec 'WebSocket frame codec/handshake, the `WebSocketLeanin` client or `Socket` view, or the'
require_ws_fact ws-cadence-transport '`TransportLeanin` client path/`openStream`/`takeover?`; or the next run on the leased reference'
require_ws_fact ws-cadence-canonical 'gcloud instance, whose figures replace these workstation baselines as the canonical rows (the'
require_ws_fact ws-cadence-caveat 'workstation figures remain recorded here as the development-loop baseline with this caveat).'
if [ "$fail" -eq 0 ]; then
  printf 'PASS ws-facts: WebSocket section facts present\n'
fi

ws_repro="$(awk '
  /^## Reproducing$/ {inrep=1; next}
  inrep && /^## / {exit}
  inrep && /^- WebSocket echo and throughput run/ {on=1}
  on && /^- Serving matrix/ {exit}
  on {print}
' "$doc")"
require_ws_repro_fact() {
  if ! printf '%s\n' "$ws_repro" | grep -qF -- "$2"; then
    printf 'FAIL ws-repro: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_ws_repro_fact ws-repro-build '(builds `bench-serving` and `bench-websocket`, compiles'
require_ws_repro_fact ws-repro-ceiling '`bench/scripts/ws-ceiling-peer.c` into a temporary directory, starts'
require_ws_repro_fact ws-repro-peer '`bench-serving --mode h1-carrier-group-pinned-streaming-upgrade` with FIFO-held stdin and the raw TCP octet echo peer on loopback,'
require_ws_repro_fact ws-repro-output 'and runs `bench-websocket` against both, printing keyed `wsbench-meta`, `wsbench validation`,'
require_ws_repro_fact ws-repro-command 'nix develop "path:$PWD" -c bash bench/scripts/run-websocket-bench.sh --rounds 3 --messages 500 --upgrades 100 --warmup 20 --out bench/results/websocket'
require_ws_repro_fact ws-repro-concurrent-options 'The concurrent arms add `--connections N`, `--in-flight N`, and `--workers N` with defaults'
require_ws_repro_fact ws-repro-concurrent-defaults '`4`, `4`, and `4`; the recorded concurrent run uses:'
require_ws_repro_fact ws-repro-concurrent-command 'nix develop "path:$PWD" -c bash bench/scripts/run-websocket-bench.sh --rounds 3 --messages 500 --upgrades 100 --warmup 20 --connections 4 --in-flight 4 --workers 4 --out bench/results/websocket-concurrent'
require_ws_command() {
  if ! sed -n '/^## Reproducing$/,$p' "$doc" | grep -qF -- "$2"; then
    printf 'FAIL ws-repro: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_ws_command ws-driver-command 'nix develop "path:$PWD" -c bash bench/scripts/run-websocket-bench.sh'
require_ws_command ws-contract 'bench/contracts/websocket-shape.sh'
require_ws_command ws-contract-command 'nix develop "path:$PWD" -c bash bench/contracts/websocket-shape.sh'
if [ "$fail" -eq 0 ]; then
  printf 'PASS ws-repro: WebSocket driver and shape contract commands present\n'
fi

# --- WebSocket concurrent echo document facts ---
require_heading ws-concurrent-section '## Recorded workstation development-loop WebSocket concurrent echo'
if [ "$fail" -eq 0 ]; then
  printf 'PASS headings-ws-concurrent: WebSocket concurrent section heading present\n'
fi

ws_concurrent_section="$(awk '/^## Recorded workstation development-loop WebSocket concurrent echo$/ {on=1; next} on && /^## / {exit} on' "$doc")"
ws_concurrent_raw_header='| Round | Arm | Size | Connections | In flight | Messages | msgs/s | p50 | p99 | Load before | Load after |'
group_fail=0
require_ws_concurrent_fact() {
  if ! printf '%s\n' "$ws_concurrent_section" | grep -qF -- "$2"; then
    printf 'FAIL ws-concurrent-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_ws_concurrent_fact ws-concurrent-caveat 'This is a workstation development-loop run, carrying the caveat: these are workstation'
require_ws_concurrent_fact ws-concurrent-caveat-baselines 'development-loop baselines; canonical figures come from the leased reference instance. The'
require_ws_concurrent_fact ws-concurrent-unchanged 'canonical reference-instance rows and the historical sections above are unchanged; no cross-run'
require_ws_concurrent_fact ws-concurrent-no-attribution 'causal attribution is claimed.'
require_ws_concurrent_fact ws-concurrent-construction 'Construction: recorded by `bench-websocket` run'
require_ws_concurrent_fact ws-concurrent-construction-peer 'against a `bench-serving --mode ws-serve` peer and the `ws-ceiling-peer` raw TCP octet echo peer on'
require_ws_concurrent_fact ws-concurrent-construction-exit 'loopback, driven by `bench/scripts/run-websocket-bench.sh`, which exited 0.'
require_ws_concurrent_fact ws-concurrent-host-facts 'Host facts: `uname`'
require_ws_concurrent_fact ws-concurrent-host-nproc '`nproc='
require_ws_concurrent_fact ws-concurrent-host-governor 'governor `'
require_ws_concurrent_fact ws-concurrent-host-lean 'Lean `'
require_ws_concurrent_fact ws-concurrent-construction-load-clause 'and host load average'
require_ws_concurrent_fact ws-concurrent-construction-load '(`/proc/loadavg`, first field) observed between'
require_ws_concurrent_fact ws-concurrent-construction-load-tail 'across the per-arm load-before and'
require_ws_concurrent_fact ws-concurrent-construction-command-label 'load-after readings. Command:'
require_ws_concurrent_fact ws-concurrent-command 'nix develop "path:$PWD" -c bash bench/scripts/run-websocket-bench.sh --rounds 3 --messages 500 --upgrades 100 --warmup 20 --connections 4 --in-flight 4 --workers 4 --out bench/results/websocket-concurrent'
require_ws_concurrent_fact ws-concurrent-serve-peer 'The `ws-serve` peer serves over `HttpServerLeanin.serveUpgrade` on 1 pinned carrier with an'
require_ws_concurrent_fact ws-concurrent-handshake 'RFC 6455 handshake validated by `validateServerRequest` and an echo continuation over'
require_ws_concurrent_fact ws-concurrent-upgrade-channel '`UpgradeChannel`, and the run'\''s 32 declared arms cover the 22 original arms plus the 10 concurrent'
require_ws_concurrent_fact ws-concurrent-arms-tail 'arms. Each concurrent arm pass spawns 4 fresh connections as concurrent connection tasks on one'
require_ws_concurrent_fact ws-concurrent-shared-executor 'shared executor with 4 worker lanes (`--connections 4 --in-flight 4 --workers 4`), with both'
require_ws_concurrent_fact ws-concurrent-lane-bound 'pinned and ordinary connection tasks bound to the carrier lane where they start; each connection'
require_ws_concurrent_fact ws-concurrent-warmup 'discards 20 warmup echoes, then runs 500 messages per connection in batches of 4 in-flight'
require_ws_concurrent_fact ws-concurrent-batches 'sends-then-receives, validating each echoed payload byte-for-byte and closing cleanly.'
require_ws_concurrent_fact ws-concurrent-total 'Messages are the total across all connections (4 × 500 = 2000 per arm pass); per-message'
require_ws_concurrent_fact ws-concurrent-latency 'send-to-validation latency runs from just before each `sendBinary` to its echo validation, and'
require_ws_concurrent_fact ws-concurrent-elapsed '`msgs_s` is total messages divided by global elapsed from the earliest first send start to the'
require_ws_concurrent_fact ws-concurrent-percentiles 'latest last echo completion, with p50 and p99 nearest-rank percentiles over all per-message'
require_ws_concurrent_fact ws-concurrent-samples 'samples across all connections. Host load is the first field of `/proc/loadavg`, read before and'
require_ws_concurrent_fact ws-concurrent-no-pinning 'after every pass; no CPU pinning is used, and these workstation development-loop baseline values'
require_ws_concurrent_fact ws-concurrent-values-never 'are never asserted in contracts.'
require_ws_concurrent_fact ws-concurrent-meta-label '`concurrent_construction` meta line states: `one shared executor with worker lanes; each concurrent arm pass opens fresh connections as concurrent connection tasks on that executor, with both pinned and ordinary connection tasks bound to the carrier lane where they start, discards per-connection warmup echoes, runs each connection'
require_ws_concurrent_fact ws-concurrent-meta-rest 's message loop in batches of at most in_flight sends followed by receives with byte-for-byte echo validation, closes cleanly, and reports messages as the total connections x messages across all connections`.'
require_ws_concurrent_fact ws-concurrent-median-note 'Median across the three rounds (the middle value sorted) with min–max; rounds are shown raw below'
require_ws_concurrent_fact ws-concurrent-never-averaged 'and never averaged.'
require_ws_concurrent_fact ws-concurrent-median-header '| Arm | Median msgs/s (min–max) | Median p50 (min–max) | Median p99 (min–max) |'
for arm in \
  concurrent-pinned-16 concurrent-ordinary-16 \
  concurrent-pinned-64 concurrent-ordinary-64 \
  concurrent-pinned-256 concurrent-ordinary-256 \
  concurrent-pinned-512 concurrent-ordinary-512 \
  concurrent-pinned-65536 concurrent-ordinary-65536; do
  require_ws_concurrent_fact "ws-concurrent-median-row-$arm" "| \`$arm\` |"
done
require_ws_concurrent_fact ws-concurrent-raw-label 'Raw per-round concurrent rows:'
require_ws_concurrent_fact ws-concurrent-raw-header "$ws_concurrent_raw_header"
require_ws_concurrent_fact ws-concurrent-limits-heading '**Limits:** these are workstation development-loop baselines on a shared host with background'
require_ws_concurrent_fact ws-concurrent-limits-no-pinning 'load; no CPU pinning was used; each concurrent arm runs 4 connections × 4 in-flight on one shared'
require_ws_concurrent_fact ws-concurrent-limits-executor 'executor and the 1-pinned-carrier `ws-serve` server, with a batched send-then-receive workload'
require_ws_concurrent_fact ws-concurrent-limits-batched '(not per-message interleaved send/receive) and single binary-frame payloads (65536 bytes uses the'
require_ws_concurrent_fact ws-concurrent-limits-single-frame '64-bit extended length and reassembly across reads, with no fragmented-message sequence); the'
require_ws_concurrent_fact ws-concurrent-limits-values-never 'measured values are never asserted in contracts; host metadata varies between runs and is'
require_ws_concurrent_fact ws-concurrent-limits-host-metadata 'recorded from the run'\''s own metadata lines.'
require_ws_concurrent_fact ws-concurrent-cadence-heading '**Re-measure cadence:** per row, the event that produces its re-measurement is whichever comes'
require_ws_concurrent_fact ws-concurrent-cadence-route 'first: any change to the `serveUpgrade` WebSocket upgrade route/handover or `UpgradeChannel`, the'
require_ws_concurrent_fact ws-concurrent-cadence-codec 'WebSocket frame codec/handshake, the `WebSocketLeanin` client or `Socket` view, the'
require_ws_concurrent_fact ws-concurrent-cadence-transport '`TransportLeanin` client path/`openStream`/`takeover?`, the concurrent arm'\''s'
require_ws_concurrent_fact ws-concurrent-cadence-scheduling 'connection-task/executor-worker/scheduling path, or the next run on the leased reference gcloud'
require_ws_concurrent_fact ws-concurrent-cadence-canonical 'instance, whose figures replace these workstation baselines as the canonical rows (the'
require_ws_concurrent_fact ws-concurrent-cadence-caveat 'workstation figures remain recorded here as the development-loop baseline with this caveat).'

trim_cell() {
  local s="$1"
  s="${s#"${s%%[![:space:]]*}"}"
  s="${s%"${s##*[![:space:]]}"}"
  printf '%s' "$s"
}

validate_ws_concurrent_raw() {
  local section="$1" header="$2" raw_ok=0
  local header_count
  header_count="$(printf '%s\n' "$section" | grep -cxF -- "$header" || true)"
  if [ "${header_count:-0}" -ne 1 ]; then
    printf 'FAIL ws-concurrent-raw: raw table header appears %s times, expected exactly 1\n' "${header_count:-0}" >&2
    raw_ok=1
  fi
  local raw_table
  raw_table="$(printf '%s\n' "$section" | awk -v hdr="$header" '$0 == hdr {on=1; next} on && /^\|/ {print; next} on {exit}')"
  local -a raw_lines=()
  if [ -n "$raw_table" ]; then
    while IFS= read -r line; do
      raw_lines+=("$line")
    done <<<"$raw_table"
  fi
  if [ "${#raw_lines[@]}" -eq 0 ]; then
    printf 'FAIL ws-concurrent-raw: raw table body missing after header\n' >&2
    return 1
  fi
  local sep_re='^\|[[:space:]]*---[[:space:]]*(\|[[:space:]]*---[[:space:]]*){10}\|$'
  if ! printf '%s\n' "${raw_lines[0]}" | grep -qE -- "$sep_re"; then
    printf 'FAIL ws-concurrent-raw: malformed or missing separator row\n' >&2
    raw_ok=1
  fi
  local data_count=$((${#raw_lines[@]} - 1))
  if [ "$data_count" -lt 30 ]; then
    printf 'FAIL ws-concurrent-raw: missing raw rows: %d of 30 present\n' "$data_count" >&2
    raw_ok=1
  elif [ "$data_count" -gt 30 ]; then
    printf 'FAIL ws-concurrent-raw: extra raw rows: %d present, expected 30\n' "$data_count" >&2
    raw_ok=1
  fi

  local -a arms=(
    concurrent-pinned-16 concurrent-ordinary-16
    concurrent-pinned-64 concurrent-ordinary-64
    concurrent-pinned-256 concurrent-ordinary-256
    concurrent-pinned-512 concurrent-ordinary-512
    concurrent-pinned-65536 concurrent-ordinary-65536
  )
  local -A expected_pair=()
  local -A seen_pair=()
  local -A seen_index=()
  local r a idx=0
  for r in 1 2 3; do
    for a in "${arms[@]}"; do
      expected_pair["${r}|${a}"]=$idx
      idx=$((idx + 1))
    done
  done

  local i row row_no cell_count
  local round arm_raw arm arm_size size connections in_flight messages msgs_s p50 p99 load_before load_after
  local expected_round expected_arm exp_idx expected_index
  local arm_code_re='^`[^`]+`$'
  local arm_re='^concurrent-(pinned|ordinary)-(16|64|256|512|65536)$'
  local msg_re='^[0-9]+\.[0-9]{2}$'
  local lat_re='^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$'
  local load_re='^[0-9]+(\.[0-9]+)?$'

  for ((i = 0; i < data_count; i++)); do
    row="${raw_lines[$((i + 1))]}"
    row_no=$((i + 1))
    case "$row" in
    \|*\|) ;;
    *)
      printf 'FAIL ws-concurrent-raw: malformed raw row %d: not a pipe-delimited table row\n' "$row_no" >&2
      raw_ok=1
      continue
      ;;
    esac
    local -a cells=()
    IFS='|' read -r -a cells <<<"$row"
    cell_count=${#cells[@]}
    if [ "$cell_count" -ne 12 ] || [ -n "$(trim_cell "${cells[0]}")" ]; then
      printf 'FAIL ws-concurrent-raw: malformed raw row %d: expected 11 cells, got %d\n' "$row_no" "$((cell_count - 1))" >&2
      raw_ok=1
      continue
    fi
    round="$(trim_cell "${cells[1]}")"
    arm_raw="$(trim_cell "${cells[2]}")"
    size="$(trim_cell "${cells[3]}")"
    connections="$(trim_cell "${cells[4]}")"
    in_flight="$(trim_cell "${cells[5]}")"
    messages="$(trim_cell "${cells[6]}")"
    msgs_s="$(trim_cell "${cells[7]}")"
    p50="$(trim_cell "${cells[8]}")"
    p99="$(trim_cell "${cells[9]}")"
    load_before="$(trim_cell "${cells[10]}")"
    load_after="$(trim_cell "${cells[11]}")"
    arm="$arm_raw"
    if [[ $arm =~ $arm_code_re ]]; then
      arm="${arm:1:${#arm}-2}"
    fi
    if [ -z "$round" ] || [ -z "$arm" ] || [ -z "$size" ] || [ -z "$connections" ] || [ -z "$in_flight" ] || [ -z "$messages" ] || [ -z "$msgs_s" ] || [ -z "$p50" ] || [ -z "$p99" ] || [ -z "$load_before" ] || [ -z "$load_after" ]; then
      printf 'FAIL ws-concurrent-raw: malformed raw row %d: empty cell\n' "$row_no" >&2
      raw_ok=1
      continue
    fi
    if [[ ! $msgs_s =~ $msg_re ]]; then
      printf 'FAIL ws-concurrent-raw: malformed raw row %d: msgs/s %s is not a two-decimal rate\n' "$row_no" "$msgs_s" >&2
      raw_ok=1
    fi
    if [[ ! $p50 =~ $lat_re ]]; then
      printf 'FAIL ws-concurrent-raw: malformed raw row %d: p50 %s is not a latency\n' "$row_no" "$p50" >&2
      raw_ok=1
    fi
    if [[ ! $p99 =~ $lat_re ]]; then
      printf 'FAIL ws-concurrent-raw: malformed raw row %d: p99 %s is not a latency\n' "$row_no" "$p99" >&2
      raw_ok=1
    fi
    if [[ ! $load_before =~ $load_re ]]; then
      printf 'FAIL ws-concurrent-raw: malformed raw row %d: load before %s is not numeric\n' "$row_no" "$load_before" >&2
      raw_ok=1
    fi
    if [[ ! $load_after =~ $load_re ]]; then
      printf 'FAIL ws-concurrent-raw: malformed raw row %d: load after %s is not numeric\n' "$row_no" "$load_after" >&2
      raw_ok=1
    fi
    if [ "$i" -lt 30 ]; then
      expected_round=$((i / 10 + 1))
      expected_arm="${arms[$((i % 10))]}"
      if [ "$round" != "$expected_round" ]; then
        printf 'FAIL ws-concurrent-raw: binding mismatch at raw row %d: round %s, expected %s\n' "$row_no" "$round" "$expected_round" >&2
        raw_ok=1
      fi
      if [ "$arm" != "$expected_arm" ]; then
        printf 'FAIL ws-concurrent-raw: binding mismatch at raw row %d: arm %s, expected %s\n' "$row_no" "$arm" "$expected_arm" >&2
        raw_ok=1
      fi
    else
      printf 'FAIL ws-concurrent-raw: extra raw row %d: round %s arm %s\n' "$row_no" "$round" "$arm" >&2
      raw_ok=1
    fi
    if [[ $arm =~ $arm_re ]]; then
      arm_size="${arm##*-}"
      if [ "$size" != "$arm_size" ]; then
        printf 'FAIL ws-concurrent-raw: binding mismatch at raw row %d: size %s, expected arm suffix %s for %s\n' "$row_no" "$size" "$arm_size" "$arm" >&2
        raw_ok=1
      fi
    else
      printf 'FAIL ws-concurrent-raw: malformed raw row %d: unsupported arm %s\n' "$row_no" "$arm" >&2
      raw_ok=1
    fi
    if [ "$connections" != "4" ]; then
      printf 'FAIL ws-concurrent-raw: binding mismatch at raw row %d: connections %s, expected 4\n' "$row_no" "$connections" >&2
      raw_ok=1
    fi
    if [ "$in_flight" != "4" ]; then
      printf 'FAIL ws-concurrent-raw: binding mismatch at raw row %d: in_flight %s, expected 4\n' "$row_no" "$in_flight" >&2
      raw_ok=1
    fi
    if [ "$messages" != "2000" ]; then
      printf 'FAIL ws-concurrent-raw: binding mismatch at raw row %d: messages %s, expected 2000\n' "$row_no" "$messages" >&2
      raw_ok=1
    fi
    local key="${round}|${arm}"
    if [ -n "${seen_pair[$key]+x}" ]; then
      printf 'FAIL ws-concurrent-raw: duplicate raw row %d for round %s arm %s\n' "$row_no" "$round" "$arm" >&2
      raw_ok=1
    else
      seen_pair["$key"]=1
    fi
    if [ -n "${expected_pair[$key]+x}" ]; then
      exp_idx=${expected_pair[$key]}
      if [ -z "${seen_index[$exp_idx]+x}" ]; then
        seen_index["$exp_idx"]=1
      fi
      if [ "$exp_idx" -ne "$i" ]; then
        printf 'FAIL ws-concurrent-raw: out-of-order raw row %d: got round %s arm %s (expected position %d), expected row %d round %s arm %s\n' "$row_no" "$round" "$arm" "$((exp_idx + 1))" "$((i + 1))" "$((i / 10 + 1))" "${arms[$((i % 10))]}" >&2
        raw_ok=1
      fi
    else
      printf 'FAIL ws-concurrent-raw: unexpected raw row %d: round %s arm %s\n' "$row_no" "$round" "$arm" >&2
      raw_ok=1
    fi
  done
  for ((expected_index = 0; expected_index < 30; expected_index++)); do
    if [ -z "${seen_index[$expected_index]+x}" ]; then
      r=$((expected_index / 10 + 1))
      a="${arms[$((expected_index % 10))]}"
      printf 'FAIL ws-concurrent-raw: missing raw row %d for round %s arm %s\n' "$((expected_index + 1))" "$r" "$a" >&2
      raw_ok=1
    fi
  done
  if [ "$raw_ok" -eq 0 ]; then
    printf 'PASS ws-concurrent-raw: 30 raw concurrent rows in order with valid formats and bindings\n'
    return 0
  fi
  return 1
}

if ! validate_ws_concurrent_raw "$ws_concurrent_section" "$ws_concurrent_raw_header"; then
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS ws-concurrent-facts: WebSocket concurrent section heading and facts present\n'
fi

# --- Paired LaneHandoff mailbox run document facts ---
lh_heading='## Paired workstation run: Dispatch mailbox LaneHandoff adoption and outbound mailbox revert (LeanIn v0.22.1)'
group_fail=0
if ! grep -qxF -- "$lh_heading" "$doc"; then
  printf 'FAIL headings-lh: missing new section heading\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-lh: Paired LaneHandoff mailbox run heading present\n'
fi

opening_flat="$(awk '/^## Construction$/ {exit} {print}' "$doc" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
construction_flat="$(awk '/^## Construction$/ {on=1; next} on && /^## / {exit} on' "$doc" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
group_fail=0
require_lh_intro_fact() {
  if ! printf '%s' "$opening_flat" | grep -qF -- "$2"; then
    printf 'FAIL lh-doc-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_lh_construction_fact() {
  if ! printf '%s' "$construction_flat" | grep -qF -- "$2"; then
    printf 'FAIL lh-doc-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_lh_intro_fact lh-intro 'is recorded under **Paired workstation run: Dispatch mailbox LaneHandoff adoption and outbound mailbox revert (LeanIn v0.22.1)**'
require_lh_construction_fact lh-construction-bullet '**Paired LaneHandoff mailbox rows (req/s and streams/s).**'
require_lh_construction_fact lh-base-commit '83a423e3ad321f13e5a42c25b731d78f18943d02'
require_lh_construction_fact lh-initial-commit 'ba21375cbd3a9e48f7c9e42476b0b946bf9fd9eb'
require_lh_construction_fact lh-reverted-commit '599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5'
require_lh_construction_fact lh-outbound-commit '954428dd745ed7669bc697e6dd7978187005622a'
require_lh_construction_fact lh-dispatch-commit 'e3e20b3864fc9bf387c5535523516fcc1c87b101'
require_lh_construction_fact lh-leanin-pin 'cc6a4c3987580e1473dd51e3fe70974e92933d1b'
require_lh_construction_fact lh-leanin-version 'v0.22.1'
require_lh_construction_fact lh-sctls-pin 'bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_lh_construction_fact lh-reverted-outbound-commandmailbox 'CommandMailbox'
require_lh_construction_fact lh-reverted-dispatch-mpsc 'Mpsc'
require_lh_construction_fact lh-reverted-dispatch-sharedwake 'SharedWake'
require_lh_construction_fact lh-build-command "nix develop \"path:\$TREE\" -c bash -c 'cd bench && lake build bench-serving bench-dispatcher'"
require_lh_construction_fact lh-h2-driver 'bench/scripts/run-paired-h2-serve-4.sh'
require_lh_construction_fact lh-h2-server 'bench-serving --mode h2-carrier-group-pinned-streaming --workers 4'
require_lh_construction_fact lh-h2-h2load 'h2load -n 4000 -p h2c -m 8 -c 4'
require_lh_construction_fact lh-h2-rounds '3 rounds alternating A then B'
require_lh_construction_fact lh-h2-warmup 'one discard 1000-request warmup per arm'
require_lh_construction_fact lh-h1-driver 'bench/scripts/run-paired-serving.sh'
require_lh_construction_fact lh-h1-mode '--mode h1-carrier-group-pinned-dispatch-mailbox --workers 1'
require_lh_construction_fact lh-h1-fifo 'FIFO-held stdin'
require_lh_construction_fact lh-h1-h2load 'h2load --h1 -n 4000 -c 4'
require_lh_construction_fact lh-h1-rounds '5 rounds alternating A then B'
require_lh_construction_fact lh-dispatcher-driver 'bench/scripts/run-paired-dispatcher.sh'
require_lh_construction_fact lh-dispatcher-peer 'fixed base-built `bench-serving --mode h2-carrier-group-pinned-streaming` peer per run'
require_lh_construction_fact lh-dispatcher-clients 'bench-dispatcher --streams 200'
require_lh_construction_fact lh-dispatcher-pass-order 'baseline pass 1, worker0-contention pass 1, baseline pass 2, worker0-contention pass 2'
require_lh_construction_fact lh-dispatcher-rounds '3 paired rounds'
require_lh_construction_fact lh-dispatcher-tree-order 'A then B, B then A, A then B'
require_lh_construction_fact lh-loadavg '/proc/loadavg'
require_lh_construction_fact lh-loadavg-first 'first field'
require_lh_construction_fact lh-load-before-after 'before and after every measured run'
require_lh_construction_fact lh-no-pinning 'no CPU pinning'
require_lh_construction_fact lh-raw-never-averaged 'never averaged'
require_lh_construction_fact lh-h2-median '3-round median'
require_lh_construction_fact lh-h1-median '5-round median'
require_lh_construction_fact lh-dispatcher-median '6-pass-row median'
require_lh_construction_fact lh-median-midpoint 'midpoint of the two central values'
require_lh_construction_fact lh-values-never-asserted 'never asserted'
require_lh_construction_fact lh-workstation-baselines 'workstation development-loop baselines'
require_lh_construction_fact lh-path-h1-dispatch 'exercises `Dispatch.Mailbox`'
require_lh_construction_fact lh-path-request-mailbox 'RequestMailbox'
require_lh_construction_fact lh-path-mailbox-new 'Mailbox.new'
require_lh_construction_fact lh-path-h1-not-outbound 'not the outbound `CommandMailbox`'
require_lh_construction_fact lh-path-dispatcher-outbound 'exercises the outbound `CommandMailbox`'
require_lh_construction_fact lh-path-dispatcher-not-dispatch 'not `Dispatch.Mailbox`'
require_lh_construction_fact lh-path-h2-channel 'Task.Sync.Channel'
require_lh_construction_fact lh-path-h2-separate 'separate per-stream'
require_lh_construction_fact lh-path-h2-neither 'neither crossing'
require_lh_construction_fact lh-diff-initial 'production diff is limited to `Outbound.lean` and `Dispatch.lean`'
require_lh_construction_fact lh-diff-reverted 'production diff is limited to `Dispatch.lean`'
require_lh_construction_fact lh-diff-restored 'outbound restored to base bytes'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS lh-doc-facts: Paired LaneHandoff mailbox construction bullet and intro mention present\n'
fi

lh_section="$(awk '/^## Paired workstation run: Dispatch mailbox LaneHandoff adoption and outbound mailbox revert \(LeanIn v0\.22\.1\)$/ {on=1; next} on && /^## / {exit} on' "$doc")"
lh_flat="$(printf '%s\n' "$lh_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
group_fail=0
require_lh_fact() {
  if ! printf '%s' "$lh_flat" | grep -qF -- "$2"; then
    printf 'FAIL lh-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_lh_line() {
  if ! printf '%s\n' "$lh_section" | grep -Fqx -- "$1"; then
    printf 'FAIL lh-facts: missing exact line %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_lh_row() {
  if ! printf '%s\n' "$lh_section" | grep -Fqx -- "$1"; then
    printf 'FAIL lh-facts: missing raw row %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_lh_caveat() {
  if ! printf '%s' "$lh_flat" | grep -qF -- "$2"; then
    printf 'FAIL lh-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_lh_caveat 'lh-caveat' 'This is a workstation development-loop run, carrying the caveat: these are workstation development-loop baselines; canonical figures come from the leased reference instance.'
require_lh_caveat 'lh-canonical-unchanged' 'canonical reference-instance rows and the historical sections above are unchanged; no cross-run causal attribution beyond the paired numbers is claimed.'
require_lh_fact lh-timestamp-initial-start '2026-12-18T08:01:14Z'
require_lh_fact lh-timestamp-initial-end '2026-12-18T08:01:45Z'
require_lh_fact lh-timestamp-reverted-start '2026-12-18T08:07:12Z'
require_lh_fact lh-timestamp-reverted-end '2026-12-18T08:07:36Z'
require_lh_fact lh-lean-version 'Lean `4.35.0`'
require_lh_fact lh-lean-commit 'eb6cafb7290e8bd5f2937522d8d804f58f02bafc'
require_lh_fact lh-h2load-version 'h2load nghttp2/1.70.0'
require_lh_fact lh-kernel 'Linux 6.18.67'
require_lh_fact lh-arch 'x86_64'
require_lh_fact lh-cpu 'AMD Ryzen 9 7950X3D 16-Core Processor'
require_lh_fact lh-nproc 'nproc=32'
require_lh_fact lh-governor 'governor `performance`'
require_lh_fact lh-pinning-none 'pinning=none'
require_lh_fact lh-load-initial '0.73-0.99'
require_lh_fact lh-load-reverted '1.95-2.55'
require_lh_fact lh-provenance-base '83a423e3ad321f13e5a42c25b731d78f18943d02'
require_lh_fact lh-provenance-initial 'ba21375cbd3a9e48f7c9e42476b0b946bf9fd9eb'
require_lh_fact lh-provenance-reverted '599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5'
require_lh_fact lh-provenance-leanin 'cc6a4c3987580e1473dd51e3fe70974e92933d1b'
require_lh_fact lh-provenance-sctls 'bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_lh_fact lh-section-h2-driver 'bench/scripts/run-paired-h2-serve-4.sh'
require_lh_fact lh-section-h2load 'h2load -n 4000 -p h2c -m 8 -c 4'
require_lh_fact lh-section-h1-driver 'bench/scripts/run-paired-serving.sh --mode h1-dispatched-mailbox --workers 1'
require_lh_fact lh-section-h1-h2load 'h2load --h1 -n 4000 -c 4'
require_lh_fact lh-section-dispatcher-driver 'bench/scripts/run-paired-dispatcher.sh'
require_lh_fact lh-section-dispatcher-clients 'bench-dispatcher --streams 200'
require_lh_fact lh-section-fifo 'FIFO-held stdin'
require_lh_fact lh-section-peer 'fixed base-built `bench-serving --mode h2-serve` peer per run'
require_lh_fact lh-section-pass-order 'baseline pass 1, worker0-contention pass 1, baseline pass 2, worker0-contention pass 2'
require_lh_fact lh-section-task-channel 'Task.Sync.Channel'
require_lh_fact lh-section-dispatch-mailbox '`Dispatch.Mailbox`'
require_lh_fact lh-section-command-mailbox '`CommandMailbox`'
require_lh_fact lh-section-path-neither 'neither crossing'
require_lh_line '| Round | Arm | req/s | p50 | p99 | Load before | Load after |'
require_lh_line '| Round | Tree | Pass | streams/s | p50 | p99 | Load before | Load after |'
arm_header_count="$(printf '%s\n' "$lh_section" | grep -cF -- '| Round | Arm | req/s | p50 | p99 | Load before | Load after |' || true)"
if [ "${arm_header_count:-0}" -lt 4 ]; then
  printf 'FAIL lh-facts: separate arm raw tables (%s headers)\n' "${arm_header_count:-0}" >&2
  fail=1
  group_fail=1
fi
tree_header_count="$(printf '%s\n' "$lh_section" | grep -cF -- '| Round | Tree | Pass | streams/s | p50 | p99 | Load before | Load after |' || true)"
if [ "${tree_header_count:-0}" -lt 4 ]; then
  printf 'FAIL lh-facts: separate baseline and worker0-contention dispatcher tables (%s headers)\n' "${tree_header_count:-0}" >&2
  fail=1
  group_fail=1
fi
while IFS= read -r row; do
  [ -n "$row" ] && require_lh_row "$row"
done <<'LH_RAW_ROWS'
| 1 | A | 9486.54 | 2.43ms | 6.17ms | 0.73 | 0.73 |
| 1 | B | 9890.00 | 2.36ms | 4.78ms | 0.73 | 0.73 |
| 2 | A | 8825.72 | 2.56ms | 7.91ms | 0.73 | 0.73 |
| 2 | B | 9448.67 | 2.33ms | 4.93ms | 0.73 | 0.83 |
| 3 | A | 7033.85 | 3.59ms | 10.01ms | 0.83 | 0.83 |
| 3 | B | 8897.95 | 2.62ms | 6.02ms | 0.83 | 0.83 |
| 1 | A | 6038.18 | 661us | 747us | 0.86 | 0.86 |
| 1 | B | 5891.37 | 672us | 784us | 0.86 | 0.86 |
| 2 | A | 5832.01 | 673us | 909us | 0.86 | 0.86 |
| 2 | B | 6072.82 | 652us | 899us | 0.86 | 0.86 |
| 3 | A | 6071.32 | 655us | 800us | 0.86 | 0.86 |
| 3 | B | 6378.46 | 620us | 793us | 0.86 | 0.87 |
| 4 | A | 6475.59 | 610us | 799us | 0.87 | 0.87 |
| 4 | B | 6087.64 | 649us | 848us | 0.87 | 0.87 |
| 5 | A | 5818.52 | 683us | 871us | 0.87 | 0.87 |
| 5 | B | 6579.29 | 587us | 796us | 0.87 | 0.87 |
| 1 | A | 1 | 5400.33 | 735.340us | 1.159ms | 0.82 | 0.82 |
| 1 | A | 2 | 5040.06 | 741.813us | 1.528ms | 0.82 | 0.82 |
| 1 | B | 1 | 5477.47 | 744.347us | 888.482us | 0.82 | 0.82 |
| 1 | B | 2 | 5482.08 | 735.140us | 948.065us | 0.82 | 0.82 |
| 2 | B | 1 | 5386.49 | 733.968us | 1.037ms | 0.82 | 0.99 |
| 2 | B | 2 | 5251.56 | 756.160us | 936.824us | 0.82 | 0.99 |
| 2 | A | 1 | 5674.29 | 672.621us | 1.058ms | 0.99 | 0.99 |
| 2 | A | 2 | 6029.25 | 636.422us | 911.717us | 0.99 | 0.99 |
| 3 | A | 1 | 5596.48 | 690.374us | 895.536us | 0.99 | 0.99 |
| 3 | A | 2 | 5848.80 | 682.350us | 904.222us | 0.99 | 0.99 |
| 3 | B | 1 | 5102.26 | 755.559us | 1.204ms | 0.99 | 0.99 |
| 3 | B | 2 | 5323.51 | 690.465us | 935.953us | 0.99 | 0.99 |
| 1 | A | 1 | 634.89 | 6.244ms | 7.048ms | 0.82 | 0.82 |
| 1 | A | 2 | 636.85 | 6.189ms | 7.069ms | 0.82 | 0.82 |
| 1 | B | 1 | 593.43 | 6.625ms | 7.831ms | 0.82 | 0.82 |
| 1 | B | 2 | 588.41 | 6.803ms | 7.572ms | 0.82 | 0.82 |
| 2 | B | 1 | 560.05 | 7.076ms | 8.205ms | 0.82 | 0.99 |
| 2 | B | 2 | 541.31 | 7.221ms | 10.780ms | 0.82 | 0.99 |
| 2 | A | 1 | 644.99 | 6.137ms | 6.810ms | 0.99 | 0.99 |
| 2 | A | 2 | 631.65 | 6.314ms | 7.187ms | 0.99 | 0.99 |
| 3 | A | 1 | 633.71 | 6.233ms | 7.165ms | 0.99 | 0.99 |
| 3 | A | 2 | 649.83 | 6.105ms | 6.881ms | 0.99 | 0.99 |
| 3 | B | 1 | 583.05 | 6.819ms | 7.751ms | 0.99 | 0.99 |
| 3 | B | 2 | 570.40 | 6.996ms | 7.644ms | 0.99 | 0.99 |
| 1 | A | 10244.85 | 2.27ms | 4.63ms | 2.55 | 2.55 |
| 1 | B | 13281.14 | 2.33ms | 3.35ms | 2.55 | 2.55 |
| 2 | A | 9955.50 | 2.32ms | 6.97ms | 2.55 | 2.55 |
| 2 | B | 7867.48 | 3.53ms | 6.02ms | 2.55 | 2.55 |
| 3 | A | 10017.25 | 2.36ms | 4.59ms | 2.55 | 2.55 |
| 3 | B | 9961.20 | 3.15ms | 4.68ms | 2.55 | 2.55 |
| 1 | A | 6547.75 | 606us | 761us | 2.31 | 2.31 |
| 1 | B | 6309.63 | 638us | 744us | 2.31 | 2.31 |
| 2 | A | 5843.88 | 675us | 868us | 2.31 | 2.31 |
| 2 | B | 6674.21 | 596us | 673us | 2.31 | 2.31 |
| 3 | A | 6172.69 | 638us | 821us | 2.31 | 2.31 |
| 3 | B | 6667.49 | 588us | 773us | 2.13 | 2.13 |
| 4 | A | 6803.74 | 574us | 726us | 2.13 | 2.13 |
| 4 | B | 6640.83 | 599us | 686us | 2.13 | 2.13 |
| 5 | A | 6564.45 | 608us | 691us | 2.13 | 2.13 |
| 5 | B | 6600.34 | 589us | 732us | 2.13 | 2.13 |
| 1 | A | 1 | 5937.76 | 673.874us | 830.242us | 2.04 | 2.04 |
| 1 | A | 2 | 6280.17 | 622.657us | 765.949us | 2.04 | 2.04 |
| 1 | B | 1 | 5613.90 | 690.545us | 870.088us | 2.04 | 1.95 |
| 1 | B | 2 | 5852.39 | 666.199us | 933.088us | 2.04 | 1.95 |
| 2 | B | 1 | 5886.84 | 664.827us | 863.285us | 1.95 | 1.95 |
| 2 | B | 2 | 6037.16 | 664.125us | 851.182us | 1.95 | 1.95 |
| 2 | A | 1 | 5453.17 | 737.686us | 871.991us | 1.95 | 1.95 |
| 2 | A | 2 | 5364.71 | 728.388us | 1.058ms | 1.95 | 1.95 |
| 3 | A | 1 | 5647.64 | 718.860us | 862.905us | 1.95 | 1.95 |
| 3 | A | 2 | 5681.57 | 700.595us | 919.081us | 1.95 | 1.95 |
| 3 | B | 1 | 5719.39 | 684.454us | 888.653us | 1.95 | 1.95 |
| 3 | B | 2 | 5510.86 | 728.688us | 887.331us | 1.95 | 1.95 |
| 1 | A | 1 | 641.03 | 6.060ms | 6.803ms | 2.04 | 2.04 |
| 1 | A | 2 | 653.89 | 6.094ms | 6.705ms | 2.04 | 2.04 |
| 1 | B | 1 | 659.85 | 6.035ms | 6.738ms | 2.04 | 1.95 |
| 1 | B | 2 | 663.95 | 6.024ms | 6.559ms | 2.04 | 1.95 |
| 2 | B | 1 | 662.39 | 6.047ms | 6.598ms | 1.95 | 1.95 |
| 2 | B | 2 | 667.50 | 5.929ms | 6.601ms | 1.95 | 1.95 |
| 2 | A | 1 | 658.35 | 6.008ms | 6.724ms | 1.95 | 1.95 |
| 2 | A | 2 | 670.03 | 5.952ms | 6.688ms | 1.95 | 1.95 |
| 3 | A | 1 | 637.41 | 6.278ms | 7.187ms | 1.95 | 1.95 |
| 3 | A | 2 | 642.82 | 6.181ms | 6.925ms | 1.95 | 1.95 |
| 3 | B | 1 | 678.49 | 5.848ms | 6.530ms | 1.95 | 1.95 |
| 3 | B | 2 | 643.08 | 6.177ms | 6.623ms | 1.95 | 1.95 |
LH_RAW_ROWS

require_lh_fact lh-initial-h2-a-median 'Arm A median 8825.72 (7033.85-9486.54)'
require_lh_fact lh-initial-h2-b-median 'Arm B median 9448.67 (8897.95-9890.00)'
require_lh_fact lh-initial-h2-direction 'B higher in 3/3 rounds'
require_lh_fact lh-initial-h2-delta 'median +7.06%'
require_lh_fact lh-initial-h2-no-regression 'no regression'
require_lh_fact lh-initial-h1-a-median 'Arm A median 6038.18 (5818.52-6475.59)'
require_lh_fact lh-initial-h1-b-median 'Arm B median 6087.64 (5891.37-6579.29)'
require_lh_fact lh-initial-h1-lower 'B lower in 2/5 rounds'
require_lh_fact lh-initial-h1-higher 'higher in 3/5'
require_lh_fact lh-initial-h1-delta 'median +0.82%'
require_lh_fact lh-initial-h1-no-consistent-regression 'no consistent regression'
require_lh_fact lh-initial-dispatcher-base-a-median 'Arm A median 5635.39 (5040.06-6029.25)'
require_lh_fact lh-initial-dispatcher-base-b-median 'Arm B median 5355.00 (5102.26-5482.08)'
require_lh_fact lh-initial-dispatcher-base-lower 'B lower in 4/6 pass-paired rows'
require_lh_fact lh-initial-dispatcher-base-delta 'median -4.98%'
require_lh_fact lh-initial-dispatcher-contention-a-median 'Arm A median 635.87 (631.65-649.83)'
require_lh_fact lh-initial-dispatcher-contention-b-median 'Arm B median 576.72 (541.31-593.43)'
require_lh_fact lh-initial-dispatcher-contention-lower 'B lower in 6/6 pass-paired rows'
require_lh_fact lh-initial-dispatcher-contention-below 'every B row is below every A row'
require_lh_fact lh-initial-dispatcher-contention-delta 'median -9.30%'
require_lh_fact lh-reverted-h2-a-median 'Arm A median 10017.25 (9955.50-10244.85)'
require_lh_fact lh-reverted-h2-b-median 'Arm B median 9961.20 (7867.48-13281.14)'
require_lh_fact lh-reverted-h2-lower 'B lower in 2/3 rounds'
require_lh_fact lh-reverted-h2-delta 'median -0.56%'
require_lh_fact lh-reverted-h2-noise 'noise, not a regression'
require_lh_fact lh-reverted-h1-a-median 'Arm A median 6547.75 (5843.88-6803.74)'
require_lh_fact lh-reverted-h1-b-median 'Arm B median 6640.83 (6309.63-6674.21)'
require_lh_fact lh-reverted-h1-lower 'B lower in 2/5 rounds'
require_lh_fact lh-reverted-h1-higher 'higher in 3/5'
require_lh_fact lh-reverted-h1-delta 'median +1.42%'
require_lh_fact lh-reverted-h1-no-consistent-regression 'no consistent regression'
require_lh_fact lh-reverted-dispatcher-base-a-median 'Arm A median 5664.60 (5364.71-6280.17)'
require_lh_fact lh-reverted-dispatcher-base-b-median 'Arm B median 5785.89 (5510.86-6037.16)'
require_lh_fact lh-reverted-dispatcher-base-delta 'median +2.14%'
require_lh_fact lh-reverted-dispatcher-base-restored 'restored to the base range'
require_lh_fact lh-reverted-dispatcher-contention-a-median 'Arm A median 648.36 (637.41-670.03)'
require_lh_fact lh-reverted-dispatcher-contention-b-median 'Arm B median 663.17 (643.08-678.49)'
require_lh_fact lh-reverted-dispatcher-contention-delta 'median +2.28%'
require_lh_fact lh-reverted-dispatcher-contention-restored 'restored to the base range'
require_lh_fact lh-decision-stays 'stays on LeanIn `LaneHandoff.Mpsc` with `SharedWake`'
require_lh_fact lh-decision-framing 'the Dispatch mailbox crossing is adopted and the outbound mailbox crossing is examined and rejected on measurement and reverted'
require_lh_fact lh-decision-not-both 'This is not both crossings adopted.'
require_lh_fact lh-decision-reverted-commit 'measured, rejected, and reverted at commit `599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5`'
require_lh_fact lh-decision-restored-queue 'the base hand-rolled `Std.Mutex`/`Std.Condvar` bounded queue is restored'
require_lh_fact lh-decision-no-silent-revert 'no silent revert'
require_lh_fact lh-decision-attribution 'the initial `bench-dispatcher` regression belongs to the outbound `CommandMailbox` crossing, not `Dispatch.Mailbox`'
require_lh_fact lh-decision-no-causal 'no cross-run causal attribution beyond the paired numbers is claimed'
lh_limits_flat="$(printf '%s\n' "$lh_section" | awk '/^\*\*Limits:\*\*/ {on=1} on && /^$/ {exit} on {print}' | tr '\n' ' ' | tr -s '[:space:]' ' ')"
require_lh_limits_fact() {
  if ! printf '%s' "$lh_limits_flat" | grep -qF -- "$2"; then
    printf 'FAIL lh-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_lh_limits_match() {
  if ! printf '%s' "$lh_limits_flat" | grep -qE -- "$2"; then
    printf 'FAIL lh-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_lh_limits_fact lh-limits-heading '**Limits:**'
require_lh_limits_fact lh-limits-shared 'shared'
require_lh_limits_fact lh-limits-load-initial '0.73-0.99'
require_lh_limits_fact lh-limits-load-reverted '1.95-2.55'
require_lh_limits_fact lh-limits-no-pinning 'no CPU pinning'
require_lh_limits_fact lh-limits-ambient-noise 'ambient noise'
require_lh_limits_fact lh-limits-isolated 'isolated one-crossing tree'
require_lh_limits_fact lh-limits-small 'small'
require_lh_limits_match lh-limits-samples '([Ss]amples are small|small samples)'
require_lh_limits_fact lh-limits-overlap 'overlap'
require_lh_limits_match lh-limits-baseline-direction 'direction is (non-uniform|not uniform)'
require_lh_limits_fact lh-limits-contention-uniform 'uniform'
require_lh_limits_fact lh-limits-reverted-spread '2.55'
require_lh_limits_fact lh-limits-no-cross-run 'cross-run'
require_lh_limits_fact lh-limits-causal 'causal attribution'
require_lh_limits_fact lh-limits-never-asserted 'never asserted'
require_lh_fact lh-cadence '**Re-measure cadence:** per row, the event that produces its re-measurement is whichever comes first: any change to `packages/transport-leanin/TransportLeanin/H2/Outbound.lean`, `packages/http-server-leanin/HttpServerLeanin/Dispatch.lean`, or their LeanIn runtime/wake dependencies; or the next run on the leased reference gcloud instance, whose figures replace these workstation baselines as the canonical rows (the workstation figures remain recorded here as the development-loop baseline with this caveat).'
require_lh_fact lh-cadence-decision 'The Dispatch mailbox shape decision is re-evaluated from the paired h1-dispatched-mailbox arm and the attributed guard arms whenever either crossing changes.'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS lh-facts: Paired LaneHandoff mailbox run section facts present\n'
fi

lh_repro="$(awk '
  /^## Reproducing$/ {inrep=1; next}
  inrep && /^## / {exit}
  inrep && /^- Paired LaneHandoff mailbox run/ {on=1}
  on && (/^- WebSocket/ || /^- Serving matrix/) {exit}
  on {print}
' "$doc")"
lh_repro_flat="$(printf '%s\n' "$lh_repro" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
repro_section="$(sed -n '/^## Reproducing$/,$p' "$doc")"
group_fail=0
require_lh_repro_fact() {
  if ! printf '%s' "$lh_repro_flat" | grep -qF -- "$2"; then
    printf 'FAIL reproducing-lh: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_lh_repro_fact lh-repro-tree-base 'TREE_BASE'
require_lh_repro_fact lh-repro-tree-initial 'TREE_INITIAL'
require_lh_repro_fact lh-repro-tree-reverted 'TREE_REVERTED'
require_lh_repro_fact lh-repro-base-commit '83a423e3ad321f13e5a42c25b731d78f18943d02'
require_lh_repro_fact lh-repro-initial-commit 'ba21375cbd3a9e48f7c9e42476b0b946bf9fd9eb'
require_lh_repro_fact lh-repro-reverted-commit '599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5'
require_lh_repro_fact lh-repro-git-archive 'git archive'
require_lh_repro_fact lh-repro-tar 'tar -x -C "$TREE"'
require_lh_repro_fact lh-repro-mktemp 'mktemp -d'
require_lh_repro_fact lh-repro-leanin-copy 'bench/.lake/packages/leanin'
require_lh_repro_fact lh-repro-sctls-copy 'bench/.lake/packages/sc_tls'
require_lh_repro_fact lh-repro-leanin-pin 'cc6a4c3987580e1473dd51e3fe70974e92933d1b'
require_lh_repro_fact lh-repro-leanin-version 'v0.22.1'
require_lh_repro_fact lh-repro-sctls-pin 'bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_lh_repro_fact lh-repro-build "nix develop \"path:\$TREE\" -c bash -c 'cd bench && lake build bench-serving bench-dispatcher'"
require_lh_repro_fact lh-repro-h2-driver 'bench/scripts/run-paired-h2-serve-4.sh'
require_lh_repro_fact lh-repro-h2-server-a '--server-a "$TREE_BASE/bench/.lake/build/bin/bench-serving"'
require_lh_repro_fact lh-repro-h2-server-b '--server-b "$TREE_REVERTED/bench/.lake/build/bin/bench-serving"'
require_lh_repro_fact lh-repro-git-head-a '--git-head-a 83a423e3ad321f13e5a42c25b731d78f18943d02'
require_lh_repro_fact lh-repro-git-head-b '--git-head-b 599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5'
require_lh_repro_fact lh-repro-leanin-a '--leanin-a cc6a4c3987580e1473dd51e3fe70974e92933d1b'
require_lh_repro_fact lh-repro-leanin-b '--leanin-b cc6a4c3987580e1473dd51e3fe70974e92933d1b'
require_lh_repro_fact lh-repro-h2-rounds '--rounds 3 --nrequests 4000 --warmup 1000'
require_lh_repro_fact lh-repro-h2-out '--out bench/results/paired-h2-serve-4-lanehandoff-reverted'
require_lh_repro_fact lh-repro-h1-driver 'bench/scripts/run-paired-serving.sh'
require_lh_repro_fact lh-repro-h1-mode '--mode h1-carrier-group-pinned-dispatch-mailbox --workers 1'
require_lh_repro_fact lh-repro-h1-rounds '--rounds 5 --nrequests 4000 --warmup 1000'
require_lh_repro_fact lh-repro-h1-out '--out bench/results/paired-h1-dispatched-mailbox-reverted'
require_lh_repro_fact lh-repro-dispatcher-driver 'bench/scripts/run-paired-dispatcher.sh'
require_lh_repro_fact lh-repro-dispatcher-peer '--peer "$TREE_BASE/bench/.lake/build/bin/bench-serving"'
require_lh_repro_fact lh-repro-dispatcher-client-a '--client-a "$TREE_BASE/bench/.lake/build/bin/bench-dispatcher"'
require_lh_repro_fact lh-repro-dispatcher-client-b '--client-b "$TREE_REVERTED/bench/.lake/build/bin/bench-dispatcher"'
require_lh_repro_fact lh-repro-dispatcher-streams '--rounds 3 --streams 200'
require_lh_repro_fact lh-repro-dispatcher-out '--out bench/results/paired-dispatcher-reverted'
require_lh_repro_fact lh-repro-initial-tree '$TREE_INITIAL'
require_lh_repro_fact lh-repro-initial-head-b '--git-head-b ba21375cbd3a9e48f7c9e42476b0b946bf9fd9eb'
require_lh_repro_fact lh-repro-initial-h2-out 'bench/results/paired-h2-serve-4-lanehandoff-initial'
require_lh_repro_fact lh-repro-initial-h1-out 'bench/results/paired-h1-dispatched-mailbox-initial'
require_lh_repro_fact lh-repro-initial-dispatcher-out 'bench/results/paired-dispatcher-initial'
serving_shape_cmd='nix develop "path:$PWD" -c bash bench/contracts/paired-serving-shape.sh'
dispatcher_shape_cmd='nix develop "path:$PWD" -c bash bench/contracts/paired-dispatcher-shape.sh'
serving_shape_count="$(printf '%s\n' "$repro_section" | grep -cF -- "$serving_shape_cmd" || true)"
if [ "${serving_shape_count:-0}" -ne 1 ]; then
  printf 'FAIL reproducing-lh: paired-serving-shape command in Reproducing appears %s times, expected exactly 1\n' "${serving_shape_count:-0}" >&2
  fail=1
  group_fail=1
fi
dispatcher_shape_count="$(printf '%s\n' "$repro_section" | grep -cF -- "$dispatcher_shape_cmd" || true)"
if [ "${dispatcher_shape_count:-0}" -ne 1 ]; then
  printf 'FAIL reproducing-lh: paired-dispatcher-shape command in Reproducing appears %s times, expected exactly 1\n' "${dispatcher_shape_count:-0}" >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS reproducing-lh: Paired LaneHandoff mailbox run commands and facts present\n'
fi

# --- Final H1 verification document facts ---
final_h1_heading='## Final workstation development-loop H1 verification (LeanIn v0.26.0)'
group_fail=0
if ! grep -qxF -- "$final_h1_heading" "$doc"; then
  printf 'FAIL headings-final-h1: missing final H1 verification section heading\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-final-h1: final H1 verification section heading present\n'
fi

final_h1_section="$(awk -v h="$final_h1_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
final_h1_flat="$(printf '%s\n' "$final_h1_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
group_fail=0
require_final_h1_fact() {
  if ! printf '%s' "$final_h1_flat" | grep -qF -- "$2"; then
    printf 'FAIL final-h1-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_final_h1_match() {
  if ! printf '%s' "$final_h1_flat" | grep -qE -- "$2"; then
    printf 'FAIL final-h1-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_final_h1_opening() {
  if ! printf '%s' "$opening_flat" | grep -qF -- "$2"; then
    printf 'FAIL final-h1-facts: missing opening %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}

require_final_h1_opening opening-pointer 'Final workstation development-loop H1 verification (LeanIn v0.26.0)'
require_final_h1_opening opening-historical-preserved 'preserved'
require_final_h1_fact measured-code-state '5d6443d6fc0a3c42b9068834e38724ac36b1b2d4'
require_final_h1_fact before-tree 'b6baef65a4f5a303dd19420b19807642d16de4d3'
require_final_h1_fact leanin-v023-commit '60324d8bd10a4fc0bfa0fd84263dd098b84b6a16'
require_final_h1_fact leanin-v026-commit '8e75510b78165c89c7d1f1207c4e1de42dc093f8'
require_final_h1_fact sctls-v070-commit 'bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_final_h1_fact leanin-v023 'v0.23.0'
require_final_h1_fact leanin-v026 'v0.26.0'
require_final_h1_fact sctls-v070 'v0.7.0'
require_final_h1_match historical-unchanged 'historical[^.]*unchanged'
require_final_h1_fact host-guanyin 'guanyin'
require_final_h1_fact host-kernel 'Linux 6.18.68'
require_final_h1_fact host-nproc 'nproc=32'
require_final_h1_fact host-cpu 'AMD Ryzen 9 7950X3D 16-Core Processor'
require_final_h1_fact host-governor 'governor=performance'
require_final_h1_fact lean-version 'Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)'
require_final_h1_fact node-version 'node_version=v24.21.0'
require_final_h1_fact valgrind-version 'valgrind_version=valgrind-3.27.1'
require_final_h1_fact server-core 'server_cpu=2'
require_final_h1_fact client-core 'client_cpu=3'
require_final_h1_fact pinning 'pinning=taskset -c 2 server; taskset -c 3 client (disjoint)'
require_final_h1_fact requests 'requests=200'
require_final_h1_fact request-path 'path=/bench'
require_final_h1_fact profile-shared 'bench/results/h1-callgrind/callgrind.h1-shared.out'
require_final_h1_fact profile-compat 'bench/results/h1-callgrind/callgrind.h1-compat.out'
require_final_h1_fact instrumentation 'callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)'
require_final_h1_fact caveat 'these are workstation development-loop baselines; values are recorded, never asserted'
require_final_h1_fact timestamp-before-shared '2026-12-19T07:23:24Z'
require_final_h1_fact timestamp-before-compat '2026-12-19T07:23:32Z'
require_final_h1_fact timestamp-after-shared '2026-12-19T07:23:39Z'
require_final_h1_fact timestamp-after-compat '2026-12-19T07:23:46Z'
require_final_h1_match load-before-oldshape '4\.45[[:space:]]+3\.59[[:space:]]+2\.84'
require_final_h1_match load-after-oldshape '3\.71[[:space:]]+3\.54[[:space:]]+2\.93'
require_final_h1_match load-before-quartet '3\.50[[:space:]]+3\.50[[:space:]]+2\.92'
require_final_h1_match load-mid-quartet '3\.08[[:space:]]+3\.40[[:space:]]+2\.90'
require_final_h1_match load-after-quartet '2\.62[[:space:]]+3\.29[[:space:]]+2\.87'
require_final_h1_fact load-provenance 'outside the driver'
require_final_h1_fact cmd-build-final "nix develop \"path:\$PWD\" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat'"
require_final_h1_fact cmd-oldshape 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-old-shape.sh'
require_final_h1_fact cmd-callgrind-shared 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared'
require_final_h1_fact cmd-callgrind-compat 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat'
require_final_h1_fact cmd-before-tree 'TREE_BEFORE'
require_final_h1_fact cmd-before-archive 'git archive b6baef65a4f5a303dd19420b19807642d16de4d3'
require_final_h1_fact cmd-before-mkdir 'mkdir -p "$TREE_BEFORE/bench/.lake/packages"'
require_final_h1_fact cmd-before-copy 'cp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls "$TREE_BEFORE/bench/.lake/packages/"'
require_final_h1_fact cmd-before-leanin-checkout 'git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16'
require_final_h1_fact cmd-before-sctls-checkout 'git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_final_h1_fact cmd-before-build "nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat'"
require_final_h1_fact cmd-before-callgrind-shared 'nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared'
require_final_h1_fact cmd-before-callgrind-compat 'nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat'
require_final_h1_match delta-shared-ir '-7,?072,?443 Ir \(-34\.2%\)'
require_final_h1_match delta-shared-irreq '-35,?362\.2 Ir/req \(-34\.2%\)'
require_final_h1_match delta-shared-calls '-40,?679 (allocation calls|alloc calls) \(-26\.4%\)'
require_final_h1_match delta-shared-alloc-ir '-648,?233 (allocation|alloc) Ir \(-25\.8%, -3,?241\.2 Ir/req\)'
require_final_h1_match delta-compat-ir '-11,?062,?636 Ir \(-34\.9%\)'
require_final_h1_match delta-compat-irreq '-55,?313\.2 Ir/req \(-34\.9%\)'
require_final_h1_match delta-compat-calls '-86,?326 (allocation calls|alloc calls) \(-29\.2%\)'
require_final_h1_match delta-compat-alloc-ir '-1,?366,?998 (allocation|alloc) Ir \(-29\.7%, -6,?835\.0 Ir/req\)'
require_final_h1_fact limits-single-loopback 'single loopback'
require_final_h1_fact limits-200-sequential '200 sequential'
require_final_h1_fact limits-one-pair 'one before/after pair'
require_final_h1_fact limits-shared-host 'shared host'
require_final_h1_fact limits-never-asserted 'never asserted'
require_final_h1_match limits-remeasure '[Rr]e-measure'
require_final_h1_fact limits-h1-serving-path 'H1 serving path'
require_final_h1_fact limits-reference-instance 'reference-instance'
require_final_h1_match limits-replaces 'replaces these (baselines|workstation)'
require_final_h1_fact limits-no-causal 'no timing or causal attribution'
require_final_h1_fact body-200-byte '200-byte'
require_final_h1_fact loopback 'loopback'

validate_final_h1_oldshape_meta() {
  local section="$1" group="$2"
  local -a keys=(
    timestamp uname lean_version node_version nproc cpu_model governor server_cpu
    client_cpu pinning duration_ms arms workloads connections caveat
  )
  local -A expected=(
    [timestamp]='2026-12-19T07:20:55Z'
    [uname]='Linux 6.18.68'
    [lean_version]='Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)'
    [node_version]='v24.21.0'
    [nproc]='32'
    [cpu_model]='AMD Ryzen 9 7950X3D 16-Core Processor'
    [governor]='performance'
    [server_cpu]='2'
    [client_cpu]='3'
    [pinning]='taskset -c 2 server; taskset -c 3 client (disjoint)'
    [duration_ms]='5000'
    [arms]='h1-shared,h1-compat,node-h1'
    [workloads]='d1,p16,churn'
    [connections]='1,8,32'
    [caveat]='these are workstation development-loop baselines; values are recorded, never asserted'
  )
  local -A seen=()
  local line key value rest index=0 ok=0
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    if [[ $line != "oldshape-meta "* || $line != *=* ]]; then
      printf 'FAIL %s: malformed oldshape-meta line: %s\n' "$group" "$line" >&2
      fail=1
      group_fail=1
      ok=1
      continue
    fi
    rest="${line#oldshape-meta }"
    key="${rest%%=*}"
    value="${rest#*=}"
    if [ "$index" -ge "${#keys[@]}" ] || [ "$key" != "${keys[$index]}" ]; then
      printf 'FAIL %s: oldshape-meta key %s out of expected order at position %d\n' "$group" "$key" "$((index + 1))" >&2
      fail=1
      group_fail=1
      ok=1
    fi
    index=$((index + 1))
    if [ -z "${expected[$key]+x}" ]; then
      printf 'FAIL %s: unexpected oldshape-meta key %s\n' "$group" "$key" >&2
      fail=1
      group_fail=1
      ok=1
      continue
    fi
    if [ -n "${seen[$key]+x}" ]; then
      printf 'FAIL %s: duplicate oldshape-meta key %s\n' "$group" "$key" >&2
      fail=1
      group_fail=1
      ok=1
      continue
    fi
    seen[$key]=1
    if [ "$value" != "${expected[$key]}" ]; then
      printf 'FAIL %s: oldshape-meta %s=%s, expected %s\n' "$group" "$key" "$value" "${expected[$key]}" >&2
      fail=1
      group_fail=1
      ok=1
    fi
  done <<<"$(printf '%s\n' "$section" | grep '^oldshape-meta ' || true)"
  if [ "$index" -ne "${#keys[@]}" ]; then
    printf 'FAIL %s: oldshape-meta emitted %d lines, expected %d\n' "$group" "$index" "${#keys[@]}" >&2
    fail=1
    group_fail=1
    ok=1
  fi
  for key in "${keys[@]}"; do
    if [ -z "${seen[$key]+x}" ]; then
      printf 'FAIL %s: missing oldshape-meta key %s\n' "$group" "$key" >&2
      fail=1
      group_fail=1
      ok=1
    fi
  done
  [ "$ok" -eq 0 ]
}

validate_final_h1_cg_meta() {
  local section="$1" group="$2"
  local -a blocks=()
  local current="" line
  while IFS= read -r line; do
    case "$line" in
    "cg-meta "*)
      current+="$line"$'\n'
      ;;
    *)
      if [ -n "$current" ]; then
        blocks+=("$current")
        current=""
      fi
      ;;
    esac
  done <<<"$(printf '%s\n' "$section")"
  if [ -n "$current" ]; then
    blocks+=("$current")
  fi
  if [ "${#blocks[@]}" -ne 4 ]; then
    printf 'FAIL %s: found %d cg-meta blocks, expected 4\n' "$group" "${#blocks[@]}" >&2
    fail=1
    group_fail=1
    return 1
  fi
  local -a keys=(
    timestamp arm server_bin requests path server_cpu client_cpu pinning
    valgrind_version lean_version node_version uname nproc cpu_model governor
    profile instrumentation caveat
  )
  local -a timestamps=(
    2026-12-19T07:23:24Z 2026-12-19T07:23:32Z
    2026-12-19T07:23:39Z 2026-12-19T07:23:46Z
  )
  local -a arms=(h1-shared h1-compat h1-shared h1-compat)
  local -a server_bins=(
    bench/.lake/build/bin/bench-serving bench/.lake/build/bin/bench-h1-compat
    bench/.lake/build/bin/bench-serving bench/.lake/build/bin/bench-h1-compat
  )
  local -a profiles=(
    bench/results/h1-callgrind/callgrind.h1-shared.out
    bench/results/h1-callgrind/callgrind.h1-compat.out
    bench/results/h1-callgrind/callgrind.h1-shared.out
    bench/results/h1-callgrind/callgrind.h1-compat.out
  )
  local -A constant=(
    [requests]='200'
    [path]='/bench'
    [server_cpu]='2'
    [client_cpu]='3'
    [pinning]='taskset -c 2 server; taskset -c 3 client (disjoint)'
    [valgrind_version]='valgrind-3.27.1'
    [lean_version]='Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)'
    [node_version]='v24.21.0'
    [uname]='Linux 6.18.68'
    [nproc]='32'
    [cpu_model]='AMD Ryzen 9 7950X3D 16-Core Processor'
    [governor]='performance'
    [instrumentation]='callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)'
    [caveat]='these are workstation development-loop baselines; values are recorded, never asserted'
  )
  local ok=0 idx pos key value rest expected
  for ((idx = 0; idx < 4; idx++)); do
    local -a blines=()
    while IFS= read -r line; do
      [ -n "$line" ] && blines+=("$line")
    done <<<"${blocks[$idx]}"
    if [ "${#blines[@]}" -ne "${#keys[@]}" ]; then
      printf 'FAIL %s: cg-meta block %d has %d lines, expected %d\n' "$group" "$((idx + 1))" "${#blines[@]}" "${#keys[@]}" >&2
      fail=1
      group_fail=1
      ok=1
    fi
    for ((pos = 0; pos < ${#blines[@]} && pos < ${#keys[@]}; pos++)); do
      line="${blines[$pos]}"
      if [[ $line != "cg-meta "* || $line != *=* ]]; then
        printf 'FAIL %s: malformed cg-meta line in block %d: %s\n' "$group" "$((idx + 1))" "$line" >&2
        fail=1
        group_fail=1
        ok=1
        continue
      fi
      rest="${line#cg-meta }"
      key="${rest%%=*}"
      value="${rest#*=}"
      if [ "$key" != "${keys[$pos]}" ]; then
        printf 'FAIL %s: cg-meta block %d key %s out of expected order at position %d\n' "$group" "$((idx + 1))" "$key" "$((pos + 1))" >&2
        fail=1
        group_fail=1
        ok=1
      fi
      case "$key" in
      timestamp) expected="${timestamps[$idx]}" ;;
      arm) expected="${arms[$idx]}" ;;
      server_bin) expected="${server_bins[$idx]}" ;;
      profile) expected="${profiles[$idx]}" ;;
      *) expected="${constant[$key]:-}" ;;
      esac
      if [ -z "$expected" ]; then
        printf 'FAIL %s: unexpected cg-meta key %s in block %d\n' "$group" "$key" "$((idx + 1))" >&2
        fail=1
        group_fail=1
        ok=1
      elif [ "$value" != "$expected" ]; then
        printf 'FAIL %s: cg-meta block %d %s=%s, expected %s\n' "$group" "$((idx + 1))" "$key" "$value" "$expected" >&2
        fail=1
        group_fail=1
        ok=1
      fi
    done
  done
  [ "$ok" -eq 0 ]
}

validate_final_h1_oldshape_rows() {
  local section="$1" group="$2"
  local header='| arm | workload | connections | requests | elapsed_ms | req_s | req_s unit and construction |'
  local header_count
  header_count="$(printf '%s\n' "$section" | grep -cxF -- "$header" || true)"
  if [ "${header_count:-0}" -ne 1 ]; then
    printf 'FAIL %s: old-shape table header appears %s times, expected exactly 1\n' "$group" "${header_count:-0}" >&2
    fail=1
    group_fail=1
    return 1
  fi
  local table
  table="$(printf '%s\n' "$section" | awk -v hdr="$header" '$0 == hdr {on=1; next} on && /^\|/ {print; next} on {exit}')"
  local -a rows=()
  local line
  while IFS= read -r line; do
    [ -n "$line" ] && rows+=("$line")
  done <<<"$table"
  if [ "${#rows[@]}" -lt 2 ]; then
    printf 'FAIL %s: old-shape table body missing after header\n' "$group" >&2
    fail=1
    group_fail=1
    return 1
  fi
  if ! printf '%s\n' "${rows[0]}" | grep -qE '^\|[[:space:]]*:?-+:?[[:space:]]*(\|[[:space:]]*:?-+:?[[:space:]]*){6}\|$'; then
    printf 'FAIL %s: malformed old-shape table separator row\n' "$group" >&2
    fail=1
    group_fail=1
  fi
  local data_count=$((${#rows[@]} - 1))
  if [ "$data_count" -ne 27 ]; then
    printf 'FAIL %s: old-shape table has %d data rows, expected 27\n' "$group" "$data_count" >&2
    fail=1
    group_fail=1
  fi
  local -a expected_rows=()
  while IFS= read -r line; do
    [ -n "$line" ] && expected_rows+=("$line")
  done <<'OLD_ROWS'
h1-shared|d1|1|216820|5000.0|43364.20
h1-shared|d1|8|491484|5002.9|98240.43
h1-shared|d1|32|538195|5001.9|107598.05
h1-shared|p16|1|417282|5000.4|83450.34
h1-shared|p16|8|613927|5002.3|122727.73
h1-shared|p16|32|653227|5014.3|130273.00
h1-shared|churn|1|53807|5000.1|10761.14
h1-shared|churn|8|87103|5000.4|17419.23
h1-shared|churn|32|94067|5000.9|18810.18
h1-compat|d1|1|146912|5000.2|29380.94
h1-compat|d1|8|287726|5001.1|57532.65
h1-compat|d1|32|329664|5003.5|65886.72
h1-compat|p16|1|221278|5002.1|44236.76
h1-compat|p16|8|338738|5005.9|67667.14
h1-compat|p16|32|366734|5016.2|73109.55
h1-compat|churn|1|483|5009.5|96.42
h1-compat|churn|8|3784|5008.0|755.60
h1-compat|churn|32|12422|5009.6|2479.62
node-h1|d1|1|244917|5000.0|48983.85
node-h1|d1|8|459326|5002.9|91812.28
node-h1|d1|32|465998|5005.2|93103.58
node-h1|p16|1|576925|5000.8|115367.31
node-h1|p16|8|571257|5004.7|114144.55
node-h1|p16|32|573343|5012.0|114393.99
node-h1|churn|1|60830|5000.2|12165.62
node-h1|churn|8|86334|5000.4|17265.39
node-h1|churn|32|91986|5000.8|18394.23
OLD_ROWS
  local i row cleaned joined cell ratio_cell requests_val elapsed_val req_s_val
  for ((i = 0; i < data_count; i++)); do
    row="${rows[$((i + 1))]}"
    cleaned="${row#|}"
    cleaned="${cleaned%|}"
    local -a cells=()
    IFS='|' read -r -a cells <<<"$cleaned"
    if [ "${#cells[@]}" -ne 7 ]; then
      printf 'FAIL %s: old-shape row %d has %d cells, expected 7\n' "$group" "$((i + 1))" "${#cells[@]}" >&2
      fail=1
      group_fail=1
      continue
    fi
    joined=""
    for j in 0 1 2 3 4 5; do
      cell="$(trim_cell "${cells[$j]}")"
      if [ "$j" -eq 0 ]; then
        joined="$cell"
      else
        joined="$joined|$cell"
      fi
    done
    if [ "$i" -ge "${#expected_rows[@]}" ]; then
      printf 'FAIL %s: extra old-shape row %d: %s\n' "$group" "$((i + 1))" "$joined" >&2
      fail=1
      group_fail=1
    elif [ "$joined" != "${expected_rows[$i]}" ]; then
      printf 'FAIL %s: old-shape row %d is %s, expected %s\n' "$group" "$((i + 1))" "$joined" "${expected_rows[$i]}" >&2
      fail=1
      group_fail=1
    fi
    ratio_cell="$(trim_cell "${cells[6]}")"
    if [ "$ratio_cell" != 'req/s = requests * 1000 / elapsed_ms' ]; then
      printf 'FAIL %s: old-shape row %d ratio unit/construction cell is %s, expected req/s = requests * 1000 / elapsed_ms\n' "$group" "$((i + 1))" "$ratio_cell" >&2
      fail=1
      group_fail=1
    fi
    requests_val="$(trim_cell "${cells[3]}")"
    elapsed_val="$(trim_cell "${cells[4]}")"
    req_s_val="$(trim_cell "${cells[5]}")"
    if [[ $requests_val =~ ^[0-9]+$ && $elapsed_val =~ ^[0-9]+(\.[0-9]+)?$ && $req_s_val =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
      if ! awk -v req_s="$req_s_val" -v requests="$requests_val" -v elapsed_ms="$elapsed_val" 'BEGIN { if (requests == 0 || elapsed_ms <= 0.05) exit 1; lo = requests * 1000 / (elapsed_ms + 0.05) - 0.0051; hi = requests * 1000 / (elapsed_ms - 0.05) + 0.0051; exit (req_s >= lo && req_s <= hi ? 0 : 1) }'; then
        printf 'FAIL %s: old-shape row %d req_s %s outside rounding-aware interval [requests * 1000 / (elapsed_ms + 0.05) - 0.0051, requests * 1000 / (elapsed_ms - 0.05) + 0.0051] (requests=%s elapsed_ms=%s)\n' "$group" "$((i + 1))" "$req_s_val" "$requests_val" "$elapsed_val" >&2
        fail=1
        group_fail=1
      fi
    else
      printf 'FAIL %s: old-shape row %d ratio fields not numeric (requests=%s elapsed_ms=%s req_s=%s)\n' "$group" "$((i + 1))" "$requests_val" "$elapsed_val" "$req_s_val" >&2
      fail=1
      group_fail=1
    fi
  done
  return 0
}

validate_final_h1_callgrind_summary() {
  local section="$1" group="$2"
  local header='| arm | side | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | Ir/req unit and construction | alloc Ir/req unit and construction |'
  local header_count
  header_count="$(printf '%s\n' "$section" | grep -cxF -- "$header" || true)"
  if [ "${header_count:-0}" -ne 1 ]; then
    printf 'FAIL %s: callgrind summary table header appears %s times, expected exactly 1\n' "$group" "${header_count:-0}" >&2
    fail=1
    group_fail=1
    return 1
  fi
  local table
  table="$(printf '%s\n' "$section" | awk -v hdr="$header" '$0 == hdr {on=1; next} on && /^\|/ {print; next} on {exit}')"
  local -a rows=()
  local line
  while IFS= read -r line; do
    [ -n "$line" ] && rows+=("$line")
  done <<<"$table"
  if [ "${#rows[@]}" -lt 2 ]; then
    printf 'FAIL %s: callgrind summary table body missing after header\n' "$group" >&2
    fail=1
    group_fail=1
    return 1
  fi
  if ! guard_callgrind_separator_row "${rows[0]}"; then
    printf 'FAIL %s: malformed callgrind summary table separator row: %s\n' "$group" "${rows[0]}" >&2
    fail=1
    group_fail=1
  fi
  local data_count=$((${#rows[@]} - 1))
  if [ "$data_count" -ne 4 ]; then
    printf 'FAIL %s: callgrind summary table has %d data rows, expected 4\n' "$group" "$data_count" >&2
    fail=1
    group_fail=1
  fi
  local -a expected_rows=(
    'h1-shared|before|20697607|103488.0|153824|2510036|12550.2'
    'h1-shared|after|13625164|68125.8|113145|1861803|9309.0'
    'h1-compat|before|31682898|158414.5|296088|4603695|23018.5'
    'h1-compat|after|20620262|103101.3|209762|3236697|16183.5'
  )
  local i row cleaned arm side side_kind version joined num ir_total ir_req alloc_ir alloc_req ir_ratio_cell alloc_ratio_cell
  for ((i = 0; i < data_count; i++)); do
    row="${rows[$((i + 1))]}"
    cleaned="${row#|}"
    cleaned="${cleaned%|}"
    local -a cells=()
    IFS='|' read -r -a cells <<<"$cleaned"
    if [ "${#cells[@]}" -ne 9 ]; then
      printf 'FAIL %s: callgrind summary row %d has %d cells, expected 9\n' "$group" "$((i + 1))" "${#cells[@]}" >&2
      fail=1
      group_fail=1
      continue
    fi
    arm="$(trim_cell "${cells[0]}")"
    arm="$(printf '%s' "$arm" | tr -d '`')"
    side="$(trim_cell "${cells[1]}")"
    side="$(printf '%s' "$side" | tr -d '`')"
    if [ "$i" -ge "${#expected_rows[@]}" ]; then
      printf 'FAIL %s: extra callgrind summary row %d: %s %s\n' "$group" "$((i + 1))" "$arm" "$side" >&2
      fail=1
      group_fail=1
      continue
    fi
    IFS='|' read -r expected_arm side_kind _ <<<"${expected_rows[$i]}"
    if [ "$arm" != "$expected_arm" ]; then
      printf 'FAIL %s: callgrind summary row %d arm %s, expected %s\n' "$group" "$((i + 1))" "$arm" "$expected_arm" >&2
      fail=1
      group_fail=1
    fi
    if [ "$side_kind" = "before" ]; then
      version='v0.23.0'
    else
      version='v0.26.0'
    fi
    case "$side" in
    *"$side_kind"*"$version"*) ;;
    *)
      printf 'FAIL %s: callgrind summary row %d side %s, expected %s %s\n' "$group" "$((i + 1))" "$side" "$side_kind" "$version" >&2
      fail=1
      group_fail=1
      ;;
    esac
    joined="$arm|$side_kind"
    for j in 2 3 4 5 6; do
      num="$(trim_cell "${cells[$j]}")"
      num="${num//,/}"
      joined="$joined|$num"
    done
    if [ "$joined" != "${expected_rows[$i]}" ]; then
      printf 'FAIL %s: callgrind summary row %d is %s, expected %s\n' "$group" "$((i + 1))" "$joined" "${expected_rows[$i]}" >&2
      fail=1
      group_fail=1
    fi
    ir_ratio_cell="$(trim_cell "${cells[7]}")"
    if [ "$ir_ratio_cell" != 'Ir/request = Ir total / 200' ]; then
      printf 'FAIL %s: callgrind summary row %d Ir/req unit/construction cell is %s, expected Ir/request = Ir total / 200\n' "$group" "$((i + 1))" "$ir_ratio_cell" >&2
      fail=1
      group_fail=1
    fi
    alloc_ratio_cell="$(trim_cell "${cells[8]}")"
    if [ "$alloc_ratio_cell" != 'alloc Ir/request = alloc Ir / 200' ]; then
      printf 'FAIL %s: callgrind summary row %d alloc Ir/req unit/construction cell is %s, expected alloc Ir/request = alloc Ir / 200\n' "$group" "$((i + 1))" "$alloc_ratio_cell" >&2
      fail=1
      group_fail=1
    fi
    ir_total="$(trim_cell "${cells[2]}")"
    ir_total="${ir_total//,/}"
    ir_req="$(trim_cell "${cells[3]}")"
    ir_req="${ir_req//,/}"
    alloc_ir="$(trim_cell "${cells[5]}")"
    alloc_ir="${alloc_ir//,/}"
    alloc_req="$(trim_cell "${cells[6]}")"
    alloc_req="${alloc_req//,/}"
    if [[ $ir_total =~ ^[0-9]+$ && $ir_req =~ ^[0-9]+(\.[0-9]+)?$ && $alloc_ir =~ ^[0-9]+$ && $alloc_req =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
      if ! awk -v ir_req="$ir_req" -v ir_total="$ir_total" 'BEGIN { diff = ir_req - ir_total / 200; if (diff < 0) diff = -diff; exit (ir_total > 0 && diff <= 0.051 ? 0 : 1) }'; then
        printf 'FAIL %s: callgrind summary row %d Ir/req %s violates abs(Ir/req - Ir total / 200) <= 0.051 (Ir total=%s)\n' "$group" "$((i + 1))" "$ir_req" "$ir_total" >&2
        fail=1
        group_fail=1
      fi
      if ! awk -v alloc_req="$alloc_req" -v alloc_ir="$alloc_ir" 'BEGIN { diff = alloc_req - alloc_ir / 200; if (diff < 0) diff = -diff; exit (alloc_ir > 0 && diff <= 0.051 ? 0 : 1) }'; then
        printf 'FAIL %s: callgrind summary row %d alloc Ir/req %s violates abs(alloc Ir/req - alloc Ir / 200) <= 0.051 (alloc Ir=%s)\n' "$group" "$((i + 1))" "$alloc_req" "$alloc_ir" >&2
        fail=1
        group_fail=1
      fi
    else
      printf 'FAIL %s: callgrind summary row %d ratio fields not numeric (Ir total=%s Ir/req=%s alloc Ir=%s alloc Ir/req=%s)\n' "$group" "$((i + 1))" "$ir_total" "$ir_req" "$alloc_ir" "$alloc_req" >&2
      fail=1
      group_fail=1
    fi
  done
  return 0
}

validate_final_h1_oldshape_meta "$final_h1_section" "final-h1-facts" || true
validate_final_h1_cg_meta "$final_h1_section" "final-h1-facts" || true
validate_final_h1_oldshape_rows "$final_h1_section" "final-h1-facts" || true
validate_final_h1_callgrind_summary "$final_h1_section" "final-h1-facts" || true
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS final-h1-facts: final H1 section facts, metadata, rows, callgrind summary, and limits present\n'
fi

# --- Final H1 ratio unit and construction definitions ---
group_fail=0
require_final_h1_ratio() {
  if ! printf '%s' "$final_h1_flat" | grep -qF -- "$2"; then
    printf 'FAIL final-h1-ratios: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
final_h1_ratio_s1='`req_s` is requests per second, computed as completed requests multiplied by 1000 divided by elapsed milliseconds: `requests * 1000 / elapsed_ms`, as `bench/scripts/h1-old-shape-client.mjs` computes from its measured `completed` count and `elapsedMs`. The table prints `elapsed_ms` to one decimal place while `req_s` is computed from the unrounded elapsed time and printed to two decimal places, so recomputing from the displayed `elapsed_ms` agrees within that 0.1 ms display rounding.'
final_h1_ratio_s2='`Ir/req` is instructions per request: total `Ir` divided by `requests`, and `alloc Ir/req` is allocation instructions per request: allocation `Ir` divided by `requests`. Each recorded callgrind run used `requests=200`, and `bench/scripts/h1-callgrind-summarize.py` reports both ratios to one decimal place, so every row'"'"'s `Ir/req` is its `Ir total / 200` and its `alloc Ir/req` is its `alloc Ir / 200`.'
require_final_h1_ratio oldshape-req-s-definition "$final_h1_ratio_s1"
require_final_h1_ratio callgrind-ratios-definition "$final_h1_ratio_s2"
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS final-h1-ratios: old-shape req_s and callgrind Ir/req/alloc Ir/req definitions present\n'
fi

# --- Final client facade benchmark and verification document facts ---
final_cfbench_heading='## Final workstation development-loop client facade benchmark and verification (LeanIn v0.26.0)'
final_cfbench_historical_heading='## Recorded workstation development-loop client facade benchmark (LeanIn v0.26.0)'
final_cfbench_command='nix develop "path:$PWD" -c bash bench/contracts/client-facade-bench.sh'
group_fail=0
final_cfbench_heading_count="$(grep -cxF -- "$final_cfbench_heading" "$doc" || true)"
if [ "${final_cfbench_heading_count:-0}" -ne 1 ]; then
  printf 'FAIL headings-final-cfbench: final client facade benchmark and verification heading appears %s times, expected exactly 1\n' "${final_cfbench_heading_count:-0}" >&2
  fail=1
  group_fail=1
fi
cfbench_hist_line="$(awk -v h="$final_cfbench_historical_heading" '$0 == h {print NR; exit}' "$doc")"
cfbench_h1_line="$(awk -v h="$final_h1_heading" '$0 == h {print NR; exit}' "$doc")"
cfbench_final_line="$(awk -v h="$final_cfbench_heading" '$0 == h {print NR; exit}' "$doc")"
cfbench_repro_line="$(awk -v h='## Reproducing' '$0 == h {print NR; exit}' "$doc")"
if [ -z "$cfbench_hist_line" ] || [ -z "$cfbench_h1_line" ] || [ -z "$cfbench_final_line" ] || [ -z "$cfbench_repro_line" ]; then
  printf 'FAIL headings-final-cfbench: required headings for line order missing (historical client facade, final H1, final client facade, Reproducing)\n' >&2
  fail=1
  group_fail=1
elif ! { [ "$cfbench_hist_line" -lt "$cfbench_h1_line" ] && [ "$cfbench_h1_line" -lt "$cfbench_final_line" ] && [ "$cfbench_final_line" -lt "$cfbench_repro_line" ]; }; then
  printf 'FAIL headings-final-cfbench: heading line order invalid (historical client facade %s, final H1 %s, final client facade %s, Reproducing %s)\n' "$cfbench_hist_line" "$cfbench_h1_line" "$cfbench_final_line" "$cfbench_repro_line" >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-final-cfbench: final client facade heading present once in required line order\n'
fi

final_cfbench_section="$(awk -v h="$final_cfbench_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
final_cfbench_flat="$(printf '%s\n' "$final_cfbench_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
group_fail=0
require_final_cfbench_opening_fact() {
  if ! printf '%s' "$opening_flat" | grep -qF -- "$2"; then
    printf 'FAIL final-cfbench-opening: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_final_cfbench_opening_match() {
  if ! printf '%s' "$opening_flat" | grep -qE -- "$2"; then
    printf 'FAIL final-cfbench-opening: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_final_cfbench_opening_fact opening-pointer 'Final workstation development-loop client facade benchmark and verification (LeanIn v0.26.0)'
require_final_cfbench_opening_match historical-preserved 'historical[^.]*preserved'
require_final_cfbench_opening_fact historical-reference 'Recorded workstation development-loop client facade benchmark (LeanIn v0.26.0)'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS final-cfbench-opening: opening paragraph points to final client facade section and preserves historical section\n'
fi

group_fail=0
require_final_cfbench_fact() {
  if ! printf '%s' "$final_cfbench_flat" | grep -qF -- "$2"; then
    printf 'FAIL final-cfbench-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_final_cfbench_match() {
  if ! printf '%s' "$final_cfbench_flat" | grep -qE -- "$2"; then
    printf 'FAIL final-cfbench-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_final_cfbench_id() {
  local name="$1" id="$2"
  if ! printf '%s' "$final_cfbench_flat" | grep -qE -- "(^|[^A-Za-z0-9_-])${id}([^A-Za-z0-9_-]|$)"; then
    printf 'FAIL final-cfbench-facts: missing %s\n' "$name" >&2
    fail=1
    group_fail=1
  fi
}
require_final_cfbench_fact bench-script 'bench/contracts/client-facade-bench.sh'
require_final_cfbench_fact script-sha256 '4a6a16f520559dccb11ff34f568d318bebc48f955759c5fe8a6b94746cc7e83b'
require_final_cfbench_fact measured-code-state '5d6443d6fc0a3c42b9068834e38724ac36b1b2d4'
require_final_cfbench_fact leanin-v026 'v0.26.0'
require_final_cfbench_fact leanin-v026-commit '8e75510b78165c89c7d1f1207c4e1de42dc093f8'
require_final_cfbench_fact run-window-start '2026-12-19T07:23:55Z'
require_final_cfbench_fact run-window-end '2026-12-19T07:25:28Z'
require_final_cfbench_match exit-status 'exit (status )?0'
require_final_cfbench_fact client-facade-command "$final_cfbench_command"
require_final_cfbench_fact construction-bench-serving 'bench-serving'
require_final_cfbench_fact construction-mode-h2-serve '--mode h2-serve'
require_final_cfbench_fact construction-mode-h1-shared '--mode h1-shared'
require_final_cfbench_fact construction-workers-1 '--workers 1'
require_final_cfbench_fact construction-fifo-stdin 'FIFO-held stdin'
require_final_cfbench_fact construction-loopback-address '127.0.0.1'
require_final_cfbench_fact construction-body-200-byte '200-byte'
require_final_cfbench_fact construction-driver-dir 'packages/transport-leanin/.lake/build/client-facade-bench/'
require_final_cfbench_fact construction-removed-on-exit 'removed on exit'
require_final_cfbench_match shape-never-asserted 'shape[^.]*never asserted'
require_final_cfbench_fact handshake-requests-relation 'N * 10'
require_final_cfbench_fact iterations 'iterations=5'
require_final_cfbench_fact warmup 'warmup=1'
require_final_cfbench_fact host-guanyin 'guanyin'
require_final_cfbench_fact host-kernel 'kernel=6.18.68'
require_final_cfbench_fact host-arch 'arch=x86_64'
require_final_cfbench_fact host-nproc 'nproc=32'
require_final_cfbench_fact host-cpu 'AMD Ryzen 9 7950X3D 16-Core Processor'
require_final_cfbench_fact host-governor 'governor=performance'
require_final_cfbench_fact lean-version 'Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)'
require_final_cfbench_fact lean-commit 'lean_commit=eb6cafb7290e8bd5f2937522d8d804f58f02bafc'
require_final_cfbench_fact git-head 'git_head=5d6443d6fc0a3c42b9068834e38724ac36b1b2d4'
require_final_cfbench_fact leanin-pin 'leanin_pin=v0.26.0'
require_final_cfbench_fact pinning 'pinning=none'
require_final_cfbench_fact load-before 'load_before=5.64,4.33,3.28'
require_final_cfbench_fact load-after 'load_after=5.25,4.32,3.30'
require_final_cfbench_fact caveat 'these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance'
require_final_cfbench_fact h1-package-command "nix develop \"path:\$PWD\" -c bash -c 'cd packages/http-server-leanin && lake build && lake build http-server-leanin-h1-compat-fastpath-contract && lake exe http-server-leanin-h1-compat-fastpath-contract && lake build http-server-leanin-h1-shared-fastpath-contract && lake exe http-server-leanin-h1-shared-fastpath-contract && lake build http-server-leanin-h1-shared-loop-contract && lake exe http-server-leanin-h1-shared-loop-contract && lake build http-server-leanin-h1-fastpath-adoption-contract && lake exe http-server-leanin-h1-fastpath-adoption-contract && lake build http-server-leanin-h1-machine-contract && lake exe http-server-leanin-h1-machine-contract'"
require_final_cfbench_fact cf-contract-command "nix develop \"path:\$PWD\" -c bash -c 'cd packages/transport-leanin && lake build transport-leanin-client-facade-contract && lake exe transport-leanin-client-facade-contract'"
require_final_cfbench_fact cv-command-build 'cd packages/transport-leanin && lake build TransportLeanin'
require_final_cfbench_fact cv-command-timeout 'timeout --kill-after=1s 180s lake env lean'
require_final_cfbench_fact dynlib-common '--load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_common.so'
require_final_cfbench_fact dynlib-mpsc '--load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_mpsc.so'
require_final_cfbench_fact dynlib-leanin '--load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so'
require_final_cfbench_fact dynlib-netuv '--load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so'
require_final_cfbench_fact dynlib-pinned-cell '--load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so'
require_final_cfbench_fact cv-command-run '--run check/ClientVerificationContract.lean'
require_final_cfbench_fact csp-command-cd 'cd packages/transport-leanin'
require_final_cfbench_fact csp-command-build 'lake build TransportLeanin'
require_final_cfbench_fact csp-command-cc 'cc -O2 -std=c11 -Wall -Wextra -pthread'
require_final_cfbench_fact csp-command-duplex-peer 'check/H2OutboundDuplexPeer.c'
require_final_cfbench_fact csp-command-profile-peer 'check/H2OutboundProfilePeer.c'
require_final_cfbench_fact csp-command-h2-peer '../../fixtures/h2/h2-peer.c -lssl -lcrypto'
require_final_cfbench_fact csp-command-timeout 'timeout --kill-after=1s 60s lake env lean'
require_final_cfbench_fact csp-command-run '--run check/ClientStreamPolicyContract.lean'
require_final_cfbench_fact std-cl-command "nix develop \"path:\$PWD\" -c bash -c 'lake build && cd packages/transport-std && lake build && lake env lean --run check/ClientStandaloneContract.lean'"
require_final_cfbench_fact std-sv-command "nix develop \"path:\$PWD\" -c bash -c 'lake build && cd packages/transport-std && lake build && lake env lean --run check/ClientStandaloneVerification.lean'"
require_final_cfbench_fact h1-compat-contract 'http-server-leanin-h1-compat-fastpath-contract'
require_final_cfbench_fact h1-shared-contract 'http-server-leanin-h1-shared-fastpath-contract'
require_final_cfbench_fact h1-loop-contract 'http-server-leanin-h1-shared-loop-contract'
require_final_cfbench_fact h1-adoption-contract 'http-server-leanin-h1-fastpath-adoption-contract'
require_final_cfbench_fact h1-machine-contract 'http-server-leanin-h1-machine-contract'
require_final_cfbench_fact h1-outcome-row 'f246-shared-route-direct-op-fast-path'
require_final_cfbench_fact h1-pass-count '589 PASS'
require_final_cfbench_fact h1-fail-count '0 FAIL'
require_final_cfbench_fact h1-gap-count '0 GAP'
require_final_cfbench_fact h1-all-assertions 'all assertions passed'
require_final_cfbench_fact cf-contract 'transport-leanin-client-facade-contract'
for id in CF1 CF2 CF3 CF4 CF5 CF6 CF7 CF8 CF9 CF10 CF11 CF11-client CF12 CF13 CF13-h2 CF14 CF14-client CF14-h2 CF15-profile CF15-signer CF15-retry CF15-retry-buffered CF16 CF17-preserve; do
  require_final_cfbench_id "cf-row-$id" "$id"
done
require_final_cfbench_fact cf-pass-count '24 PASS'
require_final_cfbench_fact cf-fail-count '0 FAIL'
require_final_cfbench_fact cv-contract 'ClientVerificationContract.lean'
for id in CV1 CV2 CV3 CV4 CV5 CV6 CV7 CV8 CV9 CV10 CV11 CV12; do
  require_final_cfbench_id "cv-row-$id" "$id"
done
require_final_cfbench_fact cv-gap 'GAP CV11'
require_final_cfbench_fact cv-limitation-synthetic-head 'synthetic head response'
require_final_cfbench_fact cv-limitation-max-body 'maxBodyBytes'
require_final_cfbench_fact cv-limitation-after-await 'enforced after await'
require_final_cfbench_fact cv-limitation-inspection 'inspection limitation'
require_final_cfbench_fact cv-limitation-idle 'idle retention'
require_final_cfbench_fact cv-limitation-no-reconnect 'no background reconnect'
require_final_cfbench_fact cv-fail-count '0 FAIL'
require_final_cfbench_fact csp-contract 'ClientStreamPolicyContract.lean'
for id in \
  csp-unified-await-policy \
  csp-unified-duplex-policy \
  csp-unified-subscription-policy \
  csp-subscription-delivery-failure \
  csp-owner-guard-refusals \
  csp-unsupported-kind-and-raw-errors \
  csp-pool-owner-single-connection \
  csp-pool-owner-handle-refusal \
  csp-pool-idle-eviction-no-reconnect \
  csp-pool-goaway-vs-loss \
  csp-pool-closure-drain \
  csp-pool-duplex-and-unsupported-kind \
  csp-pool-policy-stream-limit \
  csp-h2pool-owner-lane \
  csp-loopback-duplex-unified-policy \
  csp-loopback-subscription-unified-policy \
  csp-loopback-owner-guard; do
  require_final_cfbench_id "csp-row-$id" "$id"
done
require_final_cfbench_fact csp-pass-count '17 PASS'
require_final_cfbench_fact csp-fail-count '0 FAIL'
require_final_cfbench_fact cl-contract 'ClientStandaloneContract.lean'
for id in CL1 CL2 CL3 CL4 CL5 CL6 CL7 CL8 CL9 CL10 CL11; do
  require_final_cfbench_id "cl-row-$id" "$id"
done
require_final_cfbench_fact cl-pass-count '11 PASS'
require_final_cfbench_fact cl-fail-count '0 FAIL'
require_final_cfbench_fact sv-contract 'ClientStandaloneVerification.lean'
for id in SV1 SV2 SV3 SV4 SV5; do
  require_final_cfbench_id "sv-row-$id" "$id"
done
require_final_cfbench_fact sv-pass-count '5 PASS'
require_final_cfbench_fact sv-fail-count '0 FAIL'
require_final_cfbench_fact limits-shared-host 'shared host'
require_final_cfbench_fact limits-no-pinning 'no CPU pinning'
require_final_cfbench_fact limits-loopback 'loopback'
require_final_cfbench_fact limits-200-byte '200-byte'
require_final_cfbench_fact limits-not-server-only 'not a server-only cost decomposition'
require_final_cfbench_fact limits-no-diagnostic-counters 'protocol or queue diagnostic counters'
require_final_cfbench_fact limits-flow-control 'flow-control backpressure'
require_final_cfbench_fact limits-verified-behaviorally 'verified behaviorally'
require_final_cfbench_fact limits-not-throughput-measured 'not throughput-measured'
require_final_cfbench_fact limits-max-connections 'maxConnections'
require_final_cfbench_fact limits-verification-suites 'verification suites'
require_final_cfbench_fact limits-never-asserted 'never asserted'
require_final_cfbench_match limits-remeasure '[Rr]e-measure'
require_final_cfbench_fact cadence-client-facade 'client facade'
require_final_cfbench_fact cadence-leanin 'LeanIn'
require_final_cfbench_fact cadence-bench-serving 'bench-serving'
require_final_cfbench_match cadence-reference 'reference|replaces these (baselines|workstation)'

cfbench_parse_raw_row() {
  local line="$1"
  cfbench_parsed_kind=""
  cfbench_parsed_keys=()
  declare -gA cfbench_parsed_map=()
  local body kind rest token key value
  if [[ $line != "cfbench "* ]]; then
    return 1
  fi
  body="${line#cfbench }"
  read -r kind rest <<<"$body"
  if [ -z "$kind" ] || [[ ! $kind =~ ^[a-z0-9-]+$ ]]; then
    return 1
  fi
  local -a tokens=()
  if [ -n "$rest" ]; then
    read -r -a tokens <<<"$rest"
  fi
  local -a keys=()
  local -A map=()
  for token in "${tokens[@]}"; do
    if [[ $token != *=* ]]; then
      return 1
    fi
    key="${token%%=*}"
    value="${token#*=}"
    if [ -z "$key" ] || [ -z "$value" ]; then
      return 1
    fi
    if [ -n "${map[$key]+x}" ]; then
      return 1
    fi
    keys+=("$key")
    map["$key"]="$value"
  done
  cfbench_parsed_kind="$kind"
  cfbench_parsed_keys=("${keys[@]}")
  for key in "${!map[@]}"; do
    cfbench_parsed_map["$key"]="${map[$key]}"
  done
  return 0
}

cfbench_require_latency_order() {
  local group="$1" row_no="$2" label="$3" p50="$4" p99="$5"
  if [[ ! $p50 =~ ^[0-9]+$ || ! $p99 =~ ^[0-9]+$ ]]; then
    printf 'FAIL %s: raw cfbench row %d %s p50/p99 not numeric (%s, %s)\n' "$group" "$row_no" "$label" "$p50" "$p99" >&2
    fail=1
    group_fail=1
    return 1
  fi
  if [ "$p50" -gt "$p99" ]; then
    printf 'FAIL %s: raw cfbench row %d %s p50 %s exceeds p99 %s\n' "$group" "$row_no" "$label" "$p50" "$p99" >&2
    fail=1
    group_fail=1
    return 1
  fi
  return 0
}

validate_final_cfbench_meta() {
  local section="$1" group="$2"
  local -a keys=(
    timestamp host kernel arch nproc cpu governor lean_version lean_commit
    git_head leanin_pin pinning load_before load_after caveat
  )
  local -A expected=(
    [timestamp]='2026-12-19T07:25:11Z'
    [host]='guanyin'
    [kernel]='6.18.68'
    [arch]='x86_64'
    [nproc]='32'
    [cpu]='AMD Ryzen 9 7950X3D 16-Core Processor'
    [governor]='performance'
    [lean_version]='Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)'
    [lean_commit]='eb6cafb7290e8bd5f2937522d8d804f58f02bafc'
    [git_head]='5d6443d6fc0a3c42b9068834e38724ac36b1b2d4'
    [leanin_pin]='v0.26.0'
    [pinning]='none'
    [load_before]='5.64,4.33,3.28'
    [load_after]='5.25,4.32,3.30'
    [caveat]='these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance'
  )
  local -a blocks=()
  local current="" line
  while IFS= read -r line; do
    case "$line" in
    "cfbench-meta "*)
      current+="$line"$'\n'
      ;;
    *)
      if [ -n "$current" ]; then
        blocks+=("$current")
        current=""
      fi
      ;;
    esac
  done <<<"$(printf '%s\n' "$section")"
  if [ -n "$current" ]; then
    blocks+=("$current")
  fi
  if [ "${#blocks[@]}" -ne 1 ]; then
    printf 'FAIL %s: found %d contiguous cfbench-meta blocks, expected 1\n' "$group" "${#blocks[@]}" >&2
    fail=1
    group_fail=1
    return 1
  fi
  local -a blines=()
  while IFS= read -r line; do
    [ -n "$line" ] && blines+=("$line")
  done <<<"${blocks[0]}"
  local -A seen=()
  local pos key value rest ok=0
  if [ "${#blines[@]}" -ne "${#keys[@]}" ]; then
    printf 'FAIL %s: cfbench-meta block has %d lines, expected %d\n' "$group" "${#blines[@]}" "${#keys[@]}" >&2
    fail=1
    group_fail=1
    ok=1
  fi
  for ((pos = 0; pos < ${#blines[@]} && pos < ${#keys[@]}; pos++)); do
    line="${blines[$pos]}"
    if [[ $line != "cfbench-meta "* || $line != *=* ]]; then
      printf 'FAIL %s: malformed cfbench-meta line: %s\n' "$group" "$line" >&2
      fail=1
      group_fail=1
      ok=1
      continue
    fi
    rest="${line#cfbench-meta }"
    key="${rest%%=*}"
    value="${rest#*=}"
    if [ "$key" != "${keys[$pos]}" ]; then
      printf 'FAIL %s: cfbench-meta key %s out of expected order at position %d\n' "$group" "$key" "$((pos + 1))" >&2
      fail=1
      group_fail=1
      ok=1
    fi
    if [ -z "${expected[$key]+x}" ]; then
      printf 'FAIL %s: unexpected cfbench-meta key %s\n' "$group" "$key" >&2
      fail=1
      group_fail=1
      ok=1
      continue
    fi
    if [ -n "${seen[$key]+x}" ]; then
      printf 'FAIL %s: duplicate cfbench-meta key %s\n' "$group" "$key" >&2
      fail=1
      group_fail=1
      ok=1
      continue
    fi
    seen[$key]=1
    if [ "$value" != "${expected[$key]}" ]; then
      printf 'FAIL %s: cfbench-meta %s=%s, expected %s\n' "$group" "$key" "$value" "${expected[$key]}" >&2
      fail=1
      group_fail=1
      ok=1
    fi
  done
  for key in "${keys[@]}"; do
    if [ -z "${seen[$key]+x}" ]; then
      printf 'FAIL %s: missing cfbench-meta key %s\n' "$group" "$key" >&2
      fail=1
      group_fail=1
      ok=1
    fi
  done
  [ "$ok" -eq 0 ]
}

validate_final_cfbench_rows() {
  local section="$1" group="$2"
  local -a raws=()
  local line
  while IFS= read -r line; do
    [ -n "$line" ] && raws+=("$line")
  done <<<"$(printf '%s\n' "$section" | grep '^cfbench ' || true)"
  local -a expected_rows=(
    'cfbench handshake workers=1 connections=1 iterations=5 warmup=1 requests=10 cold_p50_ns=1870684 cold_p99_ns=2775348 warm_p50_ns=1275580 warm_p99_ns=1350423'
    'cfbench handshake workers=2 connections=2 iterations=5 warmup=1 requests=20 cold_p50_ns=1925750 cold_p99_ns=3987598 warm_p50_ns=1378426 warm_p99_ns=1438300'
    'cfbench handshake workers=4 connections=4 iterations=5 warmup=1 requests=40 cold_p50_ns=5158078 cold_p99_ns=18784340 warm_p50_ns=1873760 warm_p99_ns=3776515'
    'cfbench stream mode=h2-concurrency concurrency=1 workers=1 iterations=5 warmup=1 requests=5 req_s=562.36 p50_ns=1520868 p99_ns=2319519'
    'cfbench stream mode=h2-concurrency concurrency=8 workers=1 iterations=5 warmup=1 requests=40 req_s=847.61 p50_ns=6011774 p99_ns=7474782'
    'cfbench stream mode=h2-concurrency concurrency=32 workers=1 iterations=5 warmup=1 requests=160 req_s=825.07 p50_ns=24894153 p99_ns=29128600'
    'cfbench backpressure mode=h1-concurrency max_connections=1 offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=962.90 p50_ns=4400724 p99_ns=8432457'
    'cfbench h1max mode=h1-shared max_connections=default default=true offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=948.66 p50_ns=5004285 p99_ns=8655843'
    'cfbench h1max mode=h1-shared max_connections=1 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=983.74 p50_ns=4669036 p99_ns=8089142'
    'cfbench h1max mode=h1-shared max_connections=2 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=1051.58 p50_ns=4393351 p99_ns=7216951'
    'cfbench h1max mode=h1-shared max_connections=4 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=1142.56 p50_ns=4797200 p99_ns=7281313'
  )
  local ok=0 i pos
  if [ "${#raws[@]}" -ne "${#expected_rows[@]}" ]; then
    printf 'FAIL %s: raw cfbench rows appear %d times, expected exactly %d\n' "$group" "${#raws[@]}" "${#expected_rows[@]}" >&2
    fail=1
    group_fail=1
    ok=1
  fi
  local actual_line expected_line actual_kind expected_kind actual_key expected_key key
  local -a actual_keys=() expected_keys=()
  local -A actual_map=() expected_map=()
  for ((i = 0; i < ${#raws[@]}; i++)); do
    actual_line="${raws[$i]}"
    if [ "$i" -ge "${#expected_rows[@]}" ]; then
      printf 'FAIL %s: extra raw cfbench row %d: %s\n' "$group" "$((i + 1))" "$actual_line" >&2
      fail=1
      group_fail=1
      ok=1
      continue
    fi
    expected_line="${expected_rows[$i]}"
    if ! cfbench_parse_raw_row "$actual_line"; then
      printf 'FAIL %s: malformed raw cfbench row %d: %s\n' "$group" "$((i + 1))" "$actual_line" >&2
      fail=1
      group_fail=1
      ok=1
      continue
    fi
    actual_kind="$cfbench_parsed_kind"
    actual_keys=("${cfbench_parsed_keys[@]}")
    actual_map=()
    for key in "${!cfbench_parsed_map[@]}"; do
      actual_map["$key"]="${cfbench_parsed_map[$key]}"
    done
    cfbench_parse_raw_row "$expected_line" || true
    expected_kind="$cfbench_parsed_kind"
    expected_keys=("${cfbench_parsed_keys[@]}")
    expected_map=()
    for key in "${!cfbench_parsed_map[@]}"; do
      expected_map["$key"]="${cfbench_parsed_map[$key]}"
    done
    if [ "$actual_kind" != "$expected_kind" ]; then
      printf 'FAIL %s: raw cfbench row %d kind %s, expected %s\n' "$group" "$((i + 1))" "$actual_kind" "$expected_kind" >&2
      fail=1
      group_fail=1
      ok=1
    fi
    if [ "${#actual_keys[@]}" -ne "${#expected_keys[@]}" ]; then
      printf 'FAIL %s: raw cfbench row %d has %d fields, expected %d\n' "$group" "$((i + 1))" "${#actual_keys[@]}" "${#expected_keys[@]}" >&2
      fail=1
      group_fail=1
      ok=1
    else
      for ((pos = 0; pos < ${#expected_keys[@]}; pos++)); do
        actual_key="${actual_keys[$pos]}"
        expected_key="${expected_keys[$pos]}"
        if [ "$actual_key" != "$expected_key" ]; then
          printf 'FAIL %s: raw cfbench row %d field %d key %s, expected %s\n' "$group" "$((i + 1))" "$((pos + 1))" "$actual_key" "$expected_key" >&2
          fail=1
          group_fail=1
          ok=1
        elif [ "${actual_map[$actual_key]:-}" != "${expected_map[$expected_key]:-}" ]; then
          printf 'FAIL %s: raw cfbench row %d %s=%s, expected %s\n' "$group" "$((i + 1))" "$actual_key" "${actual_map[$actual_key]:-}" "${expected_map[$expected_key]:-}" >&2
          fail=1
          group_fail=1
          ok=1
        fi
      done
    fi
    case "$actual_kind" in
    handshake)
      cfbench_require_latency_order "$group" "$((i + 1))" cold "${actual_map[cold_p50_ns]:-}" "${actual_map[cold_p99_ns]:-}" || ok=1
      cfbench_require_latency_order "$group" "$((i + 1))" warm "${actual_map[warm_p50_ns]:-}" "${actual_map[warm_p99_ns]:-}" || ok=1
      local workers="${actual_map[workers]:-}"
      local connections="${actual_map[connections]:-}"
      local requests="${actual_map[requests]:-}"
      if [[ $workers =~ ^[0-9]+$ && $connections =~ ^[0-9]+$ && $requests =~ ^[0-9]+$ ]]; then
        if [ "$requests" -ne $((workers * 10)) ]; then
          printf 'FAIL %s: raw cfbench row %d handshake requests %s, expected workers * 10 = %d\n' "$group" "$((i + 1))" "$requests" "$((workers * 10))" >&2
          fail=1
          group_fail=1
          ok=1
        fi
        if [ "$connections" -ne "$workers" ]; then
          printf 'FAIL %s: raw cfbench row %d handshake connections %s, expected workers %s\n' "$group" "$((i + 1))" "$connections" "$workers" >&2
          fail=1
          group_fail=1
          ok=1
        fi
      else
        printf 'FAIL %s: raw cfbench row %d handshake workers/connections/requests not numeric (%s, %s, %s)\n' "$group" "$((i + 1))" "$workers" "$connections" "$requests" >&2
        fail=1
        group_fail=1
        ok=1
      fi
      ;;
    *)
      cfbench_require_latency_order "$group" "$((i + 1))" p50 "${actual_map[p50_ns]:-}" "${actual_map[p99_ns]:-}" || ok=1
      if [ "${actual_map[workers]:-}" != "1" ] || [ "${actual_map[iterations]:-}" != "5" ] || [ "${actual_map[warmup]:-}" != "1" ]; then
        printf 'FAIL %s: raw cfbench row %d batch constants workers=%s iterations=%s warmup=%s, expected workers=1 iterations=5 warmup=1\n' "$group" "$((i + 1))" "${actual_map[workers]:-}" "${actual_map[iterations]:-}" "${actual_map[warmup]:-}" >&2
        fail=1
        group_fail=1
        ok=1
      fi
      if [ "$actual_kind" = "stream" ]; then
        local concurrency="${actual_map[concurrency]:-}"
        local stream_requests="${actual_map[requests]:-}"
        if [[ $concurrency =~ ^[0-9]+$ && $stream_requests =~ ^[0-9]+$ ]]; then
          if [ "$stream_requests" -ne $((5 * concurrency)) ]; then
            printf 'FAIL %s: raw cfbench row %d stream requests %s, expected 5 * concurrency = %d\n' "$group" "$((i + 1))" "$stream_requests" "$((5 * concurrency))" >&2
            fail=1
            group_fail=1
            ok=1
          fi
        else
          printf 'FAIL %s: raw cfbench row %d stream concurrency/requests not numeric (%s, %s)\n' "$group" "$((i + 1))" "$concurrency" "$stream_requests" >&2
          fail=1
          group_fail=1
          ok=1
        fi
      fi
      ;;
    esac
  done
  [ "$ok" -eq 0 ]
}

validate_final_cfbench_summary() {
  local section="$1" group="$2"
  local -a raw_lines=()
  local line
  while IFS= read -r line; do
    [ -n "$line" ] && raw_lines+=("$line")
  done <<<"$(printf '%s\n' "$section" | grep '^cfbench ' || true)"
  local ok=0
  local handshake_header='| Workers | Connections | Requests | Cold p50_ns | Cold p99_ns | Warm p50_ns | Warm p99_ns |'
  local batch_header='| Row | Mode | Setting | Requests | req_s | p50_ns | p99_ns | req_s unit and construction |'
  local handshake_header_count batch_header_count
  handshake_header_count="$(printf '%s\n' "$section" | grep -cxF -- "$handshake_header" || true)"
  batch_header_count="$(printf '%s\n' "$section" | grep -cxF -- "$batch_header" || true)"
  if [ "${handshake_header_count:-0}" -ne 1 ]; then
    printf 'FAIL %s: handshake summary table header appears %s times, expected exactly 1\n' "$group" "${handshake_header_count:-0}" >&2
    fail=1
    group_fail=1
    ok=1
  fi
  if [ "${batch_header_count:-0}" -ne 1 ]; then
    printf 'FAIL %s: batch summary table header appears %s times, expected exactly 1\n' "$group" "${batch_header_count:-0}" >&2
    fail=1
    group_fail=1
    ok=1
  fi
  local -a expected_handshake_rows=(
    '1|1|10|1870684|2775348|1275580|1350423'
    '2|2|20|1925750|3987598|1378426|1438300'
    '4|4|40|5158078|18784340|1873760|3776515'
  )
  local -a expected_batch_rows=(
    'stream|h2-concurrency|concurrency=1|5|562.36|1520868|2319519'
    'stream|h2-concurrency|concurrency=8|40|847.61|6011774|7474782'
    'stream|h2-concurrency|concurrency=32|160|825.07|24894153|29128600'
    'backpressure|h1-concurrency|max_connections=1 offered=8|40|962.90|4400724|8432457'
    'h1max|h1-shared|max_connections=default offered=8|40|948.66|5004285|8655843'
    'h1max|h1-shared|max_connections=1 offered=8|40|983.74|4669036|8089142'
    'h1max|h1-shared|max_connections=2 offered=8|40|1051.58|4393351|7216951'
    'h1max|h1-shared|max_connections=4 offered=8|40|1142.56|4797200|7281313'
  )
  local sep_re='^\|[[:space:]]*:?-+:?[[:space:]]*(\|[[:space:]]*:?-+:?[[:space:]]*){6}\|$'
  local batch_sep_re='^\|[[:space:]]*:?-+:?[[:space:]]*(\|[[:space:]]*:?-+:?[[:space:]]*){7}\|$'
  local -a hs_rows=()
  if [ "${handshake_header_count:-0}" -ge 1 ]; then
    local table
    table="$(printf '%s\n' "$section" | awk -v hdr="$handshake_header" '$0 == hdr {on=1; next} on && /^\|/ {print; next} on {exit}')"
    while IFS= read -r line; do
      [ -n "$line" ] && hs_rows+=("$line")
    done <<<"$table"
  fi
  if [ "${#hs_rows[@]}" -lt 2 ]; then
    printf 'FAIL %s: handshake summary table body missing after header\n' "$group" >&2
    fail=1
    group_fail=1
    ok=1
  else
    if ! printf '%s\n' "${hs_rows[0]}" | grep -qE -- "$sep_re"; then
      printf 'FAIL %s: malformed handshake summary table separator row\n' "$group" >&2
      fail=1
      group_fail=1
      ok=1
    fi
    local hs_data_count=$((${#hs_rows[@]} - 1))
    if [ "$hs_data_count" -ne 3 ]; then
      printf 'FAIL %s: handshake summary table has %d data rows, expected 3\n' "$group" "$hs_data_count" >&2
      fail=1
      group_fail=1
      ok=1
    fi
    local i j row cleaned cell joined raw_kind raw_tuple
    local -a cells=()
    for ((i = 0; i < hs_data_count; i++)); do
      row="${hs_rows[$((i + 1))]}"
      cleaned="${row#|}"
      cleaned="${cleaned%|}"
      cells=()
      IFS='|' read -r -a cells <<<"$cleaned"
      if [ "${#cells[@]}" -ne 7 ]; then
        printf 'FAIL %s: handshake summary row %d has %d cells, expected 7\n' "$group" "$((i + 1))" "${#cells[@]}" >&2
        fail=1
        group_fail=1
        ok=1
        continue
      fi
      joined=""
      for ((j = 0; j < 7; j++)); do
        cell="$(trim_cell "${cells[$j]}")"
        if [ "$j" -eq 0 ]; then
          joined="$cell"
        else
          joined="$joined|$cell"
        fi
      done
      if [ "$i" -ge "${#expected_handshake_rows[@]}" ]; then
        printf 'FAIL %s: extra handshake summary row %d: %s\n' "$group" "$((i + 1))" "$joined" >&2
        fail=1
        group_fail=1
        ok=1
      elif [ "$joined" != "${expected_handshake_rows[$i]}" ]; then
        printf 'FAIL %s: handshake summary row %d is %s, expected %s\n' "$group" "$((i + 1))" "$joined" "${expected_handshake_rows[$i]}" >&2
        fail=1
        group_fail=1
        ok=1
      fi
      if [ "$i" -lt "${#raw_lines[@]}" ] && cfbench_parse_raw_row "${raw_lines[$i]}"; then
        raw_kind="$cfbench_parsed_kind"
        if [ "$raw_kind" != "handshake" ]; then
          printf 'FAIL %s: handshake summary row %d corresponds to raw kind %s, expected handshake\n' "$group" "$((i + 1))" "$raw_kind" >&2
          fail=1
          group_fail=1
          ok=1
        fi
        raw_tuple="${cfbench_parsed_map[workers]:-}|${cfbench_parsed_map[connections]:-}|${cfbench_parsed_map[requests]:-}|${cfbench_parsed_map[cold_p50_ns]:-}|${cfbench_parsed_map[cold_p99_ns]:-}|${cfbench_parsed_map[warm_p50_ns]:-}|${cfbench_parsed_map[warm_p99_ns]:-}"
        if [ "$joined" != "$raw_tuple" ]; then
          printf 'FAIL %s: handshake summary row %d is %s, raw row gives %s\n' "$group" "$((i + 1))" "$joined" "$raw_tuple" >&2
          fail=1
          group_fail=1
          ok=1
        fi
      else
        printf 'FAIL %s: handshake summary row %d has no matching parseable raw row\n' "$group" "$((i + 1))" >&2
        fail=1
        group_fail=1
        ok=1
      fi
    done
  fi

  local -a batch_rows=()
  if [ "${batch_header_count:-0}" -ge 1 ]; then
    local table
    table="$(printf '%s\n' "$section" | awk -v hdr="$batch_header" '$0 == hdr {on=1; next} on && /^\|/ {print; next} on {exit}')"
    while IFS= read -r line; do
      [ -n "$line" ] && batch_rows+=("$line")
    done <<<"$table"
  fi
  if [ "${#batch_rows[@]}" -lt 2 ]; then
    printf 'FAIL %s: batch summary table body missing after header\n' "$group" >&2
    fail=1
    group_fail=1
    ok=1
  else
    if ! printf '%s\n' "${batch_rows[0]}" | grep -qE -- "$batch_sep_re"; then
      printf 'FAIL %s: malformed batch summary table separator row\n' "$group" >&2
      fail=1
      group_fail=1
      ok=1
    fi
    local batch_data_count=$((${#batch_rows[@]} - 1))
    if [ "$batch_data_count" -ne 8 ]; then
      printf 'FAIL %s: batch summary table has %d data rows, expected 8\n' "$group" "$batch_data_count" >&2
      fail=1
      group_fail=1
      ok=1
    fi
    local i j row cleaned cell joined raw_index raw_kind raw_setting raw_tuple ratio_cell
    local -a cells=()
    for ((i = 0; i < batch_data_count; i++)); do
      row="${batch_rows[$((i + 1))]}"
      cleaned="${row#|}"
      cleaned="${cleaned%|}"
      cells=()
      IFS='|' read -r -a cells <<<"$cleaned"
      if [ "${#cells[@]}" -ne 8 ]; then
        printf 'FAIL %s: batch summary row %d has %d cells, expected 8\n' "$group" "$((i + 1))" "${#cells[@]}" >&2
        fail=1
        group_fail=1
        ok=1
        continue
      fi
      joined=""
      for ((j = 0; j < 7; j++)); do
        cell="$(trim_cell "${cells[$j]}")"
        if [ "$j" -lt 3 ]; then
          cell="$(printf '%s' "$cell" | tr -d '`')"
        fi
        if [ "$j" -eq 0 ]; then
          joined="$cell"
        else
          joined="$joined|$cell"
        fi
      done
      if [ "$i" -ge "${#expected_batch_rows[@]}" ]; then
        printf 'FAIL %s: extra batch summary row %d: %s\n' "$group" "$((i + 1))" "$joined" >&2
        fail=1
        group_fail=1
        ok=1
      elif [ "$joined" != "${expected_batch_rows[$i]}" ]; then
        printf 'FAIL %s: batch summary row %d is %s, expected %s\n' "$group" "$((i + 1))" "$joined" "${expected_batch_rows[$i]}" >&2
        fail=1
        group_fail=1
        ok=1
      fi
      raw_index=$((3 + i))
      if [ "$raw_index" -lt "${#raw_lines[@]}" ] && cfbench_parse_raw_row "${raw_lines[$raw_index]}"; then
        raw_kind="$cfbench_parsed_kind"
        if [ "$raw_kind" = "stream" ]; then
          raw_setting="concurrency=${cfbench_parsed_map[concurrency]:-}"
        else
          raw_setting="max_connections=${cfbench_parsed_map[max_connections]:-} offered=${cfbench_parsed_map[offered]:-}"
        fi
        raw_tuple="${raw_kind}|${cfbench_parsed_map[mode]:-}|${raw_setting}|${cfbench_parsed_map[requests]:-}|${cfbench_parsed_map[req_s]:-}|${cfbench_parsed_map[p50_ns]:-}|${cfbench_parsed_map[p99_ns]:-}"
        if [ "$joined" != "$raw_tuple" ]; then
          printf 'FAIL %s: batch summary row %d is %s, raw row gives %s\n' "$group" "$((i + 1))" "$joined" "$raw_tuple" >&2
          fail=1
          group_fail=1
          ok=1
        fi
      else
        printf 'FAIL %s: batch summary row %d has no matching parseable raw row\n' "$group" "$((i + 1))" >&2
        fail=1
        group_fail=1
        ok=1
      fi
      ratio_cell="$(trim_cell "${cells[7]}")"
      if [ "$ratio_cell" != 'requests/second = requests * 1_000_000_000 / duration_ns' ]; then
        printf 'FAIL %s: batch summary row %d ratio unit/construction cell is %s, expected requests/second = requests * 1_000_000_000 / duration_ns\n' "$group" "$((i + 1))" "$ratio_cell" >&2
        fail=1
        group_fail=1
        ok=1
      fi
    done
  fi
  [ "$ok" -eq 0 ]
}

validate_final_cfbench_meta "$final_cfbench_section" "final-cfbench-facts" || true
validate_final_cfbench_rows "$final_cfbench_section" "final-cfbench-facts" || true
validate_final_cfbench_summary "$final_cfbench_section" "final-cfbench-facts" || true
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS final-cfbench-facts: final client facade section facts, metadata, raw rows, summary tables, verification rows, and limits present\n'
fi

# --- Final client facade ratio unit and construction definition ---
group_fail=0
require_final_cfbench_ratio() {
  if ! printf '%s' "$final_cfbench_flat" | grep -qF -- "$2"; then
    printf 'FAIL final-cfbench-ratios: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
final_cfbench_ratio_s3='For the batch rows (`stream`, `backpressure`, `h1max`), `req_s` is requests per second over the measured batch window: the row'"'"'s measured `requests` divided by the batch duration in seconds, where the window starts before the first measured batch and ends after the last measured batch completes, excluding warmup batches, client construction, and close; `bench/contracts/client-facade-bench.sh` computes it as `requests * 1_000_000_000 / duration_ns` from the monotonic clock and reports it to two decimal places.'
require_final_cfbench_ratio cfbench-req-s-definition "$final_cfbench_ratio_s3"
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS final-cfbench-ratios: client facade req_s definition present\n'
fi

# --- Historical client facade preservation around the final section ---
group_fail=0
final_cfbench_hist_count="$(grep -cxF -- "$final_cfbench_historical_heading" "$doc" || true)"
if [ "${final_cfbench_hist_count:-0}" -ne 1 ]; then
  printf 'FAIL final-cfbench-preservation: historical client facade heading appears %s times, expected exactly 1\n' "${final_cfbench_hist_count:-0}" >&2
  fail=1
  group_fail=1
fi
if [ -n "$cfbench_hist_line" ] && [ -n "$cfbench_final_line" ]; then
  if [ "$cfbench_hist_line" -ge "$cfbench_final_line" ]; then
    printf 'FAIL final-cfbench-preservation: historical client facade heading line %s is not before final section line %s\n' "$cfbench_hist_line" "$cfbench_final_line" >&2
    fail=1
    group_fail=1
  fi
else
  printf 'FAIL final-cfbench-preservation: missing historical or final client facade heading for order check\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$final_cfbench_flat" | grep -qE -- 'historical[^.]*(unchanged|preserved)'; then
  printf 'FAIL final-cfbench-preservation: missing historical unchanged or preserved statement in final section\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS final-cfbench-preservation: historical client facade section preserved before final section\n'
fi

# --- Reproducing client facade benchmark command ---
group_fail=0
cfbench_repro_count="$(printf '%s\n' "$repro_section" | grep -oF -- "$final_cfbench_command" | wc -l | tr -d '[:space:]')"
if [ "${cfbench_repro_count:-0}" -ne 1 ]; then
  printf 'FAIL reproducing-cfbench: client facade benchmark command in Reproducing appears %s times, expected exactly 1\n' "${cfbench_repro_count:-0}" >&2
  fail=1
  group_fail=1
fi
cfbench_final_command_count="$(printf '%s\n' "$final_cfbench_section" | grep -oF -- "$final_cfbench_command" | wc -l | tr -d '[:space:]')"
if [ "${cfbench_final_command_count:-0}" -lt 1 ]; then
  printf 'FAIL reproducing-cfbench: client facade benchmark command in final section appears %s times, expected at least 1\n' "${cfbench_final_command_count:-0}" >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS reproducing-cfbench: client facade benchmark command recorded in Reproducing once and final section\n'
fi

# --- Historical section preservation ---
group_fail=0
require_preservation_fact() {
  local section="$1" name="$2" text="$3"
  if ! printf '%s\n' "$section" | grep -qF -- "$text"; then
    printf 'FAIL final-preservation: missing %s\n' "$name" >&2
    fail=1
    group_fail=1
  fi
}
require_preservation_line() {
  local section="$1" line="$2"
  if ! printf '%s\n' "$section" | grep -Fqx -- "$line"; then
    printf 'FAIL final-preservation: missing exact historical line %s\n' "$line" >&2
    fail=1
    group_fail=1
  fi
}
h1_adoption_heading='## Recorded workstation development-loop H1 fast-path adoption (LeanIn v0.25.0)'
if ! grep -qxF -- "$h1_adoption_heading" "$doc"; then
  printf 'FAIL final-preservation: missing historical H1 fast-path adoption heading\n' >&2
  fail=1
  group_fail=1
fi
h1_adoption_section="$(awk -v h="$h1_adoption_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
h1_adoption_flat="$(printf '%s\n' "$h1_adoption_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
require_preservation_fact "$h1_adoption_flat" h1-adoption-before-tree 'b6baef65a4f5a303dd19420b19807642d16de4d3'
require_preservation_fact "$h1_adoption_flat" h1-adoption-after-tree 'bdcf89e40049ad6b513270bb4a51acdf4654fc50'
require_preservation_fact "$h1_adoption_flat" h1-adoption-leanin-pin 'b79cb0d482c651a50b30d4999c8f9fa90b429cb0'
require_preservation_fact "$h1_adoption_flat" h1-adoption-sctls-pin 'bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_preservation_fact "$h1_adoption_flat" h1-adoption-first-timestamp '2026-12-18T23:14:26Z'
require_preservation_fact "$h1_adoption_flat" h1-adoption-last-timestamp '2026-12-18T23:15:28Z'
require_preservation_fact "$h1_adoption_flat" h1-adoption-shared-delta '-6,060,915 Ir (-29.2%)'
require_preservation_fact "$h1_adoption_flat" h1-adoption-compat-delta '-9,605,093 Ir (-30.2%)'
while IFS= read -r row; do
  [ -n "$row" ] && require_preservation_line "$h1_adoption_section" "$row"
done <<'H1_ADOPTION_ROWS'
| `h1-shared` | before (`v0.23.0`) | 20,767,899 | 103,839.5 | 154,396 | 2,519,240 | 12,596.2 |
| `h1-shared` | after (`v0.25.0`) | 14,706,984 | 73,534.9 | 117,606 | 1,940,720 | 9,703.6 |
| `h1-compat` | before (`v0.23.0`) | 31,851,239 | 159,256.2 | 297,843 | 4,631,719 | 23,158.6 |
| `h1-compat` | after (`v0.25.0`) | 22,246,146 | 111,230.7 | 214,856 | 3,330,283 | 16,651.4 |
H1_ADOPTION_ROWS

cfbench_historical_heading='## Recorded workstation development-loop client facade benchmark (LeanIn v0.26.0)'
if ! grep -qxF -- "$cfbench_historical_heading" "$doc"; then
  printf 'FAIL final-preservation: missing historical client facade benchmark heading\n' >&2
  fail=1
  group_fail=1
fi
cfbench_historical_section="$(awk -v h="$cfbench_historical_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
cfbench_historical_flat="$(printf '%s\n' "$cfbench_historical_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
require_preservation_fact "$cfbench_historical_flat" cfbench-historical-timestamp '2026-12-19T05:22:40Z'
require_preservation_fact "$cfbench_historical_flat" cfbench-historical-head '679dbb63d887bb725976f27e639366fa992d5899'
require_preservation_fact "$cfbench_historical_flat" cfbench-historical-sha '65855f47c6b4d8bc7113d7e9d900e45d297264c0ea877b9b6b90fcd5ee0d718d'
while IFS= read -r row; do
  [ -n "$row" ] && require_preservation_line "$cfbench_historical_section" "$row"
done <<'CFBENCH_HISTORICAL_ROWS'
cfbench handshake workers=1 connections=1 iterations=5 warmup=1 requests=10 cold_p50_ns=1990871 cold_p99_ns=2286164 warm_p50_ns=1389216 warm_p99_ns=2194109
cfbench handshake workers=2 connections=2 iterations=5 warmup=1 requests=20 cold_p50_ns=2240888 cold_p99_ns=2683921 warm_p50_ns=1449741 warm_p99_ns=1599226
cfbench handshake workers=4 connections=4 iterations=5 warmup=1 requests=40 cold_p50_ns=2560276 cold_p99_ns=30805940 warm_p50_ns=1925868 warm_p99_ns=4307143
cfbench stream mode=h2-concurrency concurrency=1 workers=1 iterations=5 warmup=1 requests=5 req_s=601.19 p50_ns=1449190 p99_ns=2326941
cfbench stream mode=h2-concurrency concurrency=8 workers=1 iterations=5 warmup=1 requests=40 req_s=784.03 p50_ns=6600210 p99_ns=8437339
cfbench stream mode=h2-concurrency concurrency=32 workers=1 iterations=5 warmup=1 requests=160 req_s=769.52 p50_ns=26881476 p99_ns=31716504
cfbench backpressure mode=h1-concurrency max_connections=1 offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=992.92 p50_ns=4121880 p99_ns=8612563
cfbench h1max mode=h1-shared max_connections=default default=true offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=966.13 p50_ns=4387747 p99_ns=7551662
cfbench h1max mode=h1-shared max_connections=1 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=902.84 p50_ns=4898851 p99_ns=8928224
cfbench h1max mode=h1-shared max_connections=2 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=1075.93 p50_ns=4072867 p99_ns=6822624
cfbench h1max mode=h1-shared max_connections=4 default=false offered=8 workers=1 iterations=5 warmup=1 requests=40 req_s=1192.56 p50_ns=3964992 p99_ns=6133040
cfbench-meta timestamp=2026-12-19T05:22:40Z
cfbench-meta host=guanyin
cfbench-meta kernel=6.18.68
cfbench-meta arch=x86_64
cfbench-meta nproc=32
cfbench-meta cpu=AMD Ryzen 9 7950X3D 16-Core Processor
cfbench-meta governor=performance
cfbench-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cfbench-meta lean_commit=eb6cafb7290e8bd5f2937522d8d804f58f02bafc
cfbench-meta git_head=679dbb63d887bb725976f27e639366fa992d5899
cfbench-meta leanin_pin=v0.26.0
cfbench-meta pinning=none
cfbench-meta load_before=44.42,23.76,15.05
cfbench-meta load_after=35.27,23.03,15.00
cfbench-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance
CFBENCH_HISTORICAL_ROWS
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS final-preservation: historical H1 adoption and client facade sections preserved\n'
fi

# --- Reproducing H1 fixture commands ---
group_fail=0
require_reproducing_final_h1_fact() {
  if ! printf '%s\n' "$repro_section" | grep -qF -- "$2"; then
    printf 'FAIL reproducing-final-h1: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_reproducing_final_h1_fact tree-before 'TREE_BEFORE'
require_reproducing_final_h1_fact before-commit 'b6baef65a4f5a303dd19420b19807642d16de4d3'
require_reproducing_final_h1_fact git-archive 'git archive b6baef65a4f5a303dd19420b19807642d16de4d3'
require_reproducing_final_h1_fact leanin-copy 'bench/.lake/packages/leanin'
require_reproducing_final_h1_fact sctls-copy 'bench/.lake/packages/sc_tls'
require_reproducing_final_h1_fact leanin-pin '60324d8bd10a4fc0bfa0fd84263dd098b84b6a16'
require_reproducing_final_h1_fact sctls-pin 'bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_reproducing_final_h1_fact oldshape-driver 'bench/scripts/run-h1-old-shape.sh'
require_reproducing_final_h1_fact callgrind-driver 'bench/scripts/run-h1-callgrind.sh'
require_reproducing_final_h1_fact callgrind-shared '--arm h1-single-pinned-buffered'
require_reproducing_final_h1_fact callgrind-compat '--arm h1-compat'
require_reproducing_final_h1_fact build-final "nix develop \"path:\$PWD\" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat'"
require_reproducing_final_h1_fact build-before "nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat'"
require_reproducing_final_h1_fact oldshape-command 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-old-shape.sh'
require_reproducing_final_h1_fact callgrind-shared-command 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered'
require_reproducing_final_h1_fact callgrind-compat-command 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat'
require_reproducing_final_h1_fact before-callgrind-shared-command 'nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered'
require_reproducing_final_h1_fact before-callgrind-compat-command 'nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat'
h1_shape_command='nix develop "path:$PWD" -c bash bench/contracts/h1-verification-shape.sh'
h1_shape_count="$(printf '%s\n' "$repro_section" | grep -cF -- "$h1_shape_command" || true)"
if [ "${h1_shape_count:-0}" -ne 1 ]; then
  printf 'FAIL reproducing-final-h1: h1-verification-shape command in Reproducing appears %s times, expected exactly 1\n' "${h1_shape_count:-0}" >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS reproducing-final-h1: H1 verification fixture commands and contract named\n'
fi

# --- Focused carrier-group scaling harness ---
harness_heading='## Focused carrier-group scaling harness'
group_fail=0
harness_heading_count="$(grep -cxF -- "$harness_heading" "$doc" || true)"
if [ "${harness_heading_count:-0}" -ne 1 ]; then
  printf 'FAIL headings-harness: focused carrier-group scaling harness heading appears %s times, expected exactly 1\n' "${harness_heading_count:-0}" >&2
  fail=1
  group_fail=1
fi
harness_repro_count="$(grep -cxF -- '## Reproducing' "$doc" || true)"
if [ "${harness_repro_count:-0}" -ne 1 ]; then
  printf 'FAIL headings-harness: Reproducing heading appears %s times, expected exactly 1\n' "${harness_repro_count:-0}" >&2
  fail=1
  group_fail=1
fi
harness_prior_heading='## Final workstation development-loop client facade benchmark and verification (LeanIn v0.26.0)'
harness_prior_line="$(awk -v h="$harness_prior_heading" '$0 == h {print NR; exit}' "$doc")"
harness_line="$(awk -v h="$harness_heading" '$0 == h {print NR; exit}' "$doc")"
harness_repro_line="$(awk -v h='## Reproducing' '$0 == h {print NR; exit}' "$doc")"
if [ -z "$harness_prior_line" ] || [ -z "$harness_line" ] || [ -z "$harness_repro_line" ]; then
  printf 'FAIL headings-harness: required headings for line order missing (final client facade, focused harness, Reproducing)\n' >&2
  fail=1
  group_fail=1
elif ! { [ "$harness_prior_line" -lt "$harness_line" ] && [ "$harness_line" -lt "$harness_repro_line" ]; }; then
  printf 'FAIL headings-harness: heading line order invalid (final client facade %s, focused harness %s, Reproducing %s)\n' "$harness_prior_line" "$harness_line" "$harness_repro_line" >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-harness: focused carrier-group scaling harness heading present once in required line order\n'
fi

harness_section="$(awk -v h="$harness_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
harness_flat="$(printf '%s\n' "$harness_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
group_fail=0
if [ -z "$harness_section" ]; then
  printf 'FAIL harness-facts: focused carrier-group scaling harness section is empty or missing\n' >&2
  fail=1
  group_fail=1
fi
require_harness_fact() {
  if ! printf '%s' "$harness_flat" | grep -qF -- "$2"; then
    printf 'FAIL harness-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_harness_match() {
  if ! printf '%s' "$harness_flat" | grep -qE -- "$2"; then
    printf 'FAIL harness-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_harness_line() {
  if ! printf '%s\n' "$harness_section" | grep -Fqx -- "$1"; then
    printf 'FAIL harness-facts: missing exact line %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_harness_fact harness-reference-baseline 'A corrected reference-instance baseline is recorded below, together with the driver'"'"'s fixed construction, metadata, route naming, and commands.'
require_harness_fact harness-raw-output-not-asserted 'Raw scaling output is never asserted as a live invariant; the shape contract checks the recorded baseline rows below and the driver/run structure.'
require_harness_fact harness-axis-topology 'topology (`single` or `carrier-group`)'
require_harness_fact harness-axis-placement 'placement (`pinned` or `queued`)'
require_harness_fact harness-axis-handler 'handler contract (`streaming` or `buffered`)'
require_harness_fact harness-axis-protocol 'protocol (`h1` or `h2`)'
require_harness_match harness-no-fixed-nproc '[Nn]o fixed `nproc`'
require_harness_fact harness-count-convention '`n` workers = `n` carriers = `n` acceptors'
require_harness_fact harness-single-count 'one acceptor and one worker, with the acceptor on worker 0'
require_harness_fact harness-h1-route '`HttpServerLeanin.serveH1CarrierGroupQueuedBuffered` is the carrier-group/queued/buffered/h1 route'
require_harness_fact harness-h1-shared-handler '`BufferedHandler Context`'
require_harness_fact harness-h1-on-body-failure '`onBodyFailure` contains per-connection failures'
require_harness_fact harness-h1-all-n '`h1-carrier-group-queued-buffered-n` for every `n` including `1` drives this route'
require_harness_fact harness-h1-p1 'one-worker = one-carrier = one-acceptor instance of `serveH1CarrierGroupQueuedBuffered`'
require_harness_fact harness-h1-never-serve-shared 'never uses `serveH1SinglePinnedBuffered`'
require_harness_fact harness-serve-shared '`HttpServerLeanin.serveH1SinglePinnedBuffered` is the single/pinned/buffered/h1 route'
require_harness_fact harness-existing-h1-shared 'The `bench-serving --mode h1-single-pinned-buffered` mode drives `serveH1SinglePinnedBuffered` and is preserved for the historical 20-arm serving matrix; it is not a scaling arm of this driver.'
require_harness_fact harness-h2-route '`HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline` is the carrier-group/pinned/streaming/h2 route'
require_harness_fact harness-h2-shared '`HttpServerLeanin.serveH2SinglePinnedStreaming` is the single/pinned/streaming/h2 caller-owned route'
require_harness_fact harness-h2-shared-not-arm 'it is not a scaling arm'
require_harness_fact harness-out-of-scope 'the single shapes `serveH1SinglePinnedBuffered` (single/pinned/buffered/h1) and `serveH2SinglePinnedStreaming` (single/pinned/streaming/h2) remain out of scope of this driver and are not scaling arms.'
if guard_harness_owner_pinned <(printf '%s' "$harness_flat"); then
  printf 'FAIL harness-facts: stale owner-pinned carrier-group buffered h1 absence statement present\n' >&2
  fail=1
  group_fail=1
fi
require_harness_fact harness-sixteen-arms 'The driver runs only these seventeen fixed arms in this declared order'
require_harness_fact harness-pinned-buffered-route '`HttpServerLeanin.serveH1CarrierGroupPinnedBuffered` is the carrier-group/pinned/buffered/h1 route'
require_harness_fact harness-pinned-buffered-runtime '`Runtime.serveGroupCarriers` (`PinnedConn → Pinned Unit`)'
require_harness_fact harness-pinned-buffered-pinned-placement 'with no queued placement, no shared inject, no cross-carrier migration and no route-owned blocking pool'
require_harness_fact harness-pinned-buffered-compiled 'compiled pinned-body connection machine runs through `PinnedConn.route.run`'
require_harness_fact harness-pinned-buffered-recv 'reads through `PinnedConn.recvWith?` under the resolved `ReadControls`'
require_harness_fact harness-pinned-buffered-send '`PinnedConn.sendAsync`/`PinnedConn.sendAllAsync` as one send batch'
require_harness_fact harness-pinned-buffered-no-direct 'no raw `Conn`/direct-view slot table'
require_harness_fact harness-pinned-buffered-observe '`onAccepted? := some observe` calls `PinnedConn.acceptedLoopId?` once per accepted connection on its owner lane'
require_harness_fact harness-pinned-buffered-all-n '`h1-carrier-group-pinned-buffered-n` for every `n` including `1` drives this route'
require_harness_fact harness-pinned-buffered-p1 '`n = 1` is its one-worker = one-carrier = one-acceptor instance'
require_harness_fact harness-pinned-buffered-containment '`onBodyFailure` contains per-connection failures while the route keeps serving'
require_harness_fact harness-pinned-buffered-postsettlement 'A synchronous or scheduled raw throw after handler outcome settlement becomes the route'"'"'s exact `.error` without calling `onBodyFailure`.'
require_harness_fact harness-pinned-buffered-blocking-drain 'blocking response-body producer occupies its accepting carrier'
require_harness_fact harness-pinned-buffered-readcontrols '`readControls` governs the head and buffered body reads'
require_harness_fact harness-pinned-buffered-contract '`http-server-leanin-h1-pinned-buffered-group-contract` (178 PASS assertions across rows R1–R7, no measured values asserted)'
require_harness_fact harness-single-queued-count 'For the `h1-single-queued-buffered-n` arms the count convention is 1 dedicated acceptor on the caller-owned loop plus `n` queued pool workers: the dedicated acceptor is not one of the `n` pool workers, and the route starts `n` pool carriers at worker indices `0..n-1` on the caller'"'"'s executor.'
require_harness_fact harness-single-queued-route '`HttpServerLeanin.serveH1SingleQueuedBuffered` is the single/queued/buffered/h1 route: topology is `single` with one dedicated acceptor on the caller-owned loop, not one of the `n` queued pool workers; placement is `queued`; handler contract is `buffered` over the generic `BufferedHandler Context` alias; protocol is `h1`; and the count is `n` queued pool workers.'
require_harness_fact harness-single-queued-signature 'The caller supplies the `CarrierLoop`, an `Executor cap` with at least `n` workers, its own generic handler `Context`, `n`, the address, a `BufferedHandler Context` handler, optional `RequestLimits`, `count?`, `announce` and `onAccepted?`, the required `onBodyFailure : IO.Error → IO Unit`, and calls the route on the loop'"'"'s owning thread inside `Runtime.withCarrierLoop`; it returns `IO (Carriers cap × Except IO.Error Unit)`.'
require_harness_fact harness-single-queued-rationale 'The acceptor is dedicated rather than one of the `n` pool workers because the caller-owned loop owner must keep driving the loop; running handler callbacks on the acceptor thread or parking the loop in a handler would stall it.'
require_harness_fact harness-single-queued-bind 'The route binds `address` on that loop through `Listener.bind`, announces once, runs one accept loop on a route-owned single-worker acceptor executor through `Runtime.runOn`, and starts `n` pool carriers at worker indices `0..n-1` on the caller'"'"'s executor through `Runtime.startCarriersFrom`.'
require_harness_fact harness-single-queued-spawn 'Each accepted connection is queued on the pool executor'"'"'s shared inject with `Runtime.spawnShared executor` and `Conn.serveBody`, so `Conn.serveBody` publishes the pool executor'"'"'s shared route on the connection before the body'"'"'s first step and closes the connection on exit; the buffered request and response semantics are `serveH1SinglePinnedBuffered`'"'"'s own `serveSharedConnectionMachine`/`handleConnectionBuffered` machine.'
require_harness_fact harness-single-queued-refusals 'Refusals match `serveH1SinglePinnedBuffered` (`431` head/trailer, `400` malformed/duplicate framing, `413` fixed body over cap, `501` unsupported final coding), with keep-alive reuse, at most one final response, and an informational `101` refused before any response byte as a contained connection error reported once to `onBodyFailure` with the exact user error `the response status 101 is informational; this route writes one final response` and zero response bytes, with no handover.'
require_harness_fact harness-single-queued-containment 'A per-connection failure is contained: the connection closes, the exact `IO.Error` is reported once to the required `onBodyFailure`, and the route keeps serving with result `.ok ()`; a failure raised by `onBodyFailure` becomes the route'"'"'s exact error and stops accepting, and startup, accept or close failures surface in the route result.'
require_harness_fact harness-single-queued-controls '`onAccepted? := some observe` calls public `Conn.acceptedLoopId?` once per accepted connection on its pool body worker (`none` makes no call and changes no serving semantics); `count?` bounds admits; `announce` reports the bound address and listener route once; `n = 0`, `n` greater than the executor'"'"'s worker count, an absent carrier loop, or a supplied loop owned by another thread are rejected with named `IO.userError`s before bind, announce or carrier start.'
require_harness_fact harness-single-queued-lifecycle 'The route stops and joins its pool carriers, stops the acceptor executor, drains every admitted body, closes its listener once, and returns the stopped `Carriers cap` capability with the serving outcome.'
require_harness_fact harness-single-queued-no-server-context 'No `ServerContext` or client pool is exposed: the handler uses the caller'"'"'s generic `Context` and may run on any pool worker, so a blocking handler occupies one pool worker rather than the acceptor (`n = 1` serializes handlers on the one pool worker; `n >= 2` lets another pool worker proceed).'
require_harness_fact harness-single-queued-post-terminal 'Post-terminal raw throws are not separately claimed beyond the existing machine behavior.'
require_harness_fact harness-single-queued-drives '`h1-single-queued-buffered-n` for every `n` including `1` drives this route; `n = 1` is one dedicated acceptor plus one pool worker, and `n >= 2` distributes accepted connection bodies across the pool workers.'
require_harness_fact harness-single-queued-contract 'Its behavior is pinned by `http-server-leanin-h1-single-queued-contract` (215 PASS assertions across rows R1–R7, no measured values asserted).'
require_harness_fact harness-single-queued-names '`h1-single-queued-buffered-n` and `serveH1SingleQueuedBuffered` name the single-topology queued-buffered arm and route directly'
require_harness_fact harness-single-pinned-count 'For the `h1-single-pinned-streaming-1` arm the count convention is 1 acceptor on the caller-owned loop and worker 0 on that loop.'
require_harness_fact harness-single-pinned-route '`HttpServerLeanin.serveH1SinglePinnedStreaming` is the single/pinned/streaming/h1 route: topology is `single` with one acceptor on the caller-owned `CarrierLoop` and worker `0` on that same loop and thread (`n = 1`), placement is `pinned`, handler contract is `streaming` over `PinnedStreamingHandler Context` with a live `PinnedRequest` and incremental `PinnedBodyReader` cursor plus an optional streamed response body source over the route-owned width-4 blocking pool, and protocol is `h1`.'
require_harness_fact harness-single-pinned-runtime 'The route adopts LeanIn'"'"'s public `Runtime.servePinned`: the caller loop and executor are checked before any bind, the listener is bound and announced on that loop, every accepted connection launches non-blockingly as a `PinnedConn` body on worker `0`'"'"'s owner lane, and the runtime owns typed pre-start refusals, stop-safe drain and listener close-once.'
require_harness_fact harness-single-pinned-lanes 'Connection, request, body, handler, framing and send work stay on the owner lane while the response body source'"'"'s `openReader` and `next` pulls run on the width-4 blocking pool.'
require_harness_fact harness-single-pinned-containment 'A connection-scoped failure is contained: it writes no response byte before commitment, closes the connection through `PinnedConn.serve`'"'"'s close-on-exit lifetime, reports the exact `IO.Error` once to the required `onBodyFailure` on the owner lane, and leaves the route serving with result `.ok ()`; a throw from `onBodyFailure` stops accepting and returns `.error (.failed callbackError)`, and a throw from `onAccepted?` returns `.error (.failed observeError)`.'
require_harness_fact harness-single-pinned-stop 'When an executor stop closes an awaited operation in flight, that closed-settlement error is contained like any other connection-scoped failure and reported once to `onBodyFailure`, and the route still returns `.ok ()` after draining when no other error was recorded.'
require_harness_fact harness-single-pinned-pool 'After `Runtime.servePinned` returns or throws the route attempts its blocking pool'"'"'s `shutdownAndWait` once; a shutdown failure is never swallowed'
require_harness_fact harness-single-pinned-drives '`h1-single-pinned-streaming-1` drives this route and is its single fixed arm.'
require_harness_fact harness-single-pinned-contract 'Its behavior is pinned by `http-server-leanin-h1-single-pinned-streaming-contract` (282 PASS assertions across rows R1–R7, no measured values asserted).'
require_harness_fact harness-single-pinned-names '`h1-single-pinned-streaming-1` and `serveH1SinglePinnedStreaming` name the single-topology pinned-streaming arm and route directly'
require_harness_fact harness-default-rounds '--rounds 5'
require_harness_fact harness-default-warmup '--warmup-seconds 2'
require_harness_fact harness-default-measure '--measure-seconds 10'
require_harness_fact harness-default-clients '--clients 4'
require_harness_fact harness-default-streams '--h2-streams 8'
require_harness_fact harness-default-out '--out bench/results/shared-scaling'
require_harness_fact harness-sixteen-arms-round 'Each round runs all seventeen arms'
require_harness_fact harness-odd-even-order 'odd rounds (`1`, `3`, `5`) run the declared order and even rounds (`2`, `4`) run the exact reverse order, giving 85 measured runs'
require_harness_fact harness-measured-runs '85 measured runs'
require_harness_fact harness-fresh-process 'one fresh `bench-serving` process with FIFO-held stdin'
require_harness_fact harness-port '`PORT` line'
require_harness_fact harness-warmup-window 'discard warmup of 2 seconds followed by a fixed 10-second measured window (`-D 10 --warm-up-time=2`, with no `-n` request-count flag)'
require_harness_fact harness-h2load-argv 'HTTP/1.1 arms run `--h1 -c 4`, and HTTP/2 arms run `-p h2c -m 8 -c 4`'
require_harness_fact harness-warmup-discard 'Warmup requests are discarded from h2load'"'"'s measured `requests:` line, while the `finished in` duration includes the warmup window and is recorded separately as `h2load_finished_s` beside the driver-observed invocation wall time `wall_s`.'
require_harness_fact harness-keyed-lines '`scaling-meta`, `scaling`, and `scaling-connection`'
require_harness_fact harness-raw-files '`<arm>-r<round>.txt`'
require_harness_fact harness-metadata-file '`metadata.txt`'
require_harness_fact harness-field-topology '`topology`'
require_harness_fact harness-field-placement '`placement`'
require_harness_fact harness-field-handler-contract '`handler_contract`'
require_harness_fact harness-field-protocol '`protocol`'
require_harness_fact harness-field-workers '`workers`'
require_harness_fact harness-field-acceptors '`acceptors`'
require_harness_fact harness-acceptors-single-queued '`workers = n` and `acceptors = n` on carrier-group arms or `acceptors = 1` on `h1-single-queued-buffered-n` and `h1-single-pinned-streaming-1` arms'
require_harness_fact harness-field-url-port '`url_port`'
require_harness_fact harness-field-completed '`completed`'
require_harness_fact harness-field-req-s '`req_s`'
require_harness_fact harness-field-p50 '`p50`'
require_harness_fact harness-field-p99 '`p99`'
require_harness_fact harness-zero-failures 'zero `failed`/`errored`/`timeout`'
require_harness_fact harness-field-wall-s '`wall_s`'
require_harness_fact harness-field-h2load-finished-s '`h2load_finished_s`'
require_harness_fact harness-field-warmup-s '`warmup_s`'
require_harness_fact harness-field-measure-s '`measure_s`'
require_harness_fact harness-field-server-cpu-s '`server_cpu_s`'
require_harness_fact harness-field-client-cpu-s '`client_cpu_s`'
require_harness_fact harness-field-load-before '`load_before`'
require_harness_fact harness-field-load-after '`load_after`'
require_harness_fact harness-field-server-connections '`server_connections`'
require_harness_fact harness-field-client-connections '`client_connections`'
require_harness_fact harness-accepted-loop '`accepted_loop=<nat|none>`'
require_harness_fact harness-accepted-loop-sorted 'sorted by accepted-loop key'
require_harness_fact harness-accepted-loop-sum 'sum to the row'"'"'s `server_connections`'
require_harness_fact harness-metadata-topology '`nproc`, `nproc_all` (`nproc --all`), `lscpu` summary fields, CPU online mask, process affinity `Cpus_allowed_list`, and `OMP_NUM_THREADS` and `LEAN_NUM_THREADS` (recorded as `unset` when absent)'
require_harness_fact harness-metadata-raw '`metadata.txt` holds the raw sampled topology and thread-environment output'
require_harness_match harness-never-asserted-figures '[Ff]igures and snapshot values are never asserted'
require_harness_fact harness-command-driver 'nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh'
require_harness_fact harness-command-override '--rounds 2 --warmup-seconds 2 --measure-seconds 1 --out bench/results/shared-scaling-dry'
require_harness_fact harness-command-shape 'nix develop "path:$PWD" -c bash bench/contracts/shared-scaling-shape.sh'
require_harness_fact harness-command-serving-modes 'nix develop "path:$PWD" -c bash bench/contracts/serving-modes.sh'
require_harness_fact harness-command-h2-shape 'nix develop "path:$PWD" -c bash bench/contracts/h2-serving-shape.sh'
require_harness_line 'h1-carrier-group-queued-buffered-1 h1-carrier-group-queued-buffered-2 h1-carrier-group-queued-buffered-4 h1-carrier-group-queued-buffered-8 h1-carrier-group-pinned-buffered-1 h1-carrier-group-pinned-buffered-2 h1-carrier-group-pinned-buffered-4 h1-carrier-group-pinned-buffered-8 h1-single-queued-buffered-1 h1-single-queued-buffered-2 h1-single-queued-buffered-4 h1-single-queued-buffered-8 h1-single-pinned-streaming-1 h2-carrier-group-pinned-streaming-inline-1 h2-carrier-group-pinned-streaming-inline-2 h2-carrier-group-pinned-streaming-inline-4 h2-carrier-group-pinned-streaming-inline-8'
require_harness_line '| `h1-carrier-group-queued-buffered-n` (`n` in `{1,2,4,8}`) | `--mode h1-carrier-group-queued-buffered --workers n` | `HttpServerLeanin.serveH1CarrierGroupQueuedBuffered` | `carrier-group` | `queued` | `buffered` | `h1` | `n` | `n` |'
require_harness_line '| `h1-carrier-group-pinned-buffered-n` (`n` in `{1,2,4,8}`) | `--mode h1-carrier-group-pinned-buffered --workers n` | `HttpServerLeanin.serveH1CarrierGroupPinnedBuffered` | `carrier-group` | `pinned` | `buffered` | `h1` | `n` | `n` |'
require_harness_line '| `h1-single-queued-buffered-n` (`n` in `{1,2,4,8}`) | `--mode h1-single-queued-buffered --workers n` | `HttpServerLeanin.serveH1SingleQueuedBuffered` | `single` | `queued` | `buffered` | `h1` | `n` | `1` |'
require_harness_line '| `h1-single-pinned-streaming-1` | `--mode h1-single-pinned-streaming --workers 1` | `HttpServerLeanin.serveH1SinglePinnedStreaming` | `single` | `pinned` | `streaming` | `h1` | `1` | `1` |'
require_harness_line '| `h2-carrier-group-pinned-streaming-inline-n` (`n` in `{1,2,4,8}`) | `--mode h2-carrier-group-pinned-streaming-inline --workers n` | `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline` | `carrier-group` | `pinned` | `streaming` | `h2` | `n` | `n` |'
require_harness_line '### Reference-instance baseline rows'
require_harness_fact harness-baseline-run '2026-12-19T13:53:03Z'
require_harness_fact harness-baseline-head 'git head `e52bdc8`'
require_harness_fact harness-baseline-topology '8 online CPUs (`nproc=8`, `nproc --all=8`, `Cpus_allowed_list` 0-7), 4 cores x 2 SMT threads per core'
require_harness_fact harness-baseline-scope '`CPUQuota=750%` and `MemoryMax=14G`'
require_harness_fact harness-baseline-historical-preservation 'These baseline rows cover the historical eight-arm run; no baseline is claimed here for the added `h1-carrier-group-pinned-buffered-n`, `h1-single-queued-buffered-n` and `h1-single-pinned-streaming-1` arms.'
require_harness_fact harness-dryrun-shape 'A 2-round short-window run executes all seventeen arms twice, producing 34 scaling rows, 34 duration-mode `h2load` invocations, and 34 raw per-(arm, round) files plus `metadata.txt` (35 files).'
require_harness_fact harness-shape-sixteen '`shared-scaling-shape.sh` checks the fixed seventeen arms, their route/axis/count mapping, the alternating order and per-arm/round h2load duration/warmup argv, metadata and connection-row shape, raw files, and a bounded short-window dry-run.'
require_harness_fact harness-serving-modes-single-queued '`serving-modes.sh` now includes the `h1-carrier-group-queued-buffered`, `h1-carrier-group-queued-buffered --workers 4`, `h1-carrier-group-pinned-buffered`, `h1-carrier-group-pinned-buffered --workers 4`, `h1-single-queued-buffered`, `h1-single-queued-buffered --workers 4` and `h1-single-pinned-streaming` rows with their `serve-connection` rows'
require_harness_fact harness-h2-shape-twelve-tokens '`h2-serving-shape.sh` includes the `h1-carrier-group-pinned-buffered`, `h1-carrier-group-queued-buffered`, `h1-single-queued-buffered` and `h1-single-pinned-streaming` usage tokens among the thirteen supported mode tokens.'
require_harness_fact harness-historical-matrix-unchanged 'The historical 20-arm matrix, its driver, contract, and recorded rows remain unchanged.'
require_harness_fact harness-baseline-h1-shared-1 '| `h1-shared-1` | 80177.50 (77567.40-81696.10) | 49 us | 61 us | 9.15 s | 5.65 s | 1.00x |'
require_harness_fact harness-baseline-h1-shared-2 '| `h1-shared-2` | 114973.10 (78692.80-127969.80) | 36 us | 50 us | 18.54 s | 6.96 s | 1.43x |'
require_harness_fact harness-baseline-h1-shared-4 '| `h1-shared-4` | 132041.30 (128913.20-134948.00) | 29 us | 44 us | 27.15 s | 7.92 s | 1.65x |'
require_harness_fact harness-baseline-h1-shared-8 '| `h1-shared-8` | 134531.70 (131088.70-136780.80) | 28 us | 43 us | 37.07 s | 7.94 s | 1.68x |'
require_harness_fact harness-baseline-h2-shared-1 '| `h2-shared-1` | 7824.40 (7570.50-8105.70) | 4020 us | 4560 us | 14.02 s | 0.93 s | 1.00x |'
require_harness_fact harness-baseline-h2-shared-2 '| `h2-shared-2` | 7344.70 (6661.20-7383.20) | 5640 us | 6510 us | 22.38 s | 1.14 s | 0.94x |'
require_harness_fact harness-baseline-h2-shared-4 '| `h2-shared-4` | 6463.80 (6269.90-7066.40) | 4940 us | 7000 us | 36.64 s | 1.33 s | 0.83x |'
require_harness_fact harness-baseline-h2-shared-8 '| `h2-shared-8` | 4619.70 (3808.70-5175.60) | 5610 us | 10630 us | 60.35 s | 1.31 s | 0.59x |'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS harness-facts: focused carrier-group scaling harness construction, route, baseline rows, metadata, dry-run, and command facts present\n'
fi

group_fail=0
harness_repro_driver_count="$(printf '%s\n' "$repro_section" | grep -cF -- 'nix develop "path:$PWD" -c bash bench/scripts/run-shared-scaling.sh' || true)"
if [ "${harness_repro_driver_count:-0}" -lt 1 ]; then
  printf 'FAIL reproducing-harness: run-shared-scaling driver command in Reproducing appears %s times, expected at least 1\n' "${harness_repro_driver_count:-0}" >&2
  fail=1
  group_fail=1
fi
harness_repro_override_count="$(printf '%s\n' "$repro_section" | grep -cF -- '--rounds 2 --warmup-seconds 2 --measure-seconds 1 --out bench/results/shared-scaling-dry' || true)"
if [ "${harness_repro_override_count:-0}" -lt 1 ]; then
  printf 'FAIL reproducing-harness: dry-run override command in Reproducing appears %s times, expected at least 1\n' "${harness_repro_override_count:-0}" >&2
  fail=1
  group_fail=1
fi
harness_repro_shape_count="$(printf '%s\n' "$repro_section" | grep -cF -- 'nix develop "path:$PWD" -c bash bench/contracts/shared-scaling-shape.sh' || true)"
if [ "${harness_repro_shape_count:-0}" -ne 1 ]; then
  printf 'FAIL reproducing-harness: shared-scaling-shape command in Reproducing appears %s times, expected exactly 1\n' "${harness_repro_shape_count:-0}" >&2
  fail=1
  group_fail=1
fi
if ! printf '%s\n' "$repro_section" | grep -qF -- '- Focused scaling harness (fixed arms `h1-carrier-group-queued-buffered-1`'; then
  printf 'FAIL reproducing-harness: focused scaling harness bullet missing from Reproducing\n' >&2
  fail=1
  group_fail=1
fi
harness_repro_flat="$(printf '%s\n' "$repro_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
if ! printf '%s' "$harness_repro_flat" | grep -qF -- '`h1-single-queued-buffered-n` drives `serveH1SingleQueuedBuffered` through `bench-serving --mode h1-single-queued-buffered --workers n` (one dedicated acceptor on the caller-owned loop + `n` queued pool workers)'; then
  printf 'FAIL reproducing-harness: single-queued arm mapping missing from Reproducing bullet\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$harness_repro_flat" | grep -qF -- '`h1-single-queued-buffered-8`, `h1-single-pinned-streaming-1`, `h2-carrier-group-pinned-streaming-inline-1`'; then
  printf 'FAIL reproducing-harness: single-pinned arm in fixed-arms list missing from Reproducing bullet\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$harness_repro_flat" | grep -qF -- '`h1-single-pinned-streaming-1` drives `serveH1SinglePinnedStreaming` through `bench-serving --mode h1-single-pinned-streaming --workers 1` (one acceptor on the caller-owned loop and worker 0 on that loop)'; then
  printf 'FAIL reproducing-harness: single-pinned arm mapping missing from Reproducing bullet\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$harness_repro_flat" | grep -qF -- 'the corrected reference-instance baseline rows cover the historical eight-arm run and no baseline is claimed for the added `h1-carrier-group-pinned-buffered-n`, `h1-single-queued-buffered-n` and `h1-single-pinned-streaming-1` arms'; then
  printf 'FAIL reproducing-harness: baseline-preservation wording missing from Reproducing bullet\n' >&2
  fail=1
  group_fail=1
fi
harness_repro_matrix_count="$(printf '%s\n' "$repro_section" | grep -cF -- 'nix develop "path:$PWD" -c bash bench/scripts/run-serving-matrix.sh' || true)"
if [ "${harness_repro_matrix_count:-0}" -lt 1 ]; then
  printf 'FAIL reproducing-harness: historical 20-arm matrix command in Reproducing appears %s times, expected at least 1\n' "${harness_repro_matrix_count:-0}" >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS reproducing-harness: focused scaling harness driver, override, and shape commands present in Reproducing beside the historical matrix command\n'
fi

# --- Focused client performance harness ---
focused_client_heading='## Focused client performance harness'
focused_client_prior_heading='## Focused carrier-group scaling harness'
group_fail=0
focused_client_heading_count="$(grep -cxF -- "$focused_client_heading" "$doc" || true)"
if [ "${focused_client_heading_count:-0}" -ne 1 ]; then
  printf 'FAIL headings-focused-client: focused client performance harness heading appears %s times, expected exactly 1\n' "${focused_client_heading_count:-0}" >&2
  fail=1
  group_fail=1
fi
focused_client_prior_line="$(awk -v h="$focused_client_prior_heading" '$0 == h {print NR; exit}' "$doc")"
focused_client_line="$(awk -v h="$focused_client_heading" '$0 == h {print NR; exit}' "$doc")"
focused_client_repro_line="$(awk -v h='## Reproducing' '$0 == h {print NR; exit}' "$doc")"
if [ -z "$focused_client_prior_line" ] || [ -z "$focused_client_line" ] || [ -z "$focused_client_repro_line" ]; then
  printf 'FAIL headings-focused-client: required headings for line order missing (focused scaling, focused client harness, Reproducing)\n' >&2
  fail=1
  group_fail=1
elif ! { [ "$focused_client_prior_line" -lt "$focused_client_line" ] && [ "$focused_client_line" -lt "$focused_client_repro_line" ]; }; then
  printf 'FAIL headings-focused-client: heading line order invalid (focused scaling %s, focused client harness %s, Reproducing %s)\n' "$focused_client_prior_line" "$focused_client_line" "$focused_client_repro_line" >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-focused-client: focused client performance harness heading present once in required line order\n'
fi

group_fail=0
focused_duplex_heading='### LeanIn H2 duplex receive-cancellation finding'
focused_duplex_heading_count="$(grep -cxF -- "$focused_duplex_heading" "$doc" || true)"
if [ "${focused_duplex_heading_count:-0}" -ne 1 ]; then
  printf 'FAIL headings-focused-client-duplex: duplex receive-cancellation heading appears %s times, expected exactly 1\n' "${focused_duplex_heading_count:-0}" >&2
  fail=1
  group_fail=1
fi
focused_duplex_line="$(awk -v h="$focused_duplex_heading" '$0 == h {print NR; exit}' "$doc")"
if [ -z "$focused_duplex_line" ] || [ -z "$focused_client_line" ] ||
  [ -z "$focused_client_repro_line" ]; then
  printf 'FAIL headings-focused-client-duplex: required headings for line order missing (focused client harness, duplex finding, Reproducing)\n' >&2
  fail=1
  group_fail=1
elif ! { [ "$focused_client_line" -lt "$focused_duplex_line" ] && [ "$focused_duplex_line" -lt "$focused_client_repro_line" ]; }; then
  printf 'FAIL headings-focused-client-duplex: heading line order invalid (focused client harness %s, duplex finding %s, Reproducing %s)\n' \
    "$focused_client_line" "$focused_duplex_line" "$focused_client_repro_line" >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-focused-client-duplex: duplex receive-cancellation finding heading present once in required line order\n'
fi

focused_client_section="$(awk -v h="$focused_client_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
focused_client_flat="$(printf '%s\n' "$focused_client_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
group_fail=0
if [ -z "$focused_client_section" ]; then
  printf 'FAIL focused-client-facts: focused client performance harness section is empty or missing\n' >&2
  fail=1
  group_fail=1
fi
require_focused_client_fact() {
  if ! printf '%s' "$focused_client_flat" | grep -qF -- "$2"; then
    printf 'FAIL focused-client-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_focused_client_line() {
  if ! printf '%s\n' "$focused_client_section" | grep -Fqx -- "$1"; then
    printf 'FAIL focused-client-facts: missing exact line %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_focused_client_fact fc-pre-optimization 'pre-optimization client measurement harness before client fast-path work'
require_focused_client_fact fc-no-optimization 'No client optimization is included in this change; the harness records the baseline that client fast-path work will be compared against.'
require_focused_client_fact fc-historical-cfbench 'The historical `bench/contracts/client-facade-bench.sh` `cfbench` rows earlier in this document remain preserved as workstation development-loop smoke rows and history and are not replaced by this harness.'
require_focused_client_fact fc-raw-never-asserted 'Raw focused-harness output is never asserted as a live invariant; measured values are recorded, never asserted in contracts.'
require_focused_client_fact fc-root-devshell '`bench/scripts/run-client-perf.sh` runs from the repository root inside one dev-shell invocation and never calls `nix develop` from inside the shell.'
require_focused_client_fact fc-single-builds 'It builds `TransportLeanin`, `TransportStd`, and the `anchor-hyper` release binary once'
require_focused_client_fact fc-templates-cleanup 'copies the two owned templates `bench/scripts/client-perf-leanin-driver.lean` and `bench/scripts/client-perf-std-driver.lean` into the package build directories `packages/transport-leanin/.lake/build/client-perf/` and `packages/transport-std/.lake/build/client-perf/`, and removes the generated drivers and temporary files on exit.'
require_focused_client_fact fc-fresh-peer 'starts one fresh `anchor-hyper` server peer on loopback `127.0.0.1` with FIFO-held stdin, waits for its `PORT` line, selects the peer workload mode, and passes `--max-streams 8` for HTTP/2 rows.'
require_focused_client_fact fc-raw-row 'writes its raw 21-key `cperf-client` row (23-key for LeanIn HTTP/2 backpressure, with the two suffix keys after `p99_ns`) to a per-job `.row` file under `--out`'
require_focused_client_fact fc-stdin-eof 'waits for stdin EOF so the orchestrator can sample process CPU before it exits.'
require_focused_client_fact fc-meta-leading 'Stdout carries the leading 40-key `cperf-meta` block in fixed key order'
require_focused_client_fact fc-cperf-order 'one 28-key `cperf` row per scheduled job in declared job order on odd rounds and exact reverse order on even rounds'
require_focused_client_fact fc-headroom-adjacency 'immediately after each `hyper-h1-multi` or `hyper-h2-multi` `cperf` row one 29-key `cperf-headroom` row derived from that source row with `source_arm=hyper-<proto>-multi` appended.'
require_focused_client_fact fc-cperf-keys '`round arm client runtime protocol workload workers clients connections max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s completed failed busy req_s p50_ns p99_ns client_cpu_s server_cpu_s load_before load_after peer_port`'
require_focused_client_fact fc-backpressure-suffix 'LeanIn HTTP/2 backpressure rows carry 30 keys by appending `backpressure_prefix_bytes=98304 backpressure_cancel=true` after `peer_port`.'
require_focused_client_fact fc-metadata-file 'Raw metadata, `lscpu`, CPU online and affinity output, load average, `uname`, and toolchain versions are written to `<out>/metadata.txt`; the first 40 lines match the `cperf-meta` block.'
require_focused_client_fact fc-defaults 'Defaults are `--rounds 3 --warmup-seconds 2 --measure-seconds 5 --out bench/results/client-perf`, all 13 arms and all 8 workloads, with `pinning=none` unless `--server-cpus` or `--client-cpus` is supplied.'
require_focused_client_fact fc-options 'Options also include `--arms` and `--workloads` comma-separated subsets and `-h`/`--help`.'
require_focused_client_line 'lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8 lean-standalone lean-originpool std-standalone node-h1 node-h2 hyper-h1-single hyper-h1-multi hyper-h2-single hyper-h2-multi'
require_focused_client_fact fc-lean-connections 'H2 uses one connection per worker; H1 uses one pool per worker bounded by `maxConnections`, so row `connections` is `workers` for H2 and `workers` times the effective `max_connections` for H1.'
require_focused_client_fact fc-originpool '`TransportLeanin.Client.OriginPool` shared by two `TransportLeanin.Client.Client` handles on worker lane 0 (`clients=2`, `workers=1`), resolving to the one shared `(worker, PoolKey)` entry.'
require_focused_client_fact fc-std-surface '`TransportStd.Client.Client` standalone HTTP/1.1 only: one serialized reusable connection (`workers=1`, `max_connections=1`, `m=1`, `connections=1`), offered concurrency serialized behind that connection, no streaming, duplex, subscription, or source-body route.'
require_focused_client_fact fc-node-surface '`bench/anchor-node/client.mjs` in one Node process: `node:http` keep-alive for H1 and `node:http2` h2c prior knowledge for H2, `runtime=single`, `workers=1`, `declared_workers=1`.'
require_focused_client_fact fc-hyper-single 'explicit Tokio current-thread runtime (`runtime=single`, `workers=1`)'
require_focused_client_fact fc-hyper-multi 'explicit Tokio multi-thread runtime and fixed `--tokio-workers 4` (`runtime=multi`, `workers=4`, `declared_workers=4`).'
require_focused_client_fact fc-h1-applicability 'H1 configurable arms (`lean-client-n*`, `lean-standalone`, `lean-originpool`, `node-h1`, `hyper-h1-single`, `hyper-h1-multi`) run `bodyless` with the `maxConnections` sweep `default`/`1`/`2`/`4` at offered concurrency 8'
require_focused_client_fact fc-std-applicability '`std-standalone` runs H1 rows at `max_connections=1`: `bodyless`, `small`, `upload`, and `backpressure` at concurrency 8 and `handshake` cold/reuse at concurrency 1; `streaming`, `duplex`, and `subscription` are not applicable to that surface and produce no row.'
require_focused_client_fact fc-h2-applicability 'H2 arms (`lean-client-n*`, `lean-standalone`, `lean-originpool`, `node-h2`, `hyper-h2-single`, `hyper-h2-multi`) run `m=8` rows with the `bodyless` concurrency sweep `1`/`8`/`32`/`64`; `small` and `upload` at concurrency 8; `streaming` at concurrency 1; `duplex` and `subscription` at concurrency 2; `handshake` cold and reuse at concurrency equal to the arm'"'"'s workers; and `backpressure` at concurrency 1.'
require_focused_client_fact fc-pending-limit 'Lean arms record `pending_limit=64` (at or above every offered concurrency, so smoke has `busy=0`); Node and hyper anchors record `pending_limit` equal to the offered concurrency.'
require_focused_client_fact fc-handshake-construction '`handshake=cold` constructs a fresh connection/session per operation (LeanIn a fresh `Standalone` per operation, TransportStd a fresh `Client` per operation, Node a fresh agent/session per request, hyper a fresh connection per request); `handshake=reuse` retains the arm'"'"'s configured connection or pool across requests.'
require_focused_client_line 'bodyless small upload streaming duplex subscription handshake backpressure'
require_focused_client_fact fc-peer-workloads 'The peer serves the same workload semantics through `anchor-hyper --role server --workload <mode>`:'
require_focused_client_fact fc-workload-bodyless '`bodyless`: GET `/`, status 200 with an empty body.'
require_focused_client_fact fc-workload-small '`small`: GET `/`, status 200 with the fixed 200-byte `bench-serving` response body and its reference digest.'
require_focused_client_fact fc-workload-upload '`upload`: POST `/` with a fixed 4096-byte request body whose byte `k` is `k % 251`; the peer validates the body and returns status 200 with the fixed 200-byte body.'
require_focused_client_fact fc-workload-streaming '`streaming`: GET `/`, status 200 streamed as eight 512-byte chunks (chunk `i` is 512 copies of `0x41 + i`); LeanIn HTTP/2 uses `openStream` with `.duplex` and incremental `next?` pulls, LeanIn HTTP/1.1 reads the whole buffered response, Node and hyper read chunks incrementally, and `std-standalone` has no streaming route.'
require_focused_client_fact fc-workload-duplex '`duplex` (H2 only): POST `/` with a request body source of eight 512-byte pieces (piece `i` is 512 copies of `0x31 + i`) and a response of eight 512-byte chunks (chunk `i` is 512 copies of `0x71 + i`); both sides stream and validate interleaved delivery. H1 and `std-standalone` do not run it.'
require_focused_client_fact fc-workload-subscription '`subscription` (H2 only): GET `/`, status 200 with eight 512-byte message chunks (chunk `i` is 512 copies of `0x61 + i`); LeanIn receives `.message` events through `.subscription` and calls `complete`, while Node and hyper consume incremental response chunks. H1 and `std-standalone` do not run it.'
require_focused_client_fact fc-workload-handshake '`handshake`: bodyless requests tagged `handshake=cold` or `handshake=reuse`, each as its own fixed-duration row; cold opens a fresh connection or session per operation and reuse retains the configured connection or pool.'
require_focused_client_fact fc-workload-backpressure '`backpressure`: a 256 KiB response sent in 512-byte chunks with byte `k` equal to `k % 251`. H1 arms, including LeanIn H1 and `std-standalone`, and Node/hyper H1/H2 arms consume and validate the full body.'
require_focused_client_fact fc-h2-frame-limit 'the production HTTP/2 core bounds one response at `Http.H2.Multiplexer.maxFramesPerStreamResponse = 1024` frames'
require_focused_client_fact fc-h2-too-many 'when hyper splits 512-byte chunks into smaller frames at the 64 KiB HTTP/2 window, a full 256 KiB response ends in `Http.H2.ProtocolError.tooManyFrames 1024`'
require_focused_client_fact fc-h2-fragmentation 'a cancelled stream also leaves in-flight frames that fragment the next stream'"'"'s frames on a reused connection.'
require_focused_client_fact fc-h2-prefix 'LeanIn H2 backpressure therefore consumes and validates a fixed 98,304-byte (96 KiB) prefix, which crosses the 64 KiB window and stays below the frame cap, then cancels the stream; each operation uses a fresh arm-specific client instance for its worker lane (`Standalone` for `lean-standalone`, `Client` for `lean-client-n*`, and `OriginPool` with its two `Client` handles for `lean-originpool`, recorded as `handshake=cold`), and the row appends `backpressure_prefix_bytes=98304 backpressure_cancel=true`.'
require_focused_client_fact fc-h2-finding 'This is a pre-optimization finding and limit, not harness success for a full-body response.'
require_focused_client_fact fc-duplex-issue 'tracked as separate bug issue #211, `http/lean-in client: concurrent H2 duplex receive cancellation drops in-flight HEADERS/DATA`.'
require_focused_client_fact fc-duplex-waitread 'Production `TransportLeanin.Client.H2Connection.waitRead` arms `readStop?` with `PinnedConn.recvWith?`, and `notifyWork` cancels that stop on queued `.bodyChunk` or `.pull` commands; an in-flight native recv completion can be discarded, losing in-flight HEADERS or DATA.'
require_focused_client_fact fc-duplex-symptoms 'The client-visible symptoms are `chunk N bytes mismatch` and `Http.H2.ProtocolError.unexpectedFrame (FrameType.data)`.'
require_focused_client_fact fc-duplex-strace 'Server strace across failing runs showed zero server frame errors: HEADERS preceded DATA, the exact `0x71..0x78` chunks arrived in order, and no streams overlapped.'
require_focused_client_fact fc-duplex-stability '`lean-client-n1`, `lean-client-n2`, `lean-standalone`, and `lean-originpool` were stable, while `lean-client-n8` was intermittent under load, and server pacing did not eliminate the failure.'
require_focused_client_fact fc-duplex-finding 'This is recorded as a pre-optimization correctness finding and limit, not harness success or a fabricated pass; no production fix is included in this change.'
require_focused_client_fact fc-duplex-contract-scope 'The bounded contract `bench/contracts/client-perf-shape.sh` therefore exercises H2 duplex rows on the stable Lean arms `lean-client-n1`, `lean-client-n2`, `lean-standalone`, and `lean-originpool` (beside the Node and hyper anchors) and exempts exactly the two rows `lean-client-n4` H2 duplex and `lean-client-n8` H2 duplex with the documented exemption naming the stable-arm scope and the production race.'
require_focused_client_fact fc-duplex-harness-matrix 'The full harness and matrix in `bench/scripts/run-client-perf.sh` still support all 13 arms and all 8 workloads, including `lean-client-n4` and `lean-client-n8` H2 duplex when selected via `run-client-perf.sh`; the exemption narrows only the bounded shape contract coverage, not the harness. No retry-as-pass or masking is used.'
require_focused_client_fact fc-common-peer 'The common fast peer is `anchor-hyper` in server role for both protocols and every workload.'
require_focused_client_fact fc-node-server-unchanged 'the Node server `bench/anchor-node/server.mjs` is unchanged.'
require_focused_client_fact fc-headroom-row 'each `hyper-h1-multi` and `hyper-h2-multi` `cperf` row is followed by one `cperf-headroom` row with the same 28 core fields plus `source_arm=hyper-<proto>-multi`, derived from that client row with no separate headroom process.'
require_focused_client_fact fc-cpu-deltas 'client and server CPU seconds from process-tree `utime+stime` deltas in `/proc/<pid>/stat` divided by `getconf CLK_TCK`'
require_focused_client_fact fc-load 'host load before and after from the first field of `/proc/loadavg`.'
require_focused_client_fact fc-pinning 'Optional `--server-cpus` and `--client-cpus` prefix the peer and client commands with `taskset -c <list>` and record `server_cpus`, `client_cpus`, and `pinning` (`none` or `server=...; client=...`).'
require_focused_client_fact fc-meta-keys 'The 40 `cperf-meta` keys include host, kernel, architecture, `nproc`, `nproc --all`, CPU model and governor, `lscpu` topology fields, CPU online mask, `cpus_allowed_list`, `OMP_NUM_THREADS`, `LEAN_NUM_THREADS`, Node/cargo/rustc/Lean versions, the hyper and tokio lockfile versions, git HEAD, LeanIn pin, pinning, load, window and round settings, selected arms and workloads, output directory, headroom construction, and the same-host loopback caveat'
require_focused_client_fact fc-topology-sampled 'Hardware topology is sampled at run time, not assumed.'
require_focused_client_fact fc-command-driver 'nix develop "path:$PWD" -c bash bench/scripts/run-client-perf.sh'
require_focused_client_fact fc-command-dry-run '--rounds 1 --warmup-seconds 0 --measure-seconds 0.1 --out bench/results/client-perf-dry'
require_focused_client_fact fc-command-shape 'nix develop "path:$PWD" -c bash bench/contracts/client-perf-shape.sh'
require_focused_client_fact fc-command-anchor-workloads 'nix develop "path:$PWD" -c bash bench/contracts/anchor-workloads.sh'
require_focused_client_fact fc-command-client-facade 'nix develop "path:$PWD" -c bash bench/contracts/client-facade-bench.sh'
require_focused_client_fact fc-command-reference '--rounds 3 --warmup-seconds 2 --measure-seconds 5'
require_focused_client_fact fc-command-reference-out '--out bench/results/client-perf-reference'
require_focused_client_fact fc-shape-contract-description '`client-perf-shape.sh` checks the declared 13 arms and 8 workloads, the 40-key metadata block, the 28/30-key `cperf` and 29-key `cperf-headroom` rows, alternating round order, raw `.row` files, `metadata.txt`, CPU/load/pinning fields, cleanup, parser controls, and a bounded dry-run, without asserting measured values.'
require_focused_client_fact fc-anchor-contract-description '`anchor-workloads.sh` checks the `anchor-hyper` server workload modes and Node/hyper client anchors on loopback.'
require_focused_client_fact fc-historical-preserved 'The historical `client-facade-bench.sh` smoke script and its `cfbench` rows are preserved unchanged and are not replaced by this harness.'
require_focused_client_fact fc-pending-no-rows 'The focused harness is ready for the canonical pre-optimization reference baseline, and no reference-instance rows are recorded yet.'
require_focused_client_fact fc-pending-owned 'The baseline run is owned outside this documentation change and remains to be executed on the leased spot `c4-highcpu-8` reference instance after the harness lands'
require_focused_client_fact fc-pending-bounded 'its bounded selection runs all 13 arms for `bodyless`, `small`, `handshake`, and `backpressure` plus representative arms for `upload`, `streaming`, `duplex`, and `subscription`, with 3 rounds, 2 s warmup, and 5 s measure.'
require_focused_client_fact fc-pending-no-placeholders 'The canonical rows will follow in a later documentation commit; no rows or placeholders are recorded here.'
require_focused_client_fact fc-pending-full-optional 'The prepared full default matrix command is documented as an available run command, not a requirement for that baseline, and the full matrix has not been run or recorded here:'
require_focused_client_fact fc-pending-stable-duplex 'The canonical reference baseline remains pending and outside-owned; the reference-instance run owner chooses the stable duplex arms for the baseline and records the issue #211 limitation with the baseline.'
require_focused_client_fact fc-reference-needs '(spot `c4-highcpu-8`, 8 vCPU and 16 GB, or a documented equivalent), no desktop session or background load, the Lean toolchain from the copied store closure (`lean-toolchain` 4.35.0) with materialized `leanin` `v0.26.1` (`9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`) and `sc_tls` `v0.8.0` (`766d720d0cc55416b634772b192f807265c2e6c2`) git dependencies, Node 24 and cargo/rustc from the dev shell with the hyper anchor release build offline-capable, a writable untracked `--out` path, and enough time for the bounded selection.'
require_focused_client_fact fc-reference-records 'The run records its actual git HEAD, LeanIn pin, host and topology metadata, load before and after, commands, and raw output path with the canonical baseline when recorded.'
require_focused_client_fact fc-limits-loopback 'Rows are same-host loopback client-and-peer measurements, so they include peer and client CPU together and are not server-only attribution'
require_focused_client_fact fc-limits-arms 'not every possible client configuration and no multi-process cluster or worker-process client variants'
require_focused_client_fact fc-limits-concurrency 'H1 concurrency is bounded by the `maxConnections` sweep and H2 concurrency by `m=8` and the declared 1/8/32/64 sweep.'
require_focused_client_fact fc-limits-prefix 'The LeanIn H2 backpressure rows are validated-prefix plus cancel rows, not full-body rows.'
require_focused_client_fact fc-limits-duplex 'The LeanIn H2 duplex rows are subject to the production receive-cancellation race documented under **LeanIn H2 duplex receive-cancellation finding**; bounded contract coverage uses the stable Lean arms and exempts exactly `lean-client-n4` and `lean-client-n8` H2 duplex, while the full harness keeps all 13 arms and 8 workloads selectable.'
require_focused_client_fact fc-limits-dry-runs 'local checks use bounded dry-runs or selected arms and workloads.'
require_focused_client_fact fc-limits-remeasure 'Re-measure the focused rows when the client facade, the LeanIn runtime or pin, the anchors, the peer, or `run-client-perf.sh` changes.'
require_focused_client_fact fc-limits-revisit 'Revisit the duplex exemption only after a verified production fix for issue #211.'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS focused-client-facts: focused client performance harness construction, arms, workloads, backpressure limit, duplex receive-cancellation finding and exemption, metadata, commands, pending baseline, limits, and cadence facts present\n'
fi

group_fail=0
focused_fairness_section="$(awk '/^## Fairness$/ {on=1; next} on && /^## / {exit} on' "$doc")"
focused_fairness_flat="$(printf '%s\n' "$focused_fairness_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
focused_reference_flat="$(printf '%s\n' "$reference_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
if ! printf '%s' "$opening_flat" | grep -qF -- 'A focused client performance harness for pre-optimization client measurement is documented under **Focused client performance harness**'; then
  printf 'FAIL focused-client-context: opening intro mention missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$opening_flat" | grep -qF -- 'it records no reference-instance rows yet, its focused shape contract is `bench/contracts/client-perf-shape.sh`, and the historical client facade benchmark rows remain preserved as workstation development-loop smoke and history.'; then
  printf 'FAIL focused-client-context: opening no-rows or historical preservation mention missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$construction_flat" | grep -qF -- '**Focused client harness rows.**'; then
  printf 'FAIL focused-client-context: Construction focused client harness bullet missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$construction_flat" | grep -qF -- 'Its construction, arm and workload definitions, commands, limits, and pending canonical pre-optimization reference baseline are in **Focused client performance harness**; its focused shape contract is `bench/contracts/client-perf-shape.sh`.'; then
  printf 'FAIL focused-client-context: Construction focused client pointer or shape contract missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$construction_flat" | grep -qF -- 'No measured values are asserted and no reference-instance rows are recorded yet.'; then
  printf 'FAIL focused-client-context: Construction no-rows statement missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$construction_flat" | grep -qF -- 'The historical client facade rows above remain preserved as workstation development-loop smoke and history.'; then
  printf 'FAIL focused-client-context: Construction historical client facade preservation missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$focused_fairness_flat" | grep -qF -- '**Focused client harness fairness.**'; then
  printf 'FAIL focused-client-context: Fairness focused client harness bullet missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$focused_fairness_flat" | grep -qF -- 'odd rounds in declared order and even rounds in exact reverse order'; then
  printf 'FAIL focused-client-context: Fairness alternating order fact missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$focused_fairness_flat" | grep -qF -- 'no CPU pinning by default (`pinning=none`) unless explicit `--server-cpus`/`--client-cpus` are given.'; then
  printf 'FAIL focused-client-context: Fairness default pinning fact missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$focused_fairness_flat" | grep -qF -- 'same-host loopback rows include peer and client CPU together.'; then
  printf 'FAIL focused-client-context: Fairness same-host CPU caveat missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$focused_fairness_flat" | grep -qF -- 'The historical client facade benchmark remains smoke history and is not part of the focused comparison.'; then
  printf 'FAIL focused-client-context: Fairness historical client facade exclusion missing\n' >&2
  fail=1
  group_fail=1
fi
require_reference_focused_fact() {
  if ! printf '%s' "$focused_reference_flat" | grep -qF -- "$2"; then
    printf 'FAIL focused-client-context: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_reference_focused_fact rf-pending-baseline 'The focused client performance harness baseline is prepared but not yet recorded: no reference-instance rows exist yet.'
require_reference_focused_fact rf-bounded-selection 'using the bounded selection of all 13 arms for `bodyless`, `small`, `handshake`, and `backpressure` plus representative arms for `upload`, `streaming`, `duplex`, and `subscription`, with 3 rounds, 2 s warmup, and 5 s measure'
require_reference_focused_fact rf-remeasure 'For the focused client rows, re-measure when the client facade, the LeanIn runtime or pin, the anchors, the peer, or `run-client-perf.sh` changes; a later reference-instance run replaces the pending baseline as the canonical client rows.'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS focused-client-context: intro, Construction, Fairness, and Reference instance focused client prose present\n'
fi

group_fail=0
if guard_focused_client_baseline_rows "$doc"; then
  printf 'FAIL focused-client-baseline: section carries a fabricated baseline row or placeholder\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS focused-client-baseline: section records no reference-instance baseline rows or placeholders\n'
fi

group_fail=0
focused_client_repro_driver_count="$(printf '%s\n' "$repro_section" | grep -cF -- 'nix develop "path:$PWD" -c bash bench/scripts/run-client-perf.sh' || true)"
if [ "${focused_client_repro_driver_count:-0}" -lt 1 ]; then
  printf 'FAIL reproducing-focused-client: run-client-perf driver command in Reproducing appears %s times, expected at least 1\n' "${focused_client_repro_driver_count:-0}" >&2
  fail=1
  group_fail=1
fi
focused_client_repro_dry_count="$(printf '%s\n' "$repro_section" | grep -cF -- '--rounds 1 --warmup-seconds 0 --measure-seconds 0.1 --out bench/results/client-perf-dry' || true)"
if [ "${focused_client_repro_dry_count:-0}" -lt 1 ]; then
  printf 'FAIL reproducing-focused-client: dry-run override command in Reproducing appears %s times, expected at least 1\n' "${focused_client_repro_dry_count:-0}" >&2
  fail=1
  group_fail=1
fi
focused_client_repro_reference_count="$(printf '%s\n' "$repro_section" | grep -cF -- '--out bench/results/client-perf-reference' || true)"
if [ "${focused_client_repro_reference_count:-0}" -lt 1 ]; then
  printf 'FAIL reproducing-focused-client: prepared reference command in Reproducing appears %s times, expected at least 1\n' "${focused_client_repro_reference_count:-0}" >&2
  fail=1
  group_fail=1
fi
focused_client_repro_shape_count="$(printf '%s\n' "$repro_section" | grep -cF -- 'nix develop "path:$PWD" -c bash bench/contracts/client-perf-shape.sh' || true)"
if [ "${focused_client_repro_shape_count:-0}" -ne 1 ]; then
  printf 'FAIL reproducing-focused-client: client-perf-shape command in Reproducing appears %s times, expected exactly 1\n' "${focused_client_repro_shape_count:-0}" >&2
  fail=1
  group_fail=1
fi
focused_client_repro_anchor_count="$(printf '%s\n' "$repro_section" | grep -cF -- 'nix develop "path:$PWD" -c bash bench/contracts/anchor-workloads.sh' || true)"
if [ "${focused_client_repro_anchor_count:-0}" -ne 1 ]; then
  printf 'FAIL reproducing-focused-client: anchor-workloads command in Reproducing appears %s times, expected exactly 1\n' "${focused_client_repro_anchor_count:-0}" >&2
  fail=1
  group_fail=1
fi
if ! printf '%s\n' "$repro_section" | grep -qF -- '- Focused client performance harness (pre-optimization client harness over the declared 13 arms'; then
  printf 'FAIL reproducing-focused-client: focused client harness bullet missing from Reproducing\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS reproducing-focused-client: focused client harness driver, dry-run, prepared reference, shape, and anchor-workloads commands present in Reproducing beside existing commands\n'
fi

# --- Recorded workstation development-loop HTTP/2 inline response fast-path measurement ---
h2fp_heading='## Recorded workstation development-loop HTTP/2 inline response fast-path measurement (LeanIn v0.26.0)'
h2fp_guard_section_process_vocab() {
  local path="$1"
  awk -v h="$h2fp_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path" |
    grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|slice|reconstruction|ownership)\b'
}
h2fp_guard_section_local_path() {
  local path="$1"
  awk -v h="$h2fp_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path" |
    grep -qE '(/home/|/tmp/)'
}
h2fp_guard_missing_ratio_units() {
  local path="$1" section
  section="$(awk -v h="$h2fp_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path")"
  ! {
    printf '%s\n' "$section" | grep -qF -- 'Ir/request = Ir total / 200' &&
      printf '%s\n' "$section" | grep -qF -- 'alloc Ir/request = alloc Ir / 200'
  }
}
h2fp_guard_copied_packages() {
  local path="$1" section bullet
  section="$(awk -v h="$h2fp_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path")"
  bullet="$(awk '/^- HTTP\/2 inline response fast-path measurement \(/ {on=1; print; next} on && /^- / {exit} on' "$path")"
  printf '%s\n%s\n' "$section" "$bullet" |
    grep -qE 'cp -a bench/\.lake/packages/(leanin|sc_tls)'
}
h2fp_guard_bare_before_build() {
  local path="$1" section bullet
  section="$(awk -v h="$h2fp_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path")"
  bullet="$(awk '/^- HTTP\/2 inline response fast-path measurement \(/ {on=1; print; next} on && /^- / {exit} on' "$path")"
  printf '%s\n%s\n' "$section" "$bullet" |
    grep -qE '^[[:space:]]*nix develop "path:\$TREE_BEFORE" -c bash -c '"'"'cd bench && lake build bench-serving'"'"'$'
}

# --- Same-run affirmative controls for the new section detectors ---
h2fp_control_tmp="$(mktemp -d)"
h2fp_control_clean="$h2fp_control_tmp/clean.md"
cp -- "$doc" "$h2fp_control_clean"
awk -v h="$h2fp_heading" '$0 == h {print; print ""; print "planner"; next} {print}' \
  "$h2fp_control_clean" >"$h2fp_control_tmp/dirty-vocab.md"
check_absence_control h2fp-section-process-vocabulary h2fp_guard_section_process_vocab \
  "$h2fp_control_tmp/dirty-vocab.md" "$h2fp_control_clean"
awk -v h="$h2fp_heading" '$0 == h {print; print ""; print "/tmp/example"; next} {print}' \
  "$h2fp_control_clean" >"$h2fp_control_tmp/dirty-path.md"
check_absence_control h2fp-section-local-path h2fp_guard_section_local_path \
  "$h2fp_control_tmp/dirty-path.md" "$h2fp_control_clean"
sed 's#Ir/request = Ir total / 200#Ir/request = placeholder#' \
  "$h2fp_control_clean" >"$h2fp_control_tmp/dirty-ratio.md"
check_absence_control h2fp-section-ratio-units h2fp_guard_missing_ratio_units \
  "$h2fp_control_tmp/dirty-ratio.md" "$h2fp_control_clean"
awk -v h="$h2fp_heading" '$0 == h {print; print ""; print "cp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls \"$TREE_BEFORE/bench/.lake/packages/\""; next} {print}' \
  "$h2fp_control_clean" >"$h2fp_control_tmp/dirty-cp-section.md"
check_absence_control h2fp-scoped-copied-packages-section h2fp_guard_copied_packages \
  "$h2fp_control_tmp/dirty-cp-section.md" "$h2fp_control_clean"
awk '/^- HTTP\/2 inline response fast-path measurement \(/ {print; print "  cp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls \"$TREE_BEFORE/bench/.lake/packages/\""; next} {print}' \
  "$h2fp_control_clean" >"$h2fp_control_tmp/dirty-cp-repro.md"
check_absence_control h2fp-scoped-copied-packages-repro h2fp_guard_copied_packages \
  "$h2fp_control_tmp/dirty-cp-repro.md" "$h2fp_control_clean"
h2fp_dirty_before_build="nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake build bench-serving'"
awk -v h="$h2fp_heading" -v d="$h2fp_dirty_before_build" '$0 == h {print; print ""; print d; next} {print}' \
  "$h2fp_control_clean" >"$h2fp_control_tmp/dirty-build-cwd-section.md"
check_absence_control h2fp-scoped-bare-before-build-section h2fp_guard_bare_before_build \
  "$h2fp_control_tmp/dirty-build-cwd-section.md" "$h2fp_control_clean"
awk -v d="$h2fp_dirty_before_build" '/^- HTTP\/2 inline response fast-path measurement \(/ {print; print "  " d; next} {print}' \
  "$h2fp_control_clean" >"$h2fp_control_tmp/dirty-build-cwd-repro.md"
check_absence_control h2fp-scoped-bare-before-build-repro h2fp_guard_bare_before_build \
  "$h2fp_control_tmp/dirty-build-cwd-repro.md" "$h2fp_control_clean"
rm -rf -- "$h2fp_control_tmp"

group_fail=0
h2fp_heading_count="$(grep -cxF -- "$h2fp_heading" "$doc" || true)"
if [ "${h2fp_heading_count:-0}" -ne 1 ]; then
  printf 'FAIL headings-h2fp: new measurement heading appears %s times, expected exactly 1\n' "${h2fp_heading_count:-0}" >&2
  fail=1
  group_fail=1
fi
h2fp_final_cfbench_line="$(awk -v h='## Final workstation development-loop client facade benchmark and verification (LeanIn v0.26.0)' '$0 == h {print NR; exit}' "$doc")"
h2fp_line="$(awk -v h="$h2fp_heading" '$0 == h {print NR; exit}' "$doc")"
h2fp_repro_line="$(awk -v h='## Reproducing' '$0 == h {print NR; exit}' "$doc")"
if [ -z "$h2fp_final_cfbench_line" ] || [ -z "$h2fp_line" ] || [ -z "$h2fp_repro_line" ]; then
  printf 'FAIL headings-h2fp: required headings missing for line order (final client facade, inline fast-path measurement, Reproducing)\n' >&2
  fail=1
  group_fail=1
elif ! { [ "$h2fp_final_cfbench_line" -lt "$h2fp_line" ] && [ "$h2fp_line" -lt "$h2fp_repro_line" ]; }; then
  printf 'FAIL headings-h2fp: new measurement heading line order invalid (final client facade %s, inline fast-path %s, Reproducing %s)\n' "$h2fp_final_cfbench_line" "$h2fp_line" "$h2fp_repro_line" >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$opening_flat" | grep -qF -- 'A recorded workstation development-loop HTTP/2 inline response fast-path measurement at LeanIn `v0.26.0`'; then
  printf 'FAIL headings-h2fp: intro paragraph mention of the inline fast-path measurement missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$opening_flat" | grep -qF -- '**Recorded workstation development-loop HTTP/2 inline response fast-path measurement (LeanIn v0.26.0)**'; then
  printf 'FAIL headings-h2fp: intro paragraph section pointer missing\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-h2fp: new measurement heading, intro mention, and Reproducing order present\n'
fi

h2fp_section="$(awk -v h="$h2fp_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
h2fp_flat="$(printf '%s\n' "$h2fp_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
h2fp_repro_bullet="$(awk '/^- HTTP\/2 inline response fast-path measurement \(/ {on=1; print; next} on && /^- / {exit} on' "$doc")"
group_fail=0
if [ -z "$h2fp_section" ]; then
  printf 'FAIL h2fp-facts: inline fast-path measurement section is empty or missing\n' >&2
  fail=1
  group_fail=1
fi
require_h2fp_fact() {
  if ! printf '%s' "$h2fp_flat" | grep -qF -- "$2"; then
    printf 'FAIL h2fp-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_h2fp_fact before-commit '9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92'
require_h2fp_fact after-commit 'a4e8d26863c92e55efda3ad1c5e6d0bd1988879f'
require_h2fp_fact leanin-pin '8e75510b78165c89c7d1f1207c4e1de42dc093f8'
require_h2fp_fact leanin-tag 'v0.26.0'
require_h2fp_fact sctls-pin 'bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_h2fp_fact sctls-tag 'v0.7.0'
require_h2fp_fact public-bound '`h2InlineResponseBufferLimit`, 4096 octets'
require_h2fp_fact history-preserved 'All earlier sections above are preserved as history and unchanged.'
require_h2fp_fact host-uname 'uname=Linux 6.18.68'
require_h2fp_fact host-nproc 'nproc=32'
require_h2fp_fact host-cpu 'cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor'
require_h2fp_fact host-governor 'governor=performance'
require_h2fp_fact lean-version 'Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)'
require_h2fp_fact h2load-version 'h2load nghttp2/1.70.0'
require_h2fp_fact valgrind-version 'valgrind-3.27.1'
require_h2fp_fact node-version 'node_version=v24.21.0'
require_h2fp_fact opt-in-arms 'The benchmark arms `h2-inline` and `h2-shared` set `inlineResponsePrefetch := true` in `bench/ServeBench.lean` to measure the opt-in bounded fast path'
require_h2fp_fact opt-in-default-streaming 'default routes (`inlineResponsePrefetch := false`) remain streaming'
require_h2fp_fact opt-in-mailbox-unchanged '`h2-serve`'"'"'s `.mailbox` dispatch is unchanged'
require_h2fp_fact paired-timestamp-w4 '2026-12-19T15:50:01Z'
require_h2fp_fact paired-timestamp-inline '2026-12-19T15:50:14Z'
require_h2fp_fact paired-timestamp-w1 '2026-12-19T15:50:27Z'
require_h2fp_fact callgrind-timestamp-before-shared '2026-12-19T15:50:43Z'
require_h2fp_fact callgrind-timestamp-before-inline '2026-12-19T15:50:58Z'
require_h2fp_fact callgrind-timestamp-after-shared '2026-12-19T15:51:13Z'
require_h2fp_fact callgrind-timestamp-after-inline '2026-12-19T15:51:26Z'
require_h2fp_fact caveat-never-asserted 'values are recorded, never asserted'
require_h2fp_fact caveat-no-pinning 'throughput uses no CPU pinning'
require_h2fp_fact caveat-shared-host 'the host load is shared and recorded per row'
require_h2fp_fact caveat-reference 'canonical figures come from the leased reference gcloud instance'
require_h2fp_fact export-archive 'git archive 9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 | tar -x -C "$TREE_BEFORE"'
require_h2fp_fact materialization-prose 'The dependencies are not copied from the current checkout: each tree materializes them with `lake update` in its own `bench` workspace at the pinned revisions'
require_h2fp_fact preflight-tree 'TREE_PRE="$(mktemp -d)"'
require_h2fp_fact preflight-archive 'git archive 9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92 | tar -x -C "$TREE_PRE"'
require_h2fp_fact preflight-lake-update "(cd \"\$TREE_PRE\" && nix develop \"path:\$TREE_PRE\" -c bash -c 'cd bench && lake update')"
require_h2fp_fact preflight-leanin-revparse 'git -C "$TREE_PRE/bench/.lake/packages/leanin" rev-parse HEAD'
require_h2fp_fact preflight-sctls-revparse 'git -C "$TREE_PRE/bench/.lake/packages/sc_tls" rev-parse HEAD'
require_h2fp_fact lake-update-before "(cd \"\$TREE_BEFORE\" && nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake update')"
require_h2fp_fact lake-update-after "nix develop \"path:\$PWD\" -c bash -c 'cd bench && lake update'"
require_h2fp_fact checkout-before-leanin 'git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 8e75510b78165c89c7d1f1207c4e1de42dc093f8'
require_h2fp_fact checkout-before-sctls 'git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_h2fp_fact checkout-after-leanin 'git -C "$PWD/bench/.lake/packages/leanin" checkout --detach 8e75510b78165c89c7d1f1207c4e1de42dc093f8'
require_h2fp_fact checkout-after-sctls 'git -C "$PWD/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_h2fp_fact verify-before-leanin 'test "$(git -C "$TREE_BEFORE/bench/.lake/packages/leanin" rev-parse HEAD)" = 8e75510b78165c89c7d1f1207c4e1de42dc093f8'
require_h2fp_fact verify-before-sctls 'test "$(git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" rev-parse HEAD)" = bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_h2fp_fact verify-after-leanin 'test "$(git -C "$PWD/bench/.lake/packages/leanin" rev-parse HEAD)" = 8e75510b78165c89c7d1f1207c4e1de42dc093f8'
require_h2fp_fact verify-after-sctls 'test "$(git -C "$PWD/bench/.lake/packages/sc_tls" rev-parse HEAD)" = bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_h2fp_fact build-before "(cd \"\$TREE_BEFORE\" && nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake build bench-serving')"
require_h2fp_fact build-after "nix develop \"path:\$PWD\" -c bash -c 'cd bench && lake build bench-serving'"
require_h2fp_fact paired-driver 'bench/scripts/run-paired-h2-serving.sh'
require_h2fp_fact paired-w4-args '--mode h2-shared --workers 4 --clients 4 --h2-streams 8'
require_h2fp_fact paired-w1-args '--mode h2-shared --workers 1 --clients 4 --h2-streams 8'
require_h2fp_fact paired-inline-args '--mode h2-inline --workers 1 --clients 4 --h2-streams 8'
require_h2fp_fact paired-request-args '--requests 4000 --warmup 1000 --rounds 3'
require_h2fp_fact paired-server-a '--server-a "$TREE_BEFORE/bench/.lake/build/bin/bench-serving"'
require_h2fp_fact paired-server-b '--server-b "$PWD/bench/.lake/build/bin/bench-serving"'
require_h2fp_fact paired-git-head-a '--git-head-a 9db65fbeae3cd8ba11a740fe27dfd3ff8bc34f92'
require_h2fp_fact paired-git-head-b '--git-head-b a4e8d26863c92e55efda3ad1c5e6d0bd1988879f'
require_h2fp_fact paired-leanin-a '--leanin-a 8e75510b78165c89c7d1f1207c4e1de42dc093f8'
require_h2fp_fact paired-leanin-b '--leanin-b 8e75510b78165c89c7d1f1207c4e1de42dc093f8'
require_h2fp_fact paired-out-w4 '--out bench/results/paired-h2-serving-h2-shared-w4'
require_h2fp_fact paired-out-w1 '--out bench/results/paired-h2-serving-h2-shared-w1'
require_h2fp_fact paired-out-inline '--out bench/results/paired-h2-serving-h2-inline-w1'
require_h2fp_fact callgrind-driver 'bench/scripts/run-h2-callgrind.sh'
require_h2fp_fact callgrind-arm-shared '--arm h2-shared --workers 1 --requests 200 --path /bench'
require_h2fp_fact callgrind-arm-inline '--arm h2-inline --workers 1 --requests 200 --path /bench'
require_h2fp_fact callgrind-cpus '--server-cpu 2 --client-cpu 3'
require_h2fp_fact callgrind-out-before '--out bench/results/h2-callgrind-before'
require_h2fp_fact callgrind-out-after '--out bench/results/h2-callgrind-after'
require_h2fp_fact callgrind-server-before '--server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build'
require_h2fp_fact callgrind-server-after '--server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build'
require_h2fp_fact raw-row-fields 'Every `h2paired` row records `round`, `arm`, `order`, `url_port`, `mode`, `workers`, `clients`, `streams`, `completed`, `failed`, `errored`, `timeout`, `req_s`, `p50`, `p99`, `wall_s`, `load_before`, `load_after`, `git_head`, `leanin_rev`, and the server binding.'
require_h2fp_fact paired-fresh-server 'each measured run starts one fresh `bench-serving` process per arm per run with FIFO-held stdin'
require_h2fp_fact paired-h2load '`h2load -n 4000 -p h2c -m 8 -c 4` on loopback `127.0.0.1`'
require_h2fp_fact paired-warmup 'one discard 1000-request warmup `h2load` run is made per arm (A then B) before round 1'
require_h2fp_fact paired-alternation 'one session alternates A then B per round for 3 rounds'
require_h2fp_fact paired-no-pinning 'no CPU pinning is used'
require_h2fp_fact paired-loadavg 'the first field of `/proc/loadavg`, read before and after every measured run and recorded per row'
require_h2fp_fact paired-wall-construction '`wall_s` is the elapsed seconds across the `h2load` process invocation measured with `date +%s%N`'
require_h2fp_fact paired-raw-path-w4 'bench/results/paired-h2-serving-h2-shared-w4'
require_h2fp_fact paired-raw-path-w1 'bench/results/paired-h2-serving-h2-shared-w1'
require_h2fp_fact paired-raw-path-inline 'bench/results/paired-h2-serving-h2-inline-w1'
require_h2fp_fact median-header '| Arm | Before median req/s (min-max) | After median req/s (min-max) | Median delta | req/s unit and construction |'
require_h2fp_fact median-row-arm-w4 '| `h2-shared --workers 4` |'
require_h2fp_fact median-row-arm-inline '| `h2-inline --workers 1` |'
require_h2fp_fact median-row-arm-w1 '| `h2-shared --workers 1` |'
require_h2fp_fact median-unit-construction 'req/s = h2load printed `req_s` field; arm headline = median of the 3 raw rounds with min-max; delta = (after median - before median) / before median * 100%'
require_h2fp_fact noisy-w4 'All three runs record arm B above arm A in all three rounds'
require_h2fp_fact no-causal 'No causal attribution beyond the recorded paired numbers is claimed.'
require_h2fp_fact callgrind-disjoint 'taskset -c 2` for the server and `taskset -c 3` for the client (disjoint CPUs)'
require_h2fp_fact callgrind-valgrind 'valgrind --tool=callgrind --instr-atstart=no'
require_h2fp_fact callgrind-control-window '`callgrind_control -i on <pid>` before `GO` and off with `callgrind_control -i off <pid>` after `DONE` is validated while the connection is still open'
require_h2fp_fact callgrind-requests '200 sequential keep-alive `GET /bench` requests over that one connection'
require_h2fp_fact callgrind-excluded 'connection setup and shutdown are excluded'
require_h2fp_fact callgrind-profile-before-shared 'bench/results/h2-callgrind-before/callgrind.h2-shared.out'
require_h2fp_fact callgrind-profile-before-inline 'bench/results/h2-callgrind-before/callgrind.h2-inline.out'
require_h2fp_fact callgrind-profile-after-shared 'bench/results/h2-callgrind-after/callgrind.h2-shared.out'
require_h2fp_fact callgrind-profile-after-inline 'bench/results/h2-callgrind-after/callgrind.h2-inline.out'
require_h2fp_fact cg-meta-pinning 'cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)'
require_h2fp_fact cg-meta-requests 'cg-meta requests=200'
require_h2fp_fact cg-meta-path 'cg-meta path=/bench'
require_h2fp_fact cg-meta-server-cpu 'cg-meta server_cpu=2'
require_h2fp_fact cg-meta-client-cpu 'cg-meta client_cpu=3'
require_h2fp_fact cg-meta-instrumentation 'cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)'
require_h2fp_fact cg-meta-caveat 'cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted'
require_h2fp_fact summary-header '| arm | side | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | Ir/req unit and construction | alloc Ir/req unit and construction |'
require_h2fp_fact summary-ratio-cell '| Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |'
require_h2fp_fact summary-row-shared-before '| `h2-shared` | before |'
require_h2fp_fact summary-row-shared-after '| `h2-shared` | after |'
require_h2fp_fact summary-row-inline-before '| `h2-inline` | before |'
require_h2fp_fact summary-row-inline-after '| `h2-inline` | after |'
require_h2fp_fact category-header '| arm | side | http Ir | runtime Ir | alloc Ir | system Ir | other Ir |'
require_h2fp_fact ratio-prose '`Ir/req` is instructions per request: total `Ir` divided by `requests`, and `alloc Ir/req` is allocation instructions per request: allocation `Ir` divided by `requests`.'
require_h2fp_fact ratio-row-prose 'every row'\''s `Ir/req` is its `Ir total / 200` and its `alloc Ir/req` is its `alloc Ir / 200`'
require_h2fp_fact delta-prose 'Each percentage is the change relative to the before value, `(after - before) / before * 100%`, rounded to two decimal places.'
require_h2fp_fact delta-observed 'Observed deltas (after minus before):'
require_h2fp_fact limits-shared-host 'Limits and cadence: throughput rows are workstation development-loop baselines on a shared host'
require_h2fp_fact limits-loopback 'loopback `127.0.0.1` traffic only'
require_h2fp_fact limits-body 'fixed 200-byte `bench-serving` response body'
require_h2fp_fact limits-never-asserted 'Values are recorded and never asserted.'
require_h2fp_fact cadence-statement 'Re-measure this section whenever the inline HTTP/2 response delivery path, the LeanIn pin, or `bench-serving` changes; a later run on the leased reference gcloud instance replaces these workstation development-loop baselines as the canonical figures.'
require_h2fp_fact fastpath-flow-control 'The fast path preserves core HTTP/2 flow control: under a zero or insufficient peer send window, an eligible opted-in response remains on the bounded fast path with its body of at most `4096` octets buffered in the core response body and `DATA` withheld until `WINDOW_UPDATE`; source-side gated or backpressured sources and ineligible shapes remain streaming under default routes, and no send window is bypassed.'
h2fp_require_prebuild() {
  local name="$1" text="$2" needle="$3" build_line needle_line
  build_line="$(printf '%s\n' "$text" | awk '/lake build bench-serving/ {print NR; exit}')"
  needle_line="$(printf '%s\n' "$text" | awk -v n="$needle" 'index($0, n) {print NR; exit}')"
  if [ -z "$build_line" ] || [ -z "$needle_line" ] || [ "$needle_line" -ge "$build_line" ]; then
    printf 'FAIL h2fp-materialization: %s not present before lake build bench-serving\n' "$name" >&2
    fail=1
    group_fail=1
  fi
}
h2fp_require_prebuild preflight-tree "$h2fp_section" 'TREE_PRE="$(mktemp -d)"'
h2fp_require_prebuild preflight-lake-update "$h2fp_section" "(cd \"\$TREE_PRE\" && nix develop \"path:\$TREE_PRE\" -c bash -c 'cd bench && lake update')"
h2fp_require_prebuild lake-update-before "$h2fp_section" "(cd \"\$TREE_BEFORE\" && nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake update')"
h2fp_require_prebuild lake-update-after "$h2fp_section" "nix develop \"path:\$PWD\" -c bash -c 'cd bench && lake update'"
h2fp_require_prebuild verify-before-leanin "$h2fp_section" 'test "$(git -C "$TREE_BEFORE/bench/.lake/packages/leanin" rev-parse HEAD)" = 8e75510b78165c89c7d1f1207c4e1de42dc093f8'
h2fp_require_prebuild verify-before-sctls "$h2fp_section" 'test "$(git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" rev-parse HEAD)" = bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
h2fp_require_prebuild verify-after-leanin "$h2fp_section" 'test "$(git -C "$PWD/bench/.lake/packages/leanin" rev-parse HEAD)" = 8e75510b78165c89c7d1f1207c4e1de42dc093f8'
h2fp_require_prebuild verify-after-sctls "$h2fp_section" 'test "$(git -C "$PWD/bench/.lake/packages/sc_tls" rev-parse HEAD)" = bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS h2fp-facts: inline fast-path measurement section construction, metadata, commands, table shapes, ratios, limits, and cadence facts present\n'
fi

group_fail=0
h2fp_repro_driver_count="$(printf '%s\n' "$repro_section" | grep -cF -- 'bench/scripts/run-paired-h2-serving.sh' || true)"
if [ "${h2fp_repro_driver_count:-0}" -lt 1 ]; then
  printf 'FAIL reproducing-h2fp: paired HTTP/2 serving driver command in Reproducing appears %s times, expected at least 1\n' "${h2fp_repro_driver_count:-0}" >&2
  fail=1
  group_fail=1
fi
h2fp_repro_callgrind_count="$(printf '%s\n' "$repro_section" | grep -cF -- 'bench/scripts/run-h2-callgrind.sh' || true)"
if [ "${h2fp_repro_callgrind_count:-0}" -lt 1 ]; then
  printf 'FAIL reproducing-h2fp: callgrind driver command in Reproducing appears %s times, expected at least 1\n' "${h2fp_repro_callgrind_count:-0}" >&2
  fail=1
  group_fail=1
fi
h2fp_shape_cmd='nix develop "path:$PWD" -c bash bench/contracts/paired-h2-serving-shape.sh'
h2fp_shape_count="$(printf '%s\n' "$repro_section" | grep -cF -- "$h2fp_shape_cmd" || true)"
if [ "${h2fp_shape_count:-0}" -ne 1 ]; then
  printf 'FAIL reproducing-h2fp: paired-h2-serving-shape command in Reproducing appears %s times, expected exactly 1\n' "${h2fp_shape_count:-0}" >&2
  fail=1
  group_fail=1
fi
h2fp_cg_shape_cmd='nix develop "path:$PWD" -c bash bench/contracts/h2-callgrind-shape.sh'
h2fp_cg_shape_count="$(printf '%s\n' "$repro_section" | grep -cF -- "$h2fp_cg_shape_cmd" || true)"
if [ "${h2fp_cg_shape_count:-0}" -ne 1 ]; then
  printf 'FAIL reproducing-h2fp: h2-callgrind-shape command in Reproducing appears %s times, expected exactly 1\n' "${h2fp_cg_shape_count:-0}" >&2
  fail=1
  group_fail=1
fi
for needle in \
  '--mode h2-carrier-group-pinned-streaming-inline --workers 4 --clients 4 --h2-streams 8' \
  '--mode h2-carrier-group-pinned-streaming-inline --workers 1 --clients 4 --h2-streams 8' \
  '--mode h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --clients 4 --h2-streams 8' \
  '--out bench/results/paired-h2-serving-h2-shared-w4' \
  '--out bench/results/paired-h2-serving-h2-shared-w1' \
  '--out bench/results/paired-h2-serving-h2-inline-w1' \
  '--arm h2-carrier-group-pinned-streaming-inline --workers 1 --requests 200 --path /bench' \
  '--arm h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --requests 200 --path /bench' \
  '--out bench/results/h2-callgrind-before' \
  '--out bench/results/h2-callgrind-after'; do
  if ! printf '%s\n' "$repro_section" | grep -qF -- "$needle"; then
    printf 'FAIL reproducing-h2fp: missing %s in Reproducing\n' "$needle" >&2
    fail=1
    group_fail=1
  fi
done
if ! printf '%s\n' "$repro_section" | grep -qF -- '- HTTP/2 inline response fast-path measurement ('; then
  printf 'FAIL reproducing-h2fp: inline fast-path measurement bullet missing from Reproducing\n' >&2
  fail=1
  group_fail=1
fi
require_h2fp_repro_bullet_fact() {
  if ! printf '%s\n' "$h2fp_repro_bullet" | grep -qF -- "$2"; then
    printf 'FAIL reproducing-h2fp: missing %s in inline fast-path Reproducing bullet\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_h2fp_repro_bullet_fact materialization-prose 'each tree materializes its dependencies with `lake update` in its own `bench` workspace at LeanIn'
require_h2fp_repro_bullet_fact lake-update-before "(cd \"\$TREE_BEFORE\" && nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake update')"
require_h2fp_repro_bullet_fact lake-update-after "nix develop \"path:\$PWD\" -c bash -c 'cd bench && lake update'"
require_h2fp_repro_bullet_fact checkout-before-leanin 'git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 8e75510b78165c89c7d1f1207c4e1de42dc093f8'
require_h2fp_repro_bullet_fact checkout-before-sctls 'git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_h2fp_repro_bullet_fact checkout-after-leanin 'git -C "$PWD/bench/.lake/packages/leanin" checkout --detach 8e75510b78165c89c7d1f1207c4e1de42dc093f8'
require_h2fp_repro_bullet_fact checkout-after-sctls 'git -C "$PWD/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_h2fp_repro_bullet_fact verify-before-leanin 'test "$(git -C "$TREE_BEFORE/bench/.lake/packages/leanin" rev-parse HEAD)" = 8e75510b78165c89c7d1f1207c4e1de42dc093f8'
require_h2fp_repro_bullet_fact verify-before-sctls 'test "$(git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" rev-parse HEAD)" = bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_h2fp_repro_bullet_fact verify-after-leanin 'test "$(git -C "$PWD/bench/.lake/packages/leanin" rev-parse HEAD)" = 8e75510b78165c89c7d1f1207c4e1de42dc093f8'
require_h2fp_repro_bullet_fact verify-after-sctls 'test "$(git -C "$PWD/bench/.lake/packages/sc_tls" rev-parse HEAD)" = bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
require_h2fp_repro_bullet_fact build-before "(cd \"\$TREE_BEFORE\" && nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake build bench-serving')"
h2fp_repro_require_prebuild() {
  local name="$1" needle="$2" build_line needle_line
  build_line="$(printf '%s\n' "$h2fp_repro_bullet" | awk '/lake build bench-serving/ {print NR; exit}')"
  needle_line="$(printf '%s\n' "$h2fp_repro_bullet" | awk -v n="$needle" 'index($0, n) {print NR; exit}')"
  if [ -z "$build_line" ] || [ -z "$needle_line" ] || [ "$needle_line" -ge "$build_line" ]; then
    printf 'FAIL reproducing-h2fp-materialization: %s not present before lake build bench-serving\n' "$name" >&2
    fail=1
    group_fail=1
  fi
}
h2fp_repro_require_prebuild lake-update-before "(cd \"\$TREE_BEFORE\" && nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake update')"
h2fp_repro_require_prebuild lake-update-after "nix develop \"path:\$PWD\" -c bash -c 'cd bench && lake update'"
h2fp_repro_require_prebuild verify-before-leanin 'test "$(git -C "$TREE_BEFORE/bench/.lake/packages/leanin" rev-parse HEAD)" = 8e75510b78165c89c7d1f1207c4e1de42dc093f8'
h2fp_repro_require_prebuild verify-before-sctls 'test "$(git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" rev-parse HEAD)" = bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
h2fp_repro_require_prebuild verify-after-leanin 'test "$(git -C "$PWD/bench/.lake/packages/leanin" rev-parse HEAD)" = 8e75510b78165c89c7d1f1207c4e1de42dc093f8'
h2fp_repro_require_prebuild verify-after-sctls 'test "$(git -C "$PWD/bench/.lake/packages/sc_tls" rev-parse HEAD)" = bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS reproducing-h2fp: paired driver, callgrind driver, and shape commands present in Reproducing\n'
fi

group_fail=0
if h2fp_guard_section_process_vocab "$doc"; then
  printf 'FAIL guards-h2fp: process vocabulary in inline fast-path section\n' >&2
  fail=1
  group_fail=1
fi
if h2fp_guard_section_local_path "$doc"; then
  printf 'FAIL guards-h2fp: machine-local path in inline fast-path section\n' >&2
  fail=1
  group_fail=1
fi
if h2fp_guard_missing_ratio_units "$doc"; then
  printf 'FAIL guards-h2fp: inline fast-path section missing row-local ratio unit and construction cells\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-h2fp: inline fast-path section clean of process vocabulary and local paths with ratio unit cells present\n'
fi

group_fail=0
if h2fp_guard_copied_packages "$doc"; then
  printf 'FAIL guards-h2fp-copy: copied bench/.lake package step in inline fast-path section or Reproducing bullet\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-h2fp-copy: no copied bench/.lake package step in inline fast-path section or Reproducing bullet\n'
fi

group_fail=0
if h2fp_guard_bare_before_build "$doc"; then
  printf 'FAIL guards-h2fp-cwd: before-tree build lacks TREE_BEFORE cwd in inline fast-path section or Reproducing bullet\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-h2fp-cwd: before-tree build uses TREE_BEFORE cwd in inline fast-path section and Reproducing bullet\n'
fi

group_fail=0
if guard_end_forbidden_vocab "$doc"; then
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
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-lh: no forbidden vocabulary, local paths, or escape artifacts\n'
fi

# --- Recorded workstation development-loop HTTP/2 inline connection overhead measurement ---
h2io_heading='## Recorded workstation development-loop HTTP/2 inline connection overhead measurement (LeanIn v0.26.1)'
h2io_rawop_heading='## Recorded workstation development-loop raw-op pin adoption (LeanIn v0.26.1)'
h2io_guard_section_process_vocab() {
  local path="$1"
  awk -v h="$h2io_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path" |
    grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|slice|reconstruction|ownership)\b'
}
h2io_guard_section_local_path() {
  local path="$1"
  awk -v h="$h2io_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path" |
    grep -qE '(/home/|/tmp/)'
}
h2io_guard_missing_ratio_units() {
  local path="$1" section
  section="$(awk -v h="$h2io_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path")"
  [ -z "$section" ] && return 1
  ! {
    printf '%s\n' "$section" | grep -qF -- 'Ir/request = Ir total / 200' &&
      printf '%s\n' "$section" | grep -qF -- 'alloc Ir/request = alloc Ir / 200'
  }
}
h2io_guard_copied_packages() {
  local path="$1" section bullet
  section="$(awk -v h="$h2io_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path")"
  bullet="$(awk '/^- HTTP\/2 inline connection overhead measurement \(/ {on=1; print; next} on && /^- / {exit} on' "$path")"
  printf '%s\n%s\n' "$section" "$bullet" |
    grep -qE 'cp -a bench/\.lake/packages/(leanin|sc_tls)'
}
h2io_guard_bare_before_build() {
  local path="$1" section bullet
  section="$(awk -v h="$h2io_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path")"
  bullet="$(awk '/^- HTTP\/2 inline connection overhead measurement \(/ {on=1; print; next} on && /^- / {exit} on' "$path")"
  printf '%s\n%s\n' "$section" "$bullet" | awk '
    index($0, "nix develop \"path:$TREE_BEFORE\"") > 0 &&
    index($0, "lake build bench-serving bench-h2-stage") > 0 &&
    index($0, "cd \"$TREE_BEFORE\"") == 0 { found = 1 }
    END { exit !found }
  '
}

# --- Same-run affirmative controls for the inline overhead section detectors ---
h2io_control_tmp="$(mktemp -d)"
h2io_control_clean="$h2io_control_tmp/clean.md"
{
  printf '%s\n' "$h2io_heading"
  printf '%s\n' 'Ir/request = Ir total / 200'
  printf '%s\n' 'alloc Ir/request = alloc Ir / 200'
  printf '%s\n' '(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash -c '"'"'cd bench && lake build bench-serving bench-h2-stage'"'"')'
} >"$h2io_control_clean"
cp -- "$h2io_control_clean" "$h2io_control_tmp/dirty-vocab.md"
printf '\nplanner\n' >>"$h2io_control_tmp/dirty-vocab.md"
check_absence_control h2io-section-process-vocabulary h2io_guard_section_process_vocab \
  "$h2io_control_tmp/dirty-vocab.md" "$h2io_control_clean"
cp -- "$h2io_control_clean" "$h2io_control_tmp/dirty-path.md"
printf '\n/tmp/example\n' >>"$h2io_control_tmp/dirty-path.md"
check_absence_control h2io-section-local-path h2io_guard_section_local_path \
  "$h2io_control_tmp/dirty-path.md" "$h2io_control_clean"
sed 's#alloc Ir/request = alloc Ir / 200#alloc Ir/request = placeholder#' \
  "$h2io_control_clean" >"$h2io_control_tmp/dirty-ratio.md"
check_absence_control h2io-section-ratio-units h2io_guard_missing_ratio_units \
  "$h2io_control_tmp/dirty-ratio.md" "$h2io_control_clean"
cp -- "$h2io_control_clean" "$h2io_control_tmp/dirty-cp-section.md"
printf '\ncp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls "$TREE_BEFORE/bench/.lake/packages/"\n' \
  >>"$h2io_control_tmp/dirty-cp-section.md"
check_absence_control h2io-scoped-copied-packages-section h2io_guard_copied_packages \
  "$h2io_control_tmp/dirty-cp-section.md" "$h2io_control_clean"
{
  printf '%s\n' "$h2io_heading"
  printf '%s\n' '- HTTP/2 inline connection overhead measurement (synthetic)'
  printf '%s\n' '  cp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls "$TREE_BEFORE/bench/.lake/packages/"'
} >"$h2io_control_tmp/dirty-cp-repro.md"
check_absence_control h2io-scoped-copied-packages-repro h2io_guard_copied_packages \
  "$h2io_control_tmp/dirty-cp-repro.md" "$h2io_control_clean"
h2io_dirty_before_build="nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake build bench-serving bench-h2-stage'"
cp -- "$h2io_control_clean" "$h2io_control_tmp/dirty-build-cwd-section.md"
printf '\n%s\n' "$h2io_dirty_before_build" >>"$h2io_control_tmp/dirty-build-cwd-section.md"
check_absence_control h2io-scoped-bare-before-build-section h2io_guard_bare_before_build \
  "$h2io_control_tmp/dirty-build-cwd-section.md" "$h2io_control_clean"
{
  printf '%s\n' "$h2io_heading"
  printf '%s\n' '- HTTP/2 inline connection overhead measurement (synthetic)'
  printf '%s\n' "  $h2io_dirty_before_build"
} >"$h2io_control_tmp/dirty-build-cwd-repro.md"
check_absence_control h2io-scoped-bare-before-build-repro h2io_guard_bare_before_build \
  "$h2io_control_tmp/dirty-build-cwd-repro.md" "$h2io_control_clean"
rm -rf -- "$h2io_control_tmp"

group_fail=0
h2io_heading_count="$(grep -cxF -- "$h2io_heading" "$doc" || true)"
if [ "${h2io_heading_count:-0}" -ne 1 ]; then
  printf 'FAIL headings-inline-overhead: new inline overhead heading appears %s times, expected exactly 1\n' "${h2io_heading_count:-0}" >&2
  fail=1
  group_fail=1
fi
h2io_rawop_line="$(awk -v h="$h2io_rawop_heading" '$0 == h {print NR; exit}' "$doc")"
h2io_line="$(awk -v h="$h2io_heading" '$0 == h {print NR; exit}' "$doc")"
h2io_repro_line="$(awk -v h='## Reproducing' '$0 == h {print NR; exit}' "$doc")"
if [ -z "$h2io_rawop_line" ] || [ -z "$h2io_line" ] || [ -z "$h2io_repro_line" ]; then
  printf 'FAIL headings-inline-overhead: required headings missing for line order (raw-op v0.26.1, inline overhead, Reproducing)\n' >&2
  fail=1
  group_fail=1
elif ! { [ "$h2io_rawop_line" -lt "$h2io_line" ] && [ "$h2io_line" -lt "$h2io_repro_line" ]; }; then
  printf 'FAIL headings-inline-overhead: new inline overhead heading line order invalid (raw-op %s, inline overhead %s, Reproducing %s)\n' "$h2io_rawop_line" "$h2io_line" "$h2io_repro_line" >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$opening_flat" | grep -qF -- 'A recorded workstation development-loop HTTP/2 inline connection overhead measurement at LeanIn `v0.26.1`'; then
  printf 'FAIL headings-inline-overhead: intro paragraph mention of the inline connection overhead measurement missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$opening_flat" | grep -qF -- '**Recorded workstation development-loop HTTP/2 inline connection overhead measurement (LeanIn v0.26.1)**'; then
  printf 'FAIL headings-inline-overhead: intro paragraph section pointer missing\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-inline-overhead: new inline overhead heading, intro mention, and Reproducing order present\n'
fi

h2io_section="$(awk -v h="$h2io_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
h2io_flat="$(printf '%s\n' "$h2io_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
h2io_repro_bullet="$(printf '%s\n' "$repro_section" | awk '/^- HTTP\/2 inline connection overhead measurement \(/ {on=1; print; next} on && /^- / {exit} on')"
group_fail=0
if [ -z "$h2io_section" ]; then
  printf 'FAIL inline-overhead-facts: inline connection overhead section is empty or missing\n' >&2
  fail=1
  group_fail=1
fi
require_h2io_fact() {
  if ! printf '%s' "$h2io_flat" | grep -qF -- "$2"; then
    printf 'FAIL inline-overhead-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_h2io_fact before-commit 'a26530314985d48f1e318b790d381ffb8439464a'
require_h2io_fact after-commit '56ed238b1a4249499c2045ac2b566796d2185fd0'
require_h2io_fact after-commits '(commits `075d3ae`, `41e1d61`, and `56ed238`)'
require_h2io_fact harness-commit '2c0363cada3ab8d76b7ae00bdb5b0b0e9b3e1cd5'
require_h2io_fact leanin-tag 'LeanIn `v0.26.1`'
require_h2io_fact leanin-pin '9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
require_h2io_fact sctls-tag '`sc_tls` `v0.8.0`'
require_h2io_fact sctls-pin '766d720d0cc55416b634772b192f807265c2e6c2'
require_h2io_fact docs-after-production 'Documentation edits were made only after the measured production commit'
require_h2io_fact history-preserved 'All earlier sections above are preserved as history and unchanged.'
require_h2io_fact owner-lane-actions 'owner-lane synchronous work performed in step in the compiled connection machine'
require_h2io_fact owner-lane-actions-list '`dispatchHeadIO`, `dispatchBodyIO`, `dispatchTrailersIO`, `publishStreamIO`, inline work consumption, and failure bookkeeping'
require_h2io_fact direct-read-inline "direct-read inline connection loop, where \`.inline\` reads directly through \`PinnedConn.recvWith?\` under the route's clock and read controls with no reader child and no event-channel crossing while \`.mailbox\` keeps its reader child and event channel"
require_h2io_fact lazy-cursor 'lazy inline request-body cursor and copy reductions'
require_h2io_fact lazy-bodyless 'bodyless `initialEndStream` cursor holds no progress ref and reports `.end` directly'
require_h2io_fact lazy-head-index 'the consumption queue advances by a head index without array copies'
require_h2io_fact lazy-buffer-copies 'buffer append/drop avoid copies when the buffer is empty or wholly consumed'
require_h2io_fact stage-counters 'The `H2_STAGE_INSTRUMENT` spawn and channel counters are structural crossing counts.'
require_h2io_fact stage-inline-zero 'Every inline request sample reports `spawns=0` and `channel=0`'
require_h2io_fact stage-mailbox-spawns '`.mailbox` request sample reports `spawns>=1`'
require_h2io_fact retained-blocking-pool "retained response path still sends every response body source through the route's blocking-pool hop"
require_h2io_fact retained-commit-stop 'LeanIn `v0.26.1`'"'"'s foreign `commitStop` stop registration and carrier wake'
require_h2io_fact retained-no-probe 'no public owner-origin await or restart-free handler probe exists at that pin'
require_h2io_fact scope-command 'systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c'
require_h2io_fact scope-cgroup 'mandatory user cgroup scope with `MemoryMax=6G`, `MemorySwapMax=0`, and `CPUQuota=400%`'
require_h2io_fact scope-nproc 'scope reported `nproc=4` and caps total CPU at 4 cores'
require_h2io_fact host-nproc-all '32 CPUs (`nproc_all=32`)'
require_h2io_fact host-cpu 'AMD Ryzen 9 7950X3D 16-Core Processor'
require_h2io_fact host-governor 'governor `performance`'
require_h2io_fact host-uname '`uname=Linux 6.18.68`'
require_h2io_fact host-name 'host `guanyin`'
require_h2io_fact host-cpus-allowed '`cpus_allowed_list=0-31`'
require_h2io_fact host-omp '`OMP_NUM_THREADS=unset`'
require_h2io_fact host-lean-threads '`LEAN_NUM_THREADS=unset`'
require_h2io_fact host-clk '`clk_tck=100`'
require_h2io_fact lean-version 'Lean `4.35.0` commit `eb6cafb7`'
require_h2io_fact h2load-version '`h2load nghttp2/1.70.0`'
require_h2io_fact valgrind-version '`valgrind-3.27.1`'
require_h2io_fact node-version '`node_version=v24.21.0`'
require_h2io_fact loopback 'loopback `127.0.0.1`'
require_h2io_fact fixed-body 'fixed 200-byte `bench-serving` response body'
require_h2io_fact caveat-workstation 'workstation development-loop baselines'
require_h2io_fact caveat-values 'values are recorded, never asserted'
require_h2io_fact caveat-shared-load 'host load is shared and recorded per row'
require_h2io_fact caveat-reference 'canonical figures come from the leased reference gcloud instance'
require_h2io_fact values-never-asserted 'Values are recorded and never asserted.'
require_h2io_fact retained-limitations 'Retained limitations: awaited handler, blocking-pool response prefetch, and LeanIn internal `sendAsync`/`recvWith?` stop settlements still go through LeanIn v0.26.1 pinned route awaits (foreign `commitStop`)'
require_h2io_fact cadence 'Cadence: re-measure this section whenever the inline HTTP/2 connection/delivery path, the LeanIn pin, or `bench-serving` changes; a later run on the leased reference gcloud instance replaces these workstation development-loop baselines as the canonical figures.'
require_h2io_fact no-causal 'no causal throughput claim beyond the deterministic callgrind/topology/row observations is made'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS inline-overhead-facts: inline overhead section construction, host, code-state, limits, and cadence facts present\n'
fi

group_fail=0
require_h2io_section_line() {
  if ! printf '%s\n' "$h2io_section" | grep -qF -- "$2"; then
    printf 'FAIL inline-overhead-commands: missing %s in inline overhead section\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_h2io_section_line tree-temp 'TREE_BEFORE="$(mktemp -d)"'
require_h2io_section_line archive 'git archive a26530314985d48f1e318b790d381ffb8439464a | tar -x -C "$TREE_BEFORE"'
require_h2io_section_line lake-update-before "(cd \"\$TREE_BEFORE\" && nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake update')"
require_h2io_section_line lake-update-after "nix develop \"path:\$PWD\" -c bash -c 'cd bench && lake update'"
require_h2io_section_line checkout-before-leanin 'git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
require_h2io_section_line checkout-before-sctls 'git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach 766d720d0cc55416b634772b192f807265c2e6c2'
require_h2io_section_line checkout-after-leanin 'git -C "$PWD/bench/.lake/packages/leanin" checkout --detach 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
require_h2io_section_line checkout-after-sctls 'git -C "$PWD/bench/.lake/packages/sc_tls" checkout --detach 766d720d0cc55416b634772b192f807265c2e6c2'
require_h2io_section_line verify-before-leanin 'test "$(git -C "$TREE_BEFORE/bench/.lake/packages/leanin" rev-parse HEAD)" = 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
require_h2io_section_line verify-before-sctls 'test "$(git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" rev-parse HEAD)" = 766d720d0cc55416b634772b192f807265c2e6c2'
require_h2io_section_line verify-after-leanin 'test "$(git -C "$PWD/bench/.lake/packages/leanin" rev-parse HEAD)" = 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
require_h2io_section_line verify-after-sctls 'test "$(git -C "$PWD/bench/.lake/packages/sc_tls" rev-parse HEAD)" = 766d720d0cc55416b634772b192f807265c2e6c2'
require_h2io_section_line build-before "(cd \"\$TREE_BEFORE\" && nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake build bench-serving bench-h2-stage')"
require_h2io_section_line build-after "nix develop \"path:\$PWD\" -c bash -c 'cd bench && lake build bench-serving bench-h2-stage'"
require_h2io_section_line callgrind-driver 'bench/scripts/run-h2-callgrind.sh'
require_h2io_section_line callgrind-arm-shared '--arm h2-shared --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3'
require_h2io_section_line callgrind-arm-inline '--arm h2-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3'
require_h2io_section_line callgrind-out-before '--out bench/results/h2c-callgrind-before'
require_h2io_section_line callgrind-out-after '--out bench/results/h2c-callgrind-after'
require_h2io_section_line callgrind-server-before '--server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build'
require_h2io_section_line callgrind-server-after '--server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build'
require_h2io_section_line stage-driver 'bench/scripts/run-stage-decomposition.sh'
require_h2io_section_line stage-mode-inline '--mode h2-inline --workers 1 --requests 400 --passes 1 --sample-rate 1'
require_h2io_section_line stage-mode-shared '--mode h2-shared --workers 1 --requests 400 --passes 1 --sample-rate 1'
require_h2io_section_line stage-mode-serve '--mode h2-serve --workers 1 --requests 400 --passes 1 --sample-rate 1'
require_h2io_section_line stage-out-before '--out bench/results/h2c-stage-before'
require_h2io_section_line stage-out-after '--out bench/results/h2c-stage-after'
require_h2io_section_line stage-git-before '--git-head a26530314985d48f1e318b790d381ffb8439464a'
require_h2io_section_line stage-git-after '--git-head 56ed238b1a4249499c2045ac2b566796d2185fd0'
require_h2io_section_line scaling-driver 'bench/scripts/run-shared-scaling.sh'
require_h2io_section_line scaling-arms '--arms h2-shared-1,h2-shared-2,h2-shared-4,h2-shared-8'
require_h2io_section_line scaling-window '--rounds 3 --warmup-seconds 2 --measure-seconds 5 --clients 4 --h2-streams 8'
require_h2io_section_line scaling-server-a '--server-a "$TREE_BEFORE/bench/.lake/build/bin/bench-serving"'
require_h2io_section_line scaling-server-b '--server-b "$PWD/bench/.lake/build/bin/bench-serving"'
require_h2io_section_line scaling-git-a '--git-head-a a26530314985d48f1e318b790d381ffb8439464a'
require_h2io_section_line scaling-git-b '--git-head-b 56ed238b1a4249499c2045ac2b566796d2185fd0'
require_h2io_section_line scaling-leanin-a '--leanin-a 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
require_h2io_section_line scaling-leanin-b '--leanin-b 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
require_h2io_section_line scaling-out '--out bench/results/h2c-shared-scaling-paired'
require_h2io_section_line shape-inline-overhead 'nix develop "path:$PWD" -c bash bench/contracts/h2-inline-overhead.sh'
require_h2io_section_line shape-shared-scaling 'nix develop "path:$PWD" -c bash bench/contracts/shared-scaling-shape.sh'
require_h2io_section_line shape-h2-callgrind 'nix develop "path:$PWD" -c bash bench/contracts/h2-callgrind-shape.sh'
require_h2io_section_line shape-performance-doc 'nix develop "path:$PWD" -c bash bench/contracts/performance-doc-shape.sh'
require_h2io_section_line raw-callgrind-before-shared 'bench/results/h2c-callgrind-before/callgrind.h2-shared.out'
require_h2io_section_line raw-callgrind-before-inline 'bench/results/h2c-callgrind-before/callgrind.h2-inline.out'
require_h2io_section_line raw-callgrind-after-shared 'bench/results/h2c-callgrind-after/callgrind.h2-shared.out'
require_h2io_section_line raw-callgrind-after-inline 'bench/results/h2c-callgrind-after/callgrind.h2-inline.out'
require_h2io_section_line raw-stage-before 'bench/results/h2c-stage-before/h2-{inline,shared,serve}-pass1.{dump,h2load,analysis.txt,server.txt}'
require_h2io_section_line raw-stage-after 'bench/results/h2c-stage-after/h2-{inline,shared,serve}-pass1.{dump,h2load,analysis.txt,server.txt}'
require_h2io_section_line raw-scaling-files 'bench/results/h2c-shared-scaling-paired/h2-shared-{1,2,4,8}-{A,B}-r{1,2,3}.txt'
require_h2io_section_line raw-scaling-metadata 'bench/results/h2c-shared-scaling-paired/metadata.txt'
h2io_require_prebuild() {
  local name="$1" text="$2" needle="$3" build_line needle_line
  build_line="$(printf '%s\n' "$text" | awk -v n="(cd \"\$TREE_BEFORE\" && nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake build bench-serving bench-h2-stage')" 'index($0, n) {print NR; exit}')"
  needle_line="$(printf '%s\n' "$text" | awk -v n="$needle" 'index($0, n) {print NR; exit}')"
  if [ -z "$build_line" ] || [ -z "$needle_line" ] || [ "$needle_line" -ge "$build_line" ]; then
    printf 'FAIL inline-overhead-commands: %s not present before lake build bench-serving bench-h2-stage in section\n' "$name" >&2
    fail=1
    group_fail=1
  fi
}
h2io_require_prebuild tree-temp "$h2io_section" 'TREE_BEFORE="$(mktemp -d)"'
h2io_require_prebuild archive "$h2io_section" 'git archive a26530314985d48f1e318b790d381ffb8439464a | tar -x -C "$TREE_BEFORE"'
h2io_require_prebuild lake-update-before "$h2io_section" "(cd \"\$TREE_BEFORE\" && nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake update')"
h2io_require_prebuild lake-update-after "$h2io_section" "nix develop \"path:\$PWD\" -c bash -c 'cd bench && lake update'"
h2io_require_prebuild checkout-before-leanin "$h2io_section" 'git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
h2io_require_prebuild checkout-before-sctls "$h2io_section" 'git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach 766d720d0cc55416b634772b192f807265c2e6c2'
h2io_require_prebuild checkout-after-leanin "$h2io_section" 'git -C "$PWD/bench/.lake/packages/leanin" checkout --detach 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
h2io_require_prebuild checkout-after-sctls "$h2io_section" 'git -C "$PWD/bench/.lake/packages/sc_tls" checkout --detach 766d720d0cc55416b634772b192f807265c2e6c2'
h2io_require_prebuild verify-before-leanin "$h2io_section" 'test "$(git -C "$TREE_BEFORE/bench/.lake/packages/leanin" rev-parse HEAD)" = 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
h2io_require_prebuild verify-before-sctls "$h2io_section" 'test "$(git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" rev-parse HEAD)" = 766d720d0cc55416b634772b192f807265c2e6c2'
h2io_require_prebuild verify-after-leanin "$h2io_section" 'test "$(git -C "$PWD/bench/.lake/packages/leanin" rev-parse HEAD)" = 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
h2io_require_prebuild verify-after-sctls "$h2io_section" 'test "$(git -C "$PWD/bench/.lake/packages/sc_tls" rev-parse HEAD)" = 766d720d0cc55416b634772b192f807265c2e6c2'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS inline-overhead-commands: inline overhead section commands, materialization order, shape commands, and raw paths present\n'
fi

group_fail=0
if ! printf '%s\n' "$repro_section" | grep -qF -- '- HTTP/2 inline connection overhead measurement ('; then
  printf 'FAIL reproducing-inline-overhead: inline overhead measurement bullet missing from Reproducing\n' >&2
  fail=1
  group_fail=1
fi
h2io_repro_new_line="$(printf '%s\n' "$repro_section" | grep -nF -- '- HTTP/2 inline connection overhead measurement (' | head -n 1 | cut -d: -f1)"
h2io_repro_prev_line="$(printf '%s\n' "$repro_section" | grep -nF -- 'nix develop "path:$PWD" -c bash bench/contracts/performance-doc-shape.sh' | head -n 1 | cut -d: -f1)"
if [ -z "$h2io_repro_new_line" ] || [ -z "$h2io_repro_prev_line" ] || [ "$h2io_repro_new_line" -le "$h2io_repro_prev_line" ]; then
  printf 'FAIL reproducing-inline-overhead: new bullet is not appended after the existing Reproducing body\n' >&2
  fail=1
  group_fail=1
fi
require_h2io_repro_bullet_fact() {
  if ! printf '%s\n' "$h2io_repro_bullet" | grep -qF -- "$2"; then
    printf 'FAIL reproducing-inline-overhead: missing %s in inline overhead Reproducing bullet\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_h2io_repro_bullet_fact tree-temp 'TREE_BEFORE="$(mktemp -d)"'
require_h2io_repro_bullet_fact archive 'git archive a26530314985d48f1e318b790d381ffb8439464a | tar -x -C "$TREE_BEFORE"'
require_h2io_repro_bullet_fact lake-update-before "(cd \"\$TREE_BEFORE\" && nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake update')"
require_h2io_repro_bullet_fact lake-update-after "nix develop \"path:\$PWD\" -c bash -c 'cd bench && lake update'"
require_h2io_repro_bullet_fact checkout-before-leanin 'git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
require_h2io_repro_bullet_fact checkout-before-sctls 'git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach 766d720d0cc55416b634772b192f807265c2e6c2'
require_h2io_repro_bullet_fact checkout-after-leanin 'git -C "$PWD/bench/.lake/packages/leanin" checkout --detach 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
require_h2io_repro_bullet_fact checkout-after-sctls 'git -C "$PWD/bench/.lake/packages/sc_tls" checkout --detach 766d720d0cc55416b634772b192f807265c2e6c2'
require_h2io_repro_bullet_fact build-before "(cd \"\$TREE_BEFORE\" && nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake build bench-serving bench-h2-stage')"
require_h2io_repro_bullet_fact build-after "nix develop \"path:\$PWD\" -c bash -c 'cd bench && lake build bench-serving bench-h2-stage'"
require_h2io_repro_bullet_fact callgrind-driver 'bench/scripts/run-h2-callgrind.sh'
require_h2io_repro_bullet_fact callgrind-arm-shared '--arm h2-carrier-group-pinned-streaming-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3'
require_h2io_repro_bullet_fact callgrind-arm-inline '--arm h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3'
require_h2io_repro_bullet_fact callgrind-out-before '--out bench/results/h2c-callgrind-before'
require_h2io_repro_bullet_fact callgrind-out-after '--out bench/results/h2c-callgrind-after'
require_h2io_repro_bullet_fact callgrind-server-before '--server-bin "$TREE_BEFORE/bench/.lake/build/bin/bench-serving" --no-build'
require_h2io_repro_bullet_fact callgrind-server-after '--server-bin "$PWD/bench/.lake/build/bin/bench-serving" --no-build'
require_h2io_repro_bullet_fact stage-driver 'bench/scripts/run-stage-decomposition.sh'
require_h2io_repro_bullet_fact stage-mode-inline '--mode h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --requests 400 --passes 1 --sample-rate 1'
require_h2io_repro_bullet_fact stage-mode-shared '--mode h2-carrier-group-pinned-streaming-inline --workers 1 --requests 400 --passes 1 --sample-rate 1'
require_h2io_repro_bullet_fact stage-mode-serve '--mode h2-carrier-group-pinned-streaming --workers 1 --requests 400 --passes 1 --sample-rate 1'
require_h2io_repro_bullet_fact stage-out-before '--out bench/results/h2c-stage-before'
require_h2io_repro_bullet_fact stage-out-after '--out bench/results/h2c-stage-after'
require_h2io_repro_bullet_fact stage-git-before '--git-head a26530314985d48f1e318b790d381ffb8439464a'
require_h2io_repro_bullet_fact stage-git-after '--git-head 56ed238b1a4249499c2045ac2b566796d2185fd0'
require_h2io_repro_bullet_fact scaling-driver 'bench/scripts/run-shared-scaling.sh'
require_h2io_repro_bullet_fact scaling-arms '--arms h2-carrier-group-pinned-streaming-inline-1,h2-carrier-group-pinned-streaming-inline-2,h2-carrier-group-pinned-streaming-inline-4,h2-carrier-group-pinned-streaming-inline-8'
require_h2io_repro_bullet_fact scaling-window '--rounds 3 --warmup-seconds 2 --measure-seconds 5 --clients 4 --h2-streams 8'
require_h2io_repro_bullet_fact scaling-server-a '--server-a "$TREE_BEFORE/bench/.lake/build/bin/bench-serving"'
require_h2io_repro_bullet_fact scaling-server-b '--server-b "$PWD/bench/.lake/build/bin/bench-serving"'
require_h2io_repro_bullet_fact scaling-git-a '--git-head-a a26530314985d48f1e318b790d381ffb8439464a'
require_h2io_repro_bullet_fact scaling-git-b '--git-head-b 56ed238b1a4249499c2045ac2b566796d2185fd0'
require_h2io_repro_bullet_fact scaling-leanin-a '--leanin-a 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
require_h2io_repro_bullet_fact scaling-leanin-b '--leanin-b 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
require_h2io_repro_bullet_fact scaling-out '--out bench/results/h2c-shared-scaling-paired'
require_h2io_repro_bullet_fact shape-inline-overhead 'nix develop "path:$PWD" -c bash bench/contracts/h2-inline-overhead.sh'
h2io_repro_require_prebuild() {
  local name="$1" needle="$2" build_line needle_line
  build_line="$(printf '%s\n' "$h2io_repro_bullet" | awk -v n="(cd \"\$TREE_BEFORE\" && nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake build bench-serving bench-h2-stage')" 'index($0, n) {print NR; exit}')"
  needle_line="$(printf '%s\n' "$h2io_repro_bullet" | awk -v n="$needle" 'index($0, n) {print NR; exit}')"
  if [ -z "$build_line" ] || [ -z "$needle_line" ] || [ "$needle_line" -ge "$build_line" ]; then
    printf 'FAIL reproducing-inline-overhead: %s not present before lake build bench-serving bench-h2-stage in bullet\n' "$name" >&2
    fail=1
    group_fail=1
  fi
}
h2io_repro_require_prebuild tree-temp 'TREE_BEFORE="$(mktemp -d)"'
h2io_repro_require_prebuild archive 'git archive a26530314985d48f1e318b790d381ffb8439464a | tar -x -C "$TREE_BEFORE"'
h2io_repro_require_prebuild lake-update-before "(cd \"\$TREE_BEFORE\" && nix develop \"path:\$TREE_BEFORE\" -c bash -c 'cd bench && lake update')"
h2io_repro_require_prebuild lake-update-after "nix develop \"path:\$PWD\" -c bash -c 'cd bench && lake update'"
h2io_repro_require_prebuild checkout-before-leanin 'git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
h2io_repro_require_prebuild checkout-before-sctls 'git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach 766d720d0cc55416b634772b192f807265c2e6c2'
h2io_repro_require_prebuild checkout-after-leanin 'git -C "$PWD/bench/.lake/packages/leanin" checkout --detach 9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87'
h2io_repro_require_prebuild checkout-after-sctls 'git -C "$PWD/bench/.lake/packages/sc_tls" checkout --detach 766d720d0cc55416b634772b192f807265c2e6c2'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS reproducing-inline-overhead: inline overhead materialization, commands, and shape command appended in Reproducing\n'
fi

group_fail=0
h2io_summary_table="$(printf '%s\n' "$h2io_section" | awk '/^\| Arm \| Side \| Ir total \|/ {on=1} on {print} on && /^$/ {exit}')"
if [ -z "$h2io_summary_table" ]; then
  printf 'FAIL inline-overhead-tables: callgrind summary table missing\n' >&2
  fail=1
  group_fail=1
else
  if ! printf '%s\n' "$h2io_summary_table" | grep -qF -- '| Arm | Side | Ir total | Ir/req | Alloc calls | Alloc Ir | Alloc Ir/req | Ir/req unit and construction | alloc Ir/req unit and construction |'; then
    printf 'FAIL inline-overhead-tables: callgrind summary table header or unit cells missing\n' >&2
    fail=1
    group_fail=1
  fi
  if ! printf '%s\n' "$h2io_summary_table" | grep -qF -- '| --- | --- | --- | --- | --- | --- | --- | --- | --- |'; then
    printf 'FAIL inline-overhead-tables: callgrind summary table delimiter missing\n' >&2
    fail=1
    group_fail=1
  fi
  for label in \
    '| `h2-shared` | before |' \
    '| `h2-shared` | after |' \
    '| `h2-inline` | before |' \
    '| `h2-inline` | after |'; do
    h2io_row="$(printf '%s\n' "$h2io_summary_table" | grep -F -- "$label" | head -n 1)"
    if [ -z "$h2io_row" ]; then
      printf 'FAIL inline-overhead-tables: summary row missing %s\n' "$label" >&2
      fail=1
      group_fail=1
    elif ! printf '%s' "$h2io_row" | grep -qF -- '| Ir/request = Ir total / 200 | alloc Ir/request = alloc Ir / 200 |'; then
      printf 'FAIL inline-overhead-tables: summary row missing row-local ratio unit cells for %s\n' "$label" >&2
      fail=1
      group_fail=1
    fi
  done
fi
if ! printf '%s' "$h2io_flat" | grep -qF -- '`Ir/req` is instructions per request: total `Ir` divided by `requests`, and `alloc Ir/req` is allocation instructions per request: allocation `Ir` divided by `requests`.'; then
  printf 'FAIL inline-overhead-tables: ratio prose definition missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$h2io_flat" | grep -qF -- 'every row'"'"'s `Ir/req` is its `Ir total / 200` and its `alloc Ir/req` is its `alloc Ir / 200`'; then
  printf 'FAIL inline-overhead-tables: row-local ratio prose relation missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$h2io_flat" | grep -qF -- '`(after - before) / before * 100%`, rounded to two decimal places'; then
  printf 'FAIL inline-overhead-tables: delta construction prose missing\n' >&2
  fail=1
  group_fail=1
fi

h2io_category_table="$(printf '%s\n' "$h2io_section" | awk '/^\| Arm \| Side \| http Ir \(share\) \|/ {on=1} on {print} on && /^$/ {exit}')"
if [ -z "$h2io_category_table" ]; then
  printf 'FAIL inline-overhead-tables: category table missing\n' >&2
  fail=1
  group_fail=1
else
  if ! printf '%s\n' "$h2io_category_table" | grep -qF -- '| Arm | Side | http Ir (share) | runtime Ir (share) | alloc Ir (share) | system Ir (share) | other Ir (share) | Unit and construction |'; then
    printf 'FAIL inline-overhead-tables: category table header missing\n' >&2
    fail=1
    group_fail=1
  fi
  if ! printf '%s\n' "$h2io_category_table" | grep -qF -- '| category Ir and share = category Ir / total Ir of the same run |'; then
    printf 'FAIL inline-overhead-tables: category table unit cell missing\n' >&2
    fail=1
    group_fail=1
  fi
fi

h2io_symbol_table="$(printf '%s\n' "$h2io_section" | awk '/^\| Symbol \| Before calls \|/ {on=1} on {print} on && /^$/ {exit}')"
if [ -z "$h2io_symbol_table" ]; then
  printf 'FAIL inline-overhead-tables: deterministic symbol table missing\n' >&2
  fail=1
  group_fail=1
else
  if ! printf '%s\n' "$h2io_symbol_table" | grep -qF -- '| Symbol | Before calls | After calls | Before self Ir | After self Ir | Unit and construction |'; then
    printf 'FAIL inline-overhead-tables: deterministic symbol table header missing\n' >&2
    fail=1
    group_fail=1
  fi
  if ! printf '%s\n' "$h2io_symbol_table" | grep -qF -- '| call records targeting the symbol; self Ir of the same symbol |'; then
    printf 'FAIL inline-overhead-tables: deterministic symbol table unit cell missing\n' >&2
    fail=1
    group_fail=1
  fi
  for label in \
    '| `Executor.onStopItem` (all variants) |' \
    '| `Executor.commitStopItemCore` (all variants) |' \
    '| `PinnedConn.pinnedAwaitOp` (all variants) |' \
    '| `Executor.removeStopHook` (all variants) |' \
    '| `PinnedConn.sendAsyncCore` |' \
    '| `PinnedConn.recvWith?` |'; do
    if ! printf '%s\n' "$h2io_symbol_table" | grep -qF -- "$label"; then
      printf 'FAIL inline-overhead-tables: deterministic symbol row missing %s\n' "$label" >&2
      fail=1
      group_fail=1
    fi
  done
fi

h2io_stage_table="$(printf '%s\n' "$h2io_section" | awk '/^\| Mode \| Stage \| Before p50 \(us\) \|/ {on=1} on {print} on && /^$/ {exit}')"
if [ -z "$h2io_stage_table" ]; then
  printf 'FAIL inline-overhead-tables: stage p50 table missing\n' >&2
  fail=1
  group_fail=1
else
  if ! printf '%s\n' "$h2io_stage_table" | grep -qF -- '| Mode | Stage | Before p50 (us) | After p50 (us) | Unit and construction |'; then
    printf 'FAIL inline-overhead-tables: stage p50 table header missing\n' >&2
    fail=1
    group_fail=1
  fi
  if ! printf '%s\n' "$h2io_stage_table" | grep -qF -- '| p50 in microseconds (us) from the stage record timestamps |'; then
    printf 'FAIL inline-overhead-tables: stage p50 table unit cell missing\n' >&2
    fail=1
    group_fail=1
  fi
  h2io_stage_rows=0
  while IFS= read -r label; do
    [ -z "$label" ] && continue
    h2io_stage_rows=$((h2io_stage_rows + 1))
    if ! printf '%s\n' "$h2io_stage_table" | grep -qF -- "$label"; then
      printf 'FAIL inline-overhead-tables: stage p50 row missing %s\n' "$label" >&2
      fail=1
      group_fail=1
    fi
  done <<'EOF'
| `h2-inline` | route-span |
| `h2-inline` | response-encode->write-complete |
| `h2-inline` | read->decode |
| `h2-inline` | stream-open->handler-start |
| `h2-inline` | handler-start->done |
| `h2-inline` | handler-done->response-encode |
| `h2-inline` | decode->stream-open |
| `h2-inline` | connection-setup |
| `h2-shared` | route-span |
| `h2-shared` | response-encode->write-complete |
| `h2-shared` | read->decode |
| `h2-shared` | stream-open->handler-start |
| `h2-shared` | handler-start->done |
| `h2-shared` | handler-done->response-encode |
| `h2-shared` | decode->stream-open |
| `h2-shared` | connection-setup |
| `h2-serve` (mailbox control) | route-span |
| `h2-serve` (mailbox control) | response-encode->write-complete |
| `h2-serve` (mailbox control) | read->decode |
| `h2-serve` (mailbox control) | stream-open->handler-start |
| `h2-serve` (mailbox control) | handler-start->done |
| `h2-serve` (mailbox control) | handler-done->response-encode |
| `h2-serve` (mailbox control) | decode->stream-open |
| `h2-serve` (mailbox control) | connection-setup |
EOF
  if [ "$h2io_stage_rows" -ne 24 ]; then
    printf 'FAIL inline-overhead-tables: stage p50 row shape invalid\n' >&2
    fail=1
    group_fail=1
  fi
fi

h2io_crossings_table="$(printf '%s\n' "$h2io_section" | awk '/^\| Mode \| Counter \| Before mean \|/ {on=1} on {print} on && /^$/ {exit}')"
if [ -z "$h2io_crossings_table" ]; then
  printf 'FAIL inline-overhead-tables: crossings table missing\n' >&2
  fail=1
  group_fail=1
else
  if ! printf '%s' "$h2io_flat" | grep -qF -- 'Crossings (mean; min and max recorded where printed)'; then
    printf 'FAIL inline-overhead-tables: crossings narrative missing\n' >&2
    fail=1
    group_fail=1
  fi
  if ! printf '%s\n' "$h2io_crossings_table" | grep -qF -- '| Mode | Counter | Before mean | After mean | Unit and construction |'; then
    printf 'FAIL inline-overhead-tables: crossings table header missing\n' >&2
    fail=1
    group_fail=1
  fi
  if ! printf '%s\n' "$h2io_crossings_table" | grep -qF -- '| mean over the 400 sampled requests |'; then
    printf 'FAIL inline-overhead-tables: crossings table unit cell missing\n' >&2
    fail=1
    group_fail=1
  fi
fi

h2io_scaling_fence="$(printf '%s\n' "$h2io_section" | awk '/^```text$/ {on=1; next} on && /^```$/ {exit} on')"
h2io_pair_total="$(printf '%s\n' "$h2io_scaling_fence" | grep -c . || true)"
h2io_pair_count="$(printf '%s\n' "$h2io_scaling_fence" | grep -c '^scaling-pair round=' || true)"
if [ -z "$h2io_scaling_fence" ] || [ "${h2io_pair_total:-0}" -ne 24 ] || [ "${h2io_pair_count:-0}" -ne 24 ]; then
  printf 'FAIL inline-overhead-tables: scaling-pair text fence row shape invalid (total %s, scaling-pair %s, expected 24 each)\n' "${h2io_pair_total:-0}" "${h2io_pair_count:-0}" >&2
  fail=1
  group_fail=1
else
  h2io_pair_bad="$(printf '%s\n' "$h2io_scaling_fence" | awk '
    BEGIN {
      n = split("arm route mode topology placement handler_contract protocol workers acceptors url_port req_s p50 p99 completed failed errored timeout wall_s h2load_finished_s warmup_s measure_s server_cpu_s client_cpu_s load_before load_after server_connections client_connections", keys, " ")
      bad = 0
    }
    {
      if ($1 != "scaling-pair" || $2 !~ /^round=[^ ]+$/) {
        print "bad prefix: " $0
        bad = 1
      }
      for (i = 1; i <= n; i++) {
        if ($0 !~ ("(^|[ \t])" keys[i] "=[^ \t]+")) {
          print "missing " keys[i] " in " $0
          bad = 1
        }
      }
      if ($0 !~ /(^|[ \t])side=(A|B)([ \t]|$)/) {
        print "missing side=A|B in " $0
        bad = 1
      }
    }
    END { exit bad }
  ' || true)"
  if [ -n "$h2io_pair_bad" ]; then
    printf 'FAIL inline-overhead-tables: scaling-pair row shape invalid: %s\n' "$h2io_pair_bad" >&2
    fail=1
    group_fail=1
  fi
fi

h2io_medians_table="$(printf '%s\n' "$h2io_section" | awk '/^\| Arm \| Side \| req\/s median / {on=1} on {print} on && /^$/ {exit}')"
if [ -z "$h2io_medians_table" ]; then
  printf 'FAIL inline-overhead-tables: medians table missing\n' >&2
  fail=1
  group_fail=1
else
  if ! printf '%s\n' "$h2io_medians_table" | grep -qF -- '| Arm | Side | req/s median (min-max) | p50 median (min-max ms) | p99 median (min-max ms) | server CPU s median (min-max) | Delta vs A | Unit and construction |'; then
    printf 'FAIL inline-overhead-tables: medians table header missing\n' >&2
    fail=1
    group_fail=1
  fi
  if ! printf '%s\n' "$h2io_medians_table" | grep -qF -- '3-round median of the raw rows above; req/s = h2load printed `req_s`; p50/p99 in ms; server CPU = utime+stime seconds; Delta = (after median - before median) / before median * 100%'; then
    printf 'FAIL inline-overhead-tables: medians table unit and construction cell missing\n' >&2
    fail=1
    group_fail=1
  fi
  for label in \
    '| `h2-shared-1` | A before |' \
    '| `h2-shared-1` | B after |' \
    '| `h2-shared-2` | A before |' \
    '| `h2-shared-2` | B after |' \
    '| `h2-shared-4` | A before |' \
    '| `h2-shared-4` | B after |' \
    '| `h2-shared-8` | A before |' \
    '| `h2-shared-8` | B after |'; do
    if ! printf '%s\n' "$h2io_medians_table" | grep -qF -- "$label"; then
      printf 'FAIL inline-overhead-tables: medians row missing %s\n' "$label" >&2
      fail=1
      group_fail=1
    fi
  done
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS inline-overhead-tables: inline overhead callgrind, category, symbol, stage, crossings, scaling, and medians table shapes present\n'
fi

group_fail=0
if h2io_guard_section_process_vocab "$doc"; then
  printf 'FAIL guards-inline-overhead: process vocabulary in inline overhead section\n' >&2
  fail=1
  group_fail=1
fi
if h2io_guard_section_local_path "$doc"; then
  printf 'FAIL guards-inline-overhead: machine-local path in inline overhead section\n' >&2
  fail=1
  group_fail=1
fi
if h2io_guard_missing_ratio_units "$doc"; then
  printf 'FAIL guards-inline-overhead: inline overhead section missing row-local ratio unit and construction cells\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-inline-overhead: inline overhead section clean of process vocabulary and local paths with ratio unit cells present\n'
fi

group_fail=0
if h2io_guard_copied_packages "$doc"; then
  printf 'FAIL guards-inline-overhead-copy: copied bench/.lake package step in inline overhead section or Reproducing bullet\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-inline-overhead-copy: no copied bench/.lake package step in inline overhead section or Reproducing bullet\n'
fi

group_fail=0
if h2io_guard_bare_before_build "$doc"; then
  printf 'FAIL guards-inline-overhead-cwd: before-tree build lacks TREE_BEFORE cwd in inline overhead section or Reproducing bullet\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-inline-overhead-cwd: before-tree build uses TREE_BEFORE cwd in inline overhead section and Reproducing bullet\n'
fi

# --- Historical benchmark naming annotations and canonical current prose ---
group_fail=0
require_doc_fact() {
  local name="$1" text="$2"
  if ! grep -qF -- "$text" "$doc"; then
    printf 'FAIL historical-annotations: missing %s (%s)\n' "$name" "$text" >&2
    fail=1
    group_fail=1
  fi
}
require_historical_annotation_fact() {
  local name="$1" text="$2"
  if ! grep -qF -- "$text" "$doc"; then
    printf 'FAIL historical-annotations: missing %s (%s)\n' "$name" "$text" >&2
    fail=1
    group_fail=1
  fi
}
require_historical_annotation_same_line3() {
  local name="$1" first="$2" second="$3" third="$4"
  if ! awk -v a="$first" -v b="$second" -v c="$third" 'index($0, a) && index($0, b) && index($0, c) {found=1; exit} END {exit(found ? 0 : 1)}' "$doc"; then
    printf 'FAIL historical-annotations: missing %s (line binding %s, %s and %s)\n' "$name" "$first" "$second" "$third" >&2
    fail=1
    group_fail=1
  fi
}
require_doc_same_line() {
  local name="$1" first="$2" second="$3"
  if ! awk -v a="$first" -v b="$second" 'index($0, a) && index($0, b) {found=1; exit} END {exit(found ? 0 : 1)}' "$doc"; then
    printf 'FAIL historical-annotations: missing %s (line binding %s and %s)\n' "$name" "$first" "$second" >&2
    fail=1
    group_fail=1
  fi
}
require_doc_fact history-heading 'Historical benchmark naming'
require_doc_fact route-matrix-pointer 'packages/http-server-leanin/README.md'
require_historical_annotation_same_line3 disambiguation-matrix-arm '`h1-shared`' '`h1-single-pinned-buffered`' '`serveH1SinglePinnedBuffered`'
require_historical_annotation_same_line3 disambiguation-focused-arm '`h1-shared-n`' '`h1-carrier-group-queued-buffered`' '`serveH1CarrierGroupQueuedBuffered`'
require_doc_same_line legacy-alias-policy 'deprecated' 'input alias'
require_doc_same_line legacy-alias-policy-legacy 'legacy' 'input alias'
for canonical_route in \
  'HttpServerLeanin.serveH1CarrierGroupPinnedStreaming' \
  'HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade' \
  'HttpServerLeanin.serveH1CarrierGroupPinnedBuffered' \
  'HttpServerLeanin.serveH1CarrierGroupQueuedBuffered' \
  'HttpServerLeanin.serveH1CarrierGroupPinnedDispatch' \
  'HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport' \
  'HttpServerLeanin.serveH1SinglePinnedBuffered' \
  'HttpServerLeanin.serveH1SinglePinnedStreaming' \
  'HttpServerLeanin.serveH1SingleQueuedBuffered' \
  'HttpServerLeanin.serveH2CarrierGroupPinnedStreaming' \
  'HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline' \
  'HttpServerLeanin.serveH2SinglePinnedStreaming' \
  'HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming' \
  'HttpServerLeanin.Compat.serveH1SinglePinnedBuffered' \
  'HttpServerLeanin.serveGroupCarriersPinned'; do
  require_doc_fact "canonical-route-$canonical_route" "$canonical_route"
done
for canonical_mode in \
  'h1-carrier-group-pinned-streaming' \
  'h1-single-pinned-buffered' \
  'h1-carrier-group-queued-buffered' \
  'h1-carrier-group-pinned-buffered' \
  'h1-single-pinned-streaming' \
  'h1-single-queued-buffered' \
  'h1-carrier-group-pinned-dispatch-inline-1' \
  'h1-carrier-group-pinned-dispatch-inline-4' \
  'h1-carrier-group-pinned-dispatch-mailbox' \
  'h2-carrier-group-pinned-streaming' \
  'h2-carrier-group-pinned-streaming-dispatch-inline' \
  'h2-carrier-group-pinned-streaming-inline' \
  'h1-carrier-group-pinned-streaming-upgrade'; do
  require_doc_fact "canonical-mode-$canonical_mode" "$canonical_mode"
done
for handler_type in \
  'BufferedHandler' \
  'PinnedStreamingHandler' \
  'PinnedStreamingUpgradeHandler' \
  'H2StreamingHandler' \
  'ReadControls'; do
  require_doc_fact "canonical-handler-$handler_type" "$handler_type"
done
require_doc_fact construction-ws-canonical 'bench-serving --mode h1-carrier-group-pinned-streaming-upgrade'
require_doc_fact construction-lh-canonical 'bench-serving --mode h2-carrier-group-pinned-streaming --workers 4'
require_doc_fact harness-current-route 'HttpServerLeanin.serveH1CarrierGroupQueuedBuffered'
require_doc_fact harness-current-arm 'h1-carrier-group-queued-buffered-n'
require_doc_fact historical-final-h1-row '| h1-shared | d1 | 1 | 216820 | 5000.0 | 43364.20 | req/s = requests * 1000 / elapsed_ms |'
require_doc_fact historical-final-h1-meta 'oldshape-meta arms=h1-shared,h1-compat,node-h1'
require_doc_fact historical-final-h1-command 'nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared'
require_doc_fact historical-h2fp-heading '## Recorded workstation development-loop HTTP/2 inline response fast-path measurement (LeanIn v0.26.0)'
require_doc_fact historical-h2fp-mode '--mode h2-shared --workers 4 --clients 4 --h2-streams 8'
require_doc_fact historical-h2io-heading '## Recorded workstation development-loop HTTP/2 inline connection overhead measurement (LeanIn v0.26.1)'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS historical-annotations: historical rows/headings/commands preserved with old-to-canonical annotations and canonical current prose\n'
fi

exit "$fail"

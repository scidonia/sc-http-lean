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
# It also carries the Client facade per-request performance investigation section
# heading ordered after the focused client performance harness and before
# Reproducing, its opening pointer sentence and Reproducing advisory bullet with
# the timing/profile/compare and shape contract commands, and its
# section-scoped construction, host, toolchain, execution-mode finding,
# interpreted and native callgrind/throughput rows, native timing and
# concurrency rows, Node/hyper comparison rows, handshake/upload/streaming/
# subscription/metered observations, #211 duplex and H2 upload concurrency-8
# limitations, callgrind attribution buckets/top symbols/syscall counts,
# per-surface comparison, ranked fix candidates, LeanIn upstream asks,
# limits/cadence facts, table row-local unit and construction cells with
# consistent table shape, and section-scoped process-vocabulary, local-path,
# and escape-artifact guards. It also carries the campaign 3 correction facts:
# 14 additional campaign3 native profiles and the final all-campaign counts
# (31 native profiles / 33 total, including campaign 4 below), the campaign3
# raw path, the per-run driver directory and native dependency pin-validation
# construction, the qualified http-protocol share (`1.0-16.7%` across thirteen
# of the fourteen profiles and `23.3%` on std-standalone h1 handshake reuse),
# the interpreted pre_window_cpu_s values, and `25-60` request windows, plus
# the added lean-client-n1 / std-standalone upload, streaming, and handshake
# rows and observations. It also carries the Blocking-pool attribution subsection
# heading/order/table/facts (cross-cutting runtime-other sub-attribution,
# interpreted/native/std values, helper cluster, absence of separate
# BlockingPool.submit/take/spawnBlocking body self-symbols, body-source
# wrapper separation) and the native provenance construction/refusal/
# native_provenance meta facts. It also carries the campaign 4 facts: 31
# native / 33 total profiles, the campaign4 raw path and metadata
# (git_head/native_provenance/client CPUs), the six n2/n4/n8 h1/h2 profiles,
# their summary/blocking/per-surface instruction-attribution rows, and exact
# full ranked-candidate row bindings covering title, expected-impact cell
# ratio operands/constructions, risk cell, and evidence-anchor cell.
# It also carries the Client scaling and cluster anchors (LeanIn v0.26.1)
# section heading ordered after the client investigation section and before
# Reproducing, its opening pointer sentence, its section-scoped subheadings and
# 24 recorded row-group headings, its host/topology/toolchain/windows facts,
# harness/options/53-46-24-key row families, direct LeanIn driver, native
# scratch cache provenance/refusals, delegated/Node/hyper construction,
# connection/CPU observation, all 24 exact campaign group commands and
# failed/limited selections, the 193-row 16-column recorded tables with
# row-local unit/construction cells and per-group counts, the analysis and
# no-production-change wording, limits/#211/backpressure facts, pending
# reference-instance selection and exact prepared commands, and cadence, plus
# section-scoped guards for forbidden vocabulary, machine-local paths, and
# escape artifacts and a preservation check for existing sections.
# It also carries the Final v0.26.0 workstation development-loop verification
# (LeanIn v0.26.1) section ordered after Client scaling and before Historical
# benchmark naming with its intro pointer, measured code state/host/cgroup and
# tool facts, exact commands and raw output paths, the incomplete shared-scaling
# #217 disclosure with two 9-row round-1 tables, the 27-row H1 old-shape table
# and 4-row H1 callgrind summary with deltas and ratio units, the 2-row H2
# callgrind summary and 3-row stage table, the 7-row canonical representative
# table and 3-round native timing table with ratio multipliers, the 19-row
# client scaling table, limitations/reference-instance-pending/#211/#214/cadence
# facts, stale current-prose fixes with affirmative controls, historical
# superseded-table preservation, and section-scoped guards.
# It also carries the separate H1 cross-document group reading
# bench/scripts/H1-VERIFICATION.md for the Recorded v0.26.0 final verification
# (LeanIn v0.26.1) heading and order, measured code state and host construction
# facts, exact commands and raw paths, the 15-line oldshape-meta block and
# 27-row old-shape table, four cg-meta blocks, the 4-row callgrind summary with
# values and deltas, limits/cadence/reference-instance-pending wording,
# preserved existing H1 headings and old facts, section-scoped guards, and
# clean/dirty self-controls. It also carries the Recorded workstation
# development-loop matched-client reference matrix (2026-12-22) section after
# the matched-worker section and before the v0.29.0 pin adoption section with
# its heading order, host/toolchain/load, matched-client definition, loadgen
# ceiling and role separation, standardized metric definitions, sidecar,
# 514-bucket histogram/profile parity, #225 status, exact command, 28-row
# shape/classification table, limits/cadence facts, and section-scoped guards.
# It also carries the Focused carrier-group scaling harness section's approved
# fixture/bench sink sentence, and Reproducing carries the streaming proxy
# fixture benchmark bullet with driver and shape commands, four cells, fixed
# counts, output-shape-only/no-measured-values wording, no reference rows
# recorded here, and no library proxy route/policy/config.
# It also carries the Recorded non-retaining H1 client streaming benchmark (LeanIn v0.34.0)
# section ordered after the default-profile supplement and before Historical benchmark naming,
# with its opening pointer sentence, construction (sizes, routes, modes, chunks, warmup,
# host/toolchain/load), exact command, script/driver/peer sha256 provenance, 18-row table with
# row-local unit and construction cells, throughput/RSS/CPU observations, limits and cadence,
# section-scoped process-vocabulary/local-path/escape guards, and clean/dirty self-controls; it
# asserts no measured values.
# It also carries the Recorded non-retaining HTTP/2 client streaming benchmark (LeanIn v0.34.0)
# section ordered after the TLS benchmark section and before Historical benchmark naming, with
# its opening pointer, construction (host/toolchain/load, bounded SSE, paired 1/4 MiB large rows,
# paused 4 MiB consumer and non-retaining-only 16 MiB row with the retaining 1024-frame response
# budget reason), exact commands, script/driver/peer sha256 provenance, observed h2bmeta fields,
# 13-row h2bench table with row-local unit/construction cells, throughput/RSS/CPU observations,
# limits and cadence, no-measured-assertion wording, section-scoped process-vocabulary/local-path
# (including /tmp/)/escape guards, and clean/dirty self-controls.
# It also carries the Recorded HTTPS/TLS client H2 vs H1 benchmark (LeanIn v0.34.0) section
# ordered after the non-retaining section and before Historical benchmark naming, with its
# opening pointer sentence, Reproducing bullet, construction (host, toolchain, pins, run-time
# generated certificates, peer, arms/workloads, warmup and measured rounds), exact command,
# script/driver/peer sha256 provenance and the implementation-source-state git head versus
# sha256-identified harness bytes clarification, 4-row table with row-local unit and construction
# cells, throughput/connection observations, support limits and cadence, section-scoped
# process-vocabulary/local-path/escape guards, and clean/dirty self-controls; it asserts no
# measured values.
# It also carries the Recorded non-retaining HTTP/2 client streaming benchmark (LeanIn v0.34.0)
# section ordered after the TLS section and before Historical benchmark naming, with its
# opening pointer sentence, construction (host, toolchain, pins, workloads, modes, warmup,
# host/load), both exact commands, script/driver/peer sha256 provenance, h2bmeta key rows,
# 13-row h2bench table with row-local unit and construction cells, throughput/RSS/CPU
# observations, limits and cadence, section-scoped process-vocabulary/local-path/escape guards,
# and clean/dirty self-controls; it asserts no measured values.
# It also carries the Recorded adaptive ALPN HTTPS client benchmark (LeanIn v0.34.0)
# section ordered after the TLS benchmark section and before the non-retaining HTTP/2
# section, with its introductory scope paragraph, construction (host/toolchain/load,
# run-time certificates, peer modes, four adaptive `.negotiate` arms, workload, warmup and
# measured round), exact command, script/driver/peer sha256 provenance and the unchanged-peer
# cross-section relation, 4-row table with row-local unit/construction cells,
# throughput/connections observations, limits and cadence, no-measured-assertion wording,
# section-scoped process-vocabulary/local-path/escape guards, and clean/dirty self-controls;
# it asserts no measured values.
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
require_command micro-h3-frame 'lake exe bench-h3-frame-decode'
require_command micro-h3-qpack-decode 'lake exe bench-h3-qpack-decode'
require_command micro-h3-qpack-encode 'lake exe bench-h3-qpack-encode'
require_command contract-toolchains 'bench/contracts/devshell-toolchains.sh'
require_command contract-microbench 'bench/contracts/microbench-structure.sh'
require_command contract-serving 'bench/contracts/serving-modes.sh'
require_command contract-matrix 'bench/contracts/serving-matrix-shape.sh'
require_command contract-anchors 'bench/contracts/anchor-servers.sh'
require_command contract-dispatcher 'bench/contracts/dispatcher-shape.sh'
require_command contract-h3-shape 'bench/contracts/h3-client-shape.sh'
require_command contract-h3-bench-shape 'bench/contracts/h3-client-bench-shape.sh'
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
require_harness_fact harness-h2-reader-child 'A `.mailbox` route spawns one compiled connection reader child on the owner lane feeding the connection event channel; an `.inline` route uses a Pinned-native owner-lane connection loop reading through `PinnedConn.recvOnDeliverRoute` or `PinnedConn.recvWithPinned` and writing through `PinnedConn.send`/`sendAll` with no fixed/eager reader child or event channel'
require_harness_fact harness-h2-owner-lane-pump 'a non-fast inline streaming response'"'"'s body pump runs as an owner-lane `BlockingPool.spawnBlockingDirect` continuation returning to the owner so the owner observes a peer reset during a live response'
require_harness_fact harness-h2-pool-width 'width `serveH2SharedPoolWidth` (16)'
require_harness_fact harness-h2-credit-bound '`Http.H2.Server.maxResponsePendingBytes` (65536) through `State.responseCredit`'
require_harness_fact harness-h2-uniform-framing 'every non-head-only trailer-free response uses uniform non-final DATA plus one empty final DATA `END_STREAM` framing'
require_harness_fact harness-h2-trailers '`serveH2CarrierGroupPinnedStreamingInlineTrailers` takes an `H2TrailerStreamingHandler` over `H2Response`'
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
require_harness_fact harness-pinned-buffered-compiled 'connection loop runs directly in `Pinned` on the owner lane (not a compiled `recvWith?`/`sendAsync` machine)'
require_harness_fact harness-pinned-buffered-recv 'reads through `PinnedConn.recvWithPinned` under the resolved `ReadControls` and per-call controls'
require_harness_fact harness-pinned-buffered-send 'writes response chunks through `PinnedConn.sendOnDeliverRoute` or one coalesced `PinnedConn.sendAllOnDeliverRoute` batch'
require_harness_fact harness-pinned-buffered-owner-context 'binds its handler owner context once per connection'
require_harness_fact harness-pinned-buffered-cell 'keeps per-connection state in one unpublished `OwnerLaneCell` with `PinnedConn.liftIO` bookkeeping'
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
require_harness_fact harness-single-pinned-route '`HttpServerLeanin.serveH1SinglePinnedStreaming` is the single/pinned/streaming/h1 route: topology is `single` with one acceptor on the caller-owned `CarrierLoop` and worker `0` on that same loop and thread (`n = 1`), placement is `pinned`, handler contract is `streaming` over `PinnedStreamingHandler Context` with a live `PinnedRequest` and a lazy `PinnedBodyReader` cursor (bodyless reports `.end` without allocation and bodyful is live) plus an optional response body source that takes the exact attested eager fixed fast path or streams over the route-owned width-4 blocking pool, and protocol is `h1`.'
require_harness_fact harness-single-pinned-runtime 'The route adopts LeanIn'"'"'s public `Runtime.servePinned`: the caller loop and executor are checked before any bind, the listener is bound and announced on that loop, every accepted connection launches non-blockingly as a `PinnedConn` body on worker `0`'"'"'s owner lane, and the runtime owns typed pre-start refusals, stop-safe drain and listener close-once.'
require_harness_fact harness-single-pinned-lanes 'Connection, request, body, handler, framing and send work stay on the owner lane: a bodyless request takes the lazy request-body cursor whose next observation is `.end` without allocating a cursor or owner-lane bookkeeping, request reads use `PinnedConn.recvWithPinned` and writes use `PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`, an exact attested eager fixed response sends its head and body in one coalesced `PinnedConn.sendAllOnDeliverRoute` batch on the owner lane without opening a reader or using the blocking pool, and a generic, mismatched, unknown-length, chunked or close-delimited response source runs its `openReader` and `next` pulls on the width-4 blocking pool.'
require_harness_fact harness-single-pinned-containment 'A connection-scoped failure is contained: it writes no response byte before commitment, closes the connection through `PinnedConn.serve`'"'"'s close-on-exit lifetime, reports the exact `IO.Error` once to the required `onBodyFailure` on the owner lane, and leaves the route serving with result `.ok ()`; a throw from `onBodyFailure` stops accepting and returns `.error (.failed callbackError)`, and a throw from `onAccepted?` returns `.error (.failed observeError)`.'
require_harness_fact harness-single-pinned-stop 'When an executor stop closes an awaited operation in flight, that closed-settlement error is contained like any other connection-scoped failure and reported once to `onBodyFailure`, and the route still returns `.ok ()` after draining when no other error was recorded.'
require_harness_fact harness-single-pinned-pool 'After `Runtime.servePinned` returns or throws the route attempts its blocking pool'"'"'s `shutdownAndWait` once; a shutdown failure is never swallowed'
require_harness_fact harness-single-pinned-drives '`h1-single-pinned-streaming-1` drives this route and is its single fixed arm.'
require_harness_fact harness-single-pinned-contract 'Its behavior is pinned by `http-server-leanin-h1-single-pinned-streaming-contract` (346 PASS assertions across rows R1–R8, no measured values asserted).'
require_harness_fact harness-streaming-sink-siblings 'The streaming-response-sink sibling routes `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink`, `HttpServerLeanin.serveH1SinglePinnedStreamingSink`, `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingSink`, `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInlineSink` and `HttpServerLeanin.serveH2SinglePinnedStreamingSink` are pinned by `http-server-leanin-proxy-streaming-sink-contract` (1316 assertions across PS1–PS10, no measured values asserted).'
require_harness_fact harness-proxy-fixture 'The test-only consumer fixture `tests/proxy/ProxyStreamingFixtureCheck.lean` and the matched four-cell fixture benchmark under `bench/proxy` with `bench/contracts/proxy-streaming-shape.sh` compose the public streaming-sink and streaming-client primitives directly in application-shaped fixture code; they cover H1 request streaming/limits and the H2 bodyful deterministic finite 502 refusal with a bodyless control, report H2 request-body streaming/duplex as unsupported over the public primitives, ship no library proxy route, policy, or configuration, and the shape contract covers fixture/bench output only with measured values never asserted.'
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
require_harness_fact harness-historical-matrix-unchanged 'The historical 20-arm list, order, and recorded rows remain unchanged.'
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
require_focused_client_fact fc-raw-row 'writes its raw `cperf-client` row to a per-job `.row` file under `--out`, and waits for stdin EOF so the orchestrator can sample process CPU before it exits. The raw row is the legacy 21-key (22-token) row for `std-standalone`, Node, and hyper; the LeanIn perf driver writes 30 keys (31 tokens) by appending `window_cpu_s`, `pre_window_cpu_s`, `total_cpu_s`, `total_wall_s`, `max_ns`, `sampler_kind=bounded-log-histogram`, `sampler_buckets=514`, `task_count`, and `lane_loops` after `p99_ns`, and a LeanIn HTTP/2 backpressure row writes 32 keys (33 tokens) with `backpressure_prefix_bytes=98304 backpressure_cancel=true` last after `lane_loops`.'
require_focused_client_fact fc-stdin-eof 'waits for stdin EOF so the orchestrator can sample process CPU before it exits.'
require_focused_client_fact fc-meta-leading 'Stdout carries the leading 40-key `cperf-meta` block in fixed key order'
require_focused_client_fact fc-cperf-order 'one 40-key `cperf` row per scheduled job in declared job order on odd rounds and exact reverse order on even rounds'
require_focused_client_fact fc-headroom-adjacency 'immediately after each `hyper-h1-multi` or `hyper-h2-multi` `cperf` row one 41-key `cperf-headroom` row derived from that source row with `source_arm=hyper-<proto>-multi` appended last.'
require_focused_client_fact fc-cperf-keys '`round arm client runtime protocol workload workers clients connections max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s completed failed busy req_s p50_ns p99_ns client_cpu_s server_cpu_s load_before load_after peer_port`'
require_focused_client_fact fc-cperf-tail 'followed by the 12 standardized tail keys in this exact order (`total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s client_process_model client_role server_construction server_cpu_construction match_class matched_against diagnostic_reason cpu_construction`)'
require_focused_client_fact fc-backpressure-suffix 'LeanIn HTTP/2 backpressure rows carry 42 keys by appending `backpressure_prefix_bytes=98304 backpressure_cancel=true` last after `cpu_construction`.'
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
require_focused_client_fact fc-headroom-row 'each `hyper-h1-multi` and `hyper-h2-multi` `cperf` row is followed by one `cperf-headroom` row with the same 40 keys plus `source_arm=hyper-<proto>-multi` last, derived from that client row with no separate headroom process.'
require_focused_client_fact fc-cpu-deltas 'Every row carries the standardized timing fields inline: `wall_s` is the measured-window wall seconds; `client_cpu_s` equals `window_cpu_s` on every row and is the measured-window process CPU seconds; `pre_window_cpu_s` is process CPU from process start through warmup; `total_cpu_s` is process CPU at measure end; and `total_wall_s` is driver-entry-to-row wall seconds.'
require_focused_client_fact fc-cpu-construction '`cpu_construction` is `client-window-self` for LeanIn, Node, and hyper rows and `std-invocation-proc-tree` for `std-standalone`'
require_focused_client_fact fc-server-cpu-construction '`server_cpu_s` is the peer process-tree from before client start through the row, with `server_cpu_construction=peer-proc-tree-invocation`'
require_focused_client_fact fc-anchor-sidecar 'Node and hyper anchors write `window_cpu_s`, `pre_window_cpu_s`, `total_cpu_s`, `total_wall_s`, and `measure_wall_s` to a single three-decimal-line metrics file in the opt-in `ANCHOR_METRICS_DIR` sidecar while their default 21-key `cperf-client` stdout row is unchanged, and `measure_wall_s` must equal the raw row'"'"'s `wall_s` with no sidecar written when the environment variable is unset.'
require_focused_client_fact fc-roles 'The harness composes `client_process_model` from client and runtime (`single-process-carrier-threads` for LeanIn, `single-process-client-facade` for `std-standalone`, `single-process-event-loop` for Node, `single-process-current-thread-runtime` for hyper single, `single-process-multi-thread-tokio-runtime` for hyper multi), `client_role=client-vs-anchor`, `server_construction` from the peer'"'"'s `serve-server` line (`anchor-hyper;runtime=...;workers=...;declared_workers=...;workload=...;max_streams=...`), `match_class=diagnostic-only`, `matched_against=none`, and `diagnostic_reason=focused-client-harness`.'
require_focused_client_fact fc-histogram 'The LeanIn perf driver uses a fixed 514-bucket bounded log histogram (`sampler_kind=bounded-log-histogram`, `sampler_buckets=514`; bucket 0 holds zero, 16 linear sub-buckets per octave over `[1, 2^32)`, and a fixed overflow bucket) and reports `max_ns`, `task_count`, and per-lane `lane_loops`, and it separates warmup and measured phases so an in-flight warmup operation cannot consume the measured window.'
require_focused_client_fact fc-225 '`completed=0` is rejected and strict `completed>0` is retained; the earlier `completed=0` observation under issue #225 came from warmup in-flight work consuming the measured window and is fixed by the separate warmup and measure phases.'
require_focused_client_fact fc-load 'Host load before and after comes from the first field of `/proc/loadavg`.'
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
require_focused_client_fact fc-shape-contract-description '`client-perf-shape.sh` checks the declared 13 arms and 8 workloads, the 40-key metadata block, the 40/42-key `cperf` rows with the 12-key standardized tail and H2 backpressure suffix last, the 41-key `cperf-headroom` rows with `source_arm` last, raw 30/32-key LeanIn and 21-key legacy std/node/hyper `.row` files, the opt-in `ANCHOR_METRICS_DIR` five-key sidecars with `measure_wall_s==wall_s`, alternating round order, `metadata.txt`, CPU/load/pinning fields, cleanup, parser controls, and a bounded dry-run, without asserting measured values.'
require_focused_client_fact fc-fastpath-schema 'The paired fast-path wrapper `bench/scripts/run-client-fastpath-ab.sh` accepts both the legacy 28/30-key `cperf` rows and the standardized 40/42-key rows and both the legacy 44-key and standardized 50-key `cinv-timing` rows, pairing mixed legacy-base/standardized-optimized runs.'
require_focused_client_fact fc-anchor-contract-description '`anchor-workloads.sh` checks the `anchor-hyper` server workload modes and Node/hyper client anchors on loopback.'
require_focused_client_fact fc-historical-preserved 'The historical `client-facade-bench.sh` smoke script and its `cfbench` rows are preserved unchanged and are not replaced by this harness.'
require_focused_client_fact fc-pending-no-rows 'The focused harness baseline is recorded under **Recorded v0.27.0 matched-thread reference instance (LeanIn v0.34.0)**.'
require_focused_client_fact fc-pending-owned 'The leased spot `c4-highcpu-8` reference instance ran per-workload selections for `bodyless`, `small`, `handshake`, and `backpressure`'
require_focused_client_fact fc-pending-bounded 'runs all 13 arms for `bodyless`, `small`, `handshake`, and `backpressure` plus representative arms for `upload`, `streaming`, `duplex`, and `subscription`, with 3 rounds, 2 s warmup, and 5 s measure.'
require_focused_client_fact fc-pending-no-placeholders 'The recorded rows, partial-coverage limit, and issue #211 duplex limitation are in the reference section; no rows or placeholders are recorded here.'
require_focused_client_fact fc-pending-full-optional 'The prepared full default matrix command is documented as an available run command, not a requirement for the recorded baseline, and the full matrix has not been run or recorded here:'
require_focused_client_fact fc-pending-stable-duplex 'the representative `upload`, `streaming`, `duplex`, and `subscription` arms were not run'
require_focused_client_fact fc-reference-needs 'spot `c4-highcpu-8` (8 vCPU and 15 GiB, `europe-west9-a`), NixOS Linux `6.18.64` with `nproc=8`, CPU `INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.30GHz`, no desktop session or background load, the Lean toolchain from a copied store closure (`lean-toolchain` 4.35.0), materialized `leanin` `v0.34.0` (`49e73fd50da0d53ab2f9dbf07b659b24ef84397d`) and `sc_tls` `v0.8.0` (`766d720d0cc55416b634772b192f807265c2e6c2`) git dependencies, Node `v24.21.0`, and cargo/rustc with the hyper anchor release build offline-capable.'
require_focused_client_fact fc-reference-records 'The run recorded its actual git HEAD `834f2e3`, LeanIn pin, host and topology metadata, load before and after, commands, and raw output path outside the tracked repository.'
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
if ! printf '%s' "$opening_flat" | grep -qF -- 'its recorded reference-instance rows and partial-coverage limitation are under **Recorded v0.27.0 matched-thread reference instance (LeanIn v0.34.0)**, its focused shape contract is `bench/contracts/client-perf-shape.sh`, and the historical client facade benchmark rows remain preserved as workstation development-loop smoke and history.'; then
  printf 'FAIL focused-client-context: opening reference pointer or historical preservation mention missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$construction_flat" | grep -qF -- '**Focused client harness rows.**'; then
  printf 'FAIL focused-client-context: Construction focused client harness bullet missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$construction_flat" | grep -qF -- 'Its construction, arm and workload definitions, commands, limits, and recorded reference-instance baseline coverage are in **Focused client performance harness**; its focused shape contract is `bench/contracts/client-perf-shape.sh`.'; then
  printf 'FAIL focused-client-context: Construction focused client pointer or shape contract missing\n' >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$construction_flat" | grep -qF -- 'No measured values are asserted; the recorded reference-instance rows and partial-coverage limitation are under **Recorded v0.27.0 matched-thread reference instance (LeanIn v0.34.0)**.'; then
  printf 'FAIL focused-client-context: Construction reference pointer statement missing\n' >&2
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
require_reference_focused_fact rf-pending-baseline 'The focused client performance harness baseline is recorded under **Recorded v0.27.0 matched-thread reference instance (LeanIn v0.34.0)**'
require_reference_focused_fact rf-bounded-selection 'The prepared bounded selection runs all 13 arms for `bodyless`, `small`, `handshake`, and `backpressure` plus representative arms for `upload`, `streaming`, `duplex`, and `subscription`, with 3 rounds, 2 s warmup, and 5 s measure'
require_reference_focused_fact rf-remeasure 'For the focused client rows, re-measure when the client facade, the LeanIn runtime or pin, the anchors, the peer, or `run-client-perf.sh` changes; a later reference-instance run replaces these recorded rows as the canonical client rows.'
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

# --- Client facade per-request performance investigation (LeanIn v0.26.1) ---
s3_heading='## Client facade per-request performance investigation (LeanIn v0.26.1)'
s3_guard_section_process_vocab() {
  local path="$1"
  awk -v h="$s3_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path" |
    grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|slice|reconstruction|ownership)\b'
}
s3_guard_section_local_path() {
  local path="$1"
  awk -v h="$s3_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path" |
    grep -qE '(/home/|/tmp/)'
}
s3_guard_section_escape() {
  local path="$1"
  awk -v h="$s3_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path" |
    grep -qF -e '\u2014' -e '\u2192'
}
s3_guard_ratio_cells() {
  local path="$1" section
  section="$(awk -v h="$s3_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path")"
  if [ -z "$section" ]; then
    return 1
  fi
  ! printf '%s\n' "$section" | awk '
    function pipes(s,   t, n) { t=s; gsub(/\\\|/, "", t); n=gsub(/\|/, "|", t); return n }
    function trim(s) { gsub(/^[[:space:]]+|[[:space:]]+$/, "", s); return s }
    /^\|/ {
      if (!intable) {
        intable=1; hdr=$0; hc=pipes(hdr); sep=0
        ranked=(hdr ~ /^\| Rank \| Candidate \| Expected impact \| Risk \| Evidence anchors \|$/)
        next
      }
      if (!sep && $0 ~ /^\|[[:space:]]*:?-+:?[[:space:]]*(\|[[:space:]]*:?-+:?[[:space:]]*)*\|$/) {
        sep=1
        if (pipes($0) != hc) { bad=1 }
        if (ranked) { rcount++ } else { if (hdr !~ /\| Unit and construction \|$/) { bad=1 } else { ucount++ } }
        next
      }
      if (pipes($0) != hc) { bad=1 }
      if (!ranked) {
        last=$0
        sub(/\|[[:space:]]*$/, "", last)
        sub(/^.*\|/, "", last)
        last=trim(last)
        if (last == "" || last == "-" || last == "`-`") { bad=1 }
      }
      next
    }
    { intable=0; hdr=""; hc=0; sep=0; ranked=0 }
    END {
      if (ucount < 1) { bad=1 }
      if (rcount < 1) { bad=1 }
      if (bad) { exit 1 }
    }
  '
}

# Same-run affirmative controls for the new section detectors (synthetic
# fixtures so the controls stay valid when the section is absent).
s3_control_tmp="$(mktemp -d)"
s3_control_clean="$s3_control_tmp/clean.md"
printf '%s\n' \
  "$s3_heading" \
  '' \
  '| Profile | Requests | Ir/req | Unit and construction |' \
  '| --- | --- | --- | --- |' \
  '| `lean-standalone` h1 | 100 | 800,934.2 | `Ir/req = 800,934.2 / 100` |' \
  '' \
  '| Rank | Candidate | Expected impact | Risk | Evidence anchors |' \
  '| --- | --- | --- | --- | --- |' \
  '| 1 | Candidate | impact | low | anchor |' >"$s3_control_clean"
awk -v h="$s3_heading" '$0 == h {print; print ""; print "planner"; next} {print}' \
  "$s3_control_clean" >"$s3_control_tmp/dirty-vocab.md"
check_absence_control s3-section-process-vocabulary s3_guard_section_process_vocab \
  "$s3_control_tmp/dirty-vocab.md" "$s3_control_clean"
awk -v h="$s3_heading" '$0 == h {print; print ""; print "/tmp/example"; next} {print}' \
  "$s3_control_clean" >"$s3_control_tmp/dirty-path.md"
check_absence_control s3-section-local-path s3_guard_section_local_path \
  "$s3_control_tmp/dirty-path.md" "$s3_control_clean"
awk -v h="$s3_heading" '$0 == h {print; print ""; print "\\u2014"; next} {print}' \
  "$s3_control_clean" >"$s3_control_tmp/dirty-escape.md"
check_absence_control s3-section-escape-artifact s3_guard_section_escape \
  "$s3_control_tmp/dirty-escape.md" "$s3_control_clean"
awk -v h="$s3_heading" '
  $0 == h { on=1 }
  on && !done && /\| Unit and construction \|$/ { sub(/\| Unit and construction \|$/, "| Notes |"); done=1 }
  { print }
' "$s3_control_clean" >"$s3_control_tmp/dirty-ratio-cells.md"
check_absence_control s3-section-ratio-cells s3_guard_ratio_cells \
  "$s3_control_tmp/dirty-ratio-cells.md" "$s3_control_clean"
rm -rf -- "$s3_control_tmp"
if [ "$control_fail" -ne 0 ]; then
  printf 'FAIL self-control: client investigation section detector control failed\n' >&2
  exit 1
fi

group_fail=0
s3_heading_count="$(grep -cxF -- "$s3_heading" "$doc" || true)"
if [ "${s3_heading_count:-0}" -ne 1 ]; then
  printf 'FAIL headings-s3: client investigation heading appears %s times, expected exactly 1\n' "${s3_heading_count:-0}" >&2
  fail=1
  group_fail=1
fi
s3_focused_line="$(awk -v h='## Focused client performance harness' '$0 == h {print NR; exit}' "$doc")"
s3_line="$(awk -v h="$s3_heading" '$0 == h {print NR; exit}' "$doc")"
s3_repro_line="$(awk -v h='## Reproducing' '$0 == h {print NR; exit}' "$doc")"
if [ -z "$s3_focused_line" ] || [ -z "$s3_line" ] || [ -z "$s3_repro_line" ]; then
  printf 'FAIL headings-s3: required headings missing for line order (focused client harness, client investigation, Reproducing)\n' >&2
  fail=1
  group_fail=1
elif ! { [ "$s3_focused_line" -lt "$s3_line" ] && [ "$s3_line" -lt "$s3_repro_line" ]; }; then
  printf 'FAIL headings-s3: heading line order invalid (focused client harness %s, client investigation %s, Reproducing %s)\n' \
    "$s3_focused_line" "$s3_line" "$s3_repro_line" >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$opening_flat" | grep -qF -- 'A measured client facade per-request performance investigation at LeanIn `v0.26.1`, covering native compiled client execution beside interpreted `lake env lean --run` comparison rows, callgrind attribution, and Node/hyper comparisons, is recorded under **Client facade per-request performance investigation (LeanIn v0.26.1)**; native compiled clients are measured separately from interpreted `lake env lean --run` rows.'; then
  printf 'FAIL headings-s3: opening intro pointer sentence missing\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-s3: client investigation heading present once in required line order with opening pointer\n'
fi

group_fail=0
s3_section="$(awk -v h="$s3_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
s3_flat="$(printf '%s\n' "$s3_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
if [ -z "$s3_section" ]; then
  printf 'FAIL s3-facts: client investigation section is empty or missing\n' >&2
  fail=1
  group_fail=1
fi
for subheading in \
  '### Host, toolchain, and command construction' \
  '### Execution mode: interpreted Lean IR versus native compiled clients' \
  '### Native timing: throughput, latency, and concurrency' \
  '### Node, hyper, interpreted LeanIn, and TransportStd comparison' \
  '### Handshake, upload, streaming, subscription, and metered observations' \
  '### Native callgrind attribution across profiles' \
  '### Top symbols and per-request call/syscall counts' \
  '### Blocking-pool attribution' \
  '### Per-surface comparison' \
  '### Explanation of the per-request floor and concurrency behavior' \
  '### Ranked fix candidates' \
  '### LeanIn upstream asks coordinated with #261 A/B' \
  '### Limits, residual uncertainty, and cadence'; do
  n="$(printf '%s\n' "$s3_section" | grep -cxF -- "$subheading" || true)"
  if [ "${n:-0}" -ne 1 ]; then
    printf 'FAIL headings-s3: subheading %s appears %s times in section, expected exactly 1\n' "$subheading" "${n:-0}" >&2
    fail=1
    group_fail=1
  fi
done
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-s3-sub: all client investigation subheadings present once\n'
fi

group_fail=0
s3_blocking_heading='### Blocking-pool attribution'
s3_blocking_heading_count="$(printf '%s\n' "$s3_section" | grep -cxF -- "$s3_blocking_heading" || true)"
if [ "${s3_blocking_heading_count:-0}" -ne 1 ]; then
  printf 'FAIL headings-s3-blocking: Blocking-pool attribution heading appears %s times in section, expected exactly 1\n' "${s3_blocking_heading_count:-0}" >&2
  fail=1
  group_fail=1
fi
s3_top_symbols_line="$(awk -v h='### Top symbols and per-request call/syscall counts' '$0 == h {print NR; exit}' "$doc")"
s3_blocking_line="$(awk -v h="$s3_blocking_heading" '$0 == h {print NR; exit}' "$doc")"
s3_surface_line="$(awk -v h='### Per-surface comparison' '$0 == h {print NR; exit}' "$doc")"
if [ -z "$s3_top_symbols_line" ] || [ -z "$s3_blocking_line" ] || [ -z "$s3_surface_line" ]; then
  printf 'FAIL headings-s3-blocking: required headings missing for line order (Top symbols, Blocking-pool attribution, Per-surface comparison)\n' >&2
  fail=1
  group_fail=1
elif ! { [ "$s3_top_symbols_line" -lt "$s3_blocking_line" ] && [ "$s3_blocking_line" -lt "$s3_surface_line" ]; }; then
  printf 'FAIL headings-s3-blocking: heading line order invalid (Top symbols %s, Blocking-pool attribution %s, Per-surface %s)\n' \
    "$s3_top_symbols_line" "$s3_blocking_line" "$s3_surface_line" >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-s3-blocking: Blocking-pool attribution heading present once between Top symbols and Per-surface comparison\n'
fi

require_s3_fact() {
  if ! printf '%s' "$s3_flat" | grep -qF -- "$2"; then
    printf 'FAIL s3-facts: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_s3_line() {
  if ! printf '%s\n' "$s3_section" | grep -Fqx -- "$2"; then
    printf 'FAIL s3-tables: missing exact line %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}

group_fail=0
require_s3_fact host-host 'Host `guanyin`, kernel `6.18.68`, `x86_64`, CPU `AMD Ryzen 9 7950X3D 16-Core Processor`'
require_s3_fact host-governor 'governor `performance`'
require_s3_fact host-online '`32` online CPUs (`0-31`)'
require_s3_fact toolchain-lean 'Lean `4.35.0` at commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`'
require_s3_fact toolchain-leanin 'LeanIn `v0.26.1` at revision `9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`'
require_s3_fact toolchain-sctls 'sc_tls `v0.8.0` at revision `766d720d0cc55416b634772b192f807265c2e6c2`'
require_s3_fact toolchain-rest 'Node `v24.21.0`, cargo `1.98.0`, rustc `1.98.1`, and valgrind `3.27.1`'
require_s3_fact code-base 'base revision `25194973f851c24cdd6f4aa3c6055d0f6ad9abb1`'
require_s3_fact code-commit-1 '`ddb5568e03d943142e6a34953e6ae8e249051213`'
require_s3_fact code-commit-2 '`0d1287e1471fa8cfd2646b7e44b92cd062b85477`'
require_s3_fact command-scope 'systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400%'
require_s3_fact command-pinning 'Server CPU is pinned to CPU `24`; the client is pinned to CPU `25`'
require_s3_fact raw-config '`bench/results/client-investigation/{campaign,campaign2,compare,timing}`'
require_s3_fact script-modes '`bench/scripts/run-client-investigation.sh` with `profile`, `timing`, and `compare` modes'
require_s3_fact script-gate '`READY`/`GO`/`DONE` and `callgrind_control -i on/off`'
require_s3_fact script-execution 'The default execution is interpreted `lake env lean --run`; `--native` builds and runs a scratch native Lake executable'
require_s3_fact script-metadata '`execution=interpreted|native`'
require_s3_fact timing-window '`--warmup-seconds 0.2 --measure-seconds 0.8`'
require_s3_fact timing-window-cpu '`window_cpu_s` is the client process-tree CPU delta inside the measured window'
require_s3_fact timing-pre-window '`pre_window_cpu_s` is the startup/driver elaboration CPU before the window; `total_cpu_s` is their sum'
require_s3_fact timing-client-cpu "The focused client harness's \`client_cpu_s\` instead spans the whole invocation, including startup elaboration"
require_s3_fact controls-without-stop '`Controls.withoutStop`'
require_s3_fact command-timing 'run-client-investigation.sh timing'
require_s3_fact command-profile 'run-client-investigation.sh profile'
require_s3_fact command-compare 'run-client-investigation.sh compare'
require_s3_fact command-shape 'bench/contracts/client-investigation-shape.sh'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s3-facts-construction: host, toolchain, code state, command, timing, and execution construction facts present\n'
fi

group_fail=0
require_s3_fact execution-finding 'The crucial execution-mode finding is that `lake env lean --run Driver.lean` executes Lean client code in the Lean IR interpreter, while `--native` compiles the driver into a native executable.'
require_s3_fact execution-ir-interpreted '15,668,281.7'
require_s3_fact execution-ir-interpreted-h2 '41,114,127.0'
require_s3_fact execution-ir-native '800,934.2'
require_s3_fact execution-ir-native-h2 '811,689.5'
require_s3_fact execution-ratio-h1 '`15,668,281.7 / 800,934.2 = 19.6`'
require_s3_fact execution-ratio-h2 '`41,114,127.0 / 811,689.5 = 50.6`'
require_s3_fact execution-symbol-body '`lean::ir::interpreter::eval_body`'
require_s3_fact execution-symbol-call '`lean::ir::interpreter::call`'
require_s3_fact execution-symbol-expr '`lean::ir::interpreter::eval_expr`'
require_s3_fact throughput-native-h1 '| `lean-standalone` h1 `bodyless` c1 | native | 5,644 | 7,055.000 | 122.674 | 193.548 |'
require_s3_fact throughput-interpreted-h1 '| `lean-standalone` h1 `bodyless` c1 | interpreted | 677 | 846.250 | 1,129.841 | 2,002.533 |'
require_s3_fact throughput-native-h2 '| `lean-standalone` h2 `bodyless` c1 | native | 3,764 | 4,705.000 | 208.537 | 269.313 |'
require_s3_fact throughput-interpreted-h2 '| `lean-standalone` h2 `bodyless` c1 | interpreted | 395 | 493.750 | 1,922.560 | 3,929.352 |'
require_s3_fact throughput-ratio-h1 '`8.3x` h1 `bodyless`'
require_s3_fact throughput-ratio-h2 '`9.5x` h2 `bodyless`'
require_s3_fact throughput-ratio-upload '`36.2x` h1 `upload`'
require_s3_fact throughput-ratio-streaming '`7.5x` h2 `streaming`'
require_s3_fact startup-caveat 'That `client_cpu_s` includes Lean driver elaboration startup and must not be divided by completed requests as per-request CPU.'
require_s3_fact startup-latency '`122.7` us p50 h1 and `208.5` us p50 h2'
require_s3_fact interpreted-pre-window 'The interpreted rows in the table above record `pre_window_cpu_s` of `2.010`, `1.880`, `2.070`, and `2.040` s versus `0.140-0.210` s for the single-worker native rows'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s3-facts-execution: execution-mode finding, interpreted/native Ir/req and throughput rows, interpreted pre_window_cpu_s values, and startup CPU separation facts present\n'
fi

group_fail=0
require_s3_fact timing-row-concurrency '| `lean-standalone` h1 bodyless c8 mc4 m1 | 8,635 | 10,793.750 |'
require_s3_fact timing-row-multicore-h1 '| `lean-client-n4` h1 c8 m1 | 15,572 | 19,465.000 |'
require_s3_fact timing-row-multicore-h2 '| `lean-client-n4` h2 c8 m8 | 11,578 | 14,472.500 |'
require_s3_fact timing-row-single-h2 '| `lean-standalone` h2 bodyless c1 mc1 m8 | 3,764 | 4,705.000 |'
require_s3_fact timing-maxconn '`+35.6%` over `mc1`'
require_s3_fact timing-concurrency-h2 'for h2 `lean-standalone` c1 -> c8 -> c32 throughput is `4,705` -> `5,540` -> `5,240` req/s'
require_s3_fact timing-streams-flat '`m=8` streams do not add throughput on one worker'
require_s3_fact compare-node-h1 '| `h1-bodyless` `node-h1` | h1 | default / 8 | 21,904 | 21,904.000 |'
require_s3_fact compare-hyper-h1 '| `h1-bodyless` `hyper-h1-single` | h1 | default / 8 | 54,263 | 54,263.000 |'
require_s3_fact compare-node-h2 '| `h2-bodyless` `node-h2` | h2 | default / 32 | 64,166 | 64,166.000 |'
require_s3_fact compare-hyper-h2 '| `h2-bodyless` `hyper-h2-single` | h2 | default / 32 | 148,217 | 148,217.000 |'
require_s3_fact compare-interpreted-gap 'Interpreted LeanIn rows are about `8.4x` slower than native single-worker h1/h2 rows in throughput'
require_s3_fact compare-server-cpu 'server_cpu_s` is `0.00-0.02` s on LeanIn rows and `0.17-0.95` s on Node/hyper'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s3-facts-timing: native timing/concurrency rows and Node/hyper comparison rows present\n'
fi

group_fail=0
require_s3_fact handshake-row-h1 '| native `lean-standalone` h1 `handshake` cold c1 | 25 | 1,466,734.5 |'
require_s3_fact handshake-row-h2 '| native `lean-standalone` h2 `handshake` cold c1 | 25 | 2,014,353.3 |'
require_s3_fact handshake-row-std '| native `std-standalone` h1 `handshake` cold c1 | 25 | 403,096.8 |'
require_s3_fact handshake-delta-h1 '+665,800.3'
require_s3_fact handshake-delta-h2 '+1,202,663.8'
require_s3_fact handshake-delta-std '+93,347.6'
require_s3_fact handshake-cpu-setup 'Connection setup adds `~167-190` us client window CPU per request'
require_s3_fact handshake-penalty-h1 '2.6x` h1'
require_s3_fact handshake-penalty-h2 '`2.1x` h2'
require_s3_fact upload-row '| `lean-standalone` h1 `upload` c1 | 2,677 | 3,346.250 |'
require_s3_fact upload-h2-row '| `lean-standalone` h2 `upload` c1 | 1,133 | 1,416.250 |'
require_s3_fact streaming-row '| `lean-standalone` h2 `streaming` c1 | 1,046 | 1,307.500 |'
require_s3_fact subscription-row '| `lean-client-n1` h2 `subscription` c1 | 1,078 | 1,347.500 |'
require_s3_fact upload-source-calls 'source_open_calls=2,677'
require_s3_fact upload-source-next 'source_next_calls=24,093'
require_s3_fact streaming-open-p50 'h2_open_p50=66,366'
require_s3_fact streaming-pull-p50 'h2_pull_p50=608,278'
require_s3_fact streaming-pull-ratio 'pull is `9.2x` open p50'
require_s3_fact metered-row '| `lean-standalone` h1 `bodyless` c1 `--metered` diagnostic | 5,851 | 7,313.750 |'
require_s3_fact metered-tag '`cinv-meter`'
require_s3_fact metered-diagnostic 'diagnostic only, never headline'
require_s3_fact duplex-race 'completed=605 failed=1'
require_s3_fact duplex-unexpected 'unexpectedFrame'
require_s3_fact duplex-no-retry 'no retry-as-pass is used'
require_s3_fact duplex-anchor 'unexpectedFrame(data 121)'
require_s3_fact upload-c8-limit 'H2 `upload` at concurrency 8 produced no driver row in the timed attempt (empty stdout and stderr) and remains an unverified limitation, not a pass.'
require_s3_fact backpressure-refused 'H2 `backpressure` is refused by the investigation drivers and remains covered by the focused client harness'"'"'s validated-prefix rows.'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s3-facts-handshake: handshake, upload, streaming, subscription, metered, #211 duplex, and H2 upload c8 limitation facts present\n'
fi

group_fail=0
require_s3_fact callgrind-bucket-invariant "every category and bucket row is allocated exactly once by the summarizer's first-match symbol rule table, and the bucket totals plus \`other\` equal \`Ir total\`."
require_s3_fact callgrind-profile-count '31 successful native compiled profiles'
require_s3_fact callgrind-profile-total '33 successful profiles in total'
require_s3_fact callgrind-summary-h1 '| `lean-standalone` h1 `bodyless` native c1 (100) | 80,093,415 | 800,934.2 |'
require_s3_fact callgrind-summary-std '| `std-standalone` h1 `bodyless` native c1 (100) | 30,974,921 | 309,749.2 |'
require_s3_fact callgrind-summary-streaming '| `lean-standalone` h2 `streaming` native c1 (60) | 200,055,570 | 3,334,259.5 |'
require_s3_fact callgrind-bucket-row '| `lean-standalone` h1 bodyless (100) | 12,021.0 | 24,083.5 | 9,962.3 | 204,957.1 |'
require_s3_fact callgrind-bucket-streaming '| `lean-standalone` h2 streaming (60) | 17,007.0 |'
require_s3_fact callgrind-symbol-dec '| `lean-standalone` h1 bodyless (100) | `lean_dec_ref_cold` | 3,370.4 | 91,416.1 |'
require_s3_fact callgrind-symbol-mark '| `lean-standalone` h1 bodyless (100) | `lean_mark_mt` | 176.2 | 80,250.1 |'
require_s3_fact callgrind-symbol-streaming '| `lean-standalone` h2 streaming (60) | `lean_mark_mt` | 604.2 | 363,124.0 |'
require_s3_fact callgrind-top-symbols 'mi_free'
require_s3_fact callgrind-top-symbol-alloc 'lean_alloc_small_object_core'
require_s3_fact callgrind-top-symbol-crlf 'lp_http_Http_Wire_isCrlfAt'
require_s3_fact callgrind-top-symbol-mutex 'pthread_mutex_lock@@GLIBC_2.2.5'
require_s3_fact callgrind-bucket-calls '| `lean-standalone` h1 bodyless (100) | 251.0 | 448.4 | 375.0 | 4,292.6 | 8,991.6 | 0.0 | 534.8 | 0.0 | 65.1 | 36.6 | 951.0 |'
require_s3_fact callgrind-syscall-row '| `lean-standalone` h1 bodyless (100) | 3.1 | 3.0 | 123.1 | 123.1 | 33.0 | 2.0 | 4.0 | 2.0 | 4.0 | 2.0 | - |'
require_s3_fact callgrind-syscall-names 'uv_mutex_lock'
require_s3_fact callgrind-syscall-async 'uv_async_send'
require_s3_fact callgrind-syscall-timer 'uv_timer_start'
require_s3_fact callgrind-share-alloc '17.4%'
require_s3_fact callgrind-share-refcount '25.6%'
require_s3_fact callgrind-share-runtime '34.3%'
require_s3_fact callgrind-share-http '9.0%'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s3-facts-callgrind: callgrind attribution, bucket, top-symbol, call-count, and syscall-count facts present\n'
fi

group_fail=0
require_s3_fact surface-stand-h1 '| `lean-standalone` | h1 | bodyless c1 mc1 | 7,055.000 | 122.674 | 124.0 | 800,934.2 |'
require_s3_fact surface-n1-h1 '| `lean-client-n1` | h1 | bodyless c1 mc1 | 6,908.750 | 126.110 | 132.1 | 806,770.6 |'
require_s3_fact surface-n1-h2 '| `lean-client-n1` | h2 | bodyless c1 mc1 m8 | 4,516.250 | 204.700 | 207.6 | 816,241.3 |'
require_s3_fact surface-originpool '| `lean-originpool` | h2 | bodyless c8 mc1 m8 | 5,210.000 | 1,382.532 | 172.7 | 812,226.7 |'
require_s3_fact surface-std-h1 '| `std-standalone` | h1 | bodyless c1 mc1 | 4,871.250 | 202.786 | 195.0 | 309,749.2 |'
require_s3_fact surface-std-c8 '| `std-standalone` | h1 | bodyless c8 mc1 | 4,430.000 | 1,593.223 | 206.0 | 309,749.2 |'
require_s3_fact surface-std-ratio 'TransportStd` executes `2.6x` fewer instructions per request than LeanIn h1 `bodyless`'
require_s3_fact surface-std-ir '309,749.2'
require_s3_fact explanation-floor '`~1.0-1.5` ms per-request floor'
require_s3_fact explanation-runtime-other '`runtime-other`'
require_s3_fact explanation-node-ratio '`3.1x` slower than Node h1 default'
require_s3_fact explanation-hyper-ratio '`10.2x` below `hyper-h2-single` c32'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s3-facts-surface: per-surface comparison and explanation facts present\n'
fi

group_fail=0
require_s3_fact rank-row-1 '| 1 | Move client benchmark rows to native compiled drivers and separate in-window CPU from startup |'
require_s3_fact rank-row-2 '| 2 | Cut per-request Lean allocations and refcounts in the client/Http path'
require_s3_fact rank-row-3 '| 3 | Client direct/compiled raw-leaf/coalesced-write fast path mirroring serving fast paths'
require_s3_fact rank-row-4 '| 4 | Streaming and subscription pull fast path'
require_s3_fact rank-row-5 '| 5 | Connection setup cold path'
require_s3_fact rank-row-6 '| 6 | H1 pool/`maxConnections` tuning and multi-worker defaults'
require_s3_fact rank-row-7 '| 7 | Smaller: reduce driver request construction and schedule-wait overhead in benchmark drivers'
require_rank_row() {
  if ! printf '%s\n' "$s3_section" | grep -Fqx -- "$2"; then
    printf 'FAIL ranked-candidates: missing exact row binding %s (title/impact-with-operands/risk/evidence cells)\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_rank_row rank-row-1-full '| 1 | Move client benchmark rows to native compiled drivers and separate in-window CPU from startup | Measurement validity: native `lean-standalone` c1 is `15,668,281.7` interpreted h1 `bodyless` Ir/req / `800,934.2` native h1 `bodyless` Ir/req = `19.6x` fewer Ir/req (`41,114,127.0` interpreted h2 `bodyless` Ir/req / `811,689.5` native h2 `bodyless` Ir/req = `50.6x` h2), `3,346.250` native h1 `upload` c1 req/s / `92.500` interpreted h1 `upload` c1 req/s = `36.2x` faster throughput, and timing p50 drops from `1,129.841` us interpreted h1 `bodyless` c1 (`1,129.841` interpreted us / `122.674` native us = `9.2x`) to `122.674` us native h1 and from `1,922.560` us interpreted h2 `bodyless` c1 (`1,922.560` interpreted us / `208.537` native us = `9.2x`) to `208.537` us native h2; fixes baseline claims that otherwise attribute interpreter time to the client | Low | Execution-mode tables above; native `pre_window_cpu_s` `0.14-0.21` s (campaign rows) vs interpreted `~1.88-2.09` s; compare `client_cpu_s` `2.8-6.1` s; `--native` drivers and `execution=interpreted\|native` metadata |'
require_rank_row rank-row-2-full '| 2 | Cut per-request Lean allocations and refcounts in the client/Http path (records, closures, arrays, Join/latch cells; header parse/encode `isCrlfAt`/`repeat` loops) | `alloc` + `refcount-mark` are `17.4% + 25.6% = 43.0%` of native h1 `bodyless` Ir (`13,905,225 / 80,093,415 = 17.4%` alloc, `20,495,715 / 80,093,415 = 25.6%` refcount-mark), with `8,991.6 = 899,163 / 100` alloc calls/req and `4,292.6 = 429,255 / 100` refcount calls/req; streaming reaches `36,311.9 = 2,178,712 / 60` alloc calls/req and `19,935.2 = 1,196,110 / 60` refcount calls/req; `http-protocol` is `72,061.5 = 7,206,148 / 100` Ir/req h1, with `isCrlfAt` `15,922.0 = 1,592,200 / 100` Ir/req and `repeat` helpers `26,775.0 = (1,064,400 + 955,200 + 657,900) / 100` Ir/req in std; high impact on all workloads | Medium | Native summary/bucket tables; top-symbol table (`lean_dec_ref_cold`, `lean_mark_mt`, `mi_free`, `lean_alloc_small_object_core`, `isCrlfAt`, `repeat`); `Http/Wire.lean` parse/encode symbols |'
require_rank_row rank-row-3-full '| 3 | Client direct/compiled raw-leaf/coalesced-write fast path mirroring serving fast paths, reducing awaited raw send/recv `PinnedEntry`/stop, `IO.Ref`/latch, machine-cell, and uv mutex/async/timer operations | The wait/control buckets sum to `7,444,737 / 80,093,415 = 9.3%` of h1 `bodyless` Ir (`awaited 1,202,100 / 80,093,415 = 1.50% + pinned/stop 2,408,352 / 80,093,415 = 3.01% + io-ref 996,230 / 80,093,415 = 1.24% + machine-cell 2,268,483 / 80,093,415 = 2.83% + h1-pool 415,376 / 80,093,415 = 0.52% + driver 154,196 / 80,093,415 = 0.19%`), and h2 wait/control is `5,032,338 / 81,168,953 = 6.20%` or `7,281,936 / 81,168,953 = 8.97%` with stream-dispatch `2,249,598 / 81,168,953 = 2.77%`; mutex locks are `123.1 = 12,310 / 100` h1 and `209.0 = 20,900 / 100` h2 per request, streaming `897.0 = 53,820 / 60` mutex locks and `18.0 = 1,080 / 60` timer starts per request; moderate bodyless, high streaming/subscription impact; preserves flow control, ordering, cancel, and #211 semantics | Medium/High | `packages/transport-leanin/TransportLeanin/Client/Runtime.lean:384-414` (`PinnedEntry`), `packages/transport-leanin/TransportLeanin/Client/Runtime.lean:419-451` (`Latch`/`IO.Ref`/`Join.onReady`), `packages/transport-leanin/TransportLeanin/Client/Runtime.lean:494-495` (`newStopTask`); `packages/transport-leanin/TransportLeanin/Client/H2Connection.lean:300-331` (`runPinnedMachine`/`recvWithMachine`/`recvWith?`), `packages/transport-leanin/TransportLeanin/Client/H2Connection.lean:533-700` (`openReader`/`pullNext`/event actions); bucket/syscall tables above |'
require_rank_row rank-row-4-full '| 4 | Streaming and subscription pull fast path (batch/coalesce response pulls, reduce per-pull allocation and dispatch) | 8 pulls per request dominate: `h2_pull_p50` `608.3` us vs `h2_open_p50` `66.4` us (`608,278 / 66,366 = 9.2x`); `Ir/req` `3,334,259.5 = 200,055,570 / 60` vs `811,689.5 = 81,168,953 / 100` bodyless (difference `+2,522,570.0`); `36,311.9 = 2,178,712 / 60` alloc calls/req; streaming/subscription `1,307.5`/`1,347.5` req/s; high impact on streaming, subscription, and duplex | Medium/High | Streaming stage/source timing and profile rows; `stream-dispatch` bucket `91,968.9 = 5,518,134 / 60` Ir/req / `1,416.0 = 84,960 / 60` calls/req; `body-source-reader` `6,632.0 = 397,920 / 60` Ir/req; `packages/transport-leanin/TransportLeanin/Client/H2Connection.lean:533-700` `openReader`/`pullNext` |'
require_rank_row rank-row-5-full '| 5 | Connection setup cold path (reuse setup artifacts, avoid repeated connection/session bookkeeping, HPACK/header initialization) | Cold `handshake` adds `1,466,734.5` h1 `handshake` cold Ir/req - `800,934.2` h1 `bodyless` Ir/req = `+665,800.3` h1 Ir/req, `2,014,353.3` h2 `handshake` cold Ir/req - `811,689.5` h2 `bodyless` Ir/req = `+1,202,663.8` h2 Ir/req, and `403,096.8` std h1 `handshake` cold Ir/req - `309,749.2` std h1 `bodyless` Ir/req = `+93,347.6` std Ir/req (campaign 3 `lean-client-n1` adds `1,472,795.6` h1 `handshake` cold Ir/req - `808,970.2` h1 `handshake` reuse Ir/req = `+663,825.4` n1 h1 Ir/req and `2,022,660.0` h2 `handshake` cold Ir/req - `814,676.1` h2 `handshake` reuse Ir/req = `+1,207,983.9` n1 h2 Ir/req), and `299.2` h1 cold us/req - `120.6` h1 reuse us/req = `178.6` h1 us/req, `363.9` h2 cold us/req - `196.7` h2 reuse us/req = `167.2` h2 us/req, `377.6` std h1 cold us/req - `188.0` std h1 reuse us/req = `189.6` std us/req, `405.2` n1 h1 cold us/req - `152.9` n1 h1 reuse us/req = `252.3` n1 h1 us/req, `516.2` n1 h2 cold us/req - `217.3` n1 h2 reuse us/req = `298.9` n1 h2 us/req client CPU; throughput penalty `7,775.000` h1 `handshake` reuse req/s / `2,966.250` h1 `handshake` cold req/s = `2.6x` (`lean-standalone` c1), `4,830.000` h2 `handshake` reuse req/s / `2,301.250` h2 `handshake` cold req/s = `2.1x` (`lean-standalone` c1), `5,185.000` std h1 `handshake` reuse req/s / `2,482.500` std h1 `handshake` cold req/s = `2.1x`, `5,233.750` `lean-client-n1` h1 `handshake` reuse req/s / `1,820.000` `lean-client-n1` h1 `handshake` cold req/s = `2.9x`, `3,796.250` `lean-client-n1` h2 `handshake` reuse req/s / `1,428.750` `lean-client-n1` h2 `handshake` cold req/s = `2.7x`; high impact on handshake/cold workloads | Medium | Handshake cold/reuse timing and callgrind tables; `stand-h2-handshake-cold` top HPACK loop symbol; compare cold/reuse rows |'
require_rank_row rank-row-6-full '| 6 | H1 pool/`maxConnections` tuning and multi-worker defaults | `h1-pool-queue` is only `415,376` h1 `bodyless` Ir / `80,093,415` total h1 `bodyless` Ir = `0.5%` of h1 `bodyless` Ir, but `maxConnections=4` at c8 improves single-lane throughput `(10,793.750` h1 `bodyless` c8 `maxConnections=4` req/s - `7,957.500` h1 `bodyless` c8 `maxConnections=1` req/s) / `7,957.500` h1 `bodyless` c8 `maxConnections=1` req/s = `35.6%` (`7,957.5` -> `10,793.75` req/s) and lowers p50 `944.3` h1 `bodyless` c8 `maxConnections=1` us - `754.6` h1 `bodyless` c8 `maxConnections=4` us = `189.7` us; `n4` lanes reach `19,465` h1 / `14,472.5` h2 under the 4-core quota (`19,465.000` `lean-client-n4` h1 `bodyless` c8 timing req/s / `6,908.750` `lean-client-n1` h1 `bodyless` c1 timing req/s = `2.8x` h1, and `14,472.500` `lean-client-n4` h2 `bodyless` c8 timing req/s / `4,516.250` `lean-client-n1` h2 `bodyless` c1 timing req/s = `3.2x` h2), with measured `n4` Ir/req `896,749.2` h1 / `959,073.6` h2 vs `n1` c8 `806,770.6` / `816,241.3` (`896,749.2` `lean-client-n4` h1 `bodyless` c8 Ir/req / `806,770.6` `lean-client-n1` h1 `bodyless` c8 Ir/req = `1.11x` h1; `959,073.6` `lean-client-n4` h2 `bodyless` c8 Ir/req / `816,241.3` `lean-client-n1` h2 `bodyless` c8 Ir/req = `1.18x` h2); `n8` is quota-limited (`17,207.500` `lean-client-n8` h1 `bodyless` c8 timing req/s / `19,465.000` `lean-client-n4` h1 `bodyless` c8 timing req/s = `0.88x` h1; `13,755.000` `lean-client-n8` h2 `bodyless` c8 timing req/s / `14,472.500` `lean-client-n4` h2 `bodyless` c8 timing req/s = `0.95x` h2) | Low/Medium | Native timing campaign 1/2 tables; campaign 4 native profiles and per-surface rows; compare h1 `default`/`1`/`4` rows; `packages/transport-leanin/TransportLeanin/Client/H1Pool.lean:171-210` (lane queue/wake), `packages/transport-leanin/TransportLeanin/Client/H1Pool.lean:243-304` (acquire/queue); caller/benchmark configuration guidance |'
require_rank_row rank-row-7-full '| 7 | Smaller: reduce driver request construction and schedule-wait overhead in benchmark drivers | `driver-schedule-wait` is `154,196 / 80,093,415 = 0.2%` of h1 bodyless Ir; not a production lever, included only to keep driver overhead distinct from client work | Low | Native bucket table; `driver-schedule-wait` calls/req `36.6 = 3,665 / 100` h1 / `39.2 = 3,917 / 100` h2; benchmark driver templates under `bench/scripts/` |'
require_s3_fact rank-anchor-wire 'Http/Wire.lean'
require_s3_fact rank-anchor-h2conn 'packages/transport-leanin/TransportLeanin/Client/H2Connection.lean:533-700'
require_s3_fact rank-anchor-h1pool-1 'packages/transport-leanin/TransportLeanin/Client/H1Pool.lean:171-210'
require_s3_fact rank-anchor-h1pool-2 'packages/transport-leanin/TransportLeanin/Client/H1Pool.lean:243-304'
require_s3_fact upstream-261a '#261 A was adopted in `v0.26.1`'
require_s3_fact upstream-261b 'the deferred #261 B remains open'
require_s3_fact upstream-issues '#217, #224, #233, #254'
require_s3_fact upstream-211 'Fix the known #211 HTTP/2 duplex receive-cancellation race before any duplex performance work'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s3-facts-candidates: ranked fix candidates table and LeanIn upstream asks (#261 A/B, #211) present\n'
fi

group_fail=0
require_s3_fact limits-never-asserted 'Values are recorded, never asserted.'
require_s3_fact limits-no-reference 'No reference-instance rows are recorded here'
require_s3_fact limits-callgrind-not-wall 'Callgrind `Ir` is instruction attribution, not wall-clock timing; valgrind perturbs execution.'
require_s3_fact limits-classifier 'fixed first-match symbol classifier'
require_s3_fact limits-transportstd '`TransportStd` exposes no streaming, duplex, subscription, or per-worker route'
require_s3_fact limits-h1-body 'H1 body-read cost inside `run` is not publicly separable'
require_s3_fact limits-metered 'Metered executor rows add per-item clock/lock overhead and are diagnostic only, never headline throughput.'
require_s3_fact limits-211 'The issue #211 production race is untouched.'
require_s3_fact limits-no-production 'No production client, server, runtime, protocol, or package source changed; no client optimization is delivered here.'
require_s3_fact cadence-remeasure 'Re-measure this section when the client facade, the LeanIn runtime or pin, the Http wire codec, the peer, the investigation scripts, or the benchmark construction changes'
require_s3_fact ratio-ir-per-req 'Ir/req = Ir total / 3'
require_s3_fact ratio-ir-per-req-100 'Ir/req = Ir total / 100'
require_s3_fact ratio-runtime-share 'runtime-other share = runtime-other Ir / Ir total * 100%'
require_s3_fact ratio-alloc-calls 'alloc calls/req = 418,163 / 25'
require_s3_fact ratio-throughput-native 'native req/s / interpreted req/s'
require_s3_fact ratio-cpu-per-req 'CPU/req = window_cpu_s * 1e6 / completed'
require_s3_fact ratio-cpu-wall 'CPU/wall = window_cpu_s / wall_s'
require_s3_fact ratio-p50-us 'p50 (us) = p50_ns / 1000'
require_s3_fact ratio-calls-per-req 'calls/req = calls / requests'
require_s3_fact ratio-ir 'Ir/req = Ir / requests'
require_s3_fact ratio-syscall-calls 'calls/req = syscall calls / requests'
require_s3_fact ratio-bucket-ir 'bucket Ir/req = bucket Ir / 100'
require_s3_fact ratio-bucket-calls 'bucket calls/req = bucket calls / 100'
require_s3_fact ratio-pull-open 'h2_pull_p50 / h2_open_p50 = 608,278 / 66,366'
require_s3_fact ratio-alloc-ir 'alloc Ir/req = 13,905,225 / 100'
require_s3_fact ratio-surface-cpu 'CPU/req = 0.700 * 1e6 / 5,644'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s3-facts-limits: limits, residual uncertainty, cadence, and ratio definition facts present\n'
fi

group_fail=0
require_s3_fact campaign3-raw 'campaign3/` holds the additional native timing and profile logs and their per-run directories'
require_s3_fact campaign3-git-head '`git_head=5864fc1dd36f7a18afa47f950bb28c89820bdda5`'
require_s3_fact campaign3-count-sentence 'together the campaigns cover 31 native profiles (11 from campaigns 1-2, 14 from campaign 3, and 6 from campaign 4) plus 2 interpreted baselines, 33 profiles in total'
require_s3_fact campaign3-total-sentence 'the 31 successful native compiled profiles (the two interpreted profiles are shown separately above, 33 successful profiles in total)'
require_s3_fact campaign3-per-run-dir '`.lake/build/client-investigation/run.XXXXXX/Driver.lean`'
require_s3_fact campaign3-parent-cleanup 'removes only that directory (and the parent when it created it and it is empty)'
require_s3_fact campaign3-cache-validation 'validates the materialized and cached `leanin`/`sc_tls` git HEADs against the adapter manifest revisions and refreshes any stale cached dependency'
require_s3_fact campaign3-selection-h2-upload 'campaign 3 adds `lean-standalone` h2 `upload` (`60`/`10`)'
require_s3_fact campaign3-selection-n1 '`lean-client-n1` h1/h2 `upload` and `streaming` (`60`/`10`)'
require_s3_fact campaign3-selection-n1-handshake '`lean-client-n1` h1/h2 `handshake` `cold` (`25`/`10`) and `reuse` (`50`/`10`)'
require_s3_fact campaign3-selection-std-upload '`std-standalone` h1 `upload` (`60`/`10`)'
require_s3_fact campaign3-selection-std-handshake '`std-standalone` h1 `handshake` `reuse` (`50`/`10`)'
require_s3_fact campaign3-summary-profiles "Campaign 3's 14 additional native profiles"
require_s3_fact campaign3-summary-http 'http-protocol` share is `1.0-16.7%` across thirteen of the fourteen profiles and `23.3%` on `std-standalone` h1 `handshake` reuse'
require_s3_fact campaign3-summary-http-exception '`23.3%` on `std-standalone` h1 `handshake` reuse'
require_s3_fact campaign3-summary-body 'body-source-reader` is nonzero on upload profiles (`771.0` Ir/req h2 LeanIn, `1,594.0` Ir/req std h1)'
require_s3_fact campaign3-summary-dispatch 'stream dispatch is `105,507.1` Ir/req on h2 upload'
require_s3_fact campaign3-timing-n1-h1-upload '| `lean-client-n1` h1 upload c1 mc1 m1 | 2,702 | 3,377.500 | 253.153 | 1,030.593 |'
require_s3_fact campaign3-timing-n1-h2-upload '| `lean-client-n1` h2 upload c1 mc1 m8 | 970 | 1,212.500 | 751.091 | 2,988.252 |'
require_s3_fact campaign3-timing-n1-h1-streaming '| `lean-client-n1` h1 streaming c1 mc1 m1 | 1,338 | 1,672.500 | 389.743 | 1,997.344 |'
require_s3_fact campaign3-timing-n1-h2-streaming '| `lean-client-n1` h2 streaming c1 mc1 m8 | 764 | 955.000 | 901.066 | 3,526.277 |'
require_s3_fact campaign3-timing-n1-h1-cold '| `lean-client-n1` h1 handshake cold c1 mc1 m1 | 1,456 | 1,820.000 | 447.101 | 3,166.842 |'
require_s3_fact campaign3-timing-n1-h1-reuse '| `lean-client-n1` h1 handshake reuse c1 mc1 m1 | 4,187 | 5,233.750 | 154.233 | 1,036.735 |'
require_s3_fact campaign3-timing-n1-h2-cold '| `lean-client-n1` h2 handshake cold c1 mc1 m8 | 1,143 | 1,428.750 | 572.871 | 3,500.538 |'
require_s3_fact campaign3-timing-n1-h2-reuse '| `lean-client-n1` h2 handshake reuse c1 mc1 m8 | 3,037 | 3,796.250 | 225.520 | 1,492.814 |'
require_s3_fact campaign3-timing-std-upload '| `std-standalone` h1 upload c1 mc1 m1 | 20 | 25.000 | 41,871.877 | 44,096.194 |'
require_s3_fact campaign3-timing-stand-h1-streaming '| `lean-standalone` h1 streaming c1 mc1 m1 | 3,664 | 4,580.000 | 200.171 | 417.515 |'
require_s3_fact campaign3-timing-std-limit '`std-standalone` h1 `upload` recorded only `20` requests at `25.000` req/s with p50 `41,871.9` us'
require_s3_fact campaign3-timing-std-limit-cause 'while its driver source calls remain cheap (`source_open_ns` `6,675`, `source_next_ns` `41,762` over `20`/`180` calls)'
require_s3_fact campaign3-timing-std-limit-observed 'the cause of that wall-time gap is not isolated by these rows and is recorded as an observed limitation'
require_s3_fact campaign3-handshake-n1-cold '`lean-client-n1` h1 `handshake` cold is `1,820` req/s (p50 `447.1` us, CPU/req `405.2` us) versus reuse `5,233.75` req/s'
require_s3_fact campaign3-handshake-penalty '`2.9x` throughput penalty'
require_s3_fact campaign3-handshake-reuse-row '| native `lean-standalone` h1 `handshake` reuse c1 | 50 | 802,904.7 | +1,970.5 |'
require_s3_fact campaign3-handshake-n1-cold-row '| native `lean-client-n1` h1 `handshake` cold c1 | 25 | 1,472,795.6 | +666,025.0 |'
require_s3_fact campaign3-handshake-n1-reuse-row '| native `lean-client-n1` h1 `handshake` reuse c1 | 50 | 808,970.2 | +2,199.6 |'
require_s3_fact campaign3-handshake-n1-h2-cold-row '| native `lean-client-n1` h2 `handshake` cold c1 | 25 | 2,022,660.0 | +1,206,418.7 |'
require_s3_fact campaign3-handshake-n1-h2-reuse-row '| native `lean-client-n1` h2 `handshake` reuse c1 | 50 | 814,676.1 | -1,565.2 |'
require_s3_fact campaign3-handshake-std-reuse-row '| native `std-standalone` h1 `handshake` reuse c1 | 50 | 312,963.4 | +3,214.2 |'
require_s3_fact campaign3-handshake-delta-prose 'cold adds `+666,025.0` Ir/req h1 and `+1,206,418.7` Ir/req h2'
require_s3_fact campaign3-handshake-std-prose '`std-standalone` h1 reuse drops from `403,096.8` cold to `312,963.4` Ir/req'
require_s3_fact campaign3-workload-n1-h1-upload '| `lean-client-n1` h1 `upload` c1 | 2,702 | 3,377.500 | 253.153 | 1,030.593 |'
require_s3_fact campaign3-workload-n1-h2-upload '| `lean-client-n1` h2 `upload` c1 | 970 | 1,212.500 | 751.091 | 2,988.252 |'
require_s3_fact campaign3-workload-std-upload '| `std-standalone` h1 `upload` c1 | 20 | 25.000 | 41,871.877 | 44,096.194 |'
require_s3_fact campaign3-workload-stand-h1-streaming '| `lean-standalone` h1 `streaming` c1 | 3,664 | 4,580.000 | 200.171 | 417.515 |'
require_s3_fact campaign3-workload-n1-h1-streaming '| `lean-client-n1` h1 `streaming` c1 | 1,338 | 1,672.500 | 389.743 | 1,997.344 |'
require_s3_fact campaign3-workload-n1-h2-streaming '| `lean-client-n1` h2 `streaming` c1 | 764 | 955.000 | 901.066 | 3,526.277 |'
require_s3_fact campaign3-workload-source-open-n1 'source_open_calls=2,702'
require_s3_fact campaign3-workload-source-next-n1 'source_next_calls=24,318'
require_s3_fact campaign3-workload-source-open-h2 'source_open_calls=970'
require_s3_fact campaign3-workload-source-open-std 'source_open_calls=20'
require_s3_fact campaign3-workload-source-next-std 'source_next_calls=180'
require_s3_fact campaign3-streaming-open-p50 'h2_open_p50=85,873'
require_s3_fact campaign3-streaming-pull-p50 'h2_pull_p50=812,338'
require_s3_fact campaign3-streaming-pull-ratio 'pull is `9.5x` open p50'
require_s3_fact campaign3-streaming-pull-formula 'h2_pull_p50 / h2_open_p50 = 812,338 / 85,873'
require_s3_fact campaign3-workload-wall-gap 'wall gap not isolated'
require_s3_fact campaign3-workload-prose-upload '`lean-standalone` h2 `upload` is `3,023,905.1` Ir/req (`181,434,305 / 60`)'
require_s3_fact campaign3-workload-prose-std '`std-standalone` h1 `upload` is `448,835.2` Ir/req'
require_s3_fact campaign3-workload-prose-body '`body-source-reader` `1,594.0` Ir/req'
require_s3_fact campaign3-workload-prose-dispatch '`stream-dispatch` `105,470.5-105,507.1` Ir/req'
require_s3_fact campaign3-workload-window '`25-60` requests per gated window'
require_s3_fact campaign3-summary-h2-upload '| `lean-standalone` h2 `upload` native c1 (60) | 181,434,305 | 3,023,905.1 |'
require_s3_fact campaign3-summary-h1-streaming '| `lean-standalone` h1 `streaming` native c1 (60) | 124,984,373 | 2,083,072.9 |'
require_s3_fact campaign3-summary-stand-reuse '| `lean-standalone` h1 `handshake` reuse native c1 (50) | 40,145,233 | 802,904.7 |'
require_s3_fact campaign3-summary-n1-h1-upload '| `lean-client-n1` h1 `upload` native c1 (60) | 76,033,041 | 1,267,217.4 |'
require_s3_fact campaign3-summary-n1-h2-upload '| `lean-client-n1` h2 `upload` native c1 (60) | 182,030,539 | 3,033,842.3 |'
require_s3_fact campaign3-summary-n1-h2-streaming '| `lean-client-n1` h2 `streaming` native c1 (60) | 200,814,614 | 3,346,910.2 |'
require_s3_fact campaign3-summary-std-upload '| `std-standalone` h1 `upload` native c1 (60) | 26,930,111 | 448,835.2 |'
require_s3_fact campaign3-summary-std-reuse '| `std-standalone` h1 `handshake` reuse native c1 (50) | 15,648,171 | 312,963.4 |'
require_s3_fact campaign3-summary-n1-cold '| `lean-client-n1` h1 `handshake` cold native c1 (25) | 36,819,891 | 1,472,795.6 |'
require_s3_fact campaign3-bucket-h2-upload '| `lean-standalone` h2 upload (60) | 23,866.8 | 47,609.1 | 49,607.6 | 730,686.3 |'
require_s3_fact campaign3-bucket-h1-streaming '| `lean-standalone` h1 streaming (60) | 13,023.0 | 25,422.2 | 10,390.9 | 272,481.3 |'
require_s3_fact campaign3-bucket-n1-h2-upload '| `lean-client-n1` h2 upload (60) | 23,303.9 | 47,217.3 | 49,620.2 | 734,209.9 |'
require_s3_fact campaign3-bucket-n1-h1-streaming '| `lean-client-n1` h1 streaming (60) | 13,023.0 | 25,475.9 | 10,653.8 | 274,627.7 |'
require_s3_fact campaign3-bucket-std-upload '| `std-standalone` h1 upload (60) | 579.0 | 0.0 | 2,294.7 | 62,835.1 | 73,699.6 | 1,594.0 | 977.0 | 0.0 | 1,335.0 |'
require_s3_fact campaign3-bucket-std-reuse '| `std-standalone` h1 handshake reuse (50) | 579.0 | 0.0 | 779.5 | 44,159.6 |'
require_s3_fact campaign3-symbol-h2-upload '| `lean-standalone` h2 upload (60) | `lean_mark_mt` | 517.5 | 319,629.2 |'
require_s3_fact campaign3-symbol-h1-streaming '| `lean-standalone` h1 streaming (60) | `mi_free` | 11,704.1 | 234,120.0 |'
require_s3_fact campaign3-symbol-n1-h1-upload '| `lean-client-n1` h1 upload (60) | `lean_dec_ref_cold` | 6,129.5 | 140,119.1 |'
require_s3_fact campaign3-symbol-n1-h2-reuse '| `lean-client-n1` h2 handshake reuse (50) | `lean_mark_mt` | 129.5 | 92,626.9 |'
require_s3_fact campaign3-symbol-std-upload '| `std-standalone` h1 upload (60) | `lean_dec_ref_cold` | 660.9 | 36,283.8 |'
require_s3_fact campaign3-bucket-calls-h2-upload '| `lean-standalone` h2 upload (60) | 360.6 | 894.8 | 1,757.0 | 17,403.4 |'
require_s3_fact campaign3-bucket-calls-n1-h2-upload '| `lean-client-n1` h2 upload (60) | 353.1 | 888.8 | 1,755.8 | 17,471.2 |'
require_s3_fact campaign3-bucket-calls-std-upload '| `std-standalone` h1 upload (60) | 4.0 | 0.0 | 102.8 | 1,136.0 |'
require_s3_fact campaign3-syscall-h2-upload '| `lean-standalone` h2 upload (60) | 15.6 | 26.4 | 805.3 | 805.3 | 198.4 |'
require_s3_fact campaign3-syscall-n1-h2-streaming '| `lean-client-n1` h2 streaming (60) | 19.1 | 35.0 | 897.2 |'
require_s3_fact campaign3-syscall-std-upload '| `std-standalone` h1 upload (60) | 12.8 | 20.7 | 33.8 | 35.5 | 12.3 |'
require_s3_fact campaign3-surface-n1-h1-upload '| `lean-client-n1` | h1 | h1 `upload` c1 mc1 | 3,377.500 | 253.153 | 236.9 | 1,267,217.4 |'
require_s3_fact campaign3-surface-n1-h2-upload '| `lean-client-n1` | h2 | h2 `upload` c1 mc1 m8 | 1,212.500 | 751.091 | 721.6 | 3,033,842.3 |'
require_s3_fact campaign3-surface-n1-h1-streaming '| `lean-client-n1` | h1 | h1 `streaming` c1 mc1 | 1,672.500 | 389.743 | 306.4 | 2,091,589.4 |'
require_s3_fact campaign3-surface-n1-h2-streaming '| `lean-client-n1` | h2 | h2 `streaming` c1 mc1 m8 | 955.000 | 901.066 | 811.5 | 3,346,910.2 |'
require_s3_fact campaign3-surface-n1-h1-cold '| `lean-client-n1` | h1 | h1 `handshake` cold c1 mc1 | 1,820.000 | 447.101 | 405.2 | 1,472,795.6 |'
require_s3_fact campaign3-surface-n1-h1-reuse '| `lean-client-n1` | h1 | h1 `handshake` reuse c1 mc1 | 5,233.750 | 154.233 | 152.9 | 808,970.2 |'
require_s3_fact campaign3-surface-n1-h2-cold '| `lean-client-n1` | h2 | h2 `handshake` cold c1 mc1 m8 | 1,428.750 | 572.871 | 516.2 | 2,022,660.0 |'
require_s3_fact campaign3-surface-n1-h2-reuse '| `lean-client-n1` | h2 | h2 `handshake` reuse c1 mc1 m8 | 3,796.250 | 225.520 | 217.3 | 814,676.1 |'
require_s3_fact campaign3-surface-std-upload '| `std-standalone` | h1 | h1 `upload` c1 mc1 | 25.000 | 41,871.877 | 1000.0 | 448,835.2 |'
require_s3_fact campaign3-surface-stand-streaming '| `lean-standalone` | h1 | h1 `streaming` c1 mc1 | 4,580.000 | 200.171 | 204.7 | 2,083,072.9 |'
require_s3_fact campaign3-surface-prose 'Campaign 3 adds the non-bodyless surface comparisons.'
require_s3_fact campaign3-surface-prose-std '`std-standalone` h1 `upload` is `448,835.2` Ir/req (`1.45x` its `309,749.2` bodyless row)'
require_s3_fact campaign3-surface-prose-limitation 'observed wall-time gap whose cause is not isolated by these rows and is recorded as a limitation'
require_s3_fact campaign3-limits-fill 'Campaign 3'"'"'s 14 native profiles and 10 timing rows fill the `upload`, `streaming`, and `handshake` coverage for `lean-standalone`, `lean-client-n1`, and `std-standalone`'
require_s3_fact campaign3-limits-gap 'the `std-standalone` h1 `upload` timing gap (`20` requests, p50 `41,871.9` us) is recorded as an observed limitation, not explained by instruction count'
require_s3_fact campaign3-limits-window 'The campaign 3 native profiles use `25-60` requests per gated window (the `handshake` cold rows `25` requests over `10` warmup; the other campaign 3 profiles `50` or `60` requests over `10` warmup)'
require_s3_fact campaign3-limits-native 'All campaign 3 rows are native (`execution=native`) and were collected with the working-tree script fixes for per-run driver directories and native dependency pin validation at `git_head=5864fc1dd36f7a18afa47f950bb28c89820bdda5`'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s3-facts-campaign3: campaign3 profile counts, selection, raw path, script-fix construction, and added native rows/facts present\n'
fi

group_fail=0
require_s3_fact campaign4-raw '`campaign4/` holds the 6 additional native `lean-client-n2`/`n4`/`n8` h1/h2 `bodyless` profiles and their per-run directories, logs, rows and metadata.'
require_s3_fact campaign4-git-head 'Campaign 4 native profile raw metadata records `git_head=f6944ec05f3a287ebb046385cee2782111661bc3` and `native_provenance=53e080ff2892da3a1b73507d00350199c827be5c3f483faf82b47fa8333b61f6`'
require_s3_fact campaign4-cpus 'with client CPUs `25-28`'
require_s3_fact campaign4-selection 'campaign 4 adds `lean-client-n2`, `n4` and `n8` h1/h2 `bodyless` concurrency 8 (`80`/`20`)'
require_s3_fact campaign4-pinning 'campaign 4 profiles are pinned `server=24;client=25-28`'
require_s3_fact campaign4-count-sentence 'together the campaigns cover 31 native profiles (11 from campaigns 1-2, 14 from campaign 3, and 6 from campaign 4) plus 2 interpreted baselines, 33 profiles in total'
require_s3_fact campaign4-total-sentence 'the 31 successful native compiled profiles (the two interpreted profiles are shown separately above, 33 successful profiles in total)'
require_s3_fact campaign4-prose 'Campaign 4 adds six 80-request native profiles (`lean-client-n2`, `n4`, `n8`, h1/h2 `bodyless`, concurrency 8): their `Ir/req` ranges from `843,383.9` (`n2` h1) to `1,132,563.5` (`n8` h2), with `alloc calls/req` `9,392.3-10,629.4` and refcount calls/req `4,540.0-5,305.7`'
require_s3_fact campaign4-prose-shares '`http-protocol` shares `2.9-8.5%` and `other` shares `1.9-8.0%`'
require_s3_fact campaign4-summary-n2-h1 '| `lean-client-n2` h1 `bodyless` native c8 (80) | 67,470,710 | 843,383.9 |'
require_s3_fact campaign4-summary-n4-h1 '| `lean-client-n4` h1 `bodyless` native c8 (80) | 71,739,934 | 896,749.2 |'
require_s3_fact campaign4-summary-n8-h1 '| `lean-client-n8` h1 `bodyless` native c8 (80) | 79,846,395 | 998,079.9 |'
require_s3_fact campaign4-summary-n2-h2 '| `lean-client-n2` h2 `bodyless` native c8 (80) | 69,096,586 | 863,707.3 |'
require_s3_fact campaign4-summary-n4-h2 '| `lean-client-n4` h2 `bodyless` native c8 (80) | 76,725,886 | 959,073.6 |'
require_s3_fact campaign4-summary-n8-h2 '| `lean-client-n8` h2 `bodyless` native c8 (80) | 90,605,077 | 1,132,563.5 |'
require_s3_fact campaign4-surface-n2-h1 '| `lean-client-n2` | h1 | bodyless c8 m1, CPUs 25-28 | 11,917.500 | 142.081 | 137.4 | 843,383.9 | 9,394.0 | 4,540.0 | 450.7 |'
require_s3_fact campaign4-surface-n2-h2 '| `lean-client-n2` | h2 | bodyless c8 m8, CPUs 25-28 | 8,426.250 | 210.922 | 206.2 | 863,707.3 | 9,392.3 | 4,639.7 | 237.6 |'
require_s3_fact campaign4-surface-n4-h1 '| `lean-client-n4` | h1 | bodyless c8 m1, CPUs 25-28 | 19,465.000 | 178.320 | 167.0 | 896,749.2 | 9,594.9 | 4,700.5 | 452.6 |'
require_s3_fact campaign4-surface-n4-h2 '| `lean-client-n4` | h2 | bodyless c8 m8, CPUs 25-28 | 14,472.500 | 261.599 | 235.8 | 959,073.6 | 9,902.7 | 4,907.9 | 241.1 |'
require_s3_fact campaign4-surface-n8-h1 '| `lean-client-n8` | h1 | bodyless c8 m1, CPUs 25-28 | 17,207.500 | 409.060 | 188.9 | 998,079.9 | 9,955.7 | 4,959.4 | 457.3 |'
require_s3_fact campaign4-surface-n8-h2 '| `lean-client-n8` | h2 | bodyless c8 m8, CPUs 25-28 | 13,755.000 | 546.853 | 265.4 | 1,132,563.5 | 10,629.4 | 5,305.7 | 248.3 |'
require_s3_fact campaign4-surface-prose 'Campaign 4 fills the `n2`/`n4`/`n8` instruction columns with 80-request native profiles at concurrency 8.'
require_s3_fact campaign4-surface-n2-irs '`lean-client-n2` records `843,383.9` h1 / `863,707.3` h2 Ir/req; `n4` records `896,749.2` h1 / `959,073.6` h2; `n8` records `998,079.9` h1 / `1,132,563.5` h2.'
require_s3_fact campaign4-surface-n4-ratio '`n4` uses `896,749.2 / 806,770.6 = 1.11x` h1 and `959,073.6 / 816,241.3 = 1.18x` h2 Ir/req'
require_s3_fact campaign4-surface-stand-ratio '(and versus `lean-standalone` c1 bodyless `896,749.2 / 800,934.2 = 1.12x` h1 / `959,073.6 / 811,689.5 = 1.18x` h2)'
require_s3_fact campaign4-surface-timing-ratio 'rows reach `19,465.000 / 6,908.750 = 2.8x` h1 and `14,472.500 / 4,516.250 = 3.2x` h2 the single-worker `n1` req/s under CPUs `25-28`'
require_s3_fact campaign4-surface-n8-ratio '`n8` records `998,079.9 / 896,749.2 = 1.11x` h1 and `1,132,563.5 / 959,073.6 = 1.18x` h2 the `n4` Ir/req'
require_s3_fact campaign4-surface-quota '`17,207.500 / 19,465.000 = 0.88x` h1 and `13,755.000 / 14,472.500 = 0.95x` h2 of `n4` under the 4-core quota'
require_s3_fact campaign4-limits 'Campaign 4'"'"'s six native profiles (`lean-client-n2`/`n4`/`n8`, h1/h2 `bodyless`, 80 requests, 20 warmup, concurrency 8, CPUs `25-28`) record `git_head=f6944ec05f3a287ebb046385cee2782111661bc3` and `native_provenance=53e080ff2892da3a1b73507d00350199c827be5c3f483faf82b47fa8333b61f6`'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s3-facts-campaign4: campaign4 raw path/metadata, selection/counts, six profile summary rows, per-surface n2/n4/n8 instruction cells and ratio constructions present\n'
fi

group_fail=0
require_s3_fact provenance-build 'After each native build the script stores a deterministic provenance fingerprint (driver `Main.lean`/template, `lean-toolchain`, adapter `TransportLeanin`/`TransportStd` `.lean` files plus package `lakefile.lean`/`lake-manifest.json`, root `Http` `.lean` source, and dependency pins) at `bench/results/client-investigation/native-build/<pkg>/.lake/cinv-provenance`'
require_s3_fact provenance-refusal 'the native `--no-build` path recomputes and compares it and refuses with a nonzero diagnostic before starting a peer or driver when the file is missing or stale.'
require_s3_fact provenance-recipe 'The fingerprint also includes the generated scratch `lakefile.lean` and `lake-manifest.json` build configuration and a build-recipe marker'
require_s3_fact provenance-clean-deps 'dependency validation requires both materialized and cached `leanin`/`sc_tls` worktrees to have clean tracked files at the manifest revision (`--untracked-files=no`)'
require_s3_fact provenance-dirty-behavior 'where a dirty tracked source fails validation, a dirty cached copy is removed and re-copied from the clean source, and changed source or build configuration causes `--no-build` provenance refusal.'
require_s3_fact provenance-root-config 'It also hashes repository-root `lakefile.lean`, `lake-manifest.json`, and `lean-toolchain`, which the scratch build'"'"'s `http` path dependency consumes, so changed root/config source causes `--no-build` provenance refusal.'
require_s3_fact provenance-meta '`cinv-meta` additionally records `native_provenance=` immediately after `execution=` (full 64-hex digest for native rows, `none` for interpreted rows).'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s3-facts-provenance: native provenance construction, scratch build-config/recipe hashes, clean-tracked dep/dirty behavior, root-config hashes/refusal, refusal diagnostic, and native_provenance meta position facts present\n'
fi

group_fail=0
require_s3_fact blocking-subattr '`blocking-pool` is a cross-cutting sub-attribution independent of the 14-bucket partition; matching symbols keep their own bucket classification (the real `Std_Mutex.atomically` helpers match the earlier `std_mutex` rule and classify in `io-ref-latch`, while other matching `BlockingPool`/`spawnBlocking` symbols fall in `runtime-other`); the 14-bucket partition and sums are unchanged.'
require_s3_fact blocking-helper-only 'Only `Std_Mutex.atomically` helpers specialized at the `LeanIn.Runtime.BlockingPool.take` spec appear'
require_s3_fact blocking-helper-cluster 'Std_Mutex.atomicallyOnce`/`Std_Condvar.waitUntil` in the same helper cluster on the two h2 `upload` profiles'
require_s3_fact blocking-native-range 'native profiles show `17.0-195.3` calls/req and `0.045-0.362%` Ir'
require_s3_fact blocking-std-zero 'all `std-standalone` profiles are `0.0` calls/req and `0.000%` Ir'
require_s3_fact blocking-interp-range 'interpreted baselines are `27.3-36.0` calls/req and `0.003-0.007%` Ir'
require_s3_fact blocking-no-separate-symbols 'No separate `BlockingPool.submit`, `BlockingPool.take`, or `spawnBlocking` body self-symbols appear in the client instrumented window'
require_s3_fact blocking-body-source-separation 'body-source `openReader`/`next` work is separately measured by the driver wrapper and the `body-source-reader` bucket'
require_s3_fact blocking-summarizer-source 'Values are the summarizer'"'"'s `blocking-pool` aggregate and `blocking-pool-symbol` rows over the same raw profiles, verified against every raw profile.'
require_s3_fact blocking-table-header '| Profile (execution, requests) | blocking-pool calls/req | blocking-pool Ir/req | blocking-pool share | Unit and construction |'
require_s3_fact blocking-row-interp-h1 '| interpreted `lean-standalone` h1 `bodyless` c1 (3) | 27.3 | 1060.3 | 0.007% |'
require_s3_fact blocking-row-interp-h2 '| interpreted `lean-standalone` h2 `bodyless` c1 (3) | 36.0 | 1404.0 | 0.003% |'
require_s3_fact blocking-row-stand-bodyless '| `lean-standalone` h1 `bodyless` c1 (100) | 17.0 | 936.4 | 0.117% |'
require_s3_fact blocking-row-stand-streaming '| `lean-standalone` h1 `streaming` c1 (60) | 17.0 | 937.4 | 0.045% |'
require_s3_fact blocking-row-n1-h2-upload '| `lean-client-n1` h2 `upload` c1 (60) | 195.3 | 10977.4 | 0.362% |'
require_s3_fact blocking-row-stand-h2-upload '| `lean-standalone` h2 `upload` c1 (60) | 191.5 | 10762.3 | 0.356% |'
require_s3_fact blocking-row-std-bodyless '| `std-standalone` h1 `bodyless` c1 (100) | 0.0 | 0.0 | 0.000% |'
require_s3_fact blocking-row-std-upload '| `std-standalone` h1 `upload` c1 (60) | 0.0 | 0.0 | 0.000% |'
require_s3_fact blocking-row-n2-h1 '| `lean-client-n2` h1 `bodyless` c8 (80) | 21.1 | 1,154.5 | 0.137% |'
require_s3_fact blocking-row-n4-h1 '| `lean-client-n4` h1 `bodyless` c8 (80) | 21.1 | 1,158.1 | 0.129% |'
require_s3_fact blocking-row-n8-h1 '| `lean-client-n8` h1 `bodyless` c8 (80) | 21.2 | 1,165.2 | 0.117% |'
require_s3_fact blocking-row-n2-h2 '| `lean-client-n2` h2 `bodyless` c8 (80) | 31.0 | 1,521.9 | 0.176% |'
require_s3_fact blocking-row-n4-h2 '| `lean-client-n4` h2 `bodyless` c8 (80) | 31.1 | 1,523.8 | 0.159% |'
require_s3_fact blocking-row-n8-h2 '| `lean-client-n8` h2 `bodyless` c8 (80) | 31.2 | 1,527.5 | 0.135% |'
require_s3_fact blocking-unit-calls 'calls/req = 82 / 3'
require_s3_fact blocking-unit-ir 'Ir/req = 3,181 / 3'
require_s3_fact blocking-unit-share 'share = blocking-pool Ir / total Ir * 100%'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s3-facts-blocking: Blocking-pool attribution subsection facts, table header/rows including campaign4 n2/n4/n8 rows, and row-local unit constructions present\n'
fi

group_fail=0
require_s3_line profile-mode-header '| Profile | Requests | Ir total | Ir/req | runtime-other share | http-protocol / h1-pool-queue / stream-dispatch / body-source-reader Ir/req | Unit and construction |'
require_s3_line execution-timing-header '| Row | Execution | Requests | req/s | p50 (us) | p99 (us) | pre-window CPU (s) | window CPU (s) | Unit and construction |'
require_s3_line native-timing-header '| Row (arm, protocol, workload, concurrency, maxConnections, m) | Requests | req/s | p50 (us) | p99 (us) | wall (s) | window CPU (s) | pre-window CPU (s) | server CPU (s) | CPU/req (us) | CPU/wall | load before -> after | Unit and construction |'
require_s3_line multicore-timing-header '| Row (arm, protocol, bodyless, concurrency, m) | Requests | req/s | p50 (us) | p99 (us) | wall (s) | window CPU (s) | pre-window CPU (s) | server CPU (s) | CPU/req (us) | CPU/wall | load before -> after | Unit and construction |'
require_s3_line compare-header '| Group / arm | protocol | maxConnections / concurrency (m) | completed | req/s | p50 (us) | client CPU (s) | server CPU (s) | Unit and construction |'
require_s3_line handshake-profile-header '| Profile | Requests | Ir/req | Ir/req delta vs bodyless | alloc calls/req | pinned/stop Ir/req | refcount Ir/req | http Ir/req | Unit and construction |'
require_s3_line workload-header '| Workload / row | Requests | req/s | p50 (us) | p99 (us) | window CPU (s) | CPU/req (us) | stage or source detail | Unit and construction |'
require_s3_line callgrind-summary-header '| Profile (arm, protocol, workload, execution, requests) | Ir total | Ir/req | alloc calls/req | alloc Ir/req | alloc share | system share | http share | runtime share | other share | Unit and construction |'
require_s3_line bucket-ir-header '| Profile (requests) | awaited-send-recv | pinned-entry-stop-item | io-ref-latch | refcount-mark | alloc | body-source-reader | machine-cell-join | stream-dispatch | h1-pool-queue | driver-schedule-wait | http-protocol | runtime-other | system | other | Unit and construction |'
require_s3_line top-symbols-header '| Profile (requests) | Symbol | calls/req | Ir/req | Unit and construction |'
require_s3_line blocking-table-header '| Profile (execution, requests) | blocking-pool calls/req | blocking-pool Ir/req | blocking-pool share | Unit and construction |'
require_s3_line bucket-calls-header '| Profile (requests) | awaited-send-recv | pinned-entry-stop-item | io-ref-latch | refcount-mark | alloc | body-source-reader | machine-cell-join | stream-dispatch | h1-pool-queue | driver-schedule-wait | http-protocol | Unit and construction |'
require_s3_line syscall-header '| Profile (requests) | read | write | uv_mutex_lock | uv_mutex_unlock | uv_async_send | uv_timer_start | uv_timer_stop | uv\_\_io_poll | uv\_\_hrtime | uv_run | uv_cond_signal | Unit and construction |'
require_s3_line surface-header '| Surface / arm | Protocol | Timing row | req/s | p50 (us) | CPU/req (us) | callgrind Ir/req | alloc calls/req | refcount calls/req | pinned calls/req | Unit and construction |'
require_s3_line ranked-header '| Rank | Candidate | Expected impact | Risk | Evidence anchors |'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s3-tables: all client investigation table headers present with row-local unit and construction columns\n'
fi

group_fail=0
if s3_guard_ratio_cells "$doc"; then
  printf 'FAIL guards-s3-tables: client investigation tables have inconsistent shape, a missing Unit and construction column, or an empty unit cell\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-s3-tables: client investigation tables have consistent separator/row widths and row-local unit and construction cells\n'
fi

group_fail=0
s3_repro_bullet="$(awk '/^- Client facade performance investigation \(/ {on=1; print; next} on && /^- / {exit} on' "$doc")"
s3_repro_bullet_flat="$(printf '%s\n' "$s3_repro_bullet" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
if [ -z "$s3_repro_bullet" ]; then
  printf 'FAIL reproducing-s3: client investigation advisory bullet missing from Reproducing\n' >&2
  fail=1
  group_fail=1
fi
require_s3_repro_bullet_fact() {
  if ! printf '%s' "$s3_repro_bullet_flat" | grep -qF -- "$2"; then
    printf 'FAIL reproducing-s3: missing %s in client investigation Reproducing bullet\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_s3_repro_bullet_fact bullet-intro '- Client facade performance investigation (native compiled `--native` client drivers measured separately from the default interpreted `lake env lean --run` rows'
require_s3_repro_bullet_fact bullet-callgrind 'gated client-process callgrind attribution'
require_s3_repro_bullet_fact bullet-timing 'fixed-window timing'
require_s3_repro_bullet_fact bullet-compare 'Node/hyper/TransportStd comparison rows'
require_s3_repro_bullet_fact bullet-raw 'bench/results/client-investigation/'
require_s3_repro_bullet_fact bullet-pointer 'docs/PERFORMANCE.md` under **Client facade per-request performance investigation (LeanIn v0.26.1)**'
require_s3_repro_bullet_fact bullet-never 'measured values are recorded, never asserted'
require_s3_repro_bullet_fact bullet-scope 'systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400%'
require_s3_repro_bullet_fact bullet-timing-cmd 'run-client-investigation.sh timing'
require_s3_repro_bullet_fact bullet-timing-flags '--native --arm lean-standalone --protocol h1 --workload bodyless'
require_s3_repro_bullet_fact bullet-timing-out '--out bench/results/client-investigation/timing'
require_s3_repro_bullet_fact bullet-profile-cmd 'run-client-investigation.sh profile'
require_s3_repro_bullet_fact bullet-profile-flags '--requests 100 --warmup-requests 20'
require_s3_repro_bullet_fact bullet-profile-out '--out bench/results/client-investigation/profile'
require_s3_repro_bullet_fact bullet-compare-cmd 'run-client-investigation.sh compare'
require_s3_repro_bullet_fact bullet-compare-flags '--rounds 1 --warmup-seconds 0.2 --measure-seconds 1.0'
require_s3_repro_bullet_fact bullet-compare-out '--out bench/results/client-investigation/compare'
s3_repro_shape_cmd='nix develop "path:$PWD" -c bash bench/contracts/client-investigation-shape.sh'
s3_repro_shape_count="$(printf '%s\n' "$repro_section" | grep -cF -- "$s3_repro_shape_cmd" || true)"
if [ "${s3_repro_shape_count:-0}" -ne 1 ]; then
  printf 'FAIL reproducing-s3: client-investigation-shape command in Reproducing appears %s times, expected exactly 1\n' "${s3_repro_shape_count:-0}" >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS reproducing-s3: client investigation timing/profile/compare and shape commands and report pointer present in Reproducing advisory bullet\n'
fi

group_fail=0
if s3_guard_section_process_vocab "$doc"; then
  printf 'FAIL guards-s3: process vocabulary in client investigation section\n' >&2
  fail=1
  group_fail=1
fi
if s3_guard_section_local_path "$doc"; then
  printf 'FAIL guards-s3: machine-local path in client investigation section\n' >&2
  fail=1
  group_fail=1
fi
if s3_guard_section_escape "$doc"; then
  printf 'FAIL guards-s3: escape artifact in client investigation section\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-s3: client investigation section clean of process vocabulary, local paths, and escape artifacts\n'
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
require_h2io_fact direct-read-historical-annotation 'historical at LeanIn v0.26.1; on the current code `.mailbox` keeps its compiled reader child on the owner lane feeding the connection event channel while `.inline` uses a Pinned-native owner-lane connection loop reading through `PinnedConn.recvOnDeliverRoute` or `PinnedConn.recvWithPinned` with no fixed/eager reader child or event channel, and a non-fast inline streaming response'"'"'s pump runs as an owner-lane `BlockingPool.spawnBlockingDirect` continuation returning to the owner so the owner observes a peer reset during a live response'
require_h2io_fact lazy-cursor 'lazy inline request-body cursor and copy reductions'
require_h2io_fact lazy-bodyless 'bodyless `initialEndStream` cursor holds no progress ref and reports `.end` directly'
require_h2io_fact lazy-head-index 'the consumption queue advances by a head index without array copies'
require_h2io_fact lazy-buffer-copies 'buffer append/drop avoid copies when the buffer is empty or wholly consumed'
require_h2io_fact stage-counters 'The `H2_STAGE_INSTRUMENT` spawn and channel counters are structural crossing counts.'
require_h2io_fact stage-inline-zero 'Every inline request sample reports `spawns=0` and `channel=0`'
require_h2io_fact stage-mailbox-spawns '`.mailbox` request sample reports `spawns>=1`'
require_h2io_fact current-mailbox-counter '`spawns=4` and `channel=5` for a non-attested streaming response'
require_h2io_fact current-trailer-refusal 'head-only nonempty-trailer pre-byte stream-local refusal'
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

# --- Client scaling and cluster anchors (LeanIn v0.26.1) ---
s4_heading='## Client scaling and cluster anchors (LeanIn v0.26.1)'
s4_row_group_headings='### core-h1-maxconn (16 rows)
### core-h2-conc (16 rows)
### core-bodyless-r2 (16 rows)
### standalone-originpool-h1 (8 rows)
### standalone-originpool-h2 (4 rows)
### std-h1 (2 rows)
### controls (28 rows)
### node-all (10 rows)
### hyper-all (16 rows)
### handshake-h1-cold (7 rows)
### handshake-h1-reuse (7 rows)
### handshake-h2-cold (6 rows)
### handshake-h2-reuse (6 rows)
### workloads-h1 (12 rows)
### workloads-h2-small (6 rows)
### workloads-h2-upload-c1 (2 rows)
### workloads-h2-upload-anchors (4 rows)
### workloads-h2-streaming (5 rows)
### workloads-h2-subscription (5 rows)
### duplex-anchors (4 rows)
### duplex-interpreted-leanin (3 rows)
### backpressure-leanin-h1 (3 rows)
### backpressure-leanin-h2 (1 rows)
### backpressure-anchors-fast (6 rows)'

s4_guard_section_process_vocab() {
  local path="$1"
  awk -v h="$s4_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path" |
    grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
s4_guard_section_local_path() {
  local path="$1"
  awk -v h="$s4_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path" |
    grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/'
}
s4_guard_section_escape() {
  local path="$1"
  awk -v h="$s4_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path" |
    grep -qF -e '\u2014' -e '\u2192'
}

# Same-run synthetic section controls for the new section-scoped guards.
s4_control_tmp="$(mktemp -d)"
s4_control_clean="$s4_control_tmp/clean.md"
printf '%s\n' "$s4_heading" '' 'Clean section text.' >"$s4_control_clean"
cp -- "$s4_control_clean" "$s4_control_tmp/dirty-vocab.md"
printf '\nplanner\n' >>"$s4_control_tmp/dirty-vocab.md"
check_absence_control s4-section-process-vocabulary s4_guard_section_process_vocab \
  "$s4_control_tmp/dirty-vocab.md" "$s4_control_clean"
cp -- "$s4_control_clean" "$s4_control_tmp/dirty-home.md"
printf '\n/home/maren/example\n' >>"$s4_control_tmp/dirty-home.md"
check_absence_control s4-section-local-home s4_guard_section_local_path \
  "$s4_control_tmp/dirty-home.md" "$s4_control_clean"
cp -- "$s4_control_clean" "$s4_control_tmp/dirty-dag.md"
printf '\ndag-v023\n' >>"$s4_control_tmp/dirty-dag.md"
check_absence_control s4-section-dag-v023 s4_guard_section_local_path \
  "$s4_control_tmp/dirty-dag.md" "$s4_control_clean"
cp -- "$s4_control_clean" "$s4_control_tmp/dirty-scratch.md"
printf '\nscratch/example\n' >>"$s4_control_tmp/dirty-scratch.md"
check_absence_control s4-section-scratch s4_guard_section_local_path \
  "$s4_control_tmp/dirty-scratch.md" "$s4_control_clean"
cp -- "$s4_control_clean" "$s4_control_tmp/dirty-escape-u2014.md"
printf '%s\n' '\u2014' >>"$s4_control_tmp/dirty-escape-u2014.md"
check_absence_control s4-section-escape-u2014 s4_guard_section_escape \
  "$s4_control_tmp/dirty-escape-u2014.md" "$s4_control_clean"
cp -- "$s4_control_clean" "$s4_control_tmp/dirty-escape-u2192.md"
printf '%s\n' '\u2192' >>"$s4_control_tmp/dirty-escape-u2192.md"
check_absence_control s4-section-escape-u2192 s4_guard_section_escape \
  "$s4_control_tmp/dirty-escape-u2192.md" "$s4_control_clean"
rm -rf -- "$s4_control_tmp"
if [ "$control_fail" -ne 0 ]; then
  printf 'FAIL self-control: client scaling section detector control failed\n' >&2
  exit 1
fi

group_fail=0
s4_heading_count="$(grep -cxF -- "$s4_heading" "$doc" || true)"
if [ "${s4_heading_count:-0}" -ne 1 ]; then
  printf 'FAIL headings-s4: client scaling heading appears %s times, expected exactly 1\n' "${s4_heading_count:-0}" >&2
  fail=1
  group_fail=1
fi
s4_focused_line="$(awk -v h='## Focused client performance harness' '$0 == h {print NR; exit}' "$doc")"
s4_investigation_line="$(awk -v h='## Client facade per-request performance investigation (LeanIn v0.26.1)' '$0 == h {print NR; exit}' "$doc")"
s4_line="$(awk -v h="$s4_heading" '$0 == h {print NR; exit}' "$doc")"
s4_repro_line="$(awk -v h='## Reproducing' '$0 == h {print NR; exit}' "$doc")"
if [ -z "$s4_focused_line" ] || [ -z "$s4_investigation_line" ] || [ -z "$s4_line" ] || [ -z "$s4_repro_line" ]; then
  printf 'FAIL headings-s4: required headings missing for line order (focused client harness, client investigation, client scaling, Reproducing)\n' >&2
  fail=1
  group_fail=1
elif ! { [ "$s4_focused_line" -lt "$s4_investigation_line" ] && [ "$s4_investigation_line" -lt "$s4_line" ] && [ "$s4_line" -lt "$s4_repro_line" ]; }; then
  printf 'FAIL headings-s4: heading line order invalid (focused client harness %s, client investigation %s, client scaling %s, Reproducing %s)\n' \
    "$s4_focused_line" "$s4_investigation_line" "$s4_line" "$s4_repro_line" >&2
  fail=1
  group_fail=1
fi
if ! printf '%s' "$opening_flat" | grep -qF -- 'A recorded workstation development-loop client scaling and cluster-anchor campaign at LeanIn `v0.26.1`, covering per-worker client scaling, `maxConnections` and HTTP/2 concurrency sweeps, standalone and origin-pool comparisons, `TransportStd.Client`, Node cluster and hyper runtime-thread anchors, handshake cold/reuse, workloads, duplex, and bounded backpressure, is recorded under **Client scaling and cluster anchors (LeanIn v0.26.1)**; its shape contract is `bench/contracts/client-scaling-shape.sh`, and no reference-instance rows are recorded yet.'; then
  printf 'FAIL headings-s4: opening intro pointer sentence missing\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-s4: client scaling heading present once in required line order with opening pointer\n'
fi

s4_section="$(awk -v h="$s4_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$doc")"
s4_flat="$(printf '%s\n' "$s4_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL headings-s4-sub: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  s4_prev_sub_line=0
  for s4_sub in \
    '### Host, toolchain, topology, and construction' \
    '### Harness, backends, row families, and options' \
    '### Commands' \
    '### Recorded rows (campaign-s2b)' \
    '### Analysis and decision' \
    '### Reference-instance rows (pending)' \
    '### Cadence'; do
    s4_sub_count="$(printf '%s\n' "$s4_section" | grep -cxF -- "$s4_sub" || true)"
    if [ "${s4_sub_count:-0}" -ne 1 ]; then
      printf 'FAIL headings-s4-sub: subheading %s appears %s times in section, expected exactly 1\n' "$s4_sub" "${s4_sub_count:-0}" >&2
      fail=1
      group_fail=1
    fi
    s4_sub_line="$(printf '%s\n' "$s4_section" | awk -v h="$s4_sub" '$0 == h {print NR; exit}')"
    if [ -n "$s4_sub_line" ]; then
      if [ "$s4_sub_line" -le "$s4_prev_sub_line" ]; then
        printf 'FAIL headings-s4-sub: subheading %s out of recorded order\n' "$s4_sub" >&2
        fail=1
        group_fail=1
      fi
      s4_prev_sub_line="$s4_sub_line"
    fi
  done
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-s4-sub: all client scaling section subheadings present once in recorded order\n'
fi

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL headings-s4-groups: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  s4_recorded_line="$(printf '%s\n' "$s4_section" | awk -v h='### Recorded rows (campaign-s2b)' '$0 == h {print NR; exit}')"
  s4_analysis_line="$(printf '%s\n' "$s4_section" | awk -v h='### Analysis and decision' '$0 == h {print NR; exit}')"
  s4_group_like_count="$(printf '%s\n' "$s4_section" | grep -cE '^### .* \([0-9]+ rows\)$' || true)"
  if [ "${s4_group_like_count:-0}" -ne 24 ]; then
    printf 'FAIL headings-s4-groups: row-group-like headings appear %s times in section, expected 24\n' "${s4_group_like_count:-0}" >&2
    fail=1
    group_fail=1
  fi
  s4_prev_group_line="$s4_recorded_line"
  while IFS= read -r s4_row_heading; do
    [ -z "$s4_row_heading" ] && continue
    s4_group_count="$(printf '%s\n' "$s4_section" | grep -cxF -- "$s4_row_heading" || true)"
    if [ "${s4_group_count:-0}" -ne 1 ]; then
      printf 'FAIL headings-s4-groups: row-group heading %s appears %s times in section, expected exactly 1\n' "$s4_row_heading" "${s4_group_count:-0}" >&2
      fail=1
      group_fail=1
      continue
    fi
    s4_group_line="$(printf '%s\n' "$s4_section" | awk -v h="$s4_row_heading" '$0 == h {print NR; exit}')"
    if [ -z "$s4_group_line" ] || [ -z "$s4_prev_group_line" ] || [ -z "$s4_analysis_line" ] ||
      [ "$s4_group_line" -le "$s4_prev_group_line" ] || [ "$s4_group_line" -ge "$s4_analysis_line" ]; then
      printf 'FAIL headings-s4-groups: row-group heading %s out of recorded order between Recorded rows and Analysis and decision\n' "$s4_row_heading" >&2
      fail=1
      group_fail=1
    fi
    s4_prev_group_line="$s4_group_line"
  done <<<"$s4_row_group_headings"
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-s4-groups: all 24 row-group headings present once in recorded order between Recorded rows and Analysis and decision\n'
fi

require_s4_fact() {
  if ! printf '%s' "$s4_flat" | grep -qF -- "$3"; then
    printf 'FAIL %s: missing %s\n' "$1" "$2" >&2
    fail=1
    group_fail=1
  fi
}

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL s4-facts-scope: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  require_s4_fact s4-facts-scope scope-rows 'All rows are same-host loopback workstation development-loop measurements under the mandated `6G`/`400%` scope; no reference-instance rows are recorded here and no row is a canonical reference figure.'
  require_s4_fact s4-facts-scope scope-never 'Every recorded value is quoted as printed and never asserted by a contract.'
  require_s4_fact s4-facts-scope scope-raw 'Raw campaign outputs stay untracked under `bench/results/client-scaling/`; the rows below are copied from the raw `cscale` lines under `bench/results/client-scaling/campaign-s2b/`.'
  require_s4_fact s4-facts-scope host-topology 'Host `guanyin`, kernel `6.18.68`, `x86_64`, CPU `AMD Ryzen 9 7950X3D 16-Core Processor`, governor `performance`; `lscpu` reports `32` CPUs, `32` online (`0-31`), `2` threads per core, `16` cores per socket, `1` socket, `1` NUMA node; RAM `127907` MB total (`MemTotal` 130977068 kB in the raw metadata) and `100753` MB available at the start of the core run; `Cpus_allowed_list` `0-31`.'
  require_s4_fact s4-facts-scope quota 'The campaign ran inside the mandated systemd scope `CPUQuota=400%` (`cpu.max` `400000/100000`), so `nproc=4`, `nproc --all=32`, `nproc_usable=4`, and `usable_cpus=4`; `usable_cpu_disclosure` records `nproc=4;nproc_all=32;affinity_count=32;cpu_quota=400000/100000;usable_cpus=4`.'
  require_s4_fact s4-facts-scope threads-env 'Thread environment variables `OMP_NUM_THREADS`, `LEAN_NUM_THREADS`, `RAYON_NUM_THREADS`, and `TOKIO_WORKER_THREADS` were unset.'
  require_s4_fact s4-facts-scope pinning 'CPU pinning used `--server-cpus 24 --client-cpus 25-28` (`pinning=server=24;client=25-28`)'
  require_s4_fact s4-facts-scope toolchain 'Toolchain observed in metadata: Node `v24.21.0`, cargo `1.98.0`, rustc `1.98.1`, hyper `1.13.1`, tokio `1.54.2`, Lean `4.35.0` commit `eb6cafb7`, LeanIn `v0.26.1` at `9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`, and sc_tls `v0.8.0` at `766d720d0cc55416b634772b192f807265c2e6c2`.'
  require_s4_fact s4-facts-scope git-head '`git_head=24703a380717ec249cf6730837ca33b8a3f91317`'
  require_s4_fact s4-facts-scope windows 'Windows: warmup `0.3` s and measure `1.0` s for the core, handshake, workload, duplex, and anchor selections; delegated LeanIn/Std backpressure used `0.3` s warmup and `0.5` s measure; the fast anchor backpressure selection used `0.2` s warmup and `0.5` s measure. Connection sampling interval was `50` ms.'
  require_s4_fact s4-facts-scope load 'representative values around `14-26`, with the separate Node selection reaching `48.98` and the delegated backpressure h1 selection reaching `33.84`'
  require_s4_fact s4-facts-scope loopback-caveat 'The same-host loopback caveat applies: client and peer share one host, kernel, loopback path, and quota, so rows measure the combined pair rather than a remote network path.'
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s4-facts-scope: scope, host, topology, toolchain, windows, load, and loopback facts present\n'
fi

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL s4-facts-harness: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  require_s4_fact s4-facts-harness orchestrator '`bench/scripts/run-client-scaling.sh` is the campaign orchestrator. It validates declared arms, protocols, workloads, sweeps, and options before any build or process start, starts one fresh `anchor-hyper` loopback peer per row, observes client/server CPU and connection counts, and emits fixed-order row families.'
  require_s4_fact s4-facts-harness arms35 'Its default declaration has `35` arms: LeanIn `lean-client-n1`, `lean-client-n2`, `lean-client-n4`, `lean-client-n8`, `lean-standalone`, `lean-originpool`; `std-standalone`; Node `node-h1`, `node-h2`, `node-h1-cluster-c1/c2/c4/c8`, `node-h2-cluster-c1/c2/c4/c8`; hyper `hyper-h1-single`, `hyper-h1-single-c2/c4/c8`, `hyper-h1-multi-t1/t2/t4/t8`, `hyper-h2-single`, `hyper-h2-single-c2/c4/c8`, `hyper-h2-multi-t1/t2/t4/t8`; loadgen `loadgen-anchor-h1`, `loadgen-anchor-h2`.'
  require_s4_fact s4-facts-harness workloads 'Workloads are `bodyless`, `small`, `upload`, `streaming`, `duplex`, `subscription`, `handshake`, and `backpressure`.'
  require_s4_fact s4-facts-harness options 'Options are `--matrix default|matched`, `--arm`/`--arms`, `--protocol`/`--protocols`, `--workload`/`--workloads`, `--handshake cold|reuse`, `--workers`, `--processes`, `--tokio-workers`, `--connections`, `--max-connections`, `--m`, `--clients`, `--concurrency`, `--pending-limit`, `--warmup-seconds`, `--measure-seconds`, `--rounds`, `--server-cpus`, `--client-cpus`, `--out`, `--no-build`, `--native`/`--execution native|interpreted`, `--observe-interval-ms`, and `-h`/`--help`.'
  require_s4_fact s4-facts-harness matrix-profile 'The `--matrix default|matched` option selects the matrix profile (default `default`); `matched` restricts to the 24 matched reference/ceiling arms (`lean-client-n1/n2/n4/n8`, `node-h1`, `node-h2`, `node-h1-cluster-c2/c4/c8`, `node-h2-cluster-c2/c4/c8`, `hyper-h1-single`, `hyper-h1-multi-t1/t2/t4/t8`, `hyper-h2-single`, `hyper-h2-multi-t1/t2/t4/t8`, `loadgen-anchor-h1`, `loadgen-anchor-h2`) and defaults to `bodyless` and concurrency `8`.'
  require_s4_fact s4-facts-harness cscale-meta-keys '- `cscale-meta` has `56` keys in fixed order: `timestamp host kernel arch nproc nproc_all nproc_usable cpu_model cpu_governor lscpu_architecture lscpu_cpu_online lscpu_threads_per_core lscpu_cores_per_socket lscpu_sockets lscpu_numa_nodes cpu_online cpus_allowed_list OMP_NUM_THREADS LEAN_NUM_THREADS RAYON_NUM_THREADS TOKIO_WORKER_THREADS cpu_quota usable_cpu_disclosure ram_total_mb ram_available_mb node_version cargo_version rustc_version hyper_version tokio_version lean_version lean_commit git_head leanin_pin sc_tls_pin pinning server_cpus client_cpus load_before load_after warmup_seconds measure_seconds rounds arms workloads protocols execution observation_interval_ms out_dir connection_observation duplex_211 backpressure_construction cpu_quota_source matrix_profile matched_construction caveat`.'
  require_s4_fact s4-facts-harness cscale-meta-semantics '`cpu_quota_source` is `none` when `cpu_quota=unavailable`; `matrix_profile` is `default|matched`; `matched_construction` is `none` for `default` and `concurrency=8;connections=workers;workload=bodyless;server=anchor-hyper;roles=client-vs-anchor+loadgen-anchor-server-ceiling` for `matched`.'
  require_s4_fact s4-facts-harness cscale-keys '- `cscale` has `57` keys in fixed order: `round arm client execution protocol workload runtime workers declared_workers processes clients connections max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s completed failed busy req_s p50_ns p99_ns p50_agg p99_agg client_cpu_s server_cpu_s cpu_construction load_before load_after peer_port pinning declared_construction observed_connections_samples observed_connections_min observed_connections_median observed_connections_max observation_source observation_window duplex_211 backpressure_construction source_harness source_row total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s client_process_model client_role server_construction server_cpu_construction match_class matched_against diagnostic_reason`; LeanIn HTTP/2 delegated backpressure rows append `backpressure_prefix_bytes=98304 backpressure_cancel=true` last after `diagnostic_reason`.'
  require_s4_fact s4-facts-harness cscale-child-keys '- `cscale-child` has `24` keys in fixed order: `round arm slot pid status connections max_connections m concurrency handshake warmup_s measure_s wall_s completed failed busy req_s p50_ns p99_ns observed_connections_samples observed_connections_min observed_connections_median observed_connections_max start_offset_ms`.'
  require_s4_fact s4-facts-harness wrapper-prefix 'Node cluster wrapper rows keep the `46`-key `cscale` prefix (the 11 standardized tail keys omitted) and have their own parser; the harness rejects a wrapper row in its 57-key grammar and the wrapper rejects a harness row in its 46-key grammar.'
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s4-facts-harness: harness orchestrator, 35 arms, workloads, options, matrix profile, and 56/57/46/24-key row families present\n'
fi

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL s4-facts-driver: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  require_s4_fact s4-facts-driver direct-rows '**Direct LeanIn timing rows** (`lean-client-n1/n2/n4/n8`, `lean-standalone`, `lean-originpool`; `source_harness=client-scaling-leanin-driver`) run the repository'"'"'s `bench/scripts/client-scaling-leanin-driver.lean` directly against the per-row `anchor-hyper` peer.'
  require_s4_fact s4-facts-driver public-entry 'The driver uses the public `TransportLeanin.Client.Client`, `Standalone`, `OriginPool`, and `Http.*` entry points.'
  require_s4_fact s4-facts-driver worker-count '`lean-client-n*` constructs one public `Client` on a benchmark-owned executor with `n` worker lanes and distributes the offered concurrency across pinned lanes with `workerCountFor concurrency workers w` (floor/remainder), so each pinned worker lane starts that many concurrent timed loops and the total in-flight offered concurrency equals `--concurrency`; H1 uses per-worker `maxConnections` pools (`connections = workers * effective maxConnections`) and H2 uses one connection per worker (`connections = workers`).'
  require_s4_fact s4-facts-driver standalone-originpool '`lean-standalone` constructs one public `Standalone` on worker lane `0` and drives all offered concurrency from that owner lane; `lean-originpool` constructs one `OriginPool` and two `Client` handles sharing it on worker lane `0`, both resolving to the shared `(worker, PoolKey)` entry.'
  require_s4_fact s4-facts-driver handshake 'Handshake `cold` constructs a fresh `Standalone` per operation; `reuse` retains the arm'"'"'s configured client/pool across requests.'
  require_s4_fact s4-facts-driver workload-validation 'Workloads are `bodyless`, `small`, `upload`, `streaming`, `duplex` (H2), `subscription` (H2), and `handshake` (cold/reuse); responses are validated for status `200`, exact body bytes/chunks, and `Content-Length` when present; `upload` and `duplex` wrap a `BodySource` so `openReader`/`next` call counts and durations are recorded.'
  require_s4_fact s4-facts-driver duplex-211 'Duplex on `lean-client-n4`/`n8` is refused under the known HTTP/2 duplex receive-cancellation race (issue #211); stable arms are `lean-standalone`, `lean-client-n1`, `lean-client-n2`, and `lean-originpool`.'
  require_s4_fact s4-facts-driver cpu-driver 'The driver reports standardized timing fields: `window_cpu_s` is measured-window process CPU self ticks, `pre_window_cpu_s` is process CPU from process start through warmup, `total_cpu_s` is CPU at measure end, and `total_wall_s` is driver-entry-to-row wall, with `cpu_construction=client-window-self`.'
  require_s4_fact s4-facts-driver histogram 'It uses a fixed 514-bucket bounded log histogram (`sampler_kind=bounded-log-histogram`, `sampler_buckets=514`; bucket 0 zero, 16 linear sub-buckets per octave over `[1, 2^32)`, fixed overflow bucket) and exposes normalized `cinv-timing` fields `total_wall_s`, `max_ns`, `sampler_kind`, `sampler_buckets`, `task_count`, and `lane_loops` appended after `source_next_ns` and before `server_cpu_s`, with lane loop counts summing to `task_count`.'
  require_s4_fact s4-facts-driver profile-parity 'Pinned `profile` mode distributes the request quota across `plan.concurrency` loops per worker lane the same way timing mode does (profile concurrency parity) and records the same `task_count`/`lane_loops` fields.'
  require_s4_fact s4-facts-driver raw-files 'Direct raw files are `.row/.client.out/.client.err/.peer.out/.peer.err/.connections.samples` (`.row` is the normalized `cinv-timing` line and `.client.out` carries one `cinv-client` row), with no `.source.*`, `.children.row`, `.pidfile`, or `source/` directory.'
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s4-facts-driver: direct LeanIn driver, backend, handshake, workload, #211, CPU, and raw-file facts present\n'
fi

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL s4-facts-cache: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  require_s4_fact s4-facts-cache cache-path '**Native LeanIn scratch cache:** direct native rows use untracked `bench/results/client-scaling/native-build/leanin/`.'
  require_s4_fact s4-facts-cache cache-scratch '`Main.lean` is a byte copy of `bench/scripts/client-scaling-leanin-driver.lean`; the harness generates a scratch `lakefile.lean` (`fixedToolchain := true`, path dependency `../../../../../packages/transport-leanin`, `lean_exe cscale_leanin_driver`, `moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]`) and `lake-manifest.json` (transport-leanin, http, sc_tls/leanin pins read from `packages/transport-leanin/lake-manifest.json`, plus LeanIn'"'"'s inherited `«leanin-core»` entry when the pinned adapter manifest declares it: type `path`, inherited `true`, copy `false`, `manifestFile` `lake-manifest.json`, empty scope, and `configFile`/`dir` derived from the pinned adapter entry), copies `lean-toolchain`, and materializes `.lake/packages/leanin` and `.lake/packages/sc_tls` from the package `.lake/packages` directories verified against the manifest revisions (including the manifest-derived `leanin-core` package file in the copied `leanin` checkout when declared).'
  require_s4_fact s4-facts-cache cache-provenance 'It writes a 64-hex provenance fingerprint at `.lake/cscale-provenance` and builds `.lake/build/bin/cscale_leanin_driver`.'
  require_s4_fact s4-facts-cache cache-reuse 'A matching provenance and executable binary reuse the cache without `lake build`.'
  require_s4_fact s4-facts-cache cache-refusals 'With `--no-build`, direct native rows require matching provenance, an executable binary, and valid materialized dependencies, and otherwise refuse before `--out` creation or peer start with diagnostics including `native driver provenance does not match ... rerun without --no-build`, `native driver binary missing at`, and `missing materialized dependency` / `does not match manifest rev`.'
  require_s4_fact s4-facts-cache interpreted 'Interpreted rows run the template through `lake env lean --run` and need no native cache.'
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s4-facts-cache: native scratch cache, provenance, reuse, and --no-build refusal facts present\n'
fi

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL s4-facts-delegated: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  require_s4_fact s4-facts-delegated std-timing '**Delegated `std-standalone` timing rows** call `bench/scripts/run-client-investigation.sh timing [--native]` through its public CLI (`source_harness=run-client-investigation`) and keep `.row/.source.out/.source.err/.peer.out/.peer.err/.connections.samples` plus `source/<row-base>/` (optional `.cinv.row`).'
  require_s4_fact s4-facts-delegated backpressure '**Delegated LeanIn/Std backpressure rows** call `bench/scripts/run-client-perf.sh --workloads backpressure` with its fixed bounded construction: H1 `max_connections=1` `concurrency=8`; H2 `max_connections=default` `m=8` `concurrency=1`; `pending_limit=64` (`source_harness=run-client-perf`).'
  require_s4_fact s4-facts-delegated backpressure-prefix 'LeanIn H2 rows carry `handshake=cold` and the suffix `backpressure_prefix_bytes=98304 backpressure_cancel=true`: they validate a `98304`-byte (`96` KiB) response prefix and cancel below the production `1024`-frame response cap and are not a full `256` KiB LeanIn H2 pass; Node and hyper anchors validate the full `256` KiB response.'
  require_s4_fact s4-facts-delegated node-single '**Node and Node cluster rows:** `node-h1`/`node-h2` run the single-process `bench/anchor-node/client.mjs` (`source_harness=anchor-node-client`).'
  require_s4_fact s4-facts-delegated node-cluster '`node-{h1,h2}-cluster-cN` run `bench/scripts/node-cluster-client.mjs` (`source_harness=node-cluster-client`), which forks `N` child processes of the existing `bench/anchor-node/client.mjs`, distributes offered concurrency floor/remainder over the processes, and emits one aggregate `cscale` row followed by `N` `cscale-child` rows in slot order `1..N`.'
  require_s4_fact s4-facts-delegated cluster-aggregate 'Aggregate definitions: `processes=workers=declared_workers=N`, `connections=sum(child connections)`, `concurrency=sum(child concurrency)`, `completed/failed/busy=sum(child)`, `req_s=sum(child req_s)`, `p50_ns`/`p99_ns` are completed-weighted means of child percentiles (`p50_agg=p99_agg=completed_weighted_mean`), and `wall_s=max(child wall_s)`.'
  require_s4_fact s4-facts-delegated cluster-raw 'Children start independently without a barrier; `start_offset_ms` records each child'"'"'s spawn offset. Raw files are `.row/.children.row/.source.out/.source.err/.peer.out/.peer.err/.pidfile`, with no `.connections.samples`.'
  require_s4_fact s4-facts-delegated hyper-rows '**Hyper rows** invoke `bench/anchor-hyper --role client` directly (`source_harness=anchor-hyper-client`). Single-runtime arms run `runtime=single` (`workers=1`) including explicit connection pools (`hyper-{h1,h2}-single-c2/c4/c8`); multi-runtime arms run `runtime=multi --tokio-workers N` for `N` in `{1,2,4,8}` with connections matched to thread count by default and `--connections` overriding the declaration.'
  require_s4_fact s4-facts-delegated anchor-observation 'Anchor rows observe established loopback TCP connections to the peer port from `/proc/net/tcp` and `/proc/net/tcp6` state `01` sampled every `50` ms during the client run with upper median.'
  require_s4_fact s4-facts-delegated loadgen '**Loadgen ceiling rows:** `loadgen-anchor-h1` and `loadgen-anchor-h2` start the same `anchor-hyper` server peer and run `h2load` against it (`--h1 -c 1 -m 1` for H1, `-p h2c -m 8 -c 1` for H2); they are load-generator/anchor-server ceiling references (`client_role=loadgen-anchor-server-ceiling`, `match_class=ceiling-reference`, `diagnostic_reason=loadgen-ceiling`, `matched_against=server=anchor-hyper;workload=bodyless;protocol=<p>;connections=1;m=<m>`) and are distinct from the server-side h2load rows of `run-serving-matrix.sh`.'
  require_s4_fact s4-facts-delegated loadgen-row 'Their rows carry `client=h2load`, `runtime=h2load`, `declared_construction=h2load-anchor-server-ceiling-h1|h2`, `source_harness=h2load`, `cpu_construction=loadgen-window-proc-tree`, `client_process_model=h2load-process`, one connection, `pending_limit=concurrency`, fixed concurrency/m `1/1` H1 and `8/8` H2, and a 21-key raw `cperf-client` `.row`.'
  require_s4_fact s4-facts-delegated roles '**Construction, roles, and match classification:** every row carries `client_process_model` (`single-process-carrier-threads`, `single-process-client-facade`, `single-process-event-loop`, `multi-process-event-loops`, `single-process-current-thread-runtime`, `single-process-multi-thread-tokio-runtime`, or `h2load-process`), `client_role` (`client-vs-anchor` or `loadgen-anchor-server-ceiling`), `server_construction` built from the peer'"'"'s `serve-server` line (`anchor-hyper;runtime=<single|multi>;workers=<N>;declared_workers=<N|auto>;workload=<mode>;max_streams=<n>`), and `server_cpu_construction=peer-proc-tree-invocation`.'
  require_s4_fact s4-facts-delegated classification '`match_class=matched-reference` identifies rows on the 22 matched-reference arms at `connections=workers`, `concurrency=8`, `m=1` for H1 or `m=8` for H2, `max_connections=default`, `workload=bodyless`, with server `anchor-hyper`; `match_class=ceiling-reference` identifies the loadgen ceiling rows; `match_class=diagnostic-only` rows carry `matched_against=none` and a reason (`connections-not-workers`, `concurrency-not-matched`, `m-not-matched`, `max-connections-not-default`, `arm-not-matched`, `non-distributed-client`, `cluster-c1-duplicate-single`, `single-runtime-connections-sweep`, `workload-not-bodyless`, or `handshake-cold`/`handshake-reuse`) and are never matched-reference evidence.'
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s4-facts-delegated: delegated std timing/backpressure, Node cluster, hyper, loadgen, roles, classification, and observation facts present\n'
fi

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL s4-facts-connections: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  require_s4_fact s4-facts-connections declared-observed '**Declared versus observed connections:** every row carries the declared construction (`workers`, `declared_workers`, `processes`, `clients`, `connections`, `max_connections`, `m`, `concurrency`, `declared_construction`) and externally observed established loopback connections to `peer_port` sampled over the `peer-active`, `client-run`, or `child-run` window as `observed_connections_samples`, `observed_connections_min`, `observed_connections_median`, and `observed_connections_max`.'
  require_s4_fact s4-facts-connections cluster-inodes 'Node cluster rows sample per-child `/proc/<pid>/fd` socket inodes in `node-cluster-client.mjs`.'
  require_s4_fact s4-facts-connections leanin-shared 'LeanIn worker threads share one process, so per-worker connection distribution is declared by per-worker construction and externally observed only at process/server total. No data-path relay is used.'
  require_s4_fact s4-facts-connections cold-ephemeral 'Cold-handshake rows create ephemeral per-operation connections, so observed max and median can exceed the persistent declared connection count; min/median samples are diluted by the wider peer-active window, while max matches declared connections on steady rows.'
  require_s4_fact s4-facts-connections cpu-construction '`client_cpu_s` equals `window_cpu_s` on every row and is the measured-window process CPU; `pre_window_cpu_s` is process CPU from process start through warmup, `total_cpu_s` is at measure end, and `total_wall_s` is driver entry to row.'
  require_s4_fact s4-facts-connections cpu-construction-values '`cpu_construction` is `client-window-self` (direct LeanIn, delegated std timing and perf non-backpressure, and single-process anchor/backpressure client window CPU), `client-window-child-sum` (Node cluster child window sum, with aggregate `total_wall_s` the maximum child total wall), `loadgen-window-proc-tree` (h2load measured-invocation proc-tree CPU), or `std-invocation-proc-tree` (delegated std backpressure external proc-tree CPU).'
  require_s4_fact s4-facts-connections server-cpu '`server_cpu_s` is the peer process-tree from before client start through the row (`server_cpu_construction=peer-proc-tree-invocation`); Node and hyper anchors emit `window_cpu_s`, `pre_window_cpu_s`, `total_cpu_s`, `total_wall_s`, and `measure_wall_s` through the opt-in `ANCHOR_METRICS_DIR` sidecar while their default 21-key `cperf-client` stdout row is unchanged.'
  require_s4_fact s4-facts-connections quota '`cpu_quota=unavailable` is accepted as an explicit token with `cpu_quota_source=none` when no readable cgroup quota source exists, and `usable_cpu_disclosure` carries the same token.'
  require_s4_fact s4-facts-connections completed-225 '`completed=0` is rejected (strict `completed>0` retained); the earlier `completed=0` observation under issue #225 was caused by warmup in-flight work consuming the measured window and is fixed by separate warmup and measure phases.'
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s4-facts-connections: declared-versus-observed connections, sampling, relay, cold-handshake, standardized metrics, quota, and #225 facts present\n'
fi

s4_expected_campaign_commands="$(
  cat <<'EOF'
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n2,lean-client-n4,lean-client-n8 --protocols h1 --workloads bodyless --concurrency 32 --max-connections default,1,2,4 --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/core-h1-maxconn
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n2,lean-client-n4,lean-client-n8 --protocols h2 --workloads bodyless --concurrency 1,8,32,64 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/core-h2-conc
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n2,lean-client-n4,lean-client-n8 --protocols h1,h2 --workloads bodyless --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 2 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/core-bodyless-r2
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-standalone,lean-originpool --protocols h1 --workloads bodyless --concurrency 1,8 --max-connections default,4 --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/standalone-originpool-h1
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-standalone,lean-originpool --protocols h2 --workloads bodyless --concurrency 1,8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/standalone-originpool-h2
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms std-standalone --protocols h1 --workloads bodyless --concurrency 1,8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/std-h1
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n4,lean-standalone,node-h1,node-h2,node-h1-cluster-c4,node-h2-cluster-c4,hyper-h1-single,hyper-h1-multi-t4,hyper-h2-single,hyper-h2-multi-t4 --protocols h1,h2 --workloads bodyless --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 2 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/controls
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms node-h1,node-h2,node-h1-cluster-c1,node-h1-cluster-c2,node-h1-cluster-c4,node-h1-cluster-c8,node-h2-cluster-c1,node-h2-cluster-c2,node-h2-cluster-c4,node-h2-cluster-c8 --protocols h1,h2 --workloads bodyless --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/node-all
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms hyper-h1-single,hyper-h1-single-c2,hyper-h1-single-c4,hyper-h1-single-c8,hyper-h1-multi-t1,hyper-h1-multi-t2,hyper-h1-multi-t4,hyper-h1-multi-t8,hyper-h2-single,hyper-h2-single-c2,hyper-h2-single-c4,hyper-h2-single-c8,hyper-h2-multi-t1,hyper-h2-multi-t2,hyper-h2-multi-t4,hyper-h2-multi-t8 --protocols h1,h2 --workloads bodyless --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/hyper-all
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n4,lean-client-n8,lean-standalone,std-standalone,node-h1-cluster-c4,hyper-h1-multi-t4 --protocols h1 --workloads handshake --handshake cold --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/handshake-h1-cold
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n4,lean-client-n8,lean-standalone,std-standalone,node-h1-cluster-c4,hyper-h1-multi-t4 --protocols h1 --workloads handshake --handshake reuse --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/handshake-h1-reuse
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n4,lean-client-n8,lean-standalone,node-h2-cluster-c4,hyper-h2-multi-t4 --protocols h2 --workloads handshake --handshake cold --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/handshake-h2-cold
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n4,lean-client-n8,lean-standalone,node-h2-cluster-c4,hyper-h2-multi-t4 --protocols h2 --workloads handshake --handshake reuse --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/handshake-h2-reuse
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-client-n4,lean-standalone,node-h1-cluster-c4 --protocols h1 --workloads small,upload,streaming --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/workloads-h1
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-standalone,node-h2,node-h2-cluster-c4,hyper-h2-single,hyper-h2-multi-t4 --protocols h2 --workloads small --concurrency 8 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/workloads-h2-small
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-standalone --protocols h2 --workloads upload --concurrency 1 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/workloads-h2-upload-c1
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms node-h2,node-h2-cluster-c4,hyper-h2-single,hyper-h2-multi-t4 --protocols h2 --workloads upload --concurrency 4 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/workloads-h2-upload-anchors
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-standalone,node-h2-cluster-c4,hyper-h2-single,hyper-h2-multi-t4 --protocols h2 --workloads streaming --concurrency 4 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/workloads-h2-streaming
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms lean-client-n1,lean-standalone,node-h2-cluster-c4,hyper-h2-single,hyper-h2-multi-t4 --protocols h2 --workloads subscription --concurrency 4 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/workloads-h2-subscription
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms node-h2,node-h2-cluster-c4,hyper-h2-single,hyper-h2-multi-t4 --protocols h2 --workloads duplex --concurrency 4 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/duplex-anchors
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --execution interpreted --arms lean-standalone,lean-client-n1,lean-originpool --protocols h2 --workloads duplex --concurrency 2 --max-connections default --warmup-seconds 0.3 --measure-seconds 1.0 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/duplex-interpreted-leanin
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --arms lean-client-n1,std-standalone,lean-originpool --protocols h1 --workloads backpressure --warmup-seconds 0.3 --measure-seconds 0.5 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/backpressure-leanin-h1
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --arms lean-client-n1 --protocols h2 --workloads backpressure --warmup-seconds 0.3 --measure-seconds 0.5 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/backpressure-leanin-h2
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --no-build --arms node-h1,node-h2,node-h1-cluster-c4,node-h2-cluster-c4,hyper-h1-single,hyper-h2-single --protocols h1,h2 --workloads backpressure --concurrency 4 --max-connections default --warmup-seconds 0.2 --measure-seconds 0.5 --rounds 1 --server-cpus 24 --client-cpus 25-28 --out bench/results/client-scaling/campaign-s2b/backpressure-anchors-fast
EOF
)"

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL s4-commands: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  if ! printf '%s\n' "$s4_section" | grep -Fqx -- 'systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh <group arguments>'; then
    printf 'FAIL s4-commands: launch command template line missing\n' >&2
    fail=1
    group_fail=1
  fi
  s4_campaign_commands="$(printf '%s\n' "$s4_section" | awk '
    /^[[:space:]]*```bash[[:space:]]*$/ {inblock=1; buf=""; next}
    inblock && /^[[:space:]]*```[[:space:]]*$/ {
      if (index(buf, "--out bench/results/client-scaling/campaign-s2b/") > 0) printf "%s", buf
      inblock=0; buf=""; next
    }
    inblock {buf=buf $0 "\n"}
  ')"
  s4_campaign_line_count="$(printf '%s\n' "$s4_campaign_commands" | grep -c . || true)"
  if [ "${s4_campaign_line_count:-0}" -ne 24 ] || [ "$s4_campaign_commands" != "$s4_expected_campaign_commands" ]; then
    printf 'FAIL s4-commands: campaign command block does not match the 24 recorded group commands (found %s nonempty lines)\n' "${s4_campaign_line_count:-0}" >&2
    fail=1
    group_fail=1
  fi
  require_s4_fact s4-commands command-intro 'All commands ran from the repository root inside one dev-shell invocation under the mandated scope, one heavy run at a time, with `--no-build` used where the script/cache state already existed. Every group was launched as:'
  require_s4_fact s4-commands failed-native 'Two further commands were recorded as failed/limited selections and contributed no rows to the tables: the native LeanIn duplex command'
  require_s4_fact s4-commands failed-native-command '`--no-build --execution native --arms lean-standalone,lean-client-n1,lean-originpool --protocols h2 --workloads duplex --concurrency 2 ... --out bench/results/client-scaling/campaign-s2b/duplex-native-leanin`'
  require_s4_fact s4-commands failed-native-exit 'exited `1` with the issue #211 error'
  require_s4_fact s4-commands failed-anchor-command '`--no-build --arms node-h1,node-h2,node-h1-cluster-c4,node-h2-cluster-c4,hyper-h1-single,hyper-h1-multi-t4, hyper-h2-single,hyper-h2-multi-t4 --protocols h1,h2 --workloads backpressure --concurrency 4 ...`'
  require_s4_fact s4-commands failed-anchor-exit 'exited `1` on `hyper-h1-multi-t4`'
  require_s4_fact s4-commands failed-retry 'a retry produced no rows and was terminated by a `120` s outer timeout (its `.err` records `shutting down`) and is not used. The successful fast anchor backpressure selection above replaced it.'
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s4-commands: launch template, 24 exact campaign group command lines, and failed/limited selection facts present\n'
fi

s4_expected_header='| Arm | Protocol/workload | mc/m/conc/hs | Workers/processes | Declared connections | Observed min/median/max (samples) | Completed | req_s | p50_us | p99_us | client_cpu_s | server_cpu_s | wall_s | Load before->after | source_harness | Unit and construction |'
s4_expected_delim='| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |'

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL s4-tables: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  require_s4_fact s4-tables rows-total 'All `193` successful aggregate `cscale` rows from the 24 campaign groups are reproduced below, per group, with every row carrying its unit and construction cell.'
  require_s4_fact s4-tables column-units 'Columns are as printed in the raw `cscale` rows; `p50_us` and `p99_us` are `p50_ns / 1000` and `p99_ns / 1000` rounded to three decimals; `req_s` is requests per second printed to three decimals; `client_cpu_s` and `server_cpu_s` are CPU seconds; `wall_s` is the measured wall window seconds; load is the first field of `/proc/loadavg` before and after; `observed min/median/max (samples)` is the observed established loopback connection count with sample count. Values are recorded as printed and never asserted.'
  s4_total_rows=0
  s4_total_expected=0
  while IFS= read -r s4_row_heading; do
    [ -z "$s4_row_heading" ] && continue
    s4_expected_rows="$(printf '%s' "$s4_row_heading" | sed -n 's/^### .* (\([0-9][0-9]*\) rows)$/\1/p')"
    if [ -n "$s4_expected_rows" ]; then
      s4_total_expected=$((s4_total_expected + s4_expected_rows))
    fi
    s4_table="$(awk -v h="$s4_row_heading" '
      $0 == h {on=1; next}
      on && /^### / {exit}
      on && /^\|/ {print}
    ' "$doc")"
    if [ -z "$s4_table" ]; then
      printf 'FAIL s4-tables: table missing under %s\n' "$s4_row_heading" >&2
      fail=1
      group_fail=1
      continue
    fi
    if s4_rows="$(printf '%s\n' "$s4_table" | awk -v hdr="$s4_expected_header" -v sep="$s4_expected_delim" '
      function trim(s) { gsub(/^[[:space:]]+|[[:space:]]+$/, "", s); return s }
      function cells(s, a,   t) { t=s; sub(/^\|/, "", t); sub(/\|$/, "", t); return split(t, a, "|") }
      BEGIN { header=0; delim=0; rows=0; bad=0 }
      {
        n = cells($0, c)
        if (!header) {
          header=1
          if ($0 != hdr) { print "header mismatch"; bad=1 }
          if (n != 16) { print "header cells=" n; bad=1 }
          next
        }
        if (!delim) {
          delim=1
          if ($0 != sep) { print "delimiter mismatch"; bad=1 }
          if (n != 16) { print "delimiter cells=" n; bad=1 }
          next
        }
        rows++
        if (n != 16) { print "row cells=" n; bad=1; next }
        if (trim(c[15]) == "") { print "empty source_harness on row " rows; bad=1 }
        if (trim(c[16]) == "") { print "empty unit cell on row " rows; bad=1 }
      }
      END {
        if (!header || !delim) { print "missing table header or delimiter"; bad=1 }
        if (bad) exit 1
        print rows
      }
    ')"; then
      if [ -z "$s4_expected_rows" ] || [ "$s4_rows" -ne "$s4_expected_rows" ]; then
        printf 'FAIL s4-tables: %s data rows=%s expected=%s\n' "$s4_row_heading" "$s4_rows" "$s4_expected_rows" >&2
        fail=1
        group_fail=1
      fi
      s4_total_rows=$((s4_total_rows + s4_rows))
    else
      printf 'FAIL s4-tables: table shape invalid under %s: %s\n' "$s4_row_heading" "$s4_rows" >&2
      fail=1
      group_fail=1
    fi
  done <<<"$s4_row_group_headings"
  if [ "$s4_total_expected" -ne 193 ] || [ "$s4_total_rows" -ne 193 ]; then
    printf 'FAIL s4-tables: table row total=%s expected=%s recorded=193\n' "$s4_total_rows" "$s4_total_expected" >&2
    fail=1
    group_fail=1
  fi
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s4-tables: 24 recorded tables have exact 16-column headers, delimiters, 16-cell rows with nonempty source_harness and unit cells, and 193 rows matching heading counts\n'
fi

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL s4-facts-analysis: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  require_s4_fact s4-facts-analysis h1-heading '**H1 `maxConnections` scales per-worker connection pool capacity and throughput.**'
  require_s4_fact s4-facts-analysis h1-declared 'observed connections equal declared connections for every `n`/`maxConnections`: `n1` `1/2/4`, `n2` `2/4/8`, `n4` `4/8/16`, `n8` `8/16/32`'
  require_s4_fact s4-facts-analysis h1-n4 '`n4` `req_s` is `9918`/`15810`/`20487` for `maxConnections` `1/2/4`'
  require_s4_fact s4-facts-analysis h1-ratio1 '`req_s(mc2)/req_s(mc1) = 15810/9918 = 1.594x`'
  require_s4_fact s4-facts-analysis h1-ratio2 '`req_s(mc4)/req_s(mc1) = 20487/9918 = 2.066x`'
  require_s4_fact s4-facts-analysis h1-n8 '`n8` rises `14004`/`16852`/`18355` (`16852/14004 = 1.203x`, `18355/14004 = 1.311x`)'
  require_s4_fact s4-facts-analysis h2-heading '**H2 multiplexed per-worker concurrency raises throughput.**'
  require_s4_fact s4-facts-analysis h2-observed 'observed median/max equal workers at concurrency `8/32/64` (`n1` `1`, `n2` `2`, `n4` `4`, `n8` `8`; min `0`)'
  require_s4_fact s4-facts-analysis h2-c1-observed 'every concurrency `1` row shows observed min/median/max `0/1/1` (`n1`/`n2`/`n4`/`n8`) because idle lanes have no open connection yet'
  require_s4_fact s4-facts-analysis h2-n4 '`2978 -> 14078 -> 17549 -> 17734`'
  require_s4_fact s4-facts-analysis h2-ratios '`14078/2978 = 4.727x`, `17549/2978 = 5.893x`, `17734/2978 = 5.955x`'
  require_s4_fact s4-facts-analysis h2-n8 '`2109 -> 11093 -> 15265 -> 19448`'
  require_s4_fact s4-facts-analysis h2-ratio8 '`19448/2109 = 9.221x`'
  require_s4_fact s4-facts-analysis per-worker-scaling '**Per-worker client scaling and controls.** `core-bodyless-r2` at concurrency `8` shows `n1` to `n4` scaling of about `1.9-2.9x`'
  require_s4_fact s4-facts-analysis n8-not-gain 'no `n8` result is treated as a scaling gain.'
  require_s4_fact s4-facts-analysis anchors-heading '**Node cluster and hyper runtime-thread anchors scale on H1.**'
  require_s4_fact s4-facts-analysis node-anchor '`node-h1` `21678` to `node-h1-cluster-c4` `66513` is `66513/21678 = 3.068x`'
  require_s4_fact s4-facts-analysis hyper-anchor 'hyper `hyper-h1-single` `64442`/`57904` to `hyper-h1-multi-t4` `167177`/`168642` is `167177/64442 = 2.594x` (round 1) and `168642/57904 = 2.912x` (round 2), `~2.6-3.1x`'
  require_s4_fact s4-facts-analysis node-h2 '`node-h2` `64206` to `node-h2-cluster-c4` `91631` is `1.427x`'
  require_s4_fact s4-facts-analysis hyper-h2 '`hyper-h2-multi-t4` is below `hyper-h2-single` (`131665` vs `150392` round 1, `132065` vs `151890` round 2)'
  require_s4_fact s4-facts-analysis node-all '`h1` rising `22831 -> 47226` from single to cluster `c8` (`47226/22831 = 2.069x`)'
  require_s4_fact s4-facts-analysis cpu-wall '**Client CPU and wall.** For LeanIn driver-window rows (`cpu_construction=driver-window`; direct `source_harness=client-scaling-leanin-driver` rows), `n4` `client_cpu_s / wall_s` is about `1.6-3.6` cores (`1.640-3.559` observed) under the `4`-core quota'
  require_s4_fact s4-facts-analysis cpu-wall-rounding 'e.g. `controls` `h1` `2.400/1.001 = 2.398`, `h2` `2.760/1.001 = 2.757`'
  require_s4_fact s4-facts-analysis cpu-wall-lower 'lower `n4` rows include `core-h2-conc` concurrency `1` `1.640/1.000 = 1.640`, `core-bodyless-r2` round 2 `h1` `1.780/1.001 = 1.778` and `h2` `1.950/1.001 = 1.948`, and `workloads-h1` streaming `1.840/1.002 = 1.836`'
  require_s4_fact s4-facts-analysis cpu-wall-n1 '`n1` driver-window rows use about `0.7-1.0` cores (`0.679-1.035` observed, with `workloads-h1` upload `0.680/1.002 = 0.679` low and `duplex-interpreted-leanin` `1.040/1.005 = 1.035` high).'
  require_s4_fact s4-facts-analysis cpu-wall-proc 'Delegated C1 backpressure rows use `cpu_construction=proc-tree` instead, where `n1` process-tree `client_cpu_s / wall_s` is about `2.2-4.8` cores (`2.158-4.765` observed: `backpressure-leanin-h1` `lean-client-n1` `3.110/1.369 = 2.272`, `lean-originpool` `3.000/1.390 = 2.158`, `std-standalone` `2.180/0.857 = 2.544`, and `backpressure-leanin-h2` `lean-client-n1` `4.050/0.850 = 4.765`).'
  require_s4_fact s4-facts-analysis no-bottleneck '**No exposed client serialization/contention bottleneck; no production client change.** The campaign evidence shows no LeanIn-specific serialization or contention bottleneck beyond usable CPU quota, shared-host load, and per-request cost; the shared `ClientState` mutex is not identified as a bottleneck. No production client, server, runtime, protocol, or package source changed, no C3 fast-path work and no unrelated serving optimization are included, and existing client contracts are preserved.'
  require_s4_fact s4-facts-analysis superseded-intro '**Superseded rows.** The initial phase-1 delegated LeanIn rows under `bench/results/client-scaling/campaign/` used the investigation harness'"'"'s one sequential timed loop per worker lane (its LeanIn timing driver ignored offered concurrency for `lean-client-n*`, so observed connections stayed at `workers` regardless of declared `max_connections`).'
  require_s4_fact s4-facts-analysis superseded-delegation 'Those phase-1 LeanIn sweep/bodyless rows are superseded by the direct driver rows recorded here and are not used as scaling evidence; the investigation driver, its scripts, and its contracts remain byte-unchanged, and delegation remains only for `std-standalone` timing and `run-client-perf.sh` backpressure.'
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s4-facts-analysis: H1/H2 scaling ratios, per-worker and anchor observations, client CPU, no-production-change wording, and superseded rows present\n'
fi

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL s4-facts-limits: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  require_s4_fact s4-facts-limits limits-heading '**Limits recorded with the campaign.**'
  require_s4_fact s4-facts-limits load-spikes 'Shared-host load from concurrent work was `~14-26` with spikes up to `48.98`'
  require_s4_fact s4-facts-limits short-windows 'windows were short (`0.3` s warmup, `1.0` s measure; `0.5` s measure for delegated backpressure; `0.2` s warmup and `0.5` s measure for fast anchor backpressure) and `1-2` rounds, so small differences are within run noise and no cross-run causal attribution is claimed.'
  require_s4_fact s4-facts-limits quota-streaming '`n8` rows exceed the `4`-core usable quota; `hyper-h1-multi-t4` H1 streaming at concurrency `8` and H1 backpressure at concurrency `4` failed with `h1 request: operation was canceled`'
  require_s4_fact s4-facts-limits native-duplex 'Native LeanIn H2 duplex failed under issue #211 with `Http.H2.ProtocolError.unexpectedFrame (FrameType.data)` on the stable arms (`lean-standalone`, `lean-client-n1`, `lean-originpool`); no retry or masking was applied, stable-arm interpreted duplex rows at concurrency `2` are recorded separately, and `lean-client-n4`/`n8` duplex remains refused.'
  require_s4_fact s4-facts-limits upload-limit 'The investigation harness'"'"'s H2 upload at concurrency `8` no-row limitation was not re-run; H2 upload is recorded at concurrency `1` for LeanIn and concurrency `4` for anchors.'
  require_s4_fact s4-facts-limits backpressure-limit 'LeanIn H2 backpressure is a validated `98304`-byte prefix plus cancel below the production `1024`-frame response cap, not a full `256` KiB response; Node and hyper anchors validate the full `256` KiB response.'
  require_s4_fact s4-facts-limits cold-handshake '(e.g. `handshake-h1-cold` `n4` declared `4` with observed min/median/max `0/5/152` and `n8` declared `8` with `0/5/7`; `handshake-h2-cold` `n1` declared `1` with `0/5/7`)'
  require_s4_fact s4-facts-limits untracked 'Campaign outputs stay untracked under `bench/results/client-scaling/`; no raw artifact or native cache is committed. Values are recorded, never asserted.'
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s4-facts-limits: campaign limits, #211 duplex, upload, backpressure prefix, cold-handshake, and untracked-output facts present\n'
fi

s4_expected_prepared_commands="$(
  cat <<'EOF'
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --arms lean-client-n1,lean-client-n2,lean-client-n4,lean-client-n8,lean-standalone,lean-originpool,node-h1,node-h2,node-h1-cluster-c1,node-h1-cluster-c2,node-h1-cluster-c4,node-h1-cluster-c8,node-h2-cluster-c1,node-h2-cluster-c2,node-h2-cluster-c4,node-h2-cluster-c8,hyper-h1-single,hyper-h1-single-c2,hyper-h1-single-c4,hyper-h1-single-c8,hyper-h1-multi-t1,hyper-h1-multi-t2,hyper-h1-multi-t4,hyper-h1-multi-t8,hyper-h2-single,hyper-h2-single-c2,hyper-h2-single-c4,hyper-h2-single-c8,hyper-h2-multi-t1,hyper-h2-multi-t2,hyper-h2-multi-t4,hyper-h2-multi-t8 --protocols h1,h2 --workloads bodyless --concurrency 8 --warmup-seconds 2 --measure-seconds 5 --rounds 3 --out bench/results/client-scaling-reference
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --arms std-standalone --protocols h1 --workloads bodyless --concurrency 8 --warmup-seconds 2 --measure-seconds 5 --rounds 3 --out bench/results/client-scaling-reference-std
EOF
)"

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL s4-facts-reference: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  require_s4_fact s4-facts-reference pending-sentence 'No reference-instance rows are recorded here; canonical reference rows remain pending and are prepared for a later reference-instance run outside this documentation change.'
  require_s4_fact s4-facts-reference local-not-canonical 'Local rows in this section are workstation development-loop measurements under the `4`-core scope quota on a shared host, not canonical reference figures.'
  require_s4_fact s4-facts-reference split-selection 'The prepared bounded selection is split into a LeanIn+Node+hyper bodyless run and a separate `std-standalone` HTTP/1.1 run (the first omits `std-standalone` to keep its fixed HTTP/1.1 single-connection construction explicit; under a mixed `--protocols h1,h2` filter `std-standalone` is accepted on h1 only and is refused only when h1 is absent from the filter; both commands use the default declared `maxConnections` and `pending_limit`, three rounds, `2` s warmup, and `5` s measure, and write untracked output):'
  s4_prepared_commands="$(printf '%s\n' "$s4_section" | awk '
    /^[[:space:]]*```bash[[:space:]]*$/ {inblock=1; buf=""; next}
    inblock && /^[[:space:]]*```[[:space:]]*$/ {
      if (index(buf, "--out bench/results/client-scaling-reference") > 0) printf "%s", buf
      inblock=0; buf=""; next
    }
    inblock {buf=buf $0 "\n"}
  ')"
  s4_prepared_line_count="$(printf '%s\n' "$s4_prepared_commands" | grep -c . || true)"
  if [ "${s4_prepared_line_count:-0}" -ne 2 ] || [ "$s4_prepared_commands" != "$s4_expected_prepared_commands" ]; then
    printf 'FAIL s4-facts-reference: prepared reference command block does not match the two recorded commands (found %s nonempty lines)\n' "${s4_prepared_line_count:-0}" >&2
    fail=1
    group_fail=1
  fi
  require_s4_fact s4-facts-reference needs 'Reference-instance needs: a `c4-highcpu-8` shape or documented equivalent (`8` vCPU, `16` GB RAM, e.g. `nproc=8`), no desktop or background load, the Lean `4.35.0` toolchain closure, materialized `leanin` at `v0.26.1` (`9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`) and `sc_tls` at `v0.8.0` (`766d720d0cc55416b634772b192f807265c2e6c2`), the Node `24`/cargo/rustc dev shell, a writable untracked output directory, and a bounded time budget for three rounds across the selected arms plus native scratch builds.'
  require_s4_fact s4-facts-reference record-metadata 'Record the instance metadata, topology/quota/thread environment, load, client/server CPU, declared versus observed connections, and the exact commands with the resulting canonical rows; local rows remain development-loop history.'
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s4-facts-reference: pending reference-instance rows, prepared split selection, both exact prepared commands, needs, and metadata recording present\n'
fi

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL s4-facts-cadence: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  require_s4_fact s4-facts-cadence cadence 'Re-measure this section whenever the client facade, the LeanIn pin or runtime, the scaling driver or script, the anchors or Node cluster wrapper, the peer, `TransportStd.Client`, the host, topology, or the scope CPU quota changes; a later reference-instance run replaces these workstation development-loop rows only after its canonical rows are recorded.'
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS s4-facts-cadence: client scaling cadence and supersession condition present\n'
fi

group_fail=0
if [ -z "$s4_section" ]; then
  printf 'FAIL guards-s4: client scaling section is empty or missing\n' >&2
  fail=1
  group_fail=1
else
  if s4_guard_section_process_vocab "$doc"; then
    printf 'FAIL guards-s4: process or plan vocabulary in client scaling section\n' >&2
    fail=1
    group_fail=1
  fi
  if s4_guard_section_local_path "$doc"; then
    printf 'FAIL guards-s4: machine-local path in client scaling section\n' >&2
    fail=1
    group_fail=1
  fi
  if s4_guard_section_escape "$doc"; then
    printf 'FAIL guards-s4: escape artifact in client scaling section\n' >&2
    fail=1
    group_fail=1
  fi
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-s4: client scaling section clean of process vocabulary, machine-local paths, and escape artifacts\n'
fi

group_fail=0
s4_preserve_heading() {
  local n
  n="$(grep -cxF -- "$1" "$doc" || true)"
  if [ "${n:-0}" -ne 1 ]; then
    printf 'FAIL preservation-s4: existing heading %s appears %s times, expected exactly 1\n' "$1" "${n:-0}" >&2
    fail=1
    group_fail=1
  fi
}
s4_preserve_fact() {
  if ! grep -qF -- "$1" "$doc"; then
    printf 'FAIL preservation-s4: existing fact %s missing\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
s4_preserve_heading '## Focused client performance harness'
s4_preserve_heading '## Client facade per-request performance investigation (LeanIn v0.26.1)'
s4_preserve_heading '## Recorded workstation development-loop HTTP/2 inline connection overhead measurement (LeanIn v0.26.1)'
s4_preserve_heading '## Final workstation development-loop H1 verification (LeanIn v0.26.0)'
s4_preserve_fact 'bench/contracts/client-investigation-shape.sh'
s4_preserve_fact 'bench/contracts/client-perf-shape.sh'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS preservation-s4: existing focused-client, investigation, inline-overhead, and H1 headings and shape-contract facts preserved\n'
fi

# --- S5 client fast-path implementation and paired measurements section ---
s5_heading='## Client fast-path implementation and paired measurements (LeanIn v0.26.1)'
s5_c2_heading='## Client facade per-request performance investigation (LeanIn v0.26.1)'
s5_repro_heading='## Reproducing'
s5_section() {
  awk -v h="$s5_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
s5_flat_section() {
  s5_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
s5_repro_bullet() {
  awk '
    /^- Client fast-path implementation and paired measurements/ {on=1; started=1; print; next}
    on && /^## / {exit}
    on && /^- / {exit}
    on {print}
  ' "$1"
}
s5_flat_repro_bullet() {
  s5_repro_bullet "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
s5_check_headings() {
  local path="$1" bad=0 c2_n s5_n repro_n c2_line s5_line repro_line intro
  c2_n="$(grep -cFx -- "$s5_c2_heading" "$path" || true)"
  s5_n="$(grep -cFx -- "$s5_heading" "$path" || true)"
  repro_n="$(grep -cFx -- "$s5_repro_heading" "$path" || true)"
  if [ "${c2_n:-0}" -ne 1 ]; then
    printf 'FAIL headings-s5: C2 investigation heading appears %s times, expected 1\n' "${c2_n:-0}" >&2
    bad=1
  fi
  if [ "${s5_n:-0}" -ne 1 ]; then
    printf 'FAIL headings-s5: client fast-path implementation heading appears %s times, expected 1\n' "${s5_n:-0}" >&2
    bad=1
  fi
  if [ "${repro_n:-0}" -ne 1 ]; then
    printf 'FAIL headings-s5: Reproducing heading appears %s times, expected 1\n' "${repro_n:-0}" >&2
    bad=1
  fi
  if [ "$bad" -eq 0 ]; then
    c2_line="$(grep -nFx -- "$s5_c2_heading" "$path" | cut -d: -f1 | head -n1)"
    s5_line="$(grep -nFx -- "$s5_heading" "$path" | cut -d: -f1 | head -n1)"
    repro_line="$(grep -nFx -- "$s5_repro_heading" "$path" | cut -d: -f1 | head -n1)"
    if ! [ "${c2_line:-0}" -lt "${s5_line:-0}" ] || ! [ "${s5_line:-0}" -lt "${repro_line:-0}" ]; then
      printf 'FAIL headings-s5: heading order must be C2 investigation, then client fast-path implementation, then Reproducing (lines %s, %s, %s)\n' "${c2_line:-0}" "${s5_line:-0}" "${repro_line:-0}" >&2
      bad=1
    fi
  fi
  intro="$(awk '/^## Construction$/{exit} {print}' "$path" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  if [[ $intro != *'A paired client fast-path implementation and measurement run at LeanIn `v0.26.1`, covering HTTP/2 buffered and lane fast paths, HTTP/1.1 pool and request dispatch fast paths, and HTTP/2 stream-pull fast paths beside native timing and canonical interpreted rows with preserved contracts and fallback controls, is recorded under **Client fast-path implementation and paired measurements (LeanIn v0.26.1)**; raw paired outputs stay untracked under `bench/results/client-fastpath-ab/` and measured values are recorded, never asserted.'* ]]; then
    printf 'FAIL intro-s5: new intro pointer sentence missing or altered\n' >&2
    bad=1
  fi
  return "$bad"
}
s5_check_facts() {
  local path="$1" flat bad=0 line label needle
  flat="$(s5_flat_section "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-s5: client fast-path implementation section missing\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if [[ $flat != *"$needle"* ]]; then
      printf 'FAIL facts-s5: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<'EOF'
host@@@Host `guanyin`, kernel `6.18.68`, architecture `x86_64`, CPU `AMD Ryzen 9 7950X3D 16-Core Processor` with `2` threads per core, `16` cores per socket, `1` socket, `1` NUMA node, CPU online `0-31`, governor `performance`
bounded-invocation@@@`nproc=4` and `nproc_all=32`
bounded-scope@@@systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400%
wrapper-bounded-run@@@each wrapper run ran inside `systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% --`
pinned-cpus@@@pinning=server=24;client=25-28`, `server_cpus=24`, `client_cpus=25-28`
toolchain-lean@@@Lean `4.35.0` at commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`
toolchain-leanin@@@LeanIn `v0.26.1` at revision `9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`
toolchain-sctls@@@sc_tls `v0.8.0` at revision `766d720d0cc55416b634772b192f807265c2e6c2`
toolchain-others@@@Node `v24.21.0`, cargo `1.98.0`, rustc `1.98.1`, hyper `1.13.1`, tokio `1.54.2`, and valgrind `3.27.1`
revisions@@@base revision `6d93a02c90156a0100655c9163800c4175270f0a`; optimized worktree `f7943cbf72b126f2ec15923365ac8f14750c9eb4` (containing the client code at revision `7809961363bd9a6b8b6888d6e7a09efbe4239c6e`)
pair-git-heads@@@Every paired file records `git_head_base=6d93a02c90156a0100655c9163800c4175270f0a` and `git_head_optimized=f7943cbf72b126f2ec15923365ac8f14750c9eb4`
canonical-provenance@@@Canonical `cfab-meta` records `execution=interpreted`, `native_provenance_base=none`, `native_provenance_optimized=none`, and identical `binary_sha256_base`/`binary_sha256_optimized` `cb77ab561fc5352e78408bc69d2eebd098f15a73f9f04bdaf119d6fac87c4d09` (the `anchor-hyper` peer binary)
native-provenance@@@Native timing `cfab-meta` records `execution=native` and `native_provenance_base=53e080ff2892da3a1b73507d00350199c827be5c3f483faf82b47fa8333b61f6` -> `native_provenance_optimized=c187e8ac758f6a1c2365d8d8f81f1e92aff825a03ffc1aff5df439dc821ef32c` with `binary_sha256_base=66b8278237db8cb618f50f4fa10f018c45a46e9241e90998028f91313bd12b4b` -> `binary_sha256_optimized=776c120e9e6d56d0aff57d7424f776791c51c8f5e67db9fef841f720f1177e1d` for LeanIn rows
std-provenance@@@`std-standalone` row records `native_provenance_base`/`optimized` `3b8dc6d93831e412d9b87f0709439a80daafe216d4e11258b417872202ed8984` and `binary_sha256_base`/`optimized` `780a9c8da0ce560ee3c3a348c11cbd9354c911113ecfd52470aa86e0ebc737f5` on both trees
raw-root@@@Raw outputs stay untracked under `bench/results/client-fastpath-ab/`: the alternating paired campaign lives under `bench/results/client-fastpath-ab/paired/`
raw-paired-canonical@@@paired/canonical.out` (34 `cfab-meta` keys, base-then-optimized `cfab-event` sequence, 405 `cfab-pair` rows = 81 variants x 5 metrics `req_s`/`p50_ns`/`p99_ns`/`client_cpu_s`/ `server_cpu_s`)
raw-paired-canonical-dirs@@@paired/canonical/` and `paired/canonical/raw/canonical/r1/{base,optimized}/`
raw-paired-timing@@@paired/timing-<arm>-<protocol>-<workload>.out` (34 `cfab-meta` keys, 39 `cfab-pair` rows = 13 metrics x 3 alternating rounds each
raw-paired-timing-dirs@@@paired/timing-.../` directory
raw-paired-logs@@@paired/campaign.log`, `paired/canonical.err`, and per-invocation `.err` logs
raw-supersede@@@earlier separate-invocation captures under `baseline/` and `final/` are superseded for every paired table and retained only as unpaired raw reference
raw-final-only-source@@@`final/timing-*.out` is used only for the three unpaired final-only rows and `final/timing-h2-handshake-cold-standalone.err` for the recorded ENOMEM limitation
raw-uncommitted@@@No raw artifacts are committed.
pairing-construction@@@each wrapper invocation extracts the base revision with `git archive`, unsets `GIT_*`, validates and materializes the pinned LeanIn/sc_tls dependencies, builds the base archive and optimized worktree sequentially, and runs the existing `run-client-perf.sh`/`run-client-investigation.sh` scripts as subprocesses in alternating base/optimized order per round
pairing-canonical@@@Canonical mode ran one paired round with base then optimized (`--rounds 1 --warmup-seconds 0.2 --measure-seconds 0.8`, interpreted `lake env lean --run`)
pairing-timing@@@Timing mode ran three paired rounds alternating base -> optimized in round 1, optimized -> base in round 2, and base -> optimized in round 3 (`--rounds 3 --warmup-seconds 1 --measure-seconds 2`, native compiled drivers)
pairing-load@@@Canonical `cfab-meta` records load `8.92 -> 14.16`; the raw canonical `cperf` rows span load `5.20` to `14.54` on base and `6.47` to `41.32` on optimized
pairing-timing-load@@@The timing `cfab-meta` load values are shown per row in the table below and in `paired/timing-*.out` (overall range `4.24` to `12.16`).
pairing-profile@@@Native `profile` mode was optional and was not run for this campaign; no paired profile rows or profile claims are made, the **Client facade per-request performance investigation (LeanIn v0.26.1)** section remains the profile reference, and the wrapper `profile` mode is shape-covered only.
ratio-multiplier-native@@@Every ratio column is a dimensionless multiplier (`ratio unit = multiplier (x)`; `1.000 = parity`): construction is optimized/base, computed as median optimized / median base.
ratio-multiplier-canonical@@@Every ratio column is a dimensionless multiplier (`ratio unit = multiplier (x)`; optimized/base; `ratio_opt_over_base`; `1.000 = parity`).
cmd-canonical-wrapper@@@run-client-fastpath-ab.sh canonical
cmd-perf-flags@@@--rounds 1 --warmup-seconds 0.2 --measure-seconds 0.8
cmd-perf-arms@@@--arms lean-standalone,lean-client-n1,lean-client-n4,lean-originpool,std-standalone
cmd-perf-workloads@@@--workloads bodyless,small,upload,streaming,subscription,handshake
cmd-perf-cpus@@@--server-cpus 24 --client-cpus 25-28
cmd-canonical-out@@@--out bench/results/client-fastpath-ab/paired/canonical
cmd-timing-rep@@@run-client-fastpath-ab.sh timing
cmd-timing-rep-selection@@@--arm lean-standalone --protocol h2 --workload streaming
cmd-timing-flags@@@--rounds 3 --warmup-seconds 1 --measure-seconds 2
cmd-timing-options@@@--concurrency 1 --max-connections default --m 8
cmd-timing-out-rep@@@--out bench/results/client-fastpath-ab/paired/timing-lean-standalone-h2-streaming
cmd-timing-selection-list@@@full timing wrapper selection list (each invocation adds `--rounds 3 --warmup-seconds 1 --measure-seconds 2 --concurrency 1 --server-cpus 24 --client-cpus 25-28` and its listed `--out` directory)
cmd-timing-out-h1-bodyless@@@--out bench/results/client-fastpath-ab/paired/timing-lean-standalone-h1-bodyless
cmd-timing-out-h2-bodyless@@@--out bench/results/client-fastpath-ab/paired/timing-lean-standalone-h2-bodyless
cmd-timing-out-h1-upload@@@--out bench/results/client-fastpath-ab/paired/timing-lean-standalone-h1-upload
cmd-timing-out-n1-h1@@@--out bench/results/client-fastpath-ab/paired/timing-lean-client-n1-h1-bodyless
cmd-timing-out-n1-h2@@@--out bench/results/client-fastpath-ab/paired/timing-lean-client-n1-h2-bodyless
cmd-timing-out-std@@@--max-connections 1 --m 1 --out bench/results/client-fastpath-ab/paired/timing-std-standalone-h1-bodyless
native-paired-construction@@@Each of the seven rows below is computed from its `paired/timing-*.out` `cfab-pair` file (39 rows = 13 metrics x 3 alternating rounds).
native-no-paired-final@@@No native paired timing rows exist for h2 subscription or h1 handshake.
final-only-unpaired@@@These three rows come from the earlier optimized-only `final/timing-*.out` capture and are explicitly unpaired final-only rows: they were not part of the alternating wrapper campaign, have no baseline native comparison, and are recorded only as limitations (baseline native row not captured).
canonical-paired-construction@@@Every row below is from `bench/results/client-fastpath-ab/paired/canonical.out` `cfab-pair` rows (one alternating paired round, base then optimized, interpreted `lake env lean --run`, warmup 0.2 s, measure 0.8 s, server CPU 24, client CPUs 25-28; 81 variants x 5 metrics = 405 pair rows).
wrapper-shape-facts@@@which reports ten phase `PASS` lines plus the summary `PASS` line (11 `PASS` lines total) and never asserts measured values
wrapper-shape-command@@@bench/contracts/client-fastpath-shape.sh
fast-h2-buffered@@@adds the internal combined `runBufferedRequest` path (one completion latch, `OpenReq.latch?` and `autoConsume := true`)
fast-h2-fallback@@@requests with `bodySource` or stream/handle kinds keep the existing `openStream`/`awaitResponse` fallback and typed outcomes
fast-h2-wake@@@`notifyWorkState`/`fireWake` merge command enqueue and state/wake updates under one lock while preserving the `waitRead` / `readStop?` / `notifyWork` cancellation ordering exactly
fast-h2-actions@@@`performActionsListFrom` coalesces consecutive byte-identical frame writes and flushes at `.publish` and error boundaries
fast-policy@@@`observeRequestBody?`, allocating the body-started `IO.Ref` and wrapper only when `request.bodySource.isSome`
fast-h1-pool@@@adds an inline `H1Pool.acquire` fast path that applies when the pool is open with no pending commands, no `actorBusy`, and no queued waiters, and either claims an idle slot directly or reserves an opening (`slots.size + opening < maxConnections`) through the owner-lane open path
fast-h1-release@@@`H1Pool.release`'s inline fast path applies when `keep=true` and the pool is open with no pending commands or `actorBusy`, directly handing the slot to the oldest live queued waiter when one exists (creating a stop only for that handoff/lease) or marking the slot idle when none.
fast-h1-fallback@@@Queueing, `pendingLimit` overflow typed `busy`, cancelled waiters, `closing` / `closed`, drain, non-reusable close, `keep=false`, `openNew` failures, and pending-command ordering keep the actor fallback.
fast-h1-close@@@`opening` reservation accounting, `actorBusy`, and `closePreparing` make close wait for in-flight opens and late connections before resolving
fast-h1-backend@@@`Client/Backend.lean` combines the H1 buffered start/drain/close-on-error/reusable check into one `binding.runAsync` action (`H1ExchangeOutcome`)
fast-h1-stream@@@`Client/Stream.lean` combines the H1 await drain/close/reusable check into one action (`H1AwaitOutcome`)
fast-h2-pull@@@(`ActiveStream.rawDataOffset`, `LaneState.bufferOffset`, `activeRawPush`, `activeRawTake?`, `popPullWaiter?`, `appendLaneBuffer`)
fast-h2-granularity@@@one-frame-per-`next?` delivery, consumer-gated `WINDOW_UPDATE`, and `openStream` `autoConsume := false` until `await`
fast-h2-order@@@No response frame is consumed ahead of a consumer pull.
preserved-defaults@@@No public API, type, signature, configuration field, or observable default changed: `maxConnections := 1`, `pendingLimit := 64`, and `drainDeadlineMs := 5000` remain unchanged.
preserved-surfaces@@@`TransportLeanin.Pool`, `TransportLeanin/Exchange.lean`, `Http/*`, package/root manifests, and LeanIn/sc_tls pins are unchanged.
preserved-std@@@`TransportStd.Client` remains unchanged as the control arm
preserved-std-reason@@@no std fast path was added
preserved-211@@@The issue `#211` `waitRead` / `readStop?` / `notifyWork` cancellation semantics are untouched and unmasked
preserved-duplex@@@duplex remains on the existing handle path and is excluded from the headline rows, and the wrapper refuses `lean-client-n4`/`n8` H2 duplex
contract-count@@@reports 32 `PASS` rows and 0 `FAIL` on the optimized tree
contract-rows@@@`CF1`-`CF17-preserve` (including the `CF11-client`, `CF13`/`CF13-h2`, `CF14`/`CF14-client`/`CF14-h2`, and `CF15-profile`/`CF15-signer`/`CF15-retry`/`CF15-retry-buffered` subrows)
row-cf18@@@`CF18-fastpath-h2-buffered`
row-cf19@@@`CF19-fastpath-h2-fallback`
row-cf20@@@`CF20-fastpath-h2-failures`
row-cf21@@@`CF21-fastpath-h1-pool`
row-cf22@@@`CF22-fastpath-h1-stream-fallback`
row-cf23@@@`CF23-fastpath-h1-close-ordering`
row-cf24@@@`CF24-fastpath-h2-stream-pull`
row-cf25@@@`CF25-fastpath-h2-stream-failures`
control-preserved@@@`CF18`-`CF20` and `CF24`-`CF25` are behavior-preserving fast-path/fallback controls green on both the pre-change base overlay and the optimized tree
control-buffered-count@@@three-row buffered/fallback contract reported 27 `PASS` / 0 `FAIL`
control-stream-count@@@stream-pull contract reported 32 `PASS` / 0 `FAIL` on both trees
control-fired@@@no executor `fired`-item counter assertion is retained because the base/final probe overlapped nondeterministically (base 57 across 20 samples; optimized 47-60 across 20 samples)
d1-correction@@@`CF21` and `CF23` exposed and pin a pre-existing HTTP/1.1 pool behavior correction
d1-opening@@@the pre-H1 base ignored in-flight opening reservations in capacity accounting, so pending overflow could open an extra connection and reach the peer instead of returning typed `busy`
d1-close@@@close-during-connect allowed a late open/request instead of settling typed `closing`/`closed` with no request bytes
d1-base@@@pre-H1 base archive the revised contract reported 28 `PASS` / 2 `FAIL` (`CF21` and `CF23` assertion failures, 60.99 s, no timeout) while `CF22` passed as the preserved control
d1-final@@@optimized tree reports 30 `PASS` / 0 `FAIL` for those rows and 32 `PASS` / 0 `FAIL` overall
cv@@@`ClientVerificationContract` reports `CV1`-`CV12` `PASS` with the documented `GAP CV11` limitation row
csp@@@`ClientStreamPolicyContract` reports 17/17 `PASS`
std-contracts@@@`ClientStandaloneContract` (`CL1`-`CL11`) and `ClientStandaloneVerification` (`SV1`-`SV5`) are unchanged and preserved as the unchanged control
shape-contracts@@@Existing C1/C2 shape contracts `client-perf-shape.sh`, `client-investigation-shape.sh`, and `client-facade-bench.sh` are preserved
doc-contracts@@@documentation and inventory contracts `performance-doc-shape.sh` and `agents-inventory.sh` cover this section and the `AGENTS.md` inventory facts
fallback-coverage@@@body-source uploads (`upload`), await-only/subscription/duplex handles (`streaming`, `subscription`), and HTTP/1.1 queue/backpressure/busy/cancelled-waiter/closing/drain paths stay on the existing fallback paths
fallback-typed@@@Typed outcomes for GOAWAY/drain/over-limit/transport loss/close/cancel/deadline, wire frame/byte order, consumer-gated `WINDOW_UPDATE`, and `#211` duplex behavior are unchanged
measured-never@@@Measured values are never contract assertions.
measured-doc-facts@@@all throughput, latency, and instruction counts in this document are recorded documentation facts, never asserted invariants
out-http@@@`Http/*` wire/codec paths (including `isCrlfAt`/`repeat` allocation costs) are unchanged
out-exchange@@@HTTP/1.1 head/body write coalescing in `TransportLeanin/Exchange.lean` is unchanged and remains an out-of-scope ask outside the client modules
out-upstream@@@LeanIn upstream asks remain with the pin unchanged: `#261` B, pinned-entry/stop-item, `IO.Ref`/latch, machine-cell, timer, mutex, and awaited send/recv fast paths; no pin change or fork is included. The `#211` HTTP/2 duplex receive-cancellation race is not fixed.
out-unchanged@@@`TransportLeanin.Pool` and `TransportStd.Client` are unchanged; default `maxConnections`/`pendingLimit`/`drainDeadlineMs` tuning is not changed; no reference-instance run or full 13-arm x 8-workload matrix is claimed
limit-host@@@workstation development-loop loopback measurements on shared host `guanyin`; no reference-instance baseline is recorded here and no reference-instance claim is made
limit-values@@@Values are recorded documentation facts and are never asserted in contracts.
limit-native@@@All paired rows come from same-session alternating wrapper runs under `bench/results/client-fastpath-ab/paired/`: canonical mode ran one paired interpreted round (base then optimized, no paired median), and native timing ran three paired rounds with alternating base/optimized order per round.
limit-native-supersede@@@The earlier separate-invocation captures are superseded for every paired table and retained only as unpaired raw reference
limit-native-finalonly@@@the three final-only native rows (`h2` subscription, `h1` handshake cold/reuse) and the h2 handshake cold ENOMEM attempt remain unpaired with no baseline comparison
limit-wrapper@@@The paired wrapper and its shape contract are the preferred re-measurement and regression route
limit-interpreted@@@Interpreted canonical `cperf` rows use `lake env lean --run` and their `client_cpu_s` includes process startup and driver elaboration, so it is not per-request CPU; native compiled rows are the per-request timing evidence
limit-enomem@@@`h2` `handshake` `cold` native timing failed with `ENOMEM (-12)` under load and `handshake` `reuse` was not completed
limit-final-only@@@`h2` `subscription` and `h1` `handshake` native rows are final-only unpaired with no baseline native row
provenance-after@@@**Provenance after measurement.** The paired campaign's optimized worktree `f7943cbf72b126f2ec15923365ac8f14750c9eb4` contained the client code at revision `7809961363bd9a6b8b6888d6e7a09efbe4239c6e`. After that measured tree, final HEAD client code also includes commit `5d4703231bf5c7fe1eb2bdc53c5dc0e029bc5e76` (late-open close-error preservation in `H1Pool.lean`, no measured fast-path change), together with subsequent documentation and contract commits; measurements in this section were not re-run for `5d47032`.
d4-limitation@@@**D4 limitation - late-open close errors.** In `H1Pool.openLeaseAsync` late-open `.closing` branch (`packages/transport-leanin/TransportLeanin/Client/H1Pool.lean:407-413`, commit `5d47032`), `closeConnectionAsync`'s `Option Error` is bound and `recordCloseError` is called before `releaseOpening`/`finishCloseIfReady`, so pending close waiters observe failed late closes. Because the public `TransportLeanin.Client` surface cannot inject a failing `Connection`/`Link` close deterministically, this failure path has no dedicated injectable public contract row and is covered by focused source review and typecheck plus the normal-path `CF22`/`CF23` clean-close/no-leak/typed assertions; no test seam was added.
limit-duplex@@@Duplex rows are excluded from the headline, `#211` remains untouched, and `lean-client-n4`/`n8` H2 duplex is refused by the wrapper
cadence@@@Re-measure this section when the client facade, `TransportLeanin.Pool`, `Exchange`, `Http/*`, the LeanIn runtime or pin, the peer, or the client benchmark/investigation scripts change
cadence-later@@@a later reference-instance run will be recorded separately and does not replace these workstation rows without its own recorded construction
EOF
  return "$bad"
}
s5_check_table() {
  local path="$1" label="$2" s5_header="$3" s5_expected_rows="$4" expected_cols="$5" s5_requireds="$6"
  local section hcount table
  section="$(s5_section "$path")"
  if [ -z "$section" ]; then
    printf 'FAIL tables-s5: %s section missing\n' "$label" >&2
    return 1
  fi
  hcount="$(printf '%s\n' "$section" | grep -cF -- "$s5_header" || true)"
  if [ "${hcount:-0}" -ne 1 ]; then
    printf 'FAIL tables-s5: %s header appears %s times, expected 1\n' "$label" "${hcount:-0}" >&2
    return 1
  fi
  table="$(printf '%s\n' "$section" | awk -v h="$s5_header" '$0 == h {on=1} on {print} on && /^$/ {exit}')"
  printf '%s\n' "$table" | awk -v rows="$s5_expected_rows" -v cols="$expected_cols" -v reqs="$s5_requireds" -v label="$label" -F'|' '
    BEGIN { bad=0; data=0 }
    NR==1 { next }
    NR==2 {
      if (NF != cols+2) {
        print "FAIL tables-s5: " label " separator row has " (NF-2) " columns, expected " cols > "/dev/stderr"
        bad=1
      }
      next
    }
    /^$/ { next }
    {
      data++
      if (substr($0,1,1) != "|" || substr($0,length($0),1) != "|") {
        print "FAIL tables-s5: " label " row " data " is not pipe-delimited" > "/dev/stderr"
        bad=1
        next
      }
      if (NF != cols+2) {
        print "FAIL tables-s5: " label " row " data " has " (NF-2) " columns, expected " cols > "/dev/stderr"
        bad=1
        next
      }
      for (i=2; i<=NF-1; i++) {
        cell=$i; gsub(/^[ \t]+|[ \t]+$/, "", cell)
        if (cell == "") {
          print "FAIL tables-s5: " label " row " data " has empty cell " (i-1) > "/dev/stderr"
          bad=1
        }
      }
      cell=$(NF-1); gsub(/^[ \t]+|[ \t]+$/, "", cell)
      n=split(reqs, parts, "|")
      for (j=1; j<=n; j++) {
        if (parts[j] != "" && index(cell, parts[j]) == 0) {
          print "FAIL tables-s5: " label " row " data " construction cell missing " parts[j] > "/dev/stderr"
          bad=1
        }
      }
    }
    END {
      if (data != rows) {
        print "FAIL tables-s5: " label " has " data " data rows, expected " rows > "/dev/stderr"
        bad=1
      }
      exit bad
    }
  ' >&2
}
s5_check_tables() {
  local path="$1" bad=0
  local native_header='| Row (arm, protocol, workload, concurrency, maxConnections, m) | req/s base median (min-max) | req/s optimized median (min-max) | req/s ratio (optimized/base; ratio unit = multiplier (x)) | p50 us base median (min-max) | p50 us optimized median (min-max) | p50 us ratio (optimized/base; ratio unit = multiplier (x)) | p99 us base median (min-max) | p99 us optimized median (min-max) | p99 us ratio (optimized/base; ratio unit = multiplier (x)) | HTTP/2 stage p50 ns base -> optimized (ratio; ratio unit = multiplier (x)) | load before -> after (paired run) | Unit and construction |'
  local final_header='| Row (arm, protocol, workload, handshake, concurrency, maxConnections, m) | req/s median (min-max) | p50 us median (min-max) | p99 us median (min-max) | HTTP/2 stage p50 us (median) | load before -> after | Unit and construction |'
  local canonical_header='| Arm | protocol | workload | maxConnections | m | concurrency | handshake | req/s base | req/s optimized | req/s ratio (optimized/base; ratio unit = multiplier (x)) | p50 us base | p50 us optimized | p50 us ratio (optimized/base; ratio unit = multiplier (x)) | p99 us base | p99 us optimized | p99 us ratio (optimized/base; ratio unit = multiplier (x)) | Unit and construction |'
  s5_check_table "$path" native-paired "$native_header" 7 13 'paired 3-round median (min-max) over alternating rounds 1-3|ratio = optimized/base (median optimized / median base)|ratio unit = multiplier (x) (1.000 = parity)|stage = h2 stage p50 ns with optimized/base median ratio and ratio unit = multiplier (x)|load = paired `cfab-meta` load_before -> load_after' || bad=1
  s5_check_table "$path" final-only "$final_header" 3 7 'unpaired final-only 3-round median (min-max) from `final/timing-*.out`|baseline native row not captured|no paired comparison' || bad=1
  s5_check_table "$path" canonical "$canonical_header" 81 17 'single interpreted round (`cperf-client`), alternating base/optimized pair|ratio = optimized/base (`ratio_opt_over_base`, 1.000 = parity)|ratio unit = multiplier (x)|p50/p99 us = ns/1000' || bad=1
  return "$bad"
}
s5_check_repro() {
  local path="$1" bad=0 bullet flat bullet_count timing_count canonical_count profile_count shape_count
  bullet_count="$(grep -c '^- Client fast-path implementation and paired measurements' "$path" || true)"
  if [ "${bullet_count:-0}" -ne 1 ]; then
    printf 'FAIL reproducing-s5: new Reproducing bullet appears %s times, expected 1\n' "${bullet_count:-0}" >&2
    bad=1
  fi
  bullet="$(s5_repro_bullet "$path")"
  if [ -z "$bullet" ]; then
    printf 'FAIL reproducing-s5: new Reproducing bullet missing\n' >&2
    return 1
  fi
  flat="$(s5_flat_repro_bullet "$path")"
  for needle in \
    'the paired wrapper `bench/scripts/run-client-fastpath-ab.sh` provides `canonical`, `timing`, and `profile` modes' \
    'extracts the nominated base revision with `git archive`' \
    'validates and materializes the pinned LeanIn/sc_tls dependencies' \
    'builds the base and optimized trees sequentially' \
    'runs `bench/scripts/run-client-perf.sh` and `bench/scripts/run-client-investigation.sh` as subprocesses in alternating base/optimized order per round' \
    'prints fixed-order 34-key `cfab-meta`, ordered `cfab-event`, and `cfab-pair` rows with row-local `unit`/`construction` and `ratio_opt_over_base`' \
    'raw paired outputs stay untracked under `bench/results/client-fastpath-ab/`' \
    'with the recorded alternating campaign under `bench/results/client-fastpath-ab/paired/`' \
    'recorded rows and construction are in `docs/PERFORMANCE.md` under **Client fast-path implementation and paired measurements (LeanIn v0.26.1)**' \
    'measured values are recorded, never asserted'; do
    if [[ $flat != *"$needle"* ]]; then
      printf 'FAIL reproducing-s5: missing %s\n' "$needle" >&2
      bad=1
    fi
  done
  timing_count="$(printf '%s\n' "$bullet" | grep -cF 'bench/scripts/run-client-fastpath-ab.sh timing' || true)"
  canonical_count="$(printf '%s\n' "$bullet" | grep -cF 'bench/scripts/run-client-fastpath-ab.sh canonical' || true)"
  profile_count="$(printf '%s\n' "$bullet" | grep -cF 'bench/scripts/run-client-fastpath-ab.sh profile' || true)"
  shape_count="$(printf '%s\n' "$bullet" | grep -cF 'bench/contracts/client-fastpath-shape.sh' || true)"
  if [ "${timing_count:-0}" -ne 1 ]; then
    printf 'FAIL reproducing-s5: timing command appears %s times, expected 1\n' "${timing_count:-0}" >&2
    bad=1
  fi
  if [ "${canonical_count:-0}" -ne 1 ]; then
    printf 'FAIL reproducing-s5: canonical command appears %s times, expected 1\n' "${canonical_count:-0}" >&2
    bad=1
  fi
  if [ "${profile_count:-0}" -ne 1 ]; then
    printf 'FAIL reproducing-s5: profile command appears %s times, expected 1\n' "${profile_count:-0}" >&2
    bad=1
  fi
  if [ "${shape_count:-0}" -ne 1 ]; then
    printf 'FAIL reproducing-s5: shape command appears %s times, expected 1\n' "${shape_count:-0}" >&2
    bad=1
  fi
  return "$bad"
}
s5_check_traceability() {
  local path="$1"
  awk '
    function trim(s) { gsub(/^[ \t]+|[ \t]+$/, "", s); return s }
    function fail(msg) { print "FAIL traceability-s5: " msg > "/dev/stderr"; bad=1 }
    function strip_ticks(s) { gsub(/`/, "", s); return s }
    function count_prefix(s, p,   pos,n,tmp) { n=0; tmp=s; while ((pos=index(tmp,p))>0) { n++; tmp=substr(tmp,pos+length(p)); } return n }
    function extract_refs(s, arr,   pref,pos,rest,tok,i,c,n) {
      pref="docs/PERFORMANCE.md:"; n=0; rest=s;
      while ((pos=index(rest,pref))>0) {
        rest=substr(rest,pos+length(pref)); tok="";
        for (i=1;i<=length(rest);i++) { c=substr(rest,i,1); if (c ~ /[0-9]/) tok=tok c; else break }
        n++; arr[n]=(tok=="" ? -1 : tok+0); rest=substr(rest,i);
      }
      return n;
    }
    function native_row_ok(ln, arm, proto, wl,   expected_mc, expected_m) {
      if (!(ln in n_arm)) { fail("native summary reference line " ln " is not a native paired table row"); return 0 }
      if (n_arm[ln] != arm) { fail("native reference line " ln " row arm " n_arm[ln] " does not match summary " arm); return 0 }
      if (n_proto[ln] != proto) { fail("native reference line " ln " row protocol " n_proto[ln] " does not match summary " proto); return 0 }
      if (n_wl[ln] != wl) { fail("native reference line " ln " row workload " n_wl[ln] " does not match summary " wl); return 0 }
      if (n_conc[ln] != "c1") { fail("native reference line " ln " row concurrency " n_conc[ln] " expected c1"); return 0 }
      expected_mc = (strip_ticks(arm)=="std-standalone" ? "mc1" : "mcdefault");
      if (n_mc[ln] != expected_mc) { fail("native reference line " ln " row maxConnections " n_mc[ln] " expected " expected_mc); return 0 }
      expected_m = (proto=="h2" ? "m8" : "m1");
      if (n_m[ln] != expected_m) { fail("native reference line " ln " row m " n_m[ln] " expected " expected_m); return 0 }
      return 1;
    }
    function canon_row_ok(ln, arm, proto, wl, has_default, conc_req, hs_req,   expected_m, expected_hs, count, i) {
      if (!(ln in c_arm)) { fail("canonical summary reference line " ln " is not a canonical paired table row"); return 0 }
      if (c_arm[ln] != arm) { fail("canonical reference line " ln " row arm " c_arm[ln] " does not match summary " arm); return 0 }
      if (c_proto[ln] != proto) { fail("canonical reference line " ln " row protocol " c_proto[ln] " does not match summary " proto); return 0 }
      if (c_wl[ln] != wl) { fail("canonical reference line " ln " row workload " c_wl[ln] " does not match summary " wl); return 0 }
      expected_m = (proto=="h2" ? "8" : "1");
      if (c_m[ln] != expected_m) { fail("canonical reference line " ln " row m " c_m[ln] " expected " expected_m); return 0 }
      expected_hs = (hs_req != "" ? hs_req : "none");
      if (c_hs[ln] != expected_hs) { fail("canonical reference line " ln " row handshake " c_hs[ln] " expected " expected_hs); return 0 }
      if (has_default && c_mc[ln] != "default") { fail("canonical reference line " ln " row maxConnections " c_mc[ln] " expected default"); return 0 }
      if (conc_req != "" && c_conc[ln] != conc_req) { fail("canonical reference line " ln " row concurrency " c_conc[ln] " expected " conc_req); return 0 }
      count=0;
      for (i=canon_first; i<=canon_last; i++) {
        if ((i in c_arm) && c_arm[i]==arm && c_proto[i]==proto && c_wl[i]==wl && c_m[i]==expected_m && c_hs[i]==expected_hs && (!has_default || c_mc[i]=="default") && (conc_req=="" || c_conc[i]==conc_req)) count++;
      }
      if (count != 1) { fail("canonical reference line " ln " resolves in " count " matching rows"); return 0 }
      return 1;
    }
    function check_native_bullet(b,   tmp, toks, nt, arm, proto, wl, refs, nrefs, k, ln, raw_n, raw, pos, rest, outc, expected_raw) {
      bullets_native++;
      tmp=substr(b,3);
      nt=split(tmp,toks," ");
      if (nt < 3) { fail("native summary bullet lacks arm/protocol/workload"); return }
      arm=toks[1]; proto=toks[2]; wl=toks[3];
      nrefs=extract_refs(b, refs);
      refs_count += nrefs;
      if (nrefs == 0) { fail("native summary bullet missing docs/PERFORMANCE.md line reference"); return }
      for (k=1; k<=nrefs; k++) {
        ln=refs[k];
        if (ln < native_first || ln > native_last) { fail("native summary reference line " ln " outside native table range " native_first "-" native_last); continue }
        if (native_row_ok(ln, arm, proto, wl)) seen_native[ln]++;
      }
      raw_n=0; raw=""; rest=b;
      while ((pos=index(rest,"bench/results/client-fastpath-ab/paired/timing-"))>0) {
        rest=substr(rest,pos); outc=index(rest,".out");
        if (outc==0) break;
        raw=substr(rest,1,outc+3); raw_n++; rest=substr(rest,outc+4);
      }
      expected_raw="bench/results/client-fastpath-ab/paired/timing-" strip_ticks(arm) "-" proto "-" wl ".out";
      if (raw_n != 1) { fail("native summary bullet expected exactly one raw timing filename, got " raw_n); return }
      if (raw != expected_raw) { fail("native summary raw filename " raw " does not match expected " expected_raw); return }
    }
    function check_canon_bullet(b,   tmp, toks, nt, idx, arm, proto, wl, i, tok, has_default, conc_req, hs_req, refs, nrefs, k, ln) {
      bullets_canon++;
      tmp=substr(b,3);
      nt=split(tmp,toks," ");
      idx=1;
      if (toks[1]=="Negative") idx=2;
      if (nt < idx+2) { fail("canonical summary bullet lacks arm/protocol/workload"); return }
      arm=toks[idx]; proto=toks[idx+1]; wl=toks[idx+2]; idx=idx+3;
      has_default=0; conc_req=""; hs_req="";
      for (i=idx; i<=nt; i++) {
        tok=toks[i];
        if (substr(tok,1,1) == "(") break;
        if (tok=="default") has_default=1;
        else if (tok ~ /^c[0-9]+$/) conc_req=substr(tok,2);
        else if (tok=="cold" || tok=="reuse") hs_req=tok;
      }
      nrefs=extract_refs(b, refs);
      refs_count += nrefs;
      if (nrefs == 0) { fail("canonical summary bullet missing docs/PERFORMANCE.md line reference"); return }
      for (k=1; k<=nrefs; k++) {
        ln=refs[k];
        if (ln < canon_first || ln > canon_last) { fail("canonical summary reference line " ln " outside canonical table range " canon_first "-" canon_last); continue }
        if (canon_row_ok(ln, arm, proto, wl, has_default, conc_req, hs_req)) seen_canon[ln]++;
      }
      if (index(b,"bench/results/client-fastpath-ab/paired/canonical.out") == 0) fail("canonical summary bullet missing raw canonical.out filename");
    }
    { lines[NR]=$0; total=NR }
    END {
      bad=0; refs_count=0; bullets_native=0; bullets_canon=0;
      native_start=native_end=canon_start=canon_end=0;
      for (i=1; i<=total; i++) {
        if (lines[i]=="### Native paired timing rows") native_start=i;
        if (lines[i]=="### Final-only native timing rows and limitations") native_end=i;
        if (lines[i]=="### Canonical paired interpreted rows") canon_start=i;
        if (lines[i]=="### Out-of-scope surfaces and upstream asks") canon_end=i;
      }
      if (!native_start || !native_end || !canon_start || !canon_end) { fail("table section headings missing"); exit 1 }
      native_first=0; native_last=0; native_count=0; header_line=0;
      for (i=native_start; i<native_end; i++) if (lines[i] ~ /^\| Row \(arm, protocol, workload, concurrency, maxConnections, m\) \|/) { header_line=i; break }
      if (header_line > 0) {
        j=header_line+2;
        while (j < native_end && lines[j] ~ /^\|/) {
          native_count++; native_line[native_count]=j;
          split(lines[j], parts, "|"); cell=trim(parts[2]); split(cell, toks, /[ \t]+/);
          n_arm[j]=toks[1]; n_proto[j]=toks[2]; n_wl[j]=toks[3]; n_conc[j]=toks[4]; n_mc[j]=toks[5]; n_m[j]=toks[6];
          j++;
        }
      }
      if (native_count != 7) fail("native table has " native_count " data rows, expected 7");
      if (native_count>0) { native_first=native_line[1]; native_last=native_line[native_count]; }
      canon_first=0; canon_last=0; canon_count=0; header_line=0;
      for (i=canon_start; i<canon_end; i++) if (lines[i] ~ /^\| Arm \| protocol \| workload \| maxConnections \| m \| concurrency \| handshake \|/) { header_line=i; break }
      if (header_line > 0) {
        j=header_line+2;
        while (j < canon_end && lines[j] ~ /^\|/) {
          canon_count++; canon_line[canon_count]=j;
          split(lines[j], parts, "|");
          c_arm[j]=trim(parts[2]); c_proto[j]=trim(parts[3]); c_wl[j]=trim(parts[4]);
          c_mc[j]=trim(parts[5]); c_m[j]=trim(parts[6]); c_conc[j]=trim(parts[7]); c_hs[j]=trim(parts[8]);
          j++;
        }
      }
      if (canon_count != 81) fail("canonical table has " canon_count " data rows, expected 81");
      if (canon_count>0) { canon_first=canon_line[1]; canon_last=canon_line[canon_count]; }
      native_summary=""; cur="";
      for (i=native_last+1; i<native_end; i++) {
        s=lines[i]; native_summary = native_summary " " trim(s);
        if (s ~ /^- /) { if (cur != "") check_native_bullet(cur); cur=s; }
        else if (cur != "") {
          if (s ~ /^[ \t]*$/) { check_native_bullet(cur); cur=""; }
          else cur = cur " " trim(s);
        }
      }
      if (cur != "") check_native_bullet(cur);
      if (index(native_summary,"ratio unit = multiplier (x)") == 0 || index(native_summary,"1.000 = parity") == 0 || index(native_summary,"optimized/base") == 0) fail("native summary missing multiplier wording (ratio unit = multiplier (x), optimized/base, 1.000 = parity)");
      if (bullets_native != 7) fail("native summary has " bullets_native " bullets, expected 7");
      if (native_count>0) for (i=1; i<=native_count; i++) { ln=native_line[i]; if (seen_native[ln] != 1) fail("native table row line " ln " cited " seen_native[ln]+0 " times in summary, expected once"); }
      canon_summary=""; canon_pre=""; in_pre=1;
      for (i=canon_last+1; i<canon_end; i++) {
        s=lines[i]; canon_summary = canon_summary " " trim(s);
        if (in_pre) { if (s ~ /^- /) in_pre=0; else canon_pre = canon_pre " " trim(s); }
      }
      if (index(canon_summary,"ratio unit = multiplier (x)") == 0 || index(canon_summary,"1.000 = parity") == 0 || index(canon_summary,"optimized/base") == 0) fail("canonical summary missing multiplier wording (ratio unit = multiplier (x), optimized/base, 1.000 = parity)");
      if (index(canon_pre,"73 improved and 8 regressed") == 0) fail("canonical aggregate summary missing 73 improved and 8 regressed fact");
      if (index(canon_pre,"bench/results/client-fastpath-ab/paired/canonical.out") == 0) fail("canonical aggregate summary missing raw canonical.out filename");
      pref="docs/PERFORMANCE.md:"; pos=index(canon_pre,pref);
      if (pos == 0) fail("canonical aggregate summary missing docs/PERFORMANCE.md range reference");
      else {
        rest=substr(canon_pre,pos+length(pref)); startnum=""; endnum="";
        for (i=1;i<=length(rest);i++){ c=substr(rest,i,1); if (c ~ /[0-9]/) startnum=startnum c; else break }
        if (substr(rest,i,1) != "-") fail("canonical aggregate summary line reference is not a range");
        rest=substr(rest,i+1);
        for (i=1;i<=length(rest);i++){ c=substr(rest,i,1); if (c ~ /[0-9]/) endnum=endnum c; else break }
        refs_count++;
        if (startnum+0 != canon_first || endnum+0 != canon_last) fail("canonical aggregate range " startnum "-" endnum " does not match canonical table range " canon_first "-" canon_last);
      }
      cur="";
      for (i=canon_last+1; i<canon_end; i++) {
        s=lines[i];
        if (s ~ /^- /) { if (cur != "") check_canon_bullet(cur); cur=s; }
        else if (cur != "") {
          if (s ~ /^[ \t]*$/) { check_canon_bullet(cur); cur=""; }
          else cur = cur " " trim(s);
        }
      }
      if (cur != "") check_canon_bullet(cur);
      if (bullets_canon != 15) fail("canonical summary has " bullets_canon " bullets, expected 15");
      total_occ = count_prefix(native_summary,"docs/PERFORMANCE.md:") + count_prefix(canon_summary,"docs/PERFORMANCE.md:");
      if (total_occ != refs_count) fail("summary docs/PERFORMANCE.md references count " total_occ " differs from resolved refs " refs_count);
      if (refs_count != 23) fail("summary docs/PERFORMANCE.md reference count " refs_count ", expected 23");
      exit bad;
    }
  ' "$path"
}
s5_check_guards() {
  local path="$1" bad=0 section bullet text
  section="$(s5_section "$path")"
  bullet="$(s5_repro_bullet "$path")"
  if [ -z "$section" ] || [ -z "$bullet" ]; then
    printf 'FAIL guards-s5: new section or Reproducing bullet missing\n' >&2
    return 1
  fi
  text="$section
$bullet"
  if printf '%s\n' "$text" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal)\b'; then
    printf 'FAIL guards-s5: process vocabulary in new section or Reproducing bullet\n' >&2
    bad=1
  fi
  if printf '%s\n' "$text" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/'; then
    printf 'FAIL guards-s5: local or scratch path in new section or Reproducing bullet\n' >&2
    bad=1
  fi
  if printf '%s\n' "$text" | grep -qF -e '\u2014' -e '\u2192'; then
    printf 'FAIL guards-s5: escape artifact in new section or Reproducing bullet\n' >&2
    bad=1
  fi
  return "$bad"
}
s5_check_all() {
  local path="$1" bad=0
  s5_check_headings "$path" || bad=1
  s5_check_facts "$path" || bad=1
  s5_check_tables "$path" || bad=1
  s5_check_repro "$path" || bad=1
  s5_check_traceability "$path" || bad=1
  s5_check_guards "$path" || bad=1
  return "$bad"
}

s5_real_ok=1
group_fail=0
s5_check_headings "$doc" || {
  fail=1
  group_fail=1
  s5_real_ok=0
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-s5: new client fast-path heading appears once after C2 investigation and before Reproducing with intro pointer\n'
fi
group_fail=0
s5_check_facts "$doc" || {
  fail=1
  group_fail=1
  s5_real_ok=0
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facts-s5: host, toolchain, pinned CPUs/revisions/provenance, paired raw outputs, wrapper commands/construction, fast paths, contracts, correction, final-only unpaired limits and cadence facts present\n'
fi
group_fail=0
s5_check_tables "$doc" || {
  fail=1
  group_fail=1
  s5_real_ok=0
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS tables-s5: native paired 7-row, final-only 3-row and canonical 81-row tables have exact headers, columns, nonempty cells and row-local unit/construction/ratio facts\n'
fi
group_fail=0
s5_check_repro "$doc" || {
  fail=1
  group_fail=1
  s5_real_ok=0
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS reproducing-s5: paired wrapper timing/canonical/profile and shape commands appear once with pointer and construction facts\n'
fi
group_fail=0
s5_check_traceability "$doc" || {
  fail=1
  group_fail=1
  s5_real_ok=0
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS traceability-s5: 23 summary docs/PERFORMANCE.md line references resolve to exact native/canonical table rows or aggregate range with matching raw filenames and multiplier wording\n'
fi
group_fail=0
s5_check_guards "$doc" || {
  fail=1
  group_fail=1
  s5_real_ok=0
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-s5: new section and Reproducing bullet clean of process vocabulary, local paths and escape artifacts\n'
fi

s5_control_tmp="$(mktemp -d)"
s5_control_fail=0
s5_control_clean="$s5_control_tmp/clean.md"
cp -- "$doc" "$s5_control_clean"
s5_first_native_ref="$(awk '
  /^Every native summary citation below/ {on=1}
  on && match($0,/docs\/PERFORMANCE\.md:[0-9]+/) {
    print substr($0,RSTART+length("docs/PERFORMANCE.md:"),RLENGTH-length("docs/PERFORMANCE.md:"))
    exit
  }
' "$doc")"
s5_wrong_target_ref="$((s5_first_native_ref + 1))"
s5_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = "dirty-fail" ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then ok=0; fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then ok=0; fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-s5: %s detector result unexpected\n' "$name" >&2
    s5_control_fail=1
    return 0
  fi
  printf 'PASS self-control-s5: %s\n' "$name"
}
# Positive clean copy controls for every new detector (real document must first pass).
if [ "$s5_real_ok" -eq 1 ]; then
  s5_control_check clean-headings s5_check_headings "$s5_control_clean" "$s5_control_clean" clean-pass
  s5_control_check clean-facts s5_check_facts "$s5_control_clean" "$s5_control_clean" clean-pass
  s5_control_check clean-tables s5_check_tables "$s5_control_clean" "$s5_control_clean" clean-pass
  s5_control_check clean-repro s5_check_repro "$s5_control_clean" "$s5_control_clean" clean-pass
  s5_control_check clean-traceability s5_check_traceability "$s5_control_clean" "$s5_control_clean" clean-pass
  s5_control_check clean-guards s5_check_guards "$s5_control_clean" "$s5_control_clean" clean-pass
fi
# Missing heading.
awk -v h="$s5_heading" '$0 == h {next} {print}' "$doc" >"$s5_control_tmp/dirty-missing-heading.md"
s5_control_check missing-heading s5_check_headings "$s5_control_tmp/dirty-missing-heading.md" "$s5_control_clean" dirty-fail
# Wrong heading order (move Reproducing before new section is not possible simply; swap C2/new heading markers).
awk -v c2="$s5_c2_heading" -v s5="$s5_heading" '
  $0 == c2 {print s5; next}
  $0 == s5 {print c2; next}
  {print}
' "$doc" >"$s5_control_tmp/dirty-order-heading.md"
s5_control_check wrong-heading-order s5_check_headings "$s5_control_tmp/dirty-order-heading.md" "$s5_control_clean" dirty-fail
# Missing intro pointer sentence.
awk 'index($0,"A paired client fast-path implementation and measurement run at LeanIn") > 0 {next} {print}' "$doc" >"$s5_control_tmp/dirty-intro.md"
s5_control_check missing-intro-pointer s5_check_headings "$s5_control_tmp/dirty-intro.md" "$s5_control_clean" dirty-fail
# Missing raw path fact.
sed 's#paired/canonical.out#paired/removed.out#' "$doc" >"$s5_control_tmp/dirty-raw.md"
s5_control_check missing-raw-path s5_check_facts "$s5_control_tmp/dirty-raw.md" "$s5_control_clean" dirty-fail
# Missing corrected execution/provenance fact.
sed 's#execution=interpreted#execution=native#' "$doc" >"$s5_control_tmp/dirty-command-fact.md"
s5_control_check missing-command-fact s5_check_facts "$s5_control_tmp/dirty-command-fact.md" "$s5_control_clean" dirty-fail
# Missing/wrong precision-correction facts: H1Pool guard split, profile claim, provenance, D4.
sed 's#adds an inline `H1Pool.acquire` fast path that applies#adds inline `H1Pool.acquire` and `release` fast paths for an open pool with an idle slot or#' "$doc" >"$s5_control_tmp/dirty-h1pool-fact.md"
s5_control_check wrong-h1pool-acquire-fact s5_check_facts "$s5_control_tmp/dirty-h1pool-fact.md" "$s5_control_clean" dirty-fail
sed 's#no paired profile rows#paired profile rows#' "$doc" >"$s5_control_tmp/dirty-profile-fact.md"
s5_control_check missing-no-profile-claim s5_check_facts "$s5_control_tmp/dirty-profile-fact.md" "$s5_control_clean" dirty-fail
sed 's#no measured fast-path change#synthetic provenance change#' "$doc" >"$s5_control_tmp/dirty-provenance-fact.md"
s5_control_check missing-provenance-after-fact s5_check_facts "$s5_control_tmp/dirty-provenance-fact.md" "$s5_control_clean" dirty-fail
sed 's#no test seam was added#a test seam was added#' "$doc" >"$s5_control_tmp/dirty-d4-fact.md"
s5_control_check missing-d4-limitation-fact s5_check_facts "$s5_control_tmp/dirty-d4-fact.md" "$s5_control_clean" dirty-fail
# Missing D1 correction fact.
sed 's#28 `PASS` / 2 `FAIL`#99 `PASS` / 0 `FAIL`#' "$doc" >"$s5_control_tmp/dirty-d1.md"
s5_control_check missing-d1-correction s5_check_facts "$s5_control_tmp/dirty-d1.md" "$s5_control_clean" dirty-fail
# Missing D3 supersede-separate-captures fact.
sed 's#superseded for every paired table#not-superseded for every paired table#' "$doc" >"$s5_control_tmp/dirty-supersede.md"
s5_control_check missing-supersede-fact s5_check_facts "$s5_control_tmp/dirty-supersede.md" "$s5_control_clean" dirty-fail
# Missing final-only-unpaired fact.
sed 's#explicitly unpaired final-only rows#explicitly paired final-only rows#' "$doc" >"$s5_control_tmp/dirty-final-only-unpaired.md"
s5_control_check missing-final-only-unpaired s5_check_facts "$s5_control_tmp/dirty-final-only-unpaired.md" "$s5_control_clean" dirty-fail
# Missing #211/no-mask fact.
sed 's#cancellation semantics are untouched and unmasked#cancellation semantics are synthetic and masked#' "$doc" >"$s5_control_tmp/dirty-211.md"
s5_control_check missing-211-nomask s5_check_facts "$s5_control_tmp/dirty-211.md" "$s5_control_clean" dirty-fail
# Missing out-of-scope fact.
sed 's#run or full 13-arm x 8-workload matrix is claimed#run or full synthetic matrix is claimed#' "$doc" >"$s5_control_tmp/dirty-scope.md"
s5_control_check missing-out-of-scope s5_check_facts "$s5_control_tmp/dirty-scope.md" "$s5_control_clean" dirty-fail
# Missing limits fact.
sed 's#ENOMEM (-12)#synthetic-limit-removed#' "$doc" >"$s5_control_tmp/dirty-limit.md"
s5_control_check missing-limits s5_check_facts "$s5_control_tmp/dirty-limit.md" "$s5_control_clean" dirty-fail
# Missing ratio/unit/construction cell facts in a table row.
awk -F'|' 'BEGIN{OFS="|"} index($0,"lean-standalone` h1 bodyless c1 mcdefault") > 0 && !done {$(NF-1)=" removed construction "; done=1} {print}' "$doc" >"$s5_control_tmp/dirty-table-ratio.md"
s5_control_check missing-table-ratio s5_check_tables "$s5_control_tmp/dirty-table-ratio.md" "$s5_control_clean" dirty-fail
# Missing table data row.
awk 'index($0,"lean-standalone` h2 subscription hs=none") > 0 {next} {print}' "$doc" >"$s5_control_tmp/dirty-table-row.md"
s5_control_check missing-table-row s5_check_tables "$s5_control_tmp/dirty-table-row.md" "$s5_control_clean" dirty-fail
# Missing table column (remove one cell from the canonical table).
awk -F'|' 'BEGIN{OFS="|"} /^\| `lean-client-n1` \| h1 \| bodyless \| default \| 1 \| 8 \| none \|/ && !done {$(NF-1)=""; done=1} {print}' "$doc" >"$s5_control_tmp/dirty-table-col.md"
s5_control_check missing-table-column s5_check_tables "$s5_control_tmp/dirty-table-col.md" "$s5_control_clean" dirty-fail
# Missing Reproducing command in the new bullet.
sed 's#nix develop "path:$PWD" -c bash bench/contracts/client-fastpath-shape.sh#nix develop "path:$PWD" -c bash bench/contracts/removed-shape.sh#' "$doc" >"$s5_control_tmp/dirty-repro-command.md"
s5_control_check missing-repro-command s5_check_repro "$s5_control_tmp/dirty-repro-command.md" "$s5_control_clean" dirty-fail
# Duplicate Reproducing shape command in the new bullet.
awk '/nix develop "path:\$PWD" -c bash bench\/contracts\/client-fastpath-shape\.sh/ {print; print; next} {print}' "$doc" >"$s5_control_tmp/dirty-repro-duplicate.md"
s5_control_check duplicate-repro-command s5_check_repro "$s5_control_tmp/dirty-repro-duplicate.md" "$s5_control_clean" dirty-fail
# New-section process vocabulary, local path and escape artifact controls.
awk -v h="$s5_heading" '$0 == h {print; print "synthetic coder note in the new section"; next} {print}' "$doc" >"$s5_control_tmp/dirty-s5-vocab.md"
s5_control_check new-section-vocab s5_check_guards "$s5_control_tmp/dirty-s5-vocab.md" "$s5_control_clean" dirty-fail
awk -v h="$s5_heading" '$0 == h {print; print "synthetic path /home/maren/example"; next} {print}' "$doc" >"$s5_control_tmp/dirty-s5-path.md"
s5_control_check new-section-path s5_check_guards "$s5_control_tmp/dirty-s5-path.md" "$s5_control_clean" dirty-fail
awk -v h="$s5_heading" '$0 == h {print; print "synthetic escape \\u2014 marker"; next} {print}' "$doc" >"$s5_control_tmp/dirty-s5-escape.md"
s5_control_check new-section-escape s5_check_guards "$s5_control_tmp/dirty-s5-escape.md" "$s5_control_clean" dirty-fail
# Round-2 multiplier header/cell controls.
sed 's#req/s ratio (optimized/base; ratio unit = multiplier (x))#req/s ratio (optimized/base; ratio unit = multiplier (y))#' "$doc" >"$s5_control_tmp/dirty-ratio-header.md"
s5_control_check changed-ratio-multiplier-header s5_check_tables "$s5_control_tmp/dirty-ratio-header.md" "$s5_control_clean" dirty-fail
awk 'index($0,"lean-standalone` h1 bodyless c1 mcdefault m1") > 0 && !done {gsub(/ratio unit = multiplier \(x\)/, "ratio unit = multiplier (y)"); done=1} {print}' "$doc" >"$s5_control_tmp/dirty-native-ratio-cell.md"
s5_control_check changed-native-ratio-multiplier-cell s5_check_tables "$s5_control_tmp/dirty-native-ratio-cell.md" "$s5_control_clean" dirty-fail
awk '/^\| `lean-client-n1` \| h1 \| bodyless \| default \| 1 \| 8 \| none \|/ && !done {gsub(/ratio unit = multiplier \(x\)/, "ratio unit = multiplier (y)"); done=1} {print}' "$doc" >"$s5_control_tmp/dirty-canonical-ratio-cell.md"
s5_control_check changed-canonical-ratio-multiplier-cell s5_check_tables "$s5_control_tmp/dirty-canonical-ratio-cell.md" "$s5_control_clean" dirty-fail
# Round-2 traceability negative controls (line refs derived from the current document).
sed "s#docs/PERFORMANCE.md:${s5_first_native_ref}#removed-reference#" "$doc" >"$s5_control_tmp/dirty-deleted-ref.md"
s5_control_check deleted-summary-line-ref s5_check_traceability "$s5_control_tmp/dirty-deleted-ref.md" "$s5_control_clean" dirty-fail
sed "s#docs/PERFORMANCE.md:${s5_first_native_ref}#docs/PERFORMANCE.md:9999#" "$doc" >"$s5_control_tmp/dirty-wrong-line-ref.md"
s5_control_check wrong-summary-line-ref s5_check_traceability "$s5_control_tmp/dirty-wrong-line-ref.md" "$s5_control_clean" dirty-fail
sed "s#docs/PERFORMANCE.md:${s5_first_native_ref}#docs/PERFORMANCE.md:${s5_wrong_target_ref}#" "$doc" >"$s5_control_tmp/dirty-wrong-row-target.md"
s5_control_check wrong-summary-row-target s5_check_traceability "$s5_control_tmp/dirty-wrong-row-target.md" "$s5_control_clean" dirty-fail
sed 's#timing-lean-standalone-h1-bodyless.out#removed.out#' "$doc" >"$s5_control_tmp/dirty-missing-raw-filename.md"
s5_control_check missing-summary-raw-filename s5_check_traceability "$s5_control_tmp/dirty-missing-raw-filename.md" "$s5_control_clean" dirty-fail
sed 's#bench/results/client-fastpath-ab/paired/canonical.out#bench/results/client-fastpath-ab/paired/removed.out#g' "$doc" >"$s5_control_tmp/dirty-missing-canonical-raw.md"
s5_control_check missing-canonical-raw-filenames s5_check_traceability "$s5_control_tmp/dirty-missing-canonical-raw.md" "$s5_control_clean" dirty-fail
awk '
  /^Every native summary citation below/ {in_summary=1}
  in_summary && !done && index($0,"ratio unit = multiplier (x)") > 0 {
    sub(/ratio unit = multiplier \(x\)/, "ratio unit = multiplier (y)"); done=1
  }
  {print}
' "$doc" >"$s5_control_tmp/dirty-summary-multiplier.md"
s5_control_check missing-summary-multiplier-wording s5_check_traceability "$s5_control_tmp/dirty-summary-multiplier.md" "$s5_control_clean" dirty-fail
rm -rf -- "$s5_control_tmp"
if [ "$s5_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-s5: client fast-path section detector controls failed\n' >&2
  fail=1
fi

# --- Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1) ---
s2_heading='## Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)'
s2_prev_heading='## Client scaling and cluster anchors (LeanIn v0.26.1)'
s2_hist_heading='## Historical benchmark naming'
s2_repro_heading='## Reproducing'
s2_intro_pointer='A final workstation development-loop verification at LeanIn `v0.26.1` with sc_tls `v0.8.0`, covering the measured code state, host and cgroup construction, exact commands, incomplete shared-scaling rows under issue `#217`, H1 old-shape and callgrind rows, H2 callgrind and stage attribution, paired client fast-path and client scaling rows, and limitations, is recorded under **Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)**; earlier final sections are preserved as history.'
s2_c3_sentence='A paired client fast-path implementation and measurement run at LeanIn `v0.26.1`, covering HTTP/2 buffered and lane fast paths, HTTP/1.1 pool and request dispatch fast paths, and HTTP/2 stream-pull fast paths beside native timing and canonical interpreted rows with preserved contracts and fallback controls, is recorded under **Client fast-path implementation and paired measurements (LeanIn v0.26.1)**; raw paired outputs stay untracked under `bench/results/client-fastpath-ab/` and measured values are recorded, never asserted.'
s2_c3_marker='A paired client fast-path implementation and measurement run at LeanIn'

s2_oldshape_header='| arm | workload | connections | requests | elapsed_ms | req_s | req_s unit and construction |'
s2_shared_header='| Arm | req/s | p50 | p99 | completed | server_cpu_s | client_cpu_s | load before -> after | Unit and construction |'
s2_h1cg_header='| arm | side | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | Ir/req unit and construction | alloc Ir/req unit and construction |'
s2_h2cg_header='| Arm | timestamp | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | http (share) | runtime (share) | alloc (share) | system (share) | other (share) | Ir/req unit and construction | alloc Ir/req unit and construction |'
s2_stage_header='| Mode | spawns / channel / outcome-awaits (mean) | route-span p50 (us) | response-encode-write-complete p50 (us) | read-decode p50 (us) | decode-stream-open p50 (ns) | stream-open-handler-start p50 (us) | handler-start-handler-done p50 (us) | handler-done-response-encode p50 (ns) | connection-setup p50 (us) | client p50 (us) | client p99 (us) | Unit and construction |'
s2_canonical_header='| Arm | protocol | workload | maxConnections | m | concurrency | handshake | req/s base | req/s optimized | req/s ratio (optimized/base; ratio unit = multiplier (x)) | Unit and construction |'
s2_timing_header='| Round | req/s base | req/s optimized | req/s ratio (optimized/base; ratio unit = multiplier (x)) | p50 ns base | p50 ns optimized | p50 ns ratio (optimized/base; ratio unit = multiplier (x)) | p99 ns base | p99 ns optimized | p99 ns ratio (optimized/base; ratio unit = multiplier (x)) | Unit and construction |'
s2_scaling_header='| Arm | Protocol | req_s | p50_us | p99_us | completed | failed | busy | client_cpu_s | server_cpu_s | wall_s | pinning | Unit and construction |'

s2_oldshape_unit='req/s = requests * 1000 / elapsed_ms'
s2_cg_ir_unit='Ir/request = Ir total / 200'
s2_cg_alloc_unit='alloc Ir/request = alloc Ir / 200'
s2_shared_unit='req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after'
s2_stage_unit='400 requests, 1 pass, sample-rate 1; latency p50 as printed (us/ns); crossing mean values per request; client p50/p99 = bench-side observation; values recorded, never asserted'
s2_canonical_unit='req/s = requests per second; ratio = optimized/base (ratio unit = multiplier (x); 1.000 = parity); interpreted canonical pair; base archive vs optimized worktree'
s2_timing_unit='req/s = requests per second; p50/p99 = printed ns; ratio = optimized/base (ratio unit = multiplier (x); 1.000 = parity); native alternating paired round'
s2_scaling_unit='p50_us = p50_ns / 1000; p99_us = p99_ns / 1000; req_s = cscale printed requests per second; client_cpu_s and server_cpu_s = CPU seconds; wall_s = measured wall window seconds; values recorded, never asserted'

s2_subheadings='### Measured code state, host, topology, and cgroup construction
### Exact commands and raw outputs
### Final shared scaling rows — incomplete under issue #217
### Final H1 old-shape and callgrind rows
### Final H2 callgrind and stage attribution
### Final client fast-path paired and scaling rows
### Limitations, reference-instance status, and cadence'

s2_section() {
  awk -v h="$s2_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
s2_flat_section() {
  s2_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
s2_cmd_flat() {
  s2_flat_section "$1" | sed 's/\\ / /g'
}
s2_count_exact() {
  grep -cxF -- "$2" "$1" || true
}
s2_load_text_rows() {
  s2_rows=()
  local line
  while IFS= read -r line; do
    [ -n "$line" ] && s2_rows+=("$line")
  done <<<"$1"
}
s2_parse_row() {
  local row="$1"
  row="${row#|}"
  row="${row%|}"
  s2_cells=()
  IFS='|' read -r -a s2_cells <<<"$row"
}
s2_extract_table_text() {
  printf '%s\n' "$1" | awk -v hdr="$2" -v want="${3:-1}" '
    $0 == hdr { n++; if (n == want) { on=1; next } }
    on && /^\|/ { print; next }
    on { exit }
  '
}
s2_is_separator_row() {
  local row="$1" want_cols="$2" inner i cell
  case "$row" in
  \|*\|) ;;
  *) return 1 ;;
  esac
  inner="${row#|}"
  inner="${inner%|}"
  s2_cells=()
  IFS='|' read -r -a s2_cells <<<"$inner"
  [ "${#s2_cells[@]}" -eq "$want_cols" ] || return 1
  for ((i = 0; i < want_cols; i++)); do
    cell="$(trim_cell "${s2_cells[$i]}")"
    [[ $cell =~ ^:?-+:?$ ]] || return 1
  done
  return 0
}

s2_fact_needles() {
  cat <<'S2_FACTS'
sec1-heading@@@### Measured code state, host, topology, and cgroup construction
code-state@@@Measured code state is `0537c9689093dd8d3f2acc62d62b2854545cb142` (production and bench code final)
leanin-pin@@@LeanIn `v0.26.1` at commit `9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`
sctls-pin@@@sc_tls `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2`
docs-after@@@documentation edits follow measurement and do not change the bench binaries or production sources
raw-untracked@@@raw outputs stay untracked under `bench/results/v2-final/`
host@@@Host `guanyin`, Linux `6.18.68` x86_64
nproc@@@host `nproc=32`/`nproc_all=32` and scope `nproc=4`
cpu@@@CPU `AMD Ryzen 9 7950X3D 16-Core Processor`
governor@@@CPU governor `performance`
online-cpus@@@32 online CPUs `0-31`
topology@@@1 socket/16 cores/2 threads per core/1 NUMA node
cpus-allowed@@@`cpus_allowed_list=0-31`
threads-env@@@`OMP_NUM_THREADS`/`LEAN_NUM_THREADS` are unset
scope-command@@@systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% --
memory-max@@@`memory.max=6442450944`
cpu-max@@@`cpu.max=400000 100000`
memory-swap@@@memory total 127907 MB, available 99863 MB at capture, swap 958/975 MB used
shared-limitation@@@shared host and swap limitation
lean-version@@@Lean 4.35.0 commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`
node-version@@@Node `v24.21.0`
python-version@@@Python `3.14.7`
h2load-version@@@h2load `nghttp2/1.70.0`
valgrind-version@@@valgrind `3.27.1`
taskset-version@@@taskset util-linux `2.42.4`
cargo-version@@@cargo `1.98.0`
rustc-version@@@rustc `1.98.1`
sec2-heading@@@### Exact commands and raw outputs
all-scope@@@All commands ran under the systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% -- scope.
gate-exit@@@The full standard gate exited 0.
contract-count@@@All 34 focused package, route, client, and HTTP/2 contract steps, run from the `AGENTS.md` check commands
focused-contract-commands@@@The focused package, route, client, and HTTP/2 contract commands are listed in `AGENTS.md` under Checks.
raw-shared@@@bench/results/v2-final/shared-scaling
raw-shared-rerun@@@bench/results/v2-final/shared-scaling-rerun
raw-oldshape@@@bench/results/v2-final/h1-old-shape
raw-h1cg@@@bench/results/v2-final/h1-callgrind
raw-h1cg-before@@@bench/results/v2-final/h1-callgrind-before
raw-h2cg@@@bench/results/v2-final/h2-callgrind
raw-stage@@@bench/results/v2-final/stage
raw-canonical@@@bench/results/v2-final/client-fastpath-canonical
raw-timing@@@bench/results/v2-final/client-fastpath-timing-h2-streaming
raw-cscaling@@@bench/results/v2-final/client-scaling
log-wrongcwd@@@One earlier before-tree callgrind attempt that ran from the wrong working directory was discarded and is not used.
sec3-heading@@@### Final shared scaling rows — incomplete under issue #217
issue217@@@scidonia/sc-http-lean#217
incomplete@@@The final shared-scaling run is incomplete under production finding #217
no-source@@@No source edits were made.
no-stability@@@no stability claim is made
no-clean@@@no clean-pass claim is made
no-medians@@@no complete 17-arm median table is presented
first-run-context@@@The first run's raw output is under `bench/results/v2-final/shared-scaling`.
rerun-context@@@The rerun's raw output is under `bench/results/v2-final/shared-scaling-rerun`.
first-fail@@@h1-single-queued-buffered-2 exited 139 after stdin EOF
first-port@@@(port 37743)
stress-timeout@@@The stress reproduction timed out in round 3: the server did not exit within 30s after stdin EOF.
rerun-fail@@@The rerun failed h1-single-queued-buffered-2 with h2load completed zero requests.
only-rerun@@@The bounded rerun was the only rerun and no further shared-scaling reruns were made.
raw-10-files@@@the first-run raw directory has 10 files: the 9 completed rows plus the failed arm's h1-single-queued-buffered-2-r1.txt
missing-arms1@@@h1-single-queued-buffered-2/4/8
missing-arms2@@@h1-single-pinned-streaming-1
missing-arms3@@@h2-carrier-group-pinned-streaming-inline-1/2/4/8
no-final-rows@@@have no final-tree rows
no-rounds23@@@no rounds 2/3 completed
spread@@@The h1-single-queued-buffered-1 spread (70921.80 vs 9935.00 req/s) is recorded as a host/instability caveat, not a stability claim.
sec4-heading@@@### Final H1 old-shape and callgrind rows
before-tree@@@b6baef65a4f5a303dd19420b19807642d16de4d3
before-leanin@@@LeanIn `v0.23.0` at commit `60324d8bd10a4fc0bfa0fd84263dd098b84b6a16`
before-sctls@@@sc_tls `v0.7.0` at commit `bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`
all-errors@@@All 27 rows record `errors=0` in the raw log.
rounding-note@@@The table prints `elapsed_ms` to one decimal place while `req_s` is computed from the unrounded elapsed time and printed to two decimal places, so recomputing from the displayed `elapsed_ms` agrees within that 0.1 ms display rounding.
cg-requests@@@requests=200
cg-path@@@path=/bench
cg-server-cpu@@@server_cpu=2
cg-client-cpu@@@client_cpu=3
cg-pinning@@@pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-valgrind@@@valgrind_version=valgrind-3.27.1
cg-instrumentation@@@callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-caveat@@@these are workstation development-loop baselines; values are recorded, never asserted
cg-profile-after-shared@@@bench/results/v2-final/h1-callgrind/callgrind.h1-single-pinned-buffered.out
cg-profile-after-compat@@@bench/results/v2-final/h1-callgrind/callgrind.h1-compat.out
cg-profile-before-shared@@@bench/results/v2-final/h1-callgrind-before/callgrind.h1-shared.out
cg-profile-before-compat@@@bench/results/v2-final/h1-callgrind-before/callgrind.h1-compat.out
cg-ts-before-shared@@@2026-12-20T08:03:07Z
cg-ts-before-compat@@@2026-12-20T08:03:14Z
cg-ts-after-shared@@@2026-12-20T07:58:48Z
cg-ts-after-compat@@@2026-12-20T07:58:53Z
legacy-alias@@@The before arm label h1-shared is the legacy accepted alias of h1-single-pinned-buffered.
delta-shared-ir@@@-7,090,395 Ir (-34.3%)
delta-shared-irreq@@@-35,452.0 Ir/req (-34.3%)
delta-shared-calls@@@-40,750 alloc calls (-26.5%)
delta-shared-alloc-ir@@@-649,606 alloc Ir (-25.9%, -3,248.0 Ir/req)
delta-compat-ir@@@-12,312,621 Ir (-37.9%)
delta-compat-irreq@@@-61,563.1 Ir/req (-37.9%)
delta-compat-calls@@@-98,857 alloc calls (-32.6%)
delta-compat-alloc-ir@@@-1,562,070 alloc Ir (-33.1%, -7,810.3 Ir/req)
delta-formula@@@Deltas are computed as (after - before) / before * 100%
h1-limits-single@@@single loopback connection
h1-limits-200@@@200 sequential requests
h1-limits-pair@@@one before/after pair
h1-limits-host@@@shared host
h1-limits-never@@@values are recorded, never asserted
h1-cadence@@@Re-measure when the H1 serving path, LeanIn pin, or bench-serving changes; no canonical claim is made.
sec5-heading@@@### Final H2 callgrind and stage attribution
h2cg-profile-inline@@@bench/results/v2-final/h2-callgrind/callgrind.h2-carrier-group-pinned-streaming-inline.out
h2cg-profile-dispatch@@@bench/results/v2-final/h2-callgrind/callgrind.h2-carrier-group-pinned-streaming-dispatch-inline.out
h2cg-ts-inline@@@2026-12-20T08:00:55Z
h2cg-ts-dispatch@@@2026-12-20T08:01:04Z
stage-files@@@bench/results/v2-final/stage/h2-carrier-group-pinned-streaming-dispatch-inline-pass1.dump
stage-construction@@@400 requests, 1 pass, sample-rate 1
no-h2-before-tree@@@no same-session before tree is recorded for H2
h2-historical-preserved@@@the historical H2R and H2C paired sections are preserved
h2-workstation@@@workstation development-loop rows with reference-instance pending
sec6-heading@@@### Final client fast-path paired and scaling rows
canonical-base@@@base revision 6d93a02c90156a0100655c9163800c4175270f0a
canonical-optimized@@@optimized revision 0537c9689093dd8d3f2acc62d62b2854545cb142
canonical-exec@@@execution=interpreted
canonical-meta-keys@@@34 cfab-meta keys
canonical-pair-rows@@@405 cfab-pair rows = 81 variants x 5 metrics (req_s, p50_ns, p99_ns, client_cpu_s, server_cpu_s)
canonical-pinning@@@pinning=server=24;client=25-28
canonical-load@@@load 5.25 -> 3.59
canonical-binary@@@binary sha256 2f5cf92869b085a339fa27f8d4136284e4642e2bb289e906cf06389b17128eca on both trees
canonical-range@@@req_s ratio_opt_over_base range 0.8740-1.6239
canonical-unit-fact@@@ratio = optimized/base (ratio unit = multiplier (x); 1.000 = parity)
timing-exec@@@execution=native
timing-pair-rows@@@39 cfab-pair rows = 13 metrics x 3 alternating rounds
timing-prov-base@@@native_provenance_base=53e080ff2892da3a1b73507d00350199c827be5c3f483faf82b47fa8333b61f6
timing-prov-opt@@@native_provenance_optimized=a7f4b86be6e4b4eb5bce683179fc001f41c7cda0f9f674e083fcf203be9526de
timing-bin-base@@@binary_sha256_base=66b8278237db8cb618f50f4fa10f018c45a46e9241e90998028f91313bd12b4b
timing-bin-opt@@@binary_sha256_optimized=d20ace9aae6499b6196c374ed8fe49b0d153d676fabf0a8c5d71ac622b701106
timing-load@@@load 3.72 -> 5.12
timing-stage1@@@Round 1 records h2_open_p50_ns 90562 -> 106664 (ratio 1.1778, ratio unit = multiplier (x)) and h2_pull_p50_ns 504899 -> 361479 (ratio 0.7159, ratio unit = multiplier (x)).
cscale-rows@@@19 cscale rows
cscale-arms@@@13 declared arms
cscale-timestamp@@@timestamp=2026-12-20T08:12:13Z
cscale-host@@@host=guanyin
cscale-kernel@@@kernel=6.18.68
cscale-nproc@@@nproc=4 and nproc_all=32
cscale-model@@@CPU `AMD Ryzen 9 7950X3D 16-Core Processor`
cscale-governor@@@cpu_governor=performance
cscale-quota@@@cpu_quota=400000/100000
cscale-pinning@@@pinning=none
cscale-node@@@node_version=v24.21.0
cscale-hyper@@@hyper 1.13.1 and tokio 1.54.2
cscale-githead@@@git_head=0537c9689093dd8d3f2acc62d62b2854545cb142
cscale-leanin@@@leanin_pin=v0.26.1
cscale-sctls@@@sc_tls_pin=v0.8.0
cscale-load@@@load 4.65 -> 3.97
cscale-duplex@@@duplex_211=stable-lean-arms:lean-standalone,lean-client-n1,lean-client-n2,lean-originpool;refused:lean-client-n4,lean-client-n8;node-hyper-anchors-unaffected
cscale-arms-note@@@The declared hyper arms are hyper-h1-multi-t4 and hyper-h2-multi-t4.
cscale-row-status@@@All 19 rows have failed=0, busy=0, and pinning=none.
sec7-heading@@@### Limitations, reference-instance status, and cadence
reference-pending@@@The status is reference-instance-pending: no reference-instance rows are recorded or claimed, and no worker was leased, created, stopped, or deleted.
canonical-pending@@@canonical rows remain pending outside this verification
workstation-scope@@@all new rows are workstation development-loop rows under the shared host, swap, and load and the 6G/400% scope quota
limitation-211@@@The #211 production duplex receive-cancellation race is unchanged, with stable-arm exemptions, no masking, and no retry-as-pass.
limitation-214@@@The #214 dynlib flag drift is left for #216 unless the final gate fails.
no-new-changes@@@no new feature, bench, or pin changes are included
no-full-matrix@@@the full default client matrix was not run
values-recorded@@@measured values are recorded, never asserted in bench drivers
cadence-triggers@@@Re-measure when the H1 or H2 serving paths, the client facade, Pool, Exchange, or Http, the LeanIn pin or runtime, the bench/anchor/harness/peer scripts or construction, or the host, topology, or quota changes; a later reference-instance run replaces workstation rows only when recorded canonical rows exist.
S2_FACTS
}

s2_command_needles() {
  cat <<'S2_COMMANDS'
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
bench/scripts/run-shared-scaling.sh --rounds 3 --warmup-seconds 2 --measure-seconds 5 --clients 4 --h2-streams 8 --out bench/results/v2-final/shared-scaling
bench/scripts/run-shared-scaling.sh --rounds 3 --warmup-seconds 2 --measure-seconds 5 --clients 4 --h2-streams 8 --out bench/results/v2-final/shared-scaling-rerun
bench/scripts/run-h1-old-shape.sh --out bench/results/v2-final/h1-old-shape
TREE_BEFORE="$(mktemp -d)"
REPO="$PWD"
git archive b6baef65a4f5a303dd19420b19807642d16de4d3 | tar -x -C "$TREE_BEFORE"
mkdir -p "$TREE_BEFORE/bench/.lake/packages"
cp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls "$TREE_BEFORE/bench/.lake/packages/"
git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16
git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat')
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared --out "$REPO/bench/results/v2-final/h1-callgrind-before")
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat --out "$REPO/bench/results/v2-final/h1-callgrind-before")
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered --out bench/results/v2-final/h1-callgrind
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat --out bench/results/v2-final/h1-callgrind
nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh --arm h2-carrier-group-pinned-streaming-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3 --out bench/results/v2-final/h2-callgrind
nix develop "path:$PWD" -c bash bench/scripts/run-h2-callgrind.sh --arm h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --requests 200 --path /bench --server-cpu 2 --client-cpu 3 --out bench/results/v2-final/h2-callgrind
nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh --mode h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --requests 400 --passes 1 --sample-rate 1 --out bench/results/v2-final/stage
nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh --mode h2-carrier-group-pinned-streaming-inline --workers 1 --requests 400 --passes 1 --sample-rate 1 --out bench/results/v2-final/stage
nix develop "path:$PWD" -c bash bench/scripts/run-stage-decomposition.sh --mode h2-carrier-group-pinned-streaming --workers 1 --requests 400 --passes 1 --sample-rate 1 --out bench/results/v2-final/stage
nix develop "path:$PWD" -c bash bench/scripts/run-client-fastpath-ab.sh canonical --arms lean-standalone,lean-client-n1,lean-client-n4,lean-originpool,std-standalone --workloads bodyless,small,upload,streaming,subscription,handshake --rounds 1 --warmup-seconds 0.2 --measure-seconds 0.8 --server-cpus 24 --client-cpus 25-28 --out bench/results/v2-final/client-fastpath-canonical
nix develop "path:$PWD" -c bash bench/scripts/run-client-fastpath-ab.sh timing --arm lean-standalone --protocol h2 --workload streaming --rounds 3 --warmup-seconds 1 --measure-seconds 2 --concurrency 1 --max-connections default --m 8 --server-cpus 24 --client-cpus 25-28 --out bench/results/v2-final/client-fastpath-timing-h2-streaming
nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --arms lean-client-n1,lean-client-n2,lean-client-n4,lean-client-n8,lean-standalone,lean-originpool,std-standalone,node-h1,node-h2,hyper-h1-single,hyper-h1-multi-t4,hyper-h2-single,hyper-h2-multi-t4 --protocols h1,h2 --workloads bodyless --concurrency 8 --warmup-seconds 0.2 --measure-seconds 0.8 --rounds 1 --out bench/results/v2-final/client-scaling
S2_COMMANDS
}

s2_oldshape_meta_lines() {
  cat <<'S2_META'
oldshape-meta timestamp=2026-12-20T07:56:15Z
oldshape-meta uname=Linux 6.18.68
oldshape-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
oldshape-meta node_version=v24.21.0
oldshape-meta nproc=4
oldshape-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
oldshape-meta governor=performance
oldshape-meta server_cpu=2
oldshape-meta client_cpu=3
oldshape-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
oldshape-meta duration_ms=5000
oldshape-meta arms=h1-single-pinned-buffered,h1-compat,node-h1
oldshape-meta workloads=d1,p16,churn
oldshape-meta connections=1,8,32
oldshape-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
S2_META
}

s2_oldshape_rows() {
  cat <<'S2_ROWS'
h1-single-pinned-buffered|d1|1|180495|5000.4|36095.92
h1-single-pinned-buffered|d1|8|428996|5002.9|85749.46
h1-single-pinned-buffered|d1|32|442732|5005.1|88455.96
h1-single-pinned-buffered|p16|1|359572|5001.4|71894.49
h1-single-pinned-buffered|p16|8|597230|5003.5|119363.31
h1-single-pinned-buffered|p16|32|640783|5011.5|127861.68
h1-single-pinned-buffered|churn|1|50390|5000.1|10077.74
h1-single-pinned-buffered|churn|8|84528|5000.5|16904.04
h1-single-pinned-buffered|churn|32|89708|5001.1|17937.59
h1-compat|d1|1|138986|5000.6|27793.98
h1-compat|d1|8|151797|5001.5|30350.26
h1-compat|d1|32|240017|5005.8|47948.21
h1-compat|p16|1|203853|5004.0|40738.09
h1-compat|p16|8|318921|5007.0|63694.52
h1-compat|p16|32|366274|5013.0|73064.45
h1-compat|churn|1|485|5010.0|96.81
h1-compat|churn|8|3760|5004.1|751.38
h1-compat|churn|32|12576|5013.0|2508.69
node-h1|d1|1|246067|5000.0|49213.19
node-h1|d1|8|427615|5000.5|85514.47
node-h1|d1|32|454341|5005.1|90776.06
node-h1|p16|1|564768|5000.5|112941.24
node-h1|p16|8|566244|5003.9|113160.82
node-h1|p16|32|549893|5011.2|109732.44
node-h1|churn|1|48344|5000.2|9668.45
node-h1|churn|8|46879|5000.6|9374.76
node-h1|churn|32|75720|5001.0|15141.09
S2_ROWS
}

s2_shared_first_rows() {
  cat <<'S2_ROWS'
h1-carrier-group-queued-buffered-1|98860.20|38us|71us|494301|5.680|4.685|8.17->7.91
h1-carrier-group-queued-buffered-2|131960.00|27us|52us|659800|11.890|5.325|7.91->7.83
h1-carrier-group-queued-buffered-4|143902.00|26us|41us|719510|15.160|5.310|7.83->7.69
h1-carrier-group-queued-buffered-8|129320.80|29us|47us|646604|18.550|5.231|7.69->7.31
h1-carrier-group-pinned-buffered-1|27064.80|146us|162us|135324|6.500|1.238|7.31->6.95
h1-carrier-group-pinned-buffered-2|28121.00|139us|187us|140605|12.250|1.557|6.95->6.80
h1-carrier-group-pinned-buffered-4|32215.20|113us|269us|161076|21.740|1.926|6.80->6.97
h1-carrier-group-pinned-buffered-8|8220.80|332us|793us|41104|27.430|0.609|7.14->7.05
h1-single-queued-buffered-1|70921.80|39us|87us|354609|8.040|3.233|7.05->6.80
S2_ROWS
}

s2_shared_rerun_rows() {
  cat <<'S2_ROWS'
h1-carrier-group-queued-buffered-1|104611.40|37us|51us|523057|5.700|4.670|4.07->3.98
h1-carrier-group-queued-buffered-2|148982.60|26us|32us|744913|12.110|5.404|3.98->4.31
h1-carrier-group-queued-buffered-4|132769.80|29us|42us|663849|10.690|5.229|4.31->4.48
h1-carrier-group-queued-buffered-8|143224.40|27us|40us|716122|15.150|5.341|4.48->4.60
h1-carrier-group-pinned-buffered-1|26792.20|148us|161us|133961|6.500|1.200|4.60->4.44
h1-carrier-group-pinned-buffered-2|28036.60|141us|179us|140183|12.140|1.616|4.44->4.40
h1-carrier-group-pinned-buffered-4|27565.80|116us|316us|137829|21.700|1.611|4.40->4.89
h1-carrier-group-pinned-buffered-8|10008.20|329us|592us|50041|26.410|0.760|4.89->5.30
h1-single-queued-buffered-1|9935.00|79us|239us|49675|3.220|1.162|5.30->6.23
S2_ROWS
}

s2_h1cg_rows() {
  cat <<'S2_ROWS'
h1-shared|before|20685351|103426.8|153752|2508858|12544.3
h1-single-pinned-buffered|after|13594956|67974.8|113002|1859252|9296.3
h1-compat|before|32455075|162275.4|303638|4720004|23600.0
h1-compat|after|20142454|100712.3|204781|3157934|15789.7
S2_ROWS
}

s2_h2cg_rows() {
  cat <<'S2_ROWS'
h2-carrier-group-pinned-streaming-inline|2026-12-20T08:00:55Z|65532519|327662.6|710935|11841433|59207.2|14053386 (21.4%)|32480294 (49.6%)|11841433 (18.1%)|3243335 (4.9%)|3914071 (6.0%)
h2-carrier-group-pinned-streaming-dispatch-inline|2026-12-20T08:01:04Z|65765458|328827.3|713523|11881384|59406.9|14049657 (21.4%)|32595671 (49.6%)|11881384 (18.1%)|3284986 (5.0%)|3953760 (6.0%)
S2_ROWS
}

s2_stage_rows() {
  cat <<'S2_ROWS'
h2-carrier-group-pinned-streaming-dispatch-inline|0.00 / 0.00 / 1.00|64.002|49.605|7.654|811|1.763|2.264|982|102.736|77.000|158.000
h2-carrier-group-pinned-streaming-inline|0.00 / 0.00 / 1.00|59.924|46.018|7.485|792|1.774|2.274|982|81.114|73.000|143.000
h2-carrier-group-pinned-streaming|4.00 / 6.00 / 1.00|72.929|51.659|8.656|2.706|6.402|501|1.583|128.374|134.000|304.000
S2_ROWS
}

s2_canonical_rows() {
  cat <<'S2_ROWS'
lean-client-n1|h1|bodyless|default|1|8|none|881.250|1022.500|1.1603
lean-client-n1|h1|bodyless|1|1|8|none|878.750|1001.250|1.1394
lean-client-n1|h2|bodyless|default|8|8|none|605.000|630.000|1.0413
lean-client-n1|h2|bodyless|default|8|64|none|461.250|427.500|0.9268
lean-client-n4|h1|bodyless|default|1|8|none|2280.000|3236.250|1.4194
lean-client-n4|h2|bodyless|default|8|8|none|1286.250|1573.750|1.2235
lean-standalone|h1|bodyless|default|1|8|none|918.750|1005.000|1.0939
S2_ROWS
}

s2_timing_rows() {
  cat <<'S2_ROWS'
1|1644.000|2081.500|1.2661|600994|472710|0.7865|662582|559245|0.8440
2|1580.500|2051.000|1.2977|608689|473351|0.7777|905224|673984|0.7445
3|1564.000|2087.000|1.3344|604231|469915|0.7777|1749632|541602|0.3096
S2_ROWS
}

s2_scaling_rows() {
  cat <<'S2_ROWS'
lean-client-n1|h1|9726.250|818.238|969.817|7781|0|0|0.750|0.050|0.801|none
lean-client-n1|h2|6518.750|1205.395|2134.875|5215|0|0|0.780|0.070|0.801|none
lean-client-n2|h1|16421.250|482.078|578.181|13137|0|0|1.500|0.110|0.801|none
lean-client-n2|h2|12750.000|615.893|999.654|10200|0|0|1.560|0.120|0.801|none
lean-client-n4|h1|27167.500|289.942|534.327|21734|0|0|2.880|0.210|0.801|none
lean-client-n4|h2|19313.750|409.159|752.242|15451|0|0|2.880|0.180|0.801|none
lean-client-n8|h1|19922.500|228.115|403.318|15938|0|0|2.910|0.220|0.801|none
lean-client-n8|h2|12780.000|381.336|823.158|10224|0|0|2.940|0.160|0.801|none
lean-standalone|h1|9940.000|800.013|921.104|7952|0|0|0.760|0.050|0.801|none
lean-standalone|h2|6600.000|1205.987|2053.941|5280|0|0|0.790|0.060|0.801|none
lean-originpool|h1|9710.000|815.643|985.748|7768|0|0|0.760|0.050|0.801|none
lean-originpool|h2|6606.250|1200.296|2068.079|5285|0|0|0.790|0.060|0.801|none
std-standalone|h1|8111.250|121.442|32405.582|6489|0|0|1.370|0.050|0.801|none
node-h1|h1|25522.500|292.858|530.510|20418|0|0|0.970|0.150|1.000|none
node-h2|h2|68857.500|101.233|223.887|55086|0|0|1.510|0.430|1.000|none
hyper-h1-single|h1|62876.250|122.583|170.174|50301|0|0|0.440|0.390|1.000|none
hyper-h1-multi-t4|h1|158717.500|43.342|136.600|126974|0|0|1.440|1.100|1.001|none
hyper-h2-single|h2|165463.750|47.390|82.998|132371|0|0|0.800|1.390|1.001|none
hyper-h2-multi-t4|h2|168057.500|31.560|72.568|134446|0|0|2.160|1.780|1.029|none
S2_ROWS
}
s2_check_headings() {
  local path="$1" bad=0 count prev_line new_line hist_line repro_line intro marker_count section
  local prev_sub=0 sub sub_count sub_line
  count="$(s2_count_exact "$path" "$s2_heading")"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-s2: final v0.26.0 verification heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    bad=1
  fi
  prev_line="$(awk -v h="$s2_prev_heading" '$0 == h {print NR; exit}' "$path")"
  new_line="$(awk -v h="$s2_heading" '$0 == h {print NR; exit}' "$path")"
  hist_line="$(awk -v h="$s2_hist_heading" '$0 == h {print NR; exit}' "$path")"
  repro_line="$(awk -v h="$s2_repro_heading" '$0 == h {print NR; exit}' "$path")"
  if [ -z "$prev_line" ] || [ -z "$new_line" ] || [ -z "$hist_line" ] || [ -z "$repro_line" ]; then
    printf 'FAIL headings-s2: required headings missing for line order (Client scaling, final verification, Historical benchmark naming, Reproducing)\n' >&2
    bad=1
  elif ! { [ "$prev_line" -lt "$new_line" ] && [ "$new_line" -lt "$hist_line" ] && [ "$hist_line" -lt "$repro_line" ]; }; then
    printf 'FAIL headings-s2: heading line order invalid (Client scaling %s, final verification %s, Historical benchmark naming %s, Reproducing %s)\n' \
      "$prev_line" "$new_line" "$hist_line" "$repro_line" >&2
    bad=1
  fi
  section="$(s2_section "$path")"
  if [ -z "$section" ]; then
    printf 'FAIL headings-s2: final v0.26.0 verification section is empty or missing\n' >&2
    bad=1
  else
    while IFS= read -r sub; do
      [ -z "$sub" ] && continue
      sub_count="$(printf '%s\n' "$section" | grep -cxF -- "$sub" || true)"
      if [ "${sub_count:-0}" -ne 1 ]; then
        printf 'FAIL headings-s2: subsection heading %s appears %s times in section, expected exactly 1\n' "$sub" "${sub_count:-0}" >&2
        bad=1
      fi
      sub_line="$(printf '%s\n' "$section" | awk -v h="$sub" '$0 == h {print NR; exit}')"
      if [ -n "$sub_line" ]; then
        if [ "$sub_line" -le "$prev_sub" ]; then
          printf 'FAIL headings-s2: subsection heading %s out of recorded order\n' "$sub" >&2
          bad=1
        fi
        prev_sub="$sub_line"
      fi
    done <<<"$s2_subheadings"
  fi
  intro="$(awk '/^## /{exit} {print}' "$path" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  if ! printf '%s' "$intro" | grep -qF -- "$s2_intro_pointer"; then
    printf 'FAIL headings-s2: new intro pointer sentence missing or altered\n' >&2
    bad=1
  fi
  if ! printf '%s' "$intro" | grep -qF -- "$s2_c3_sentence"; then
    printf 'FAIL headings-s2: existing C3 client fast-path intro sentence missing or altered\n' >&2
    bad=1
  fi
  marker_count="$(grep -cF -- "$s2_c3_marker" "$path" || true)"
  if [ "${marker_count:-0}" -ne 1 ]; then
    printf 'FAIL headings-s2: C3 marker sentence appears on %s lines, expected exactly 1\n' "${marker_count:-0}" >&2
    bad=1
  fi
  return "$bad"
}

s2_check_facts() {
  local path="$1" flat bad=0 line label needle
  flat="$(s2_flat_section "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-s2: final v0.26.0 verification section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL facts-s2: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<<"$(s2_fact_needles)"
  return "$bad"
}

s2_check_commands() {
  local path="$1" flat bad=0 needle
  flat="$(s2_cmd_flat "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL commands-s2: final v0.26.0 verification section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r needle; do
    [ -z "$needle" ] && continue
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL commands-s2: missing recorded command or path: %s\n' "$needle" >&2
      bad=1
    fi
  done <<<"$(s2_command_needles)"
  return "$bad"
}

s2_validate_shared_tables() {
  local section="$1" bad=0 hcount idx
  hcount="$(printf '%s\n' "$section" | grep -cxF -- "$s2_shared_header" || true)"
  if [ "${hcount:-0}" -ne 2 ]; then
    printf 'FAIL tables-s2: shared-scaling table header appears %s times, expected 2\n' "${hcount:-0}" >&2
    return 1
  fi
  local table expected_rows expected_text
  local -a row_lines=() exp_lines=()
  local i j data_count unit_cell row arm_cell cell
  for idx in 1 2; do
    table="$(s2_extract_table_text "$section" "$s2_shared_header" "$idx")"
    s2_load_text_rows "$table"
    row_lines=("${s2_rows[@]}")
    if [ "${#row_lines[@]}" -lt 2 ]; then
      printf 'FAIL tables-s2: shared-scaling table %d body missing after header\n' "$idx" >&2
      bad=1
      continue
    fi
    if ! s2_is_separator_row "${row_lines[0]}" 9; then
      printf 'FAIL tables-s2: shared-scaling table %d has malformed separator row\n' "$idx" >&2
      bad=1
    fi
    data_count=$((${#row_lines[@]} - 1))
    if [ "$data_count" -ne 9 ]; then
      printf 'FAIL tables-s2: shared-scaling table %d has %d data rows, expected 9\n' "$idx" "$data_count" >&2
      bad=1
    fi
    if [ "$idx" -eq 1 ]; then
      expected_text="$(s2_shared_first_rows)"
    else
      expected_text="$(s2_shared_rerun_rows)"
    fi
    s2_load_text_rows "$expected_text"
    exp_lines=("${s2_rows[@]}")
    for ((i = 0; i < data_count; i++)); do
      s2_parse_row "${row_lines[$((i + 1))]}"
      if [ "${#s2_cells[@]}" -ne 9 ]; then
        printf 'FAIL tables-s2: shared-scaling table %d row %d has %d cells, expected 9\n' "$idx" "$((i + 1))" "${#s2_cells[@]}" >&2
        bad=1
        continue
      fi
      if [ "$i" -ge "${#exp_lines[@]}" ]; then
        printf 'FAIL tables-s2: shared-scaling table %d has extra row %d\n' "$idx" "$((i + 1))" >&2
        bad=1
        continue
      fi
      IFS='|' read -r -a exp_fields <<<"${exp_lines[$i]}"
      arm_cell="$(trim_cell "${s2_cells[0]}")"
      arm_cell="$(printf '%s' "$arm_cell" | tr -d '`')"
      if [ "$arm_cell" != "${exp_fields[0]}" ]; then
        printf 'FAIL tables-s2: shared-scaling table %d row %d arm %s, expected %s\n' "$idx" "$((i + 1))" "$arm_cell" "${exp_fields[0]}" >&2
        bad=1
      fi
      for j in 1 2 3 4 5 6 7; do
        cell="$(trim_cell "${s2_cells[$j]}")"
        if [ "$cell" != "${exp_fields[$j]}" ]; then
          printf 'FAIL tables-s2: shared-scaling table %d row %d cell %d is %s, expected %s\n' "$idx" "$((i + 1))" "$((j + 1))" "$cell" "${exp_fields[$j]}" >&2
          bad=1
        fi
      done
      unit_cell="$(trim_cell "${s2_cells[8]}")"
      if [ "$unit_cell" != "$s2_shared_unit" ]; then
        printf 'FAIL tables-s2: shared-scaling table %d row %d unit/construction cell differs from recorded text\n' "$idx" "$((i + 1))" >&2
        bad=1
      fi
    done
  done
  return "$bad"
}

s2_validate_oldshape_meta() {
  local section="$1" actual expected bad=0 count
  actual="$(printf '%s\n' "$section" | grep '^oldshape-meta ' || true)"
  expected="$(s2_oldshape_meta_lines)"
  if [ "$actual" != "$expected" ]; then
    count="$(printf '%s\n' "$actual" | grep -c . || true)"
    printf 'FAIL tables-s2: oldshape-meta block differs from the 15 recorded lines (found %s lines)\n' "${count:-0}" >&2
    bad=1
  fi
  return "$bad"
}

s2_validate_oldshape_table() {
  local section="$1" bad=0 hcount table data_count i j cell arm_cell
  local -a row_lines=() exp_lines=() exp_fields=()
  local requests_val elapsed_val req_s_val
  hcount="$(printf '%s\n' "$section" | grep -cxF -- "$s2_oldshape_header" || true)"
  if [ "${hcount:-0}" -ne 1 ]; then
    printf 'FAIL tables-s2: H1 old-shape table header appears %s times, expected exactly 1\n' "${hcount:-0}" >&2
    return 1
  fi
  table="$(s2_extract_table_text "$section" "$s2_oldshape_header" 1)"
  s2_load_text_rows "$table"
  row_lines=("${s2_rows[@]}")
  if [ "${#row_lines[@]}" -lt 2 ]; then
    printf 'FAIL tables-s2: H1 old-shape table body missing after header\n' >&2
    return 1
  fi
  if ! s2_is_separator_row "${row_lines[0]}" 7; then
    printf 'FAIL tables-s2: H1 old-shape table has malformed separator row\n' >&2
    bad=1
  fi
  data_count=$((${#row_lines[@]} - 1))
  if [ "$data_count" -ne 27 ]; then
    printf 'FAIL tables-s2: H1 old-shape table has %d data rows, expected 27\n' "$data_count" >&2
    bad=1
  fi
  s2_load_text_rows "$(s2_oldshape_rows)"
  exp_lines=("${s2_rows[@]}")
  for ((i = 0; i < data_count; i++)); do
    s2_parse_row "${row_lines[$((i + 1))]}"
    if [ "${#s2_cells[@]}" -ne 7 ]; then
      printf 'FAIL tables-s2: H1 old-shape row %d has %d cells, expected 7\n' "$((i + 1))" "${#s2_cells[@]}" >&2
      bad=1
      continue
    fi
    if [ "$i" -ge "${#exp_lines[@]}" ]; then
      printf 'FAIL tables-s2: H1 old-shape has extra row %d\n' "$((i + 1))" >&2
      bad=1
      continue
    fi
    IFS='|' read -r -a exp_fields <<<"${exp_lines[$i]}"
    arm_cell="$(trim_cell "${s2_cells[0]}")"
    arm_cell="$(printf '%s' "$arm_cell" | tr -d '`')"
    if [ "$arm_cell" != "${exp_fields[0]}" ]; then
      printf 'FAIL tables-s2: H1 old-shape row %d arm %s, expected %s\n' "$((i + 1))" "$arm_cell" "${exp_fields[0]}" >&2
      bad=1
    fi
    for j in 1 2 3 4 5; do
      cell="$(trim_cell "${s2_cells[$j]}")"
      if [ "$cell" != "${exp_fields[$j]}" ]; then
        printf 'FAIL tables-s2: H1 old-shape row %d cell %d is %s, expected %s\n' "$((i + 1))" "$((j + 1))" "$cell" "${exp_fields[$j]}" >&2
        bad=1
      fi
    done
    cell="$(trim_cell "${s2_cells[6]}")"
    if [ "$cell" != "$s2_oldshape_unit" ]; then
      printf 'FAIL tables-s2: H1 old-shape row %d unit/construction cell is %s, expected %s\n' "$((i + 1))" "$cell" "$s2_oldshape_unit" >&2
      bad=1
    fi
    requests_val="$(trim_cell "${s2_cells[3]}")"
    elapsed_val="$(trim_cell "${s2_cells[4]}")"
    req_s_val="$(trim_cell "${s2_cells[5]}")"
    if [[ $requests_val =~ ^[0-9]+$ && $elapsed_val =~ ^[0-9]+(\.[0-9]+)?$ && $req_s_val =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
      if ! awk -v req_s="$req_s_val" -v requests="$requests_val" -v elapsed_ms="$elapsed_val" 'BEGIN { if (requests == 0 || elapsed_ms <= 0.05) exit 1; lo = requests * 1000 / (elapsed_ms + 0.05) - 0.0051; hi = requests * 1000 / (elapsed_ms - 0.05) + 0.0051; exit (req_s >= lo && req_s <= hi ? 0 : 1) }'; then
        printf 'FAIL tables-s2: H1 old-shape row %d req_s %s outside rounding-aware interval (requests=%s elapsed_ms=%s)\n' "$((i + 1))" "$req_s_val" "$requests_val" "$elapsed_val" >&2
        bad=1
      fi
    else
      printf 'FAIL tables-s2: H1 old-shape row %d ratio fields not numeric (requests=%s elapsed_ms=%s req_s=%s)\n' "$((i + 1))" "$requests_val" "$elapsed_val" "$req_s_val" >&2
      bad=1
    fi
  done
  return "$bad"
}

s2_validate_h1cg_summary() {
  local section="$1" bad=0 hcount table data_count i j cell arm side side_kind version
  local -a row_lines=() exp_lines=() exp_fields=()
  local num joined ir_total ir_req alloc_ir alloc_req ir_cell alloc_cell
  hcount="$(printf '%s\n' "$section" | grep -cxF -- "$s2_h1cg_header" || true)"
  if [ "${hcount:-0}" -ne 1 ]; then
    printf 'FAIL tables-s2: H1 callgrind summary header appears %s times, expected exactly 1\n' "${hcount:-0}" >&2
    return 1
  fi
  table="$(s2_extract_table_text "$section" "$s2_h1cg_header" 1)"
  s2_load_text_rows "$table"
  row_lines=("${s2_rows[@]}")
  if [ "${#row_lines[@]}" -lt 2 ]; then
    printf 'FAIL tables-s2: H1 callgrind summary table body missing after header\n' >&2
    return 1
  fi
  if ! s2_is_separator_row "${row_lines[0]}" 9; then
    printf 'FAIL tables-s2: H1 callgrind summary has malformed separator row\n' >&2
    bad=1
  fi
  data_count=$((${#row_lines[@]} - 1))
  if [ "$data_count" -ne 4 ]; then
    printf 'FAIL tables-s2: H1 callgrind summary has %d data rows, expected 4\n' "$data_count" >&2
    bad=1
  fi
  s2_load_text_rows "$(s2_h1cg_rows)"
  exp_lines=("${s2_rows[@]}")
  for ((i = 0; i < data_count; i++)); do
    s2_parse_row "${row_lines[$((i + 1))]}"
    if [ "${#s2_cells[@]}" -ne 9 ]; then
      printf 'FAIL tables-s2: H1 callgrind summary row %d has %d cells, expected 9\n' "$((i + 1))" "${#s2_cells[@]}" >&2
      bad=1
      continue
    fi
    if [ "$i" -ge "${#exp_lines[@]}" ]; then
      printf 'FAIL tables-s2: H1 callgrind summary has extra row %d\n' "$((i + 1))" >&2
      bad=1
      continue
    fi
    IFS='|' read -r -a exp_fields <<<"${exp_lines[$i]}"
    arm="$(trim_cell "${s2_cells[0]}")"
    arm="$(printf '%s' "$arm" | tr -d '`')"
    side="$(trim_cell "${s2_cells[1]}")"
    if [ "$arm" != "${exp_fields[0]}" ]; then
      printf 'FAIL tables-s2: H1 callgrind summary row %d arm %s, expected %s\n' "$((i + 1))" "$arm" "${exp_fields[0]}" >&2
      bad=1
    fi
    side_kind="${exp_fields[1]}"
    if [ "$side_kind" = "before" ]; then
      version='v0.23.0'
    else
      version='v0.26.1'
    fi
    case "$side" in
    *"$side_kind"*"$version"*) ;;
    *)
      printf 'FAIL tables-s2: H1 callgrind summary row %d side %s, expected %s %s\n' "$((i + 1))" "$side" "$side_kind" "$version" >&2
      bad=1
      ;;
    esac
    joined="$arm|$side_kind"
    for j in 2 3 4 5 6; do
      num="$(trim_cell "${s2_cells[$j]}")"
      num="${num//,/}"
      joined="$joined|$num"
    done
    if [ "$joined" != "${exp_lines[$i]//,/}" ]; then
      printf 'FAIL tables-s2: H1 callgrind summary row %d is %s, expected %s\n' "$((i + 1))" "$joined" "${exp_lines[$i]}" >&2
      bad=1
    fi
    ir_cell="$(trim_cell "${s2_cells[7]}")"
    alloc_cell="$(trim_cell "${s2_cells[8]}")"
    if [ "$ir_cell" != "$s2_cg_ir_unit" ]; then
      printf 'FAIL tables-s2: H1 callgrind summary row %d Ir/req unit cell is %s, expected %s\n' "$((i + 1))" "$ir_cell" "$s2_cg_ir_unit" >&2
      bad=1
    fi
    if [ "$alloc_cell" != "$s2_cg_alloc_unit" ]; then
      printf 'FAIL tables-s2: H1 callgrind summary row %d alloc Ir/req unit cell is %s, expected %s\n' "$((i + 1))" "$alloc_cell" "$s2_cg_alloc_unit" >&2
      bad=1
    fi
    ir_total="$(trim_cell "${s2_cells[2]}")"
    ir_total="${ir_total//,/}"
    ir_req="$(trim_cell "${s2_cells[3]}")"
    ir_req="${ir_req//,/}"
    alloc_ir="$(trim_cell "${s2_cells[5]}")"
    alloc_ir="${alloc_ir//,/}"
    alloc_req="$(trim_cell "${s2_cells[6]}")"
    alloc_req="${alloc_req//,/}"
    if [[ $ir_total =~ ^[0-9]+$ && $ir_req =~ ^[0-9]+(\.[0-9]+)?$ && $alloc_ir =~ ^[0-9]+$ && $alloc_req =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
      if ! awk -v ir_req="$ir_req" -v ir_total="$ir_total" 'BEGIN { diff = ir_req - ir_total / 200; if (diff < 0) diff = -diff; exit (ir_total > 0 && diff <= 0.051 ? 0 : 1) }'; then
        printf 'FAIL tables-s2: H1 callgrind summary row %d Ir/req %s violates abs(Ir/req - Ir total / 200) <= 0.051\n' "$((i + 1))" "$ir_req" >&2
        bad=1
      fi
      if ! awk -v alloc_req="$alloc_req" -v alloc_ir="$alloc_ir" 'BEGIN { diff = alloc_req - alloc_ir / 200; if (diff < 0) diff = -diff; exit (alloc_ir > 0 && diff <= 0.051 ? 0 : 1) }'; then
        printf 'FAIL tables-s2: H1 callgrind summary row %d alloc Ir/req %s violates abs(alloc Ir/req - alloc Ir / 200) <= 0.051\n' "$((i + 1))" "$alloc_req" >&2
        bad=1
      fi
    else
      printf 'FAIL tables-s2: H1 callgrind summary row %d ratio fields not numeric\n' "$((i + 1))" >&2
      bad=1
    fi
  done
  return "$bad"
}

s2_validate_h2cg_summary() {
  local section="$1" bad=0 hcount table data_count i j cell arm
  local -a row_lines=() exp_lines=() exp_fields=()
  local ir_total ir_req alloc_ir alloc_req ir_cell alloc_cell
  hcount="$(printf '%s\n' "$section" | grep -cxF -- "$s2_h2cg_header" || true)"
  if [ "${hcount:-0}" -ne 1 ]; then
    printf 'FAIL tables-s2: H2 callgrind summary header appears %s times, expected exactly 1\n' "${hcount:-0}" >&2
    return 1
  fi
  table="$(s2_extract_table_text "$section" "$s2_h2cg_header" 1)"
  s2_load_text_rows "$table"
  row_lines=("${s2_rows[@]}")
  if [ "${#row_lines[@]}" -lt 2 ]; then
    printf 'FAIL tables-s2: H2 callgrind summary table body missing after header\n' >&2
    return 1
  fi
  if ! s2_is_separator_row "${row_lines[0]}" 14; then
    printf 'FAIL tables-s2: H2 callgrind summary has malformed separator row\n' >&2
    bad=1
  fi
  data_count=$((${#row_lines[@]} - 1))
  if [ "$data_count" -ne 2 ]; then
    printf 'FAIL tables-s2: H2 callgrind summary has %d data rows, expected 2\n' "$data_count" >&2
    bad=1
  fi
  s2_load_text_rows "$(s2_h2cg_rows)"
  exp_lines=("${s2_rows[@]}")
  for ((i = 0; i < data_count; i++)); do
    s2_parse_row "${row_lines[$((i + 1))]}"
    if [ "${#s2_cells[@]}" -ne 14 ]; then
      printf 'FAIL tables-s2: H2 callgrind summary row %d has %d cells, expected 14\n' "$((i + 1))" "${#s2_cells[@]}" >&2
      bad=1
      continue
    fi
    if [ "$i" -ge "${#exp_lines[@]}" ]; then
      printf 'FAIL tables-s2: H2 callgrind summary has extra row %d\n' "$((i + 1))" >&2
      bad=1
      continue
    fi
    IFS='|' read -r -a exp_fields <<<"${exp_lines[$i]}"
    arm="$(trim_cell "${s2_cells[0]}")"
    arm="$(printf '%s' "$arm" | tr -d '`')"
    if [ "$arm" != "${exp_fields[0]}" ]; then
      printf 'FAIL tables-s2: H2 callgrind summary row %d arm %s, expected %s\n' "$((i + 1))" "$arm" "${exp_fields[0]}" >&2
      bad=1
    fi
    for j in 1 2 3 4 5 6 7 8 9 10 11; do
      cell="$(trim_cell "${s2_cells[$j]}")"
      cell="${cell//,/}"
      if [ "$cell" != "${exp_fields[$j]//,/}" ]; then
        printf 'FAIL tables-s2: H2 callgrind summary row %d cell %d is %s, expected %s\n' "$((i + 1))" "$((j + 1))" "$cell" "${exp_fields[$j]}" >&2
        bad=1
      fi
    done
    ir_cell="$(trim_cell "${s2_cells[12]}")"
    alloc_cell="$(trim_cell "${s2_cells[13]}")"
    if [ "$ir_cell" != "$s2_cg_ir_unit" ]; then
      printf 'FAIL tables-s2: H2 callgrind summary row %d Ir/req unit cell is %s, expected %s\n' "$((i + 1))" "$ir_cell" "$s2_cg_ir_unit" >&2
      bad=1
    fi
    if [ "$alloc_cell" != "$s2_cg_alloc_unit" ]; then
      printf 'FAIL tables-s2: H2 callgrind summary row %d alloc Ir/req unit cell is %s, expected %s\n' "$((i + 1))" "$alloc_cell" "$s2_cg_alloc_unit" >&2
      bad=1
    fi
    ir_total="$(trim_cell "${s2_cells[2]}")"
    ir_total="${ir_total//,/}"
    ir_req="$(trim_cell "${s2_cells[3]}")"
    ir_req="${ir_req//,/}"
    alloc_ir="$(trim_cell "${s2_cells[5]}")"
    alloc_ir="${alloc_ir//,/}"
    alloc_req="$(trim_cell "${s2_cells[6]}")"
    alloc_req="${alloc_req//,/}"
    if ! awk -v ir_req="$ir_req" -v ir_total="$ir_total" 'BEGIN { diff = ir_req - ir_total / 200; if (diff < 0) diff = -diff; exit (ir_total > 0 && diff <= 0.051 ? 0 : 1) }'; then
      printf 'FAIL tables-s2: H2 callgrind summary row %d Ir/req %s violates abs(Ir/req - Ir total / 200) <= 0.051\n' "$((i + 1))" "$ir_req" >&2
      bad=1
    fi
    if ! awk -v alloc_req="$alloc_req" -v alloc_ir="$alloc_ir" 'BEGIN { diff = alloc_req - alloc_ir / 200; if (diff < 0) diff = -diff; exit (alloc_ir > 0 && diff <= 0.051 ? 0 : 1) }'; then
      printf 'FAIL tables-s2: H2 callgrind summary row %d alloc Ir/req %s violates abs(alloc Ir/req - alloc Ir / 200) <= 0.051\n' "$((i + 1))" "$alloc_req" >&2
      bad=1
    fi
  done
  return "$bad"
}

s2_validate_stage_table() {
  local section="$1" bad=0 hcount table data_count i j cell mode
  local -a row_lines=() exp_lines=() exp_fields=()
  hcount="$(printf '%s\n' "$section" | grep -cxF -- "$s2_stage_header" || true)"
  if [ "${hcount:-0}" -ne 1 ]; then
    printf 'FAIL tables-s2: H2 stage attribution header appears %s times, expected exactly 1\n' "${hcount:-0}" >&2
    return 1
  fi
  table="$(s2_extract_table_text "$section" "$s2_stage_header" 1)"
  s2_load_text_rows "$table"
  row_lines=("${s2_rows[@]}")
  if [ "${#row_lines[@]}" -lt 2 ]; then
    printf 'FAIL tables-s2: H2 stage attribution table body missing after header\n' >&2
    return 1
  fi
  if ! s2_is_separator_row "${row_lines[0]}" 13; then
    printf 'FAIL tables-s2: H2 stage attribution table has malformed separator row\n' >&2
    bad=1
  fi
  data_count=$((${#row_lines[@]} - 1))
  if [ "$data_count" -ne 3 ]; then
    printf 'FAIL tables-s2: H2 stage attribution table has %d data rows, expected 3\n' "$data_count" >&2
    bad=1
  fi
  s2_load_text_rows "$(s2_stage_rows)"
  exp_lines=("${s2_rows[@]}")
  for ((i = 0; i < data_count; i++)); do
    s2_parse_row "${row_lines[$((i + 1))]}"
    if [ "${#s2_cells[@]}" -ne 13 ]; then
      printf 'FAIL tables-s2: H2 stage attribution row %d has %d cells, expected 13\n' "$((i + 1))" "${#s2_cells[@]}" >&2
      bad=1
      continue
    fi
    if [ "$i" -ge "${#exp_lines[@]}" ]; then
      printf 'FAIL tables-s2: H2 stage attribution has extra row %d\n' "$((i + 1))" >&2
      bad=1
      continue
    fi
    IFS='|' read -r -a exp_fields <<<"${exp_lines[$i]}"
    mode="$(trim_cell "${s2_cells[0]}")"
    mode="$(printf '%s' "$mode" | tr -d '`')"
    if [ "$mode" != "${exp_fields[0]}" ]; then
      printf 'FAIL tables-s2: H2 stage attribution row %d mode %s, expected %s\n' "$((i + 1))" "$mode" "${exp_fields[0]}" >&2
      bad=1
    fi
    for j in 1 2 3 4 5 6 7 8 9 10 11; do
      cell="$(trim_cell "${s2_cells[$j]}")"
      if [ "$cell" != "${exp_fields[$j]}" ]; then
        printf 'FAIL tables-s2: H2 stage attribution row %d cell %d is %s, expected %s\n' "$((i + 1))" "$((j + 1))" "$cell" "${exp_fields[$j]}" >&2
        bad=1
      fi
    done
    cell="$(trim_cell "${s2_cells[12]}")"
    if [ "$cell" != "$s2_stage_unit" ]; then
      printf 'FAIL tables-s2: H2 stage attribution row %d unit/construction cell differs from recorded text\n' "$((i + 1))" >&2
      bad=1
    fi
  done
  return "$bad"
}

s2_check_ratio_relation() {
  local label="$1" base="$2" optimized="$3" ratio="$4"
  if [[ $base =~ ^[0-9]+(\.[0-9]+)?$ && $optimized =~ ^[0-9]+(\.[0-9]+)?$ && $ratio =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
    if ! awk -v b="$base" -v o="$optimized" -v r="$ratio" 'BEGIN { if (b <= 0) exit 1; diff = r - o / b; if (diff < 0) diff = -diff; exit (diff <= 0.000051 ? 0 : 1) }'; then
      printf 'FAIL tables-s2: %s ratio %s violates abs(ratio - optimized/base) <= 0.000051\n' "$label" "$ratio" >&2
      return 1
    fi
  else
    printf 'FAIL tables-s2: %s ratio operands not numeric (base=%s optimized=%s ratio=%s)\n' "$label" "$base" "$optimized" "$ratio" >&2
    return 1
  fi
  return 0
}

s2_validate_canonical_table() {
  local section="$1" bad=0 hcount table data_count i j cell arm
  local -a row_lines=() exp_lines=() exp_fields=()
  hcount="$(printf '%s\n' "$section" | grep -cxF -- "$s2_canonical_header" || true)"
  if [ "${hcount:-0}" -ne 1 ]; then
    printf 'FAIL tables-s2: client fast-path canonical representative header appears %s times, expected exactly 1\n' "${hcount:-0}" >&2
    return 1
  fi
  table="$(s2_extract_table_text "$section" "$s2_canonical_header" 1)"
  s2_load_text_rows "$table"
  row_lines=("${s2_rows[@]}")
  if [ "${#row_lines[@]}" -lt 2 ]; then
    printf 'FAIL tables-s2: client fast-path canonical table body missing after header\n' >&2
    return 1
  fi
  if ! s2_is_separator_row "${row_lines[0]}" 11; then
    printf 'FAIL tables-s2: client fast-path canonical table has malformed separator row\n' >&2
    bad=1
  fi
  data_count=$((${#row_lines[@]} - 1))
  if [ "$data_count" -ne 7 ]; then
    printf 'FAIL tables-s2: client fast-path canonical table has %d data rows, expected 7\n' "$data_count" >&2
    bad=1
  fi
  s2_load_text_rows "$(s2_canonical_rows)"
  exp_lines=("${s2_rows[@]}")
  for ((i = 0; i < data_count; i++)); do
    s2_parse_row "${row_lines[$((i + 1))]}"
    if [ "${#s2_cells[@]}" -ne 11 ]; then
      printf 'FAIL tables-s2: client fast-path canonical row %d has %d cells, expected 11\n' "$((i + 1))" "${#s2_cells[@]}" >&2
      bad=1
      continue
    fi
    if [ "$i" -ge "${#exp_lines[@]}" ]; then
      printf 'FAIL tables-s2: client fast-path canonical has extra row %d\n' "$((i + 1))" >&2
      bad=1
      continue
    fi
    IFS='|' read -r -a exp_fields <<<"${exp_lines[$i]}"
    arm="$(trim_cell "${s2_cells[0]}")"
    arm="$(printf '%s' "$arm" | tr -d '`')"
    if [ "$arm" != "${exp_fields[0]}" ]; then
      printf 'FAIL tables-s2: client fast-path canonical row %d arm %s, expected %s\n' "$((i + 1))" "$arm" "${exp_fields[0]}" >&2
      bad=1
    fi
    for j in 1 2 3 4 5 6 7 8 9; do
      cell="$(trim_cell "${s2_cells[$j]}")"
      if [ "$cell" != "${exp_fields[$j]}" ]; then
        printf 'FAIL tables-s2: client fast-path canonical row %d cell %d is %s, expected %s\n' "$((i + 1))" "$((j + 1))" "$cell" "${exp_fields[$j]}" >&2
        bad=1
      fi
    done
    cell="$(trim_cell "${s2_cells[10]}")"
    if [ "$cell" != "$s2_canonical_unit" ]; then
      printf 'FAIL tables-s2: client fast-path canonical row %d unit/construction cell differs from recorded text\n' "$((i + 1))" >&2
      bad=1
    fi
    s2_check_ratio_relation "client fast-path canonical row $((i + 1))" \
      "$(trim_cell "${s2_cells[7]}")" "$(trim_cell "${s2_cells[8]}")" "$(trim_cell "${s2_cells[9]}")" || bad=1
  done
  return "$bad"
}

s2_validate_timing_table() {
  local section="$1" bad=0 hcount table data_count i j cell
  local -a row_lines=() exp_lines=() exp_fields=()
  hcount="$(printf '%s\n' "$section" | grep -cxF -- "$s2_timing_header" || true)"
  if [ "${hcount:-0}" -ne 1 ]; then
    printf 'FAIL tables-s2: client fast-path timing header appears %s times, expected exactly 1\n' "${hcount:-0}" >&2
    return 1
  fi
  table="$(s2_extract_table_text "$section" "$s2_timing_header" 1)"
  s2_load_text_rows "$table"
  row_lines=("${s2_rows[@]}")
  if [ "${#row_lines[@]}" -lt 2 ]; then
    printf 'FAIL tables-s2: client fast-path timing table body missing after header\n' >&2
    return 1
  fi
  if ! s2_is_separator_row "${row_lines[0]}" 11; then
    printf 'FAIL tables-s2: client fast-path timing table has malformed separator row\n' >&2
    bad=1
  fi
  data_count=$((${#row_lines[@]} - 1))
  if [ "$data_count" -ne 3 ]; then
    printf 'FAIL tables-s2: client fast-path timing table has %d data rows, expected 3\n' "$data_count" >&2
    bad=1
  fi
  s2_load_text_rows "$(s2_timing_rows)"
  exp_lines=("${s2_rows[@]}")
  for ((i = 0; i < data_count; i++)); do
    s2_parse_row "${row_lines[$((i + 1))]}"
    if [ "${#s2_cells[@]}" -ne 11 ]; then
      printf 'FAIL tables-s2: client fast-path timing row %d has %d cells, expected 11\n' "$((i + 1))" "${#s2_cells[@]}" >&2
      bad=1
      continue
    fi
    if [ "$i" -ge "${#exp_lines[@]}" ]; then
      printf 'FAIL tables-s2: client fast-path timing has extra row %d\n' "$((i + 1))" >&2
      bad=1
      continue
    fi
    IFS='|' read -r -a exp_fields <<<"${exp_lines[$i]}"
    for j in 0 1 2 3 4 5 6 7 8 9; do
      cell="$(trim_cell "${s2_cells[$j]}")"
      cell="$(printf '%s' "$cell" | tr -d '`')"
      if [ "$cell" != "${exp_fields[$j]}" ]; then
        printf 'FAIL tables-s2: client fast-path timing row %d cell %d is %s, expected %s\n' "$((i + 1))" "$((j + 1))" "$cell" "${exp_fields[$j]}" >&2
        bad=1
      fi
    done
    cell="$(trim_cell "${s2_cells[10]}")"
    if [ "$cell" != "$s2_timing_unit" ]; then
      printf 'FAIL tables-s2: client fast-path timing row %d unit/construction cell differs from recorded text\n' "$((i + 1))" >&2
      bad=1
    fi
    s2_check_ratio_relation "client fast-path timing row $((i + 1)) req/s" \
      "$(trim_cell "${s2_cells[1]}")" "$(trim_cell "${s2_cells[2]}")" "$(trim_cell "${s2_cells[3]}")" || bad=1
    s2_check_ratio_relation "client fast-path timing row $((i + 1)) p50" \
      "$(trim_cell "${s2_cells[4]}")" "$(trim_cell "${s2_cells[5]}")" "$(trim_cell "${s2_cells[6]}")" || bad=1
    s2_check_ratio_relation "client fast-path timing row $((i + 1)) p99" \
      "$(trim_cell "${s2_cells[7]}")" "$(trim_cell "${s2_cells[8]}")" "$(trim_cell "${s2_cells[9]}")" || bad=1
  done
  return "$bad"
}

s2_validate_scaling_table() {
  local section="$1" bad=0 hcount table data_count i j cell arm proto
  local -a row_lines=() exp_lines=() exp_fields=()
  hcount="$(printf '%s\n' "$section" | grep -cxF -- "$s2_scaling_header" || true)"
  if [ "${hcount:-0}" -ne 1 ]; then
    printf 'FAIL tables-s2: client scaling table header appears %s times, expected exactly 1\n' "${hcount:-0}" >&2
    return 1
  fi
  table="$(s2_extract_table_text "$section" "$s2_scaling_header" 1)"
  s2_load_text_rows "$table"
  row_lines=("${s2_rows[@]}")
  if [ "${#row_lines[@]}" -lt 2 ]; then
    printf 'FAIL tables-s2: client scaling table body missing after header\n' >&2
    return 1
  fi
  if ! s2_is_separator_row "${row_lines[0]}" 13; then
    printf 'FAIL tables-s2: client scaling table has malformed separator row\n' >&2
    bad=1
  fi
  data_count=$((${#row_lines[@]} - 1))
  if [ "$data_count" -ne 19 ]; then
    printf 'FAIL tables-s2: client scaling table has %d data rows, expected 19\n' "$data_count" >&2
    bad=1
  fi
  s2_load_text_rows "$(s2_scaling_rows)"
  exp_lines=("${s2_rows[@]}")
  for ((i = 0; i < data_count; i++)); do
    s2_parse_row "${row_lines[$((i + 1))]}"
    if [ "${#s2_cells[@]}" -ne 13 ]; then
      printf 'FAIL tables-s2: client scaling row %d has %d cells, expected 13\n' "$((i + 1))" "${#s2_cells[@]}" >&2
      bad=1
      continue
    fi
    if [ "$i" -ge "${#exp_lines[@]}" ]; then
      printf 'FAIL tables-s2: client scaling table has extra row %d\n' "$((i + 1))" >&2
      bad=1
      continue
    fi
    IFS='|' read -r -a exp_fields <<<"${exp_lines[$i]}"
    arm="$(trim_cell "${s2_cells[0]}")"
    arm="$(printf '%s' "$arm" | tr -d '`')"
    proto="$(trim_cell "${s2_cells[1]}")"
    proto="$(printf '%s' "$proto" | tr -d '`')"
    if [ "$arm" != "${exp_fields[0]}" ]; then
      printf 'FAIL tables-s2: client scaling row %d arm %s, expected %s\n' "$((i + 1))" "$arm" "${exp_fields[0]}" >&2
      bad=1
    fi
    if [ "$proto" != "${exp_fields[1]}" ]; then
      printf 'FAIL tables-s2: client scaling row %d protocol %s, expected %s\n' "$((i + 1))" "$proto" "${exp_fields[1]}" >&2
      bad=1
    fi
    for j in 2 3 4 5 6 7 8 9 10 11; do
      cell="$(trim_cell "${s2_cells[$j]}")"
      if [ "$cell" != "${exp_fields[$j]}" ]; then
        printf 'FAIL tables-s2: client scaling row %d cell %d is %s, expected %s\n' "$((i + 1))" "$((j + 1))" "$cell" "${exp_fields[$j]}" >&2
        bad=1
      fi
    done
    cell="$(trim_cell "${s2_cells[12]}")"
    if [ "$cell" != "$s2_scaling_unit" ]; then
      printf 'FAIL tables-s2: client scaling row %d unit/construction cell differs from recorded text\n' "$((i + 1))" >&2
      bad=1
    fi
  done
  return "$bad"
}

s2_check_tables() {
  local path="$1" section bad=0
  section="$(s2_section "$path")"
  if [ -z "$section" ]; then
    printf 'FAIL tables-s2: final v0.26.0 verification section missing or empty\n' >&2
    return 1
  fi
  s2_validate_oldshape_meta "$section" || bad=1
  s2_validate_oldshape_table "$section" || bad=1
  s2_validate_shared_tables "$section" || bad=1
  s2_validate_h1cg_summary "$section" || bad=1
  s2_validate_h2cg_summary "$section" || bad=1
  s2_validate_stage_table "$section" || bad=1
  s2_validate_canonical_table "$section" || bad=1
  s2_validate_timing_table "$section" || bad=1
  s2_validate_scaling_table "$section" || bad=1
  return "$bad"
}

s2_check_stale_guards() {
  local path="$1" bad=0 historical_heading count line
  if grep -qF -- 'all seven HTTP bench-serving modes' "$path"; then
    printf 'FAIL stale-s2: stale current-prose phrase "all seven HTTP bench-serving modes" is still present\n' >&2
    bad=1
  fi
  if ! grep -qF -- 'all thirteen HTTP bench-serving modes' "$path"; then
    printf 'FAIL stale-s2: required current-prose phrase "all thirteen HTTP bench-serving modes" is missing\n' >&2
    bad=1
  fi
  if grep -qF -- 'all 16 arms' "$path"; then
    printf 'FAIL stale-s2: stale current-prose phrase "all 16 arms" is still present\n' >&2
    bad=1
  fi
  if ! grep -qF -- 'all twenty arms' "$path"; then
    printf 'FAIL stale-s2: required current-prose phrase "all twenty arms" is missing\n' >&2
    bad=1
  fi
  historical_heading='### Superseded 16-arm serving matrix (2026-12-18T13:06:31Z)'
  count="$(grep -cxF -- "$historical_heading" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL stale-s2: historical heading "%s" appears %s times, expected exactly 1\n' "$historical_heading" "${count:-0}" >&2
    bad=1
  fi
  count="$(grep -cxF -- '### Superseded 9-arm serving matrix (2026-12-16T19:23:51Z)' "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL stale-s2: historical heading "### Superseded 9-arm serving matrix (2026-12-16T19:23:51Z)" appears %s times, expected exactly 1\n' "${count:-0}" >&2
    bad=1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    if ! grep -qF -- "$line" "$path"; then
      printf 'FAIL stale-s2: historical line missing or altered: %s\n' "$line" >&2
      bad=1
    fi
  done <<'S2_HIST_LINES'
This run replaces the 2026-12-18 16-arm serving-matrix run;
the superseded 16-arm and 9-arm tables are retained below as recorded
superseded first by the 16-arm run of
ran the fifteen arms below in two interleaved rounds
its raw rounds are the sixteen-arm matrix on the machine-line bytes.
S2_HIST_LINES
  return "$bad"
}

s2_guard_section_process_vocab() {
  s2_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
s2_guard_section_local_path() {
  s2_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/'
}
s2_guard_section_escape() {
  s2_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
s2_guard_section_artifacts_v2() {
  s2_flat_section "$1" | grep -qF -- 'artifacts/V2'
}
s2_guard_section_contract_runner() {
  s2_flat_section "$1" | grep -qF -- 'contract runner'
}
s2_guard_section_tmp_path() {
  s2_flat_section "$1" | grep -qF -- '/tmp/'
}
s2_check_guards() {
  local path="$1" bad=0
  if [ -z "$(s2_section "$path")" ]; then
    printf 'FAIL guards-s2: final v0.26.0 verification section missing or empty\n' >&2
    return 1
  fi
  if s2_guard_section_process_vocab "$path"; then
    printf 'FAIL guards-s2: process or plan vocabulary in final v0.26.0 verification section\n' >&2
    bad=1
  fi
  if s2_guard_section_local_path "$path"; then
    printf 'FAIL guards-s2: machine-local path in final v0.26.0 verification section\n' >&2
    bad=1
  fi
  if s2_guard_section_escape "$path"; then
    printf 'FAIL guards-s2: escape artifact in final v0.26.0 verification section\n' >&2
    bad=1
  fi
  if s2_guard_section_artifacts_v2 "$path"; then
    printf 'FAIL guards-s2: run-artifact path in final v0.26.0 verification section\n' >&2
    bad=1
  fi
  if s2_guard_section_contract_runner "$path"; then
    printf 'FAIL guards-s2: contract runner phrase in final v0.26.0 verification section\n' >&2
    bad=1
  fi
  if s2_guard_section_tmp_path "$path"; then
    printf 'FAIL guards-s2: /tmp/ literal in final v0.26.0 verification section\n' >&2
    bad=1
  fi
  return "$bad"
}
s2_emit_delim() {
  local n="$1" i
  printf '|'
  for ((i = 0; i < n; i++)); do
    printf ' --- |'
  done
  printf '\n'
}
s2_emit_simple_table() {
  local header="$1" cols="$2" rows_text="$3" trailing_units="$4"
  local -a rows=() units=()
  local r u line
  s2_load_text_rows "$rows_text"
  rows=("${s2_rows[@]}")
  IFS='|' read -r -a units <<<"$trailing_units"
  printf '%s\n' "$header"
  s2_emit_delim "$cols"
  for r in "${rows[@]}"; do
    line="$r"
    for u in "${units[@]}"; do
      line="$line|$u"
    done
    printf '| %s |\n' "$(printf '%s' "$line" | sed 's/|/ | /g')"
  done
}
s2_emit_clean_fixture() {
  local line needle side_cell
  local -a fields=()
  cat <<'S2_CLEAN_INTRO'
# Performance

Synthetic clean fixture for the final v0.26.0 verification section.
S2_CLEAN_INTRO
  printf '%s\n' "$s2_c3_sentence"
  printf '%s\n\n' "$s2_intro_pointer"
  cat <<'S2_CLEAN_REFS'
## Construction

## Client scaling and cluster anchors (LeanIn v0.26.1)

all thirteen HTTP bench-serving modes
all twenty arms
This run replaces the 2026-12-18 16-arm serving-matrix run;
the superseded 16-arm and 9-arm tables are retained below as recorded
superseded first by the 16-arm run of
ran the fifteen arms below in two interleaved rounds
its raw rounds are the sixteen-arm matrix on the machine-line bytes.
### Superseded 9-arm serving matrix (2026-12-16T19:23:51Z)
### Superseded 16-arm serving matrix (2026-12-18T13:06:31Z)

S2_CLEAN_REFS
  printf '%s\n\n' "$s2_heading"
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    printf '%s\n\n' "$line"
  done <<<"$s2_subheadings"
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    needle="${line#*@@@}"
    case "$needle" in
    '### '*) continue ;;
    esac
    printf '%s\n' "$needle"
  done <<<"$(s2_fact_needles)"
  printf '\n'
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    printf '%s\n' "$line"
  done <<<"$(s2_command_needles)"
  printf '\n'
  s2_oldshape_meta_lines
  printf '\n'
  s2_emit_simple_table "$s2_shared_header" 9 "$(s2_shared_first_rows)" "$s2_shared_unit"
  printf '\n'
  s2_emit_simple_table "$s2_shared_header" 9 "$(s2_shared_rerun_rows)" "$s2_shared_unit"
  printf '\n'
  s2_emit_simple_table "$s2_oldshape_header" 7 "$(s2_oldshape_rows)" "$s2_oldshape_unit"
  printf '\n'
  printf '%s\n' "$s2_h1cg_header"
  s2_emit_delim 9
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    IFS='|' read -r -a fields <<<"$line"
    if [ "${fields[1]}" = "before" ]; then
      side_cell='before (v0.23.0)'
    else
      side_cell='after (v0.26.1)'
    fi
    printf '| %s | %s | %s | %s | %s | %s | %s | %s | %s |\n' \
      "${fields[0]}" "$side_cell" "${fields[2]}" "${fields[3]}" "${fields[4]}" \
      "${fields[5]}" "${fields[6]}" "$s2_cg_ir_unit" "$s2_cg_alloc_unit"
  done <<<"$(s2_h1cg_rows)"
  printf '\n'
  s2_emit_simple_table "$s2_h2cg_header" 14 "$(s2_h2cg_rows)" "$s2_cg_ir_unit|$s2_cg_alloc_unit"
  printf '\n'
  s2_emit_simple_table "$s2_stage_header" 13 "$(s2_stage_rows)" "$s2_stage_unit"
  printf '\n'
  s2_emit_simple_table "$s2_canonical_header" 11 "$(s2_canonical_rows)" "$s2_canonical_unit"
  printf '\n'
  s2_emit_simple_table "$s2_timing_header" 11 "$(s2_timing_rows)" "$s2_timing_unit"
  printf '\n'
  s2_emit_simple_table "$s2_scaling_header" 13 "$(s2_scaling_rows)" "$s2_scaling_unit"
  printf '\n## Historical benchmark naming\n\nHistorical.\n\n## Reproducing\n\nReproduce.\n'
}

s2_control_tmp="$(mktemp -d)"
s2_control_clean="$s2_control_tmp/clean.md"
s2_control_fail=0
s2_emit_clean_fixture >"$s2_control_clean"
s2_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = "dirty-fail" ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then
      ok=0
    fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then
      ok=0
    fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-s2: %s detector result unexpected\n' "$name" >&2
    s2_control_fail=1
    return 0
  fi
  printf 'PASS self-control-s2: %s\n' "$name"
}
s2_control_check clean-headings s2_check_headings "$s2_control_clean" "$s2_control_clean" clean-pass
s2_control_check clean-facts s2_check_facts "$s2_control_clean" "$s2_control_clean" clean-pass
s2_control_check clean-commands s2_check_commands "$s2_control_clean" "$s2_control_clean" clean-pass
s2_control_check clean-tables s2_check_tables "$s2_control_clean" "$s2_control_clean" clean-pass
s2_control_check clean-stale-guards s2_check_stale_guards "$s2_control_clean" "$s2_control_clean" clean-pass
s2_control_check clean-guards s2_check_guards "$s2_control_clean" "$s2_control_clean" clean-pass

awk -v h="$s2_heading" '$0 == h {next} {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-missing-heading.md"
s2_control_check missing-heading s2_check_headings "$s2_control_tmp/dirty-missing-heading.md" "$s2_control_clean" dirty-fail
awk -v prev="$s2_prev_heading" -v new="$s2_heading" '$0 == prev {print new; next} $0 == new {print prev; next} {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-order-heading.md"
s2_control_check wrong-heading-order s2_check_headings "$s2_control_tmp/dirty-order-heading.md" "$s2_control_clean" dirty-fail
awk -v s="$s2_intro_pointer" '$0 == s {next} {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-intro.md"
s2_control_check missing-intro-pointer s2_check_headings "$s2_control_tmp/dirty-intro.md" "$s2_control_clean" dirty-fail
awk -v s="$s2_c3_sentence" '$0 == s {next} {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-c3.md"
s2_control_check missing-c3-marker s2_check_headings "$s2_control_tmp/dirty-c3.md" "$s2_control_clean" dirty-fail
awk 'index($0,"production and bench code final") == 0 {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-fact.md"
s2_control_check missing-new-fact s2_check_facts "$s2_control_tmp/dirty-fact.md" "$s2_control_clean" dirty-fail
sed 's/9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87/ffffffffffffffffffffffffffffffffffffffff/g' "$s2_control_clean" >"$s2_control_tmp/dirty-pin.md"
s2_control_check altered-measured-pin s2_check_facts "$s2_control_tmp/dirty-pin.md" "$s2_control_clean" dirty-fail
awk 'index($0,"scidonia/sc-http-lean#217") == 0 {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-217.md"
s2_control_check missing-217-disclosure s2_check_facts "$s2_control_tmp/dirty-217.md" "$s2_control_clean" dirty-fail
awk 'index($0,"reference-instance-pending") == 0 {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-refpending.md"
s2_control_check missing-reference-pending s2_check_facts "$s2_control_tmp/dirty-refpending.md" "$s2_control_clean" dirty-fail
sed 's#bench/scripts/run-client-scaling.sh --arms#bench/scripts/removed.sh --arms#' "$s2_control_clean" >"$s2_control_tmp/dirty-command.md"
s2_control_check missing-recorded-command s2_check_commands "$s2_control_tmp/dirty-command.md" "$s2_control_clean" dirty-fail
awk 'index($0,"98860.20") == 0 {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-row-count.md"
s2_control_check wrong-shared-row-count s2_check_tables "$s2_control_tmp/dirty-row-count.md" "$s2_control_clean" dirty-fail
sed 's#req/s = h2load printed requests/s over the 5 s measured window excluding 2 s warmup; p50/p99 = h2load printed latency; server_cpu_s = server process /proc/<pid>/stat utime+stime seconds; client_cpu_s = h2load invocation user+system time reported by bash time; load = first /proc/loadavg field before -> after#synthetic unit#' "$s2_control_clean" >"$s2_control_tmp/dirty-unit-cell.md"
s2_control_check wrong-shared-unit-cell s2_check_tables "$s2_control_tmp/dirty-unit-cell.md" "$s2_control_clean" dirty-fail
sed 's#oldshape-meta timestamp=2026-12-20T07:56:15Z#oldshape-meta timestamp=2026-12-20T07:56:16Z#' "$s2_control_clean" >"$s2_control_tmp/dirty-meta.md"
s2_control_check wrong-oldshape-meta s2_check_tables "$s2_control_tmp/dirty-meta.md" "$s2_control_clean" dirty-fail
sed 's#36095.92#36095.91#' "$s2_control_clean" >"$s2_control_tmp/dirty-oldshape-row.md"
s2_control_check wrong-oldshape-row s2_check_tables "$s2_control_tmp/dirty-oldshape-row.md" "$s2_control_clean" dirty-fail
sed 's#-7,090,395 Ir (-34.3%)#-7,090,395 Ir (-34.2%)#' "$s2_control_clean" >"$s2_control_tmp/dirty-delta.md"
s2_control_check wrong-callgrind-delta s2_check_facts "$s2_control_tmp/dirty-delta.md" "$s2_control_clean" dirty-fail
sed 's#65532519#65532520#' "$s2_control_clean" >"$s2_control_tmp/dirty-h2cg.md"
s2_control_check wrong-h2-callgrind-value s2_check_tables "$s2_control_tmp/dirty-h2cg.md" "$s2_control_clean" dirty-fail
sed 's#64.002#64.003#' "$s2_control_clean" >"$s2_control_tmp/dirty-stage.md"
s2_control_check wrong-stage-p50 s2_check_tables "$s2_control_tmp/dirty-stage.md" "$s2_control_clean" dirty-fail
sed 's#1.1603#1.1604#' "$s2_control_clean" >"$s2_control_tmp/dirty-canonical.md"
s2_control_check wrong-canonical-ratio s2_check_tables "$s2_control_tmp/dirty-canonical.md" "$s2_control_clean" dirty-fail
sed 's#1.2661#1.2662#' "$s2_control_clean" >"$s2_control_tmp/dirty-timing.md"
s2_control_check wrong-timing-ratio s2_check_tables "$s2_control_tmp/dirty-timing.md" "$s2_control_clean" dirty-fail
sed 's#9726.250#9726.251#' "$s2_control_clean" >"$s2_control_tmp/dirty-scaling.md"
s2_control_check wrong-scaling-value s2_check_tables "$s2_control_tmp/dirty-scaling.md" "$s2_control_clean" dirty-fail
sed 's#all thirteen HTTP bench-serving modes#all seven HTTP bench-serving modes#' "$s2_control_clean" >"$s2_control_tmp/dirty-stale-seven.md"
s2_control_check stale-seven-phrase s2_check_stale_guards "$s2_control_tmp/dirty-stale-seven.md" "$s2_control_clean" dirty-fail
sed 's#all twenty arms#all 16 arms#' "$s2_control_clean" >"$s2_control_tmp/dirty-stale-sixteen.md"
s2_control_check stale-sixteen-arms s2_check_stale_guards "$s2_control_tmp/dirty-stale-sixteen.md" "$s2_control_clean" dirty-fail
awk 'index($0,"### Superseded 16-arm serving matrix") == 0 {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-hist-heading.md"
s2_control_check missing-historical-heading s2_check_stale_guards "$s2_control_tmp/dirty-hist-heading.md" "$s2_control_clean" dirty-fail
sed 's#ran the fifteen arms below in two interleaved rounds#ran the fifteen arms#' "$s2_control_clean" >"$s2_control_tmp/dirty-hist-line.md"
s2_control_check missing-historical-line s2_check_stale_guards "$s2_control_tmp/dirty-hist-line.md" "$s2_control_clean" dirty-fail
awk -v h="$s2_heading" '$0 == h {print; print "planner"; next} {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-vocab.md"
s2_control_check new-section-vocab s2_check_guards "$s2_control_tmp/dirty-vocab.md" "$s2_control_clean" dirty-fail
awk -v h="$s2_heading" '$0 == h {print; print "/home/maren/example"; next} {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-path.md"
s2_control_check new-section-local-path s2_check_guards "$s2_control_tmp/dirty-path.md" "$s2_control_clean" dirty-fail
awk -v h="$s2_heading" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-escape.md"
s2_control_check new-section-escape s2_check_guards "$s2_control_tmp/dirty-escape.md" "$s2_control_clean" dirty-fail
awk -v h="$s2_heading" '$0 == h {print; print "artifacts/V2/example.log"; next} {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-artifacts.md"
s2_control_check new-section-artifacts-v2 s2_check_guards "$s2_control_tmp/dirty-artifacts.md" "$s2_control_clean" dirty-fail
awk -v h="$s2_heading" '$0 == h {print; print "contract runner"; next} {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-contract-runner.md"
s2_control_check new-section-contract-runner s2_check_guards "$s2_control_tmp/dirty-contract-runner.md" "$s2_control_clean" dirty-fail
awk -v h="$s2_heading" '$0 == h {print; print "/tmp/example"; next} {print}' "$s2_control_clean" >"$s2_control_tmp/dirty-tmp.md"
s2_control_check new-section-tmp-path s2_check_guards "$s2_control_tmp/dirty-tmp.md" "$s2_control_clean" dirty-fail
sed 's#| Arm | req/s | p50 |#| Arm | req/s | latency |#' "$s2_control_clean" >"$s2_control_tmp/dirty-header.md"
s2_control_check wrong-table-header s2_check_tables "$s2_control_tmp/dirty-header.md" "$s2_control_clean" dirty-fail
rm -rf -- "$s2_control_tmp"
if [ "$s2_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-s2: final v0.26.0 verification section detector controls failed\n' >&2
  fail=1
fi
group_fail=0
s2_check_headings "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-s2: final v0.26.0 verification heading present once in required line order with intro pointer, C3 marker, and ordered subsection headings\n'
fi
group_fail=0
s2_check_facts "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facts-s2: measured code state, host/cgroup/tool facts, #217 disclosure, H1/H2 callgrind facts, paired/scaling metadata, and limits/cadence facts present\n'
fi
group_fail=0
s2_check_commands "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS commands-s2: recorded gate/contract/shared-scaling/H1/H2/client commands and raw paths present\n'
fi
group_fail=0
s2_check_tables "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS tables-s2: shared 9+9, oldshape 27, H1 callgrind 4, H2 callgrind 2, stage 3, canonical 7, timing 3, and scaling 19 tables have exact headers, values, units, and ratio relations\n'
fi
group_fail=0
s2_check_stale_guards "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS stale-s2: stale current-prose phrases replaced with affirmative current phrases and historical superseded tables preserved\n'
fi
group_fail=0
s2_check_guards "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-s2: final v0.26.0 verification section clean of process vocabulary, machine-local paths, and escape artifacts\n'
fi
# --- S3 H1-VERIFICATION cross-document group ---
s3_doc="bench/scripts/H1-VERIFICATION.md"
s3_heading='## Recorded v0.26.0 final verification (LeanIn v0.26.1)'
s3_prev_heading='## Recorded workstation development-loop final verification (LeanIn v0.26.0)'
s3_next_heading='## Historical old LeanIn reference'
s3_headings='# H1 verification fixture
## Construction
## Exact repo-root commands
## Output grammar
## Callgrind gate and instrumentation window
## Recorded workstation development-loop baseline
## Recorded workstation development-loop final verification (LeanIn v0.26.0)
## Recorded v0.26.0 final verification (LeanIn v0.26.1)
## Historical old LeanIn reference
## Attribution
## Limits'
s3_intro_pointer='A final v0.26.0 verification at LeanIn `v0.26.1` is recorded under **Recorded v0.26.0 final verification (LeanIn v0.26.1)**; earlier sections are preserved as history.'
s3_limits_pointer='The final v0.26.0 verification rows are recorded under **Recorded v0.26.0 final verification (LeanIn v0.26.1)** and in `docs/PERFORMANCE.md`.'
s3_oldshape_header='| arm | workload | connections | requests | elapsed_ms | req_s | req_s unit and construction |'
s3_h1cg_header='| arm | side | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | Ir/req unit and construction | alloc Ir/req unit and construction |'

s3_section() {
  awk -v h="$s3_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
s3_flat_section() {
  s3_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
s3_cmd_flat() {
  s3_flat_section "$1" | sed 's/\\ / /g'
}
s3_doc_flat() {
  tr '\n' ' ' <"$1" | tr -s '[:space:]' ' '
}

s3_fact_needles() {
  cat <<'S3_FACTS'
measured-code-state@@@Measured code state is `0537c9689093dd8d3f2acc62d62b2854545cb142` (production and bench code final)
docs-after@@@documentation edits follow measurement and do not change the bench binaries or production sources
leanin-pin@@@LeanIn `v0.26.1` at commit `9d091e61d6680dfe98ef62eb3ce0fa1c37b84e87`
sctls-pin@@@sc_tls `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2`
before-tree@@@The historical before tree is `b6baef65a4f5a303dd19420b19807642d16de4d3` with LeanIn `v0.23.0` at commit `60324d8bd10a4fc0bfa0fd84263dd098b84b6a16` and `sc_tls` `v0.7.0` at commit `bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`.
earlier-unchanged@@@Earlier sections are unchanged.
host@@@Host `guanyin`, Linux `6.18.68` x86_64
nproc@@@host `nproc=32`/`nproc_all=32` and scope `nproc=4`
cpu-governor@@@CPU `AMD Ryzen 9 7950X3D 16-Core Processor` and CPU governor `performance`
topology@@@32 online CPUs `0-31`, 1 socket/16 cores/2 threads per core/1 NUMA node, `cpus_allowed_list=0-31`, and `OMP_NUM_THREADS`/`LEAN_NUM_THREADS` are unset
memory-load@@@memory total 127907 MB, available 99863 MB at capture, swap 958/975 MB used, and host load average 5.55 7.71 7.79 at environment capture on the shared host
shared-limitation@@@shared host and swap limitation
scope-command@@@systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400% --
memory-max@@@`memory.max=6442450944`
cpu-max@@@`cpu.max=400000 100000`
lean-version@@@Lean 4.35.0 commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`
node-version@@@Node `v24.21.0`
python-version@@@Python `3.14.7`
h2load-version@@@h2load `nghttp2/1.70.0`
valgrind-version@@@valgrind `3.27.1`
taskset-version@@@taskset util-linux `2.42.4`
cargo-version@@@cargo `1.98.0`
rustc-version@@@rustc `1.98.1`
raw-untracked@@@raw outputs stay untracked under `bench/results/v2-final/`
raw-oldshape@@@bench/results/v2-final/h1-old-shape
raw-h1cg@@@bench/results/v2-final/h1-callgrind
raw-h1cg-before@@@bench/results/v2-final/h1-callgrind-before
log-wrongcwd@@@The printed metadata, rows, and cg-meta blocks below are copied from those raw outputs. One earlier before-tree callgrind attempt that ran from the wrong working directory was discarded and is not used.
oldshape-rows-source@@@The 27 old-shape rows as printed in the raw output directory `bench/results/v2-final/h1-old-shape`
before-tree-cwd@@@every before-tree command runs from the exported before tree in `$TREE_BEFORE`
cg-requests@@@requests=200
cg-path@@@path=/bench
cg-server-cpu@@@server_cpu=2
cg-client-cpu@@@client_cpu=3
cg-pinning@@@pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-valgrind@@@valgrind_version=valgrind-3.27.1
cg-instrumentation@@@callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-caveat@@@these are workstation development-loop baselines; values are recorded, never asserted
cg-profile-after-shared@@@bench/results/v2-final/h1-callgrind/callgrind.h1-single-pinned-buffered.out
cg-profile-after-compat@@@bench/results/v2-final/h1-callgrind/callgrind.h1-compat.out
cg-profile-before-shared@@@bench/results/v2-final/h1-callgrind-before/callgrind.h1-shared.out
cg-profile-before-compat@@@bench/results/v2-final/h1-callgrind-before/callgrind.h1-compat.out
cg-ts-before-shared@@@2026-12-20T08:03:07Z
cg-ts-before-compat@@@2026-12-20T08:03:14Z
cg-ts-after-shared@@@2026-12-20T07:58:48Z
cg-ts-after-compat@@@2026-12-20T07:58:53Z
oldshape-duration@@@duration_ms=5000
oldshape-arms@@@arms=h1-single-pinned-buffered,h1-compat,node-h1
oldshape-workloads@@@workloads=d1,p16,churn
oldshape-connections@@@connections=1,8,32
all-errors@@@All 27 rows record `errors=0` in the raw log.
rounding-note@@@The table prints `elapsed_ms` to one decimal place while `req_s` is computed from the unrounded elapsed time and printed to two decimal places, so recomputing from the displayed `elapsed_ms` agrees within that 0.1 ms display rounding.
legacy-alias@@@The before arm label h1-shared is the legacy accepted alias of h1-single-pinned-buffered.
delta-shared-ir@@@-7,090,395 Ir (-34.3%)
delta-shared-irreq@@@-35,452.0 Ir/req (-34.3%)
delta-shared-calls@@@-40,750 alloc calls (-26.5%)
delta-shared-alloc-ir@@@-649,606 alloc Ir (-25.9%, -3,248.0 Ir/req)
delta-compat-ir@@@-12,312,621 Ir (-37.9%)
delta-compat-irreq@@@-61,563.1 Ir/req (-37.9%)
delta-compat-calls@@@-98,857 alloc calls (-32.6%)
delta-compat-alloc-ir@@@-1,562,070 alloc Ir (-33.1%, -7,810.3 Ir/req)
delta-formula@@@Deltas are computed as (after - before) / before * 100%
limits-single@@@single loopback connection
limits-200@@@200 sequential requests
limits-pair@@@one before/after pair
limits-host@@@shared host
limits-never@@@values are recorded, never asserted
limits-remeasure@@@Re-measure this section whenever the H1 serving path, the LeanIn pin, or bench-serving changes.
limits-reference-pending@@@reference-instance-pending
limits-no-ref@@@no reference-instance rows are recorded or claimed
limits-no-canonical@@@no canonical claim is made
limits-replaces@@@a later reference-instance run replaces these workstation baselines only when recorded canonical rows exist
limits-no-causal@@@no timing or causal attribution
limits-200-byte@@@200-byte
limits-loopback@@@loopback
S3_FACTS
}

s3_old_fact_needles() {
  cat <<'S3_OLD_FACTS'
intro-old-pin@@@The current LeanIn pin is `v0.37.0` at commit `2e26b6a4ba14334a3b6ccef70828019dda986a52`.
intro-old-final@@@Recorded workstation development-loop final verification (LeanIn v0.26.0)
intro-final-rerun@@@final re-run
intro-history@@@history
baseline-ts@@@oldshape-meta timestamp=2026-12-18T15:31:21Z
baseline-shared@@@cg Ir total=49834517 requests=200 ir_per_req=249172.6
baseline-compat@@@cg Ir total=47317231 requests=200 ir_per_req=236586.2
old-leanin-compat@@@row above is 236586.2 Ir/req and `h1-shared` is 249172.6 Ir/req on this host.
old-leanin-commit@@@obtain LeanIn at commit `554e3b0`
old-leanin-figures@@@about 238.6k Ir/req versus 48.4k Ir/req
old-final-code-state@@@5d6443d6fc0a3c42b9068834e38724ac36b1b2d4
old-final-ts@@@oldshape-meta timestamp=2026-12-19T07:20:55Z
old-final-row@@@| h1-shared | d1 | 1 | 216820 | 5000.0 | 43364.20 | req/s = requests * 1000 / elapsed_ms |
old-final-delta-shared@@@-7,072,443 Ir (-34.2%)
old-final-delta-compat@@@-11,062,636 Ir (-34.9%)
old-final-cg-ts@@@2026-12-19T07:23:24Z
old-final-cmd-shared@@@nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered
old-final-cmd-compat@@@nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat
old-baseline-row@@@| h1-shared | d1 | 1 | 68375 | 5000.5 | 13673.62 |
old-history-heading@@@Historical benchmark naming
old-route-matrix@@@packages/http-server-leanin/README.md
old-limits-final-pointer@@@Recorded workstation development-loop final verification (LeanIn v0.26.0)
old-limits-doc@@@docs/PERFORMANCE.md
old-limits-sentence@@@Final measured rows and `AGENTS.md` entries are recorded under **Recorded workstation development-loop final verification (LeanIn v0.26.0)** above and in `docs/PERFORMANCE.md`
S3_OLD_FACTS
}

s3_command_needles() {
  cat <<'S3_COMMANDS'
TREE_BEFORE="$(mktemp -d)"
REPO="$PWD"
git archive b6baef65a4f5a303dd19420b19807642d16de4d3 | tar -x -C "$TREE_BEFORE"
mkdir -p "$TREE_BEFORE/bench/.lake/packages"
cp -a bench/.lake/packages/leanin bench/.lake/packages/sc_tls "$TREE_BEFORE/bench/.lake/packages/"
git -C "$TREE_BEFORE/bench/.lake/packages/leanin" checkout --detach 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16
git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" checkout --detach bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
test "$(git -C "$TREE_BEFORE/bench/.lake/packages/leanin" rev-parse HEAD)" = 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16
test "$(git -C "$TREE_BEFORE/bench/.lake/packages/sc_tls" rev-parse HEAD)" = bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat')
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-shared --out "$REPO/bench/results/v2-final/h1-callgrind-before")
(cd "$TREE_BEFORE" && nix develop "path:$TREE_BEFORE" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat --out "$REPO/bench/results/v2-final/h1-callgrind-before")
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving bench-h1-compat'
nix develop "path:$PWD" -c bash bench/scripts/run-h1-old-shape.sh --out bench/results/v2-final/h1-old-shape
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered --out bench/results/v2-final/h1-callgrind
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat --out bench/results/v2-final/h1-callgrind
nix develop "path:$PWD" -c bash bench/contracts/h1-verification-shape.sh
S3_COMMANDS
}

s3_expected_cg_meta_blocks() {
  cat <<'S3_CG_META'
cg-meta timestamp=2026-12-20T08:03:07Z
cg-meta arm=h1-shared
cg-meta server_bin=bench/.lake/build/bin/bench-serving
cg-meta requests=200
cg-meta path=/bench
cg-meta server_cpu=2
cg-meta client_cpu=3
cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cg-meta node_version=v24.21.0
cg-meta uname=Linux 6.18.68
cg-meta nproc=4
cg-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
cg-meta governor=performance
cg-meta profile=bench/results/v2-final/h1-callgrind-before/callgrind.h1-shared.out
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted

cg-meta timestamp=2026-12-20T08:03:14Z
cg-meta arm=h1-compat
cg-meta server_bin=bench/.lake/build/bin/bench-h1-compat
cg-meta requests=200
cg-meta path=/bench
cg-meta server_cpu=2
cg-meta client_cpu=3
cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cg-meta node_version=v24.21.0
cg-meta uname=Linux 6.18.68
cg-meta nproc=4
cg-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
cg-meta governor=performance
cg-meta profile=bench/results/v2-final/h1-callgrind-before/callgrind.h1-compat.out
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted

cg-meta timestamp=2026-12-20T07:58:48Z
cg-meta arm=h1-single-pinned-buffered
cg-meta server_bin=bench/.lake/build/bin/bench-serving
cg-meta requests=200
cg-meta path=/bench
cg-meta server_cpu=2
cg-meta client_cpu=3
cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cg-meta node_version=v24.21.0
cg-meta uname=Linux 6.18.68
cg-meta nproc=4
cg-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
cg-meta governor=performance
cg-meta profile=bench/results/v2-final/h1-callgrind/callgrind.h1-single-pinned-buffered.out
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted

cg-meta timestamp=2026-12-20T07:58:53Z
cg-meta arm=h1-compat
cg-meta server_bin=bench/.lake/build/bin/bench-h1-compat
cg-meta requests=200
cg-meta path=/bench
cg-meta server_cpu=2
cg-meta client_cpu=3
cg-meta pinning=taskset -c 2 server; taskset -c 3 client (disjoint)
cg-meta valgrind_version=valgrind-3.27.1
cg-meta lean_version=Lean (version 4.35.0, x86_64-unknown-linux-gnu, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
cg-meta node_version=v24.21.0
cg-meta uname=Linux 6.18.68
cg-meta nproc=4
cg-meta cpu_model=AMD Ryzen 9 7950X3D 16-Core Processor
cg-meta governor=performance
cg-meta profile=bench/results/v2-final/h1-callgrind/callgrind.h1-compat.out
cg-meta instrumentation=callgrind_control -i on before GO and -i off after DONE is validated while the connection is still open; server started with --instr-atstart=no; connection setup and shutdown excluded (setup before -i on; client close and server shutdown after -i off)
cg-meta caveat=these are workstation development-loop baselines; values are recorded, never asserted
S3_CG_META
}
s3_check_headings() {
  local path="$1" bad=0 heading count line_no prev_line=0 new_line next_line
  if [ ! -f "$path" ]; then
    printf 'FAIL headings-s3: %s does not exist\n' "$path" >&2
    return 1
  fi
  while IFS= read -r heading; do
    [ -z "$heading" ] && continue
    count="$(grep -cxF -- "$heading" "$path" || true)"
    if [ "${count:-0}" -ne 1 ]; then
      printf 'FAIL headings-s3: required heading %s appears %s times, expected exactly 1\n' "$heading" "${count:-0}" >&2
      bad=1
    fi
    line_no="$(awk -v h="$heading" '$0 == h {print NR; exit}' "$path")"
    if [ -n "$line_no" ]; then
      if [ "$line_no" -le "$prev_line" ]; then
        printf 'FAIL headings-s3: heading %s out of required order\n' "$heading" >&2
        bad=1
      fi
      prev_line="$line_no"
    fi
  done <<<"$s3_headings"
  prev_line="$(awk -v h="$s3_prev_heading" '$0 == h {print NR; exit}' "$path")"
  new_line="$(awk -v h="$s3_heading" '$0 == h {print NR; exit}' "$path")"
  next_line="$(awk -v h="$s3_next_heading" '$0 == h {print NR; exit}' "$path")"
  if [ -n "$prev_line" ] && [ -n "$new_line" ] && [ -n "$next_line" ]; then
    if ! { [ "$prev_line" -lt "$new_line" ] && [ "$new_line" -lt "$next_line" ]; }; then
      printf 'FAIL headings-s3: new heading line order invalid (old final %s, new %s, historical old %s)\n' "$prev_line" "$new_line" "$next_line" >&2
      bad=1
    fi
  fi
  return "$bad"
}

s3_check_facts() {
  local path="$1" flat bad=0 line label needle
  flat="$(s3_flat_section "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-s3: recorded v0.26.0 final verification section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL facts-s3: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<<"$(s3_fact_needles)"
  return "$bad"
}

s3_check_commands() {
  local path="$1" flat bad=0 needle
  flat="$(s3_cmd_flat "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL commands-s3: recorded v0.26.0 final verification section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r needle; do
    [ -z "$needle" ] && continue
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL commands-s3: missing recorded H1 command or path: %s\n' "$needle" >&2
      bad=1
    fi
  done <<<"$(s3_command_needles)"
  return "$bad"
}

s3_check_old_preserved() {
  local path="$1" bad=0 intro limits doc_flat line label needle
  if [ ! -f "$path" ]; then
    printf 'FAIL preserved-s3: %s does not exist\n' "$path" >&2
    return 1
  fi
  intro="$(awk '/^## Construction$/{exit} {print}' "$path" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  limits="$(awk -v h='## Limits' '$0 == h {on=1; next} on && /^## / {exit} on' "$path" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  if ! printf '%s' "$intro" | grep -qF -- "$s3_intro_pointer"; then
    printf 'FAIL preserved-s3: missing appended new intro pointer sentence\n' >&2
    bad=1
  fi
  if ! printf '%s' "$limits" | grep -qF -- "$s3_limits_pointer"; then
    printf 'FAIL preserved-s3: missing appended new Limits pointer sentence\n' >&2
    bad=1
  fi
  doc_flat="$(s3_doc_flat "$path")"
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$doc_flat" | grep -qF -- "$needle"; then
      printf 'FAIL preserved-s3: old fact %s missing or altered\n' "$label" >&2
      bad=1
    fi
  done <<<"$(s3_old_fact_needles)"
  return "$bad"
}

s3_load_lines() {
  s3_lines=()
  local s3_line
  while IFS= read -r s3_line; do
    [ -n "$s3_line" ] && s3_lines+=("$s3_line")
  done <<<"$1"
}

s3_split_cg_blocks() {
  local s3_text="$1" s3_line s3_block=""
  s3_cg_blocks=()
  while IFS= read -r s3_line; do
    case "$s3_line" in
    'cg-meta '*)
      s3_block+="$s3_line"$'\n'
      ;;
    *)
      if [ -n "$s3_block" ]; then
        s3_cg_blocks+=("$s3_block")
        s3_block=""
      fi
      ;;
    esac
  done <<<"$s3_text"
  if [ -n "$s3_block" ]; then
    s3_cg_blocks+=("$s3_block")
  fi
}

s3_validate_oldshape_meta() {
  local s3_section="$1" s3_actual s3_expected s3_count bad=0
  s3_actual="$(printf '%s\n' "$s3_section" | grep '^oldshape-meta ' || true)"
  s3_expected="$(s2_oldshape_meta_lines)"
  if [ "$s3_actual" != "$s3_expected" ]; then
    s3_count="$(printf '%s\n' "$s3_actual" | grep -c . || true)"
    printf 'FAIL tables-s3: oldshape-meta block differs from the 15 recorded lines (found %s lines)\n' "${s3_count:-0}" >&2
    bad=1
  fi
  return "$bad"
}

s3_validate_oldshape_table() {
  local s3_section="$1" s3_hcount s3_table s3_data_count s3_i s3_j s3_cell s3_arm_cell bad=0
  local s3_requests s3_elapsed s3_req_s
  local -a s3_row_lines=() s3_exp_lines=() s3_exp_fields=()
  s3_hcount="$(printf '%s\n' "$s3_section" | grep -cxF -- "$s3_oldshape_header" || true)"
  if [ "${s3_hcount:-0}" -ne 1 ]; then
    printf 'FAIL tables-s3: H1 old-shape table header appears %s times, expected exactly 1\n' "${s3_hcount:-0}" >&2
    return 1
  fi
  s3_table="$(s2_extract_table_text "$s3_section" "$s3_oldshape_header" 1)"
  s2_load_text_rows "$s3_table"
  s3_row_lines=("${s2_rows[@]}")
  if [ "${#s3_row_lines[@]}" -lt 2 ]; then
    printf 'FAIL tables-s3: H1 old-shape table body missing after header\n' >&2
    return 1
  fi
  if ! s2_is_separator_row "${s3_row_lines[0]}" 7; then
    printf 'FAIL tables-s3: H1 old-shape table has malformed separator row\n' >&2
    bad=1
  fi
  s3_data_count=$((${#s3_row_lines[@]} - 1))
  if [ "$s3_data_count" -ne 27 ]; then
    printf 'FAIL tables-s3: H1 old-shape table has %d data rows, expected 27\n' "$s3_data_count" >&2
    bad=1
  fi
  s2_load_text_rows "$(s2_oldshape_rows)"
  s3_exp_lines=("${s2_rows[@]}")
  for ((s3_i = 0; s3_i < s3_data_count; s3_i++)); do
    s2_parse_row "${s3_row_lines[$((s3_i + 1))]}"
    if [ "${#s2_cells[@]}" -ne 7 ]; then
      printf 'FAIL tables-s3: H1 old-shape row %d has %d cells, expected 7\n' "$((s3_i + 1))" "${#s2_cells[@]}" >&2
      bad=1
      continue
    fi
    if [ "$s3_i" -ge "${#s3_exp_lines[@]}" ]; then
      printf 'FAIL tables-s3: H1 old-shape has extra row %d\n' "$((s3_i + 1))" >&2
      bad=1
      continue
    fi
    IFS='|' read -r -a s3_exp_fields <<<"${s3_exp_lines[$s3_i]}"
    s3_arm_cell="$(trim_cell "${s2_cells[0]}")"
    s3_arm_cell="$(printf '%s' "$s3_arm_cell" | tr -d '`')"
    if [ "$s3_arm_cell" != "${s3_exp_fields[0]}" ]; then
      printf 'FAIL tables-s3: H1 old-shape row %d arm %s, expected %s\n' "$((s3_i + 1))" "$s3_arm_cell" "${s3_exp_fields[0]}" >&2
      bad=1
    fi
    for s3_j in 1 2 3 4 5; do
      s3_cell="$(trim_cell "${s2_cells[$s3_j]}")"
      if [ "$s3_cell" != "${s3_exp_fields[$s3_j]}" ]; then
        printf 'FAIL tables-s3: H1 old-shape row %d cell %d is %s, expected %s\n' "$((s3_i + 1))" "$((s3_j + 1))" "$s3_cell" "${s3_exp_fields[$s3_j]}" >&2
        bad=1
      fi
    done
    s3_cell="$(trim_cell "${s2_cells[6]}")"
    if [ "$s3_cell" != "$s2_oldshape_unit" ]; then
      printf 'FAIL tables-s3: H1 old-shape row %d unit/construction cell is %s, expected %s\n' "$((s3_i + 1))" "$s3_cell" "$s2_oldshape_unit" >&2
      bad=1
    fi
    s3_requests="$(trim_cell "${s2_cells[3]}")"
    s3_elapsed="$(trim_cell "${s2_cells[4]}")"
    s3_req_s="$(trim_cell "${s2_cells[5]}")"
    if [[ $s3_requests =~ ^[0-9]+$ && $s3_elapsed =~ ^[0-9]+(\.[0-9]+)?$ && $s3_req_s =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
      if ! awk -v req_s="$s3_req_s" -v requests="$s3_requests" -v elapsed_ms="$s3_elapsed" 'BEGIN { if (requests == 0 || elapsed_ms <= 0.05) exit 1; lo = requests * 1000 / (elapsed_ms + 0.05) - 0.0051; hi = requests * 1000 / (elapsed_ms - 0.05) + 0.0051; exit (req_s >= lo && req_s <= hi ? 0 : 1) }'; then
        printf 'FAIL tables-s3: H1 old-shape row %d req_s %s outside rounding-aware interval (requests=%s elapsed_ms=%s)\n' "$((s3_i + 1))" "$s3_req_s" "$s3_requests" "$s3_elapsed" >&2
        bad=1
      fi
    else
      printf 'FAIL tables-s3: H1 old-shape row %d ratio fields not numeric (requests=%s elapsed_ms=%s req_s=%s)\n' "$((s3_i + 1))" "$s3_requests" "$s3_elapsed" "$s3_req_s" >&2
      bad=1
    fi
  done
  return "$bad"
}

s3_validate_cg_meta_blocks() {
  local s3_section="$1" s3_expected_text s3_idx s3_line_no s3_actual_line s3_expected_line bad=0
  local -a s3_act_blocks=() s3_exp_blocks=() s3_act_lines=() s3_exp_lines=()
  s3_expected_text="$(s3_expected_cg_meta_blocks)"
  s3_split_cg_blocks "$s3_expected_text"
  s3_exp_blocks=("${s3_cg_blocks[@]}")
  s3_split_cg_blocks "$s3_section"
  s3_act_blocks=("${s3_cg_blocks[@]}")
  if [ "${#s3_act_blocks[@]}" -ne 4 ]; then
    printf 'FAIL tables-s3: found %d cg-meta blocks in the new section, expected 4\n' "${#s3_act_blocks[@]}" >&2
    bad=1
    return 1
  fi
  for ((s3_idx = 0; s3_idx < 4; s3_idx++)); do
    s3_load_lines "${s3_act_blocks[$s3_idx]}"
    s3_act_lines=("${s3_lines[@]}")
    s3_load_lines "${s3_exp_blocks[$s3_idx]}"
    s3_exp_lines=("${s3_lines[@]}")
    if [ "${#s3_act_lines[@]}" -ne "${#s3_exp_lines[@]}" ]; then
      printf 'FAIL tables-s3: cg-meta block %d has %d lines, expected %d\n' "$((s3_idx + 1))" "${#s3_act_lines[@]}" "${#s3_exp_lines[@]}" >&2
      bad=1
      continue
    fi
    for ((s3_line_no = 0; s3_line_no < ${#s3_exp_lines[@]}; s3_line_no++)); do
      s3_actual_line="${s3_act_lines[$s3_line_no]}"
      s3_expected_line="${s3_exp_lines[$s3_line_no]}"
      if [ "$s3_actual_line" != "$s3_expected_line" ]; then
        printf 'FAIL tables-s3: cg-meta block %d line %d is %s, expected %s\n' "$((s3_idx + 1))" "$((s3_line_no + 1))" "$s3_actual_line" "$s3_expected_line" >&2
        bad=1
      fi
    done
  done
  return "$bad"
}

s3_validate_h1cg_summary() {
  local s3_section="$1" s3_hcount s3_table s3_data_count s3_i s3_j s3_arm s3_side s3_side_kind s3_version bad=0
  local s3_joined s3_num s3_ir_total s3_ir_req s3_alloc_ir s3_alloc_req s3_ir_cell s3_alloc_cell
  local -a s3_row_lines=() s3_exp_lines=() s3_exp_fields=()
  s3_hcount="$(printf '%s\n' "$s3_section" | grep -cxF -- "$s3_h1cg_header" || true)"
  if [ "${s3_hcount:-0}" -ne 1 ]; then
    printf 'FAIL tables-s3: H1 callgrind summary header appears %s times, expected exactly 1\n' "${s3_hcount:-0}" >&2
    return 1
  fi
  s3_table="$(s2_extract_table_text "$s3_section" "$s3_h1cg_header" 1)"
  s2_load_text_rows "$s3_table"
  s3_row_lines=("${s2_rows[@]}")
  if [ "${#s3_row_lines[@]}" -lt 2 ]; then
    printf 'FAIL tables-s3: H1 callgrind summary table body missing after header\n' >&2
    return 1
  fi
  if ! s2_is_separator_row "${s3_row_lines[0]}" 9; then
    printf 'FAIL tables-s3: H1 callgrind summary has malformed separator row\n' >&2
    bad=1
  fi
  s3_data_count=$((${#s3_row_lines[@]} - 1))
  if [ "$s3_data_count" -ne 4 ]; then
    printf 'FAIL tables-s3: H1 callgrind summary has %d data rows, expected 4\n' "$s3_data_count" >&2
    bad=1
  fi
  s2_load_text_rows "$(s2_h1cg_rows)"
  s3_exp_lines=("${s2_rows[@]}")
  for ((s3_i = 0; s3_i < s3_data_count; s3_i++)); do
    s2_parse_row "${s3_row_lines[$((s3_i + 1))]}"
    if [ "${#s2_cells[@]}" -ne 9 ]; then
      printf 'FAIL tables-s3: H1 callgrind summary row %d has %d cells, expected 9\n' "$((s3_i + 1))" "${#s2_cells[@]}" >&2
      bad=1
      continue
    fi
    if [ "$s3_i" -ge "${#s3_exp_lines[@]}" ]; then
      printf 'FAIL tables-s3: H1 callgrind summary has extra row %d\n' "$((s3_i + 1))" >&2
      bad=1
      continue
    fi
    IFS='|' read -r -a s3_exp_fields <<<"${s3_exp_lines[$s3_i]}"
    s3_arm="$(trim_cell "${s2_cells[0]}")"
    s3_arm="$(printf '%s' "$s3_arm" | tr -d '`')"
    s3_side="$(trim_cell "${s2_cells[1]}")"
    if [ "$s3_arm" != "${s3_exp_fields[0]}" ]; then
      printf 'FAIL tables-s3: H1 callgrind summary row %d arm %s, expected %s\n' "$((s3_i + 1))" "$s3_arm" "${s3_exp_fields[0]}" >&2
      bad=1
    fi
    s3_side_kind="${s3_exp_fields[1]}"
    if [ "$s3_side_kind" = "before" ]; then
      s3_version='v0.23.0'
    else
      s3_version='v0.26.1'
    fi
    case "$s3_side" in
    *"$s3_side_kind"*"$s3_version"*) ;;
    *)
      printf 'FAIL tables-s3: H1 callgrind summary row %d side %s, expected %s %s\n' "$((s3_i + 1))" "$s3_side" "$s3_side_kind" "$s3_version" >&2
      bad=1
      ;;
    esac
    s3_joined="$s3_arm|$s3_side_kind"
    for s3_j in 2 3 4 5 6; do
      s3_num="$(trim_cell "${s2_cells[$s3_j]}")"
      s3_num="${s3_num//,/}"
      s3_joined="$s3_joined|$s3_num"
    done
    if [ "$s3_joined" != "${s3_exp_lines[$s3_i]//,/}" ]; then
      printf 'FAIL tables-s3: H1 callgrind summary row %d is %s, expected %s\n' "$((s3_i + 1))" "$s3_joined" "${s3_exp_lines[$s3_i]}" >&2
      bad=1
    fi
    s3_ir_cell="$(trim_cell "${s2_cells[7]}")"
    s3_alloc_cell="$(trim_cell "${s2_cells[8]}")"
    if [ "$s3_ir_cell" != "$s2_cg_ir_unit" ]; then
      printf 'FAIL tables-s3: H1 callgrind summary row %d Ir/req unit cell is %s, expected %s\n' "$((s3_i + 1))" "$s3_ir_cell" "$s2_cg_ir_unit" >&2
      bad=1
    fi
    if [ "$s3_alloc_cell" != "$s2_cg_alloc_unit" ]; then
      printf 'FAIL tables-s3: H1 callgrind summary row %d alloc Ir/req unit cell is %s, expected %s\n' "$((s3_i + 1))" "$s3_alloc_cell" "$s2_cg_alloc_unit" >&2
      bad=1
    fi
    s3_ir_total="$(trim_cell "${s2_cells[2]}")"
    s3_ir_total="${s3_ir_total//,/}"
    s3_ir_req="$(trim_cell "${s2_cells[3]}")"
    s3_ir_req="${s3_ir_req//,/}"
    s3_alloc_ir="$(trim_cell "${s2_cells[5]}")"
    s3_alloc_ir="${s3_alloc_ir//,/}"
    s3_alloc_req="$(trim_cell "${s2_cells[6]}")"
    s3_alloc_req="${s3_alloc_req//,/}"
    if [[ $s3_ir_total =~ ^[0-9]+$ && $s3_ir_req =~ ^[0-9]+(\.[0-9]+)?$ && $s3_alloc_ir =~ ^[0-9]+$ && $s3_alloc_req =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
      if ! awk -v ir_req="$s3_ir_req" -v ir_total="$s3_ir_total" 'BEGIN { diff = ir_req - ir_total / 200; if (diff < 0) diff = -diff; exit (ir_total > 0 && diff <= 0.051 ? 0 : 1) }'; then
        printf 'FAIL tables-s3: H1 callgrind summary row %d Ir/req %s violates abs(Ir/req - Ir total / 200) <= 0.051\n' "$((s3_i + 1))" "$s3_ir_req" >&2
        bad=1
      fi
      if ! awk -v alloc_req="$s3_alloc_req" -v alloc_ir="$s3_alloc_ir" 'BEGIN { diff = alloc_req - alloc_ir / 200; if (diff < 0) diff = -diff; exit (alloc_ir > 0 && diff <= 0.051 ? 0 : 1) }'; then
        printf 'FAIL tables-s3: H1 callgrind summary row %d alloc Ir/req %s violates abs(alloc Ir/req - alloc Ir / 200) <= 0.051\n' "$((s3_i + 1))" "$s3_alloc_req" >&2
        bad=1
      fi
    else
      printf 'FAIL tables-s3: H1 callgrind summary row %d ratio fields not numeric\n' "$((s3_i + 1))" >&2
      bad=1
    fi
  done
  return "$bad"
}

s3_check_tables() {
  local path="$1" section bad=0
  if [ ! -f "$path" ]; then
    printf 'FAIL tables-s3: %s does not exist\n' "$path" >&2
    return 1
  fi
  section="$(s3_section "$path")"
  if [ -z "$section" ]; then
    printf 'FAIL tables-s3: recorded v0.26.0 final verification section missing or empty\n' >&2
    return 1
  fi
  s3_validate_oldshape_meta "$section" || bad=1
  s3_validate_oldshape_table "$section" || bad=1
  s3_validate_cg_meta_blocks "$section" || bad=1
  s3_validate_h1cg_summary "$section" || bad=1
  return "$bad"
}

s3_guard_section_process_vocab() {
  s3_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
s3_guard_section_local_path() {
  s3_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/'
}
s3_guard_section_escape() {
  s3_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
s3_guard_section_artifacts_v2() {
  s3_flat_section "$1" | grep -qF -- 'artifacts/V2'
}
s3_guard_section_contract_runner() {
  s3_flat_section "$1" | grep -qF -- 'contract runner'
}
s3_guard_section_tmp_path() {
  s3_flat_section "$1" | grep -qF -- '/tmp/'
}
s3_check_guards() {
  local path="$1" bad=0
  if [ ! -f "$path" ]; then
    printf 'FAIL guards-s3: %s does not exist\n' "$path" >&2
    return 1
  fi
  if [ -z "$(s3_section "$path")" ]; then
    printf 'FAIL guards-s3: recorded v0.26.0 final verification section missing or empty\n' >&2
    return 1
  fi
  if s3_guard_section_process_vocab "$path"; then
    printf 'FAIL guards-s3: process or plan vocabulary in recorded v0.26.0 final verification section\n' >&2
    bad=1
  fi
  if s3_guard_section_local_path "$path"; then
    printf 'FAIL guards-s3: machine-local path in recorded v0.26.0 final verification section\n' >&2
    bad=1
  fi
  if s3_guard_section_escape "$path"; then
    printf 'FAIL guards-s3: escape artifact in recorded v0.26.0 final verification section\n' >&2
    bad=1
  fi
  if s3_guard_section_artifacts_v2 "$path"; then
    printf 'FAIL guards-s3: run-artifact path in recorded v0.26.0 final verification section\n' >&2
    bad=1
  fi
  if s3_guard_section_contract_runner "$path"; then
    printf 'FAIL guards-s3: contract runner phrase in recorded v0.26.0 final verification section\n' >&2
    bad=1
  fi
  if s3_guard_section_tmp_path "$path"; then
    printf 'FAIL guards-s3: /tmp/ literal in recorded v0.26.0 final verification section\n' >&2
    bad=1
  fi
  return "$bad"
}
s3_emit_clean_fixture() {
  local s3_line s3_needle s3_side_cell
  local -a s3_fields=()
  cat <<'S3_CLEAN_INTRO'
# H1 verification fixture

The current LeanIn pin is `v0.37.0` at commit `2e26b6a4ba14334a3b6ccef70828019dda986a52`. The historical LeanIn `v0.26.0` final re-run is recorded under **Recorded workstation development-loop final verification (LeanIn v0.26.0)**, while the earlier baselines remain as history.
S3_CLEAN_INTRO
  printf '%s\n\n' "$s3_intro_pointer"
  cat <<'S3_CLEAN_SECTIONS'
## Construction

Construction text.

## Exact repo-root commands

Command text.

## Output grammar

Output grammar text.

## Callgrind gate and instrumentation window

Callgrind gate text.

## Recorded workstation development-loop baseline

oldshape-meta timestamp=2026-12-18T15:31:21Z
cg Ir total=49834517 requests=200 ir_per_req=249172.6
cg Ir total=47317231 requests=200 ir_per_req=236586.2
| h1-shared | d1 | 1 | 68375 | 5000.5 | 13673.62 |
oldshape-meta arms=h1-shared,h1-compat,node-h1

## Recorded workstation development-loop final verification (LeanIn v0.26.0)

5d6443d6fc0a3c42b9068834e38724ac36b1b2d4
oldshape-meta timestamp=2026-12-19T07:20:55Z
| h1-shared | d1 | 1 | 216820 | 5000.0 | 43364.20 | req/s = requests * 1000 / elapsed_ms |
-7,072,443 Ir (-34.2%)
-11,062,636 Ir (-34.9%)
2026-12-19T07:23:24Z
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered
nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat

S3_CLEAN_SECTIONS
  printf '%s\n\n' "$s3_heading"
  while IFS= read -r s3_line; do
    [ -z "$s3_line" ] && continue
    s3_needle="${s3_line#*@@@}"
    printf '%s\n' "$s3_needle"
  done <<<"$(s3_fact_needles)"
  printf '\n'
  while IFS= read -r s3_line; do
    [ -z "$s3_line" ] && continue
    printf '%s\n' "$s3_line"
  done <<<"$(s3_command_needles)"
  printf '\n'
  s2_oldshape_meta_lines
  printf '\n'
  s2_emit_simple_table "$s3_oldshape_header" 7 "$(s2_oldshape_rows)" "$s2_oldshape_unit"
  printf '\n'
  s3_expected_cg_meta_blocks
  printf '\n'
  printf '%s\n' "$s3_h1cg_header"
  s2_emit_delim 9
  while IFS= read -r s3_line; do
    [ -z "$s3_line" ] && continue
    IFS='|' read -r -a s3_fields <<<"$s3_line"
    if [ "${s3_fields[1]}" = "before" ]; then
      s3_side_cell='before (v0.23.0)'
    else
      s3_side_cell='after (v0.26.1)'
    fi
    printf '| %s | %s | %s | %s | %s | %s | %s | %s | %s |\n' \
      "${s3_fields[0]}" "$s3_side_cell" "${s3_fields[2]}" "${s3_fields[3]}" "${s3_fields[4]}" \
      "${s3_fields[5]}" "${s3_fields[6]}" "$s2_cg_ir_unit" "$s2_cg_alloc_unit"
  done <<<"$(s2_h1cg_rows)"
  printf '\n'
  cat <<'S3_CLEAN_TAIL'
## Historical old LeanIn reference

row above is 236586.2 Ir/req and `h1-shared` is 249172.6 Ir/req on this host. obtain LeanIn at commit `554e3b0`; about 238.6k Ir/req versus 48.4k Ir/req. packages/http-server-leanin/README.md

## Attribution

Attribution text.

## Limits

Final measured rows and `AGENTS.md` entries are recorded under **Recorded workstation development-loop final verification (LeanIn v0.26.0)** above and in `docs/PERFORMANCE.md`; this fixture records the construction.
S3_CLEAN_TAIL
  printf '%s\n\n' "$s3_limits_pointer"
  cat <<'S3_CLEAN_HIST'
## Historical benchmark naming

Historical benchmark naming text.
S3_CLEAN_HIST
}

s3_control_tmp="$(mktemp -d)"
s3_control_clean="$s3_control_tmp/clean.md"
s3_control_fail=0
s3_emit_clean_fixture >"$s3_control_clean"
s3_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = "dirty-fail" ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then
      ok=0
    fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then
      ok=0
    fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-s3: %s detector result unexpected\n' "$name" >&2
    s3_control_fail=1
    return 0
  fi
  printf 'PASS self-control-s3: %s\n' "$name"
}
s3_control_check clean-headings s3_check_headings "$s3_control_clean" "$s3_control_clean" clean-pass
s3_control_check clean-facts s3_check_facts "$s3_control_clean" "$s3_control_clean" clean-pass
s3_control_check clean-commands s3_check_commands "$s3_control_clean" "$s3_control_clean" clean-pass
s3_control_check clean-tables s3_check_tables "$s3_control_clean" "$s3_control_clean" clean-pass
s3_control_check clean-preserved s3_check_old_preserved "$s3_control_clean" "$s3_control_clean" clean-pass
s3_control_check clean-guards s3_check_guards "$s3_control_clean" "$s3_control_clean" clean-pass

awk -v h="$s3_heading" '$0 == h {next} {print}' "$s3_control_clean" >"$s3_control_tmp/dirty-missing-heading.md"
s3_control_check missing-new-heading s3_check_headings "$s3_control_tmp/dirty-missing-heading.md" "$s3_control_clean" dirty-fail
awk -v prev="$s3_prev_heading" -v new="$s3_heading" '$0 == prev {print new; next} $0 == new {print prev; next} {print}' "$s3_control_clean" >"$s3_control_tmp/dirty-order-heading.md"
s3_control_check wrong-heading-order s3_check_headings "$s3_control_tmp/dirty-order-heading.md" "$s3_control_clean" dirty-fail
awk 'index($0,"production and bench code final") == 0 {print}' "$s3_control_clean" >"$s3_control_tmp/dirty-fact.md"
s3_control_check missing-new-fact s3_check_facts "$s3_control_tmp/dirty-fact.md" "$s3_control_clean" dirty-fail
sed 's/766d720d0cc55416b634772b192f807265c2e6c2/0000000000000000000000000000000000000000/g' "$s3_control_clean" >"$s3_control_tmp/dirty-pin.md"
s3_control_check altered-measured-pin s3_check_facts "$s3_control_tmp/dirty-pin.md" "$s3_control_clean" dirty-fail
awk 'index($0,"reference-instance-pending") == 0 {print}' "$s3_control_clean" >"$s3_control_tmp/dirty-refpending.md"
s3_control_check missing-reference-pending s3_check_facts "$s3_control_tmp/dirty-refpending.md" "$s3_control_clean" dirty-fail
awk -v s="$s3_intro_pointer" '$0 == s {next} {print}' "$s3_control_clean" >"$s3_control_tmp/dirty-intro.md"
s3_control_check missing-intro-pointer s3_check_old_preserved "$s3_control_tmp/dirty-intro.md" "$s3_control_clean" dirty-fail
awk -v s="$s3_limits_pointer" '$0 == s {next} {print}' "$s3_control_clean" >"$s3_control_tmp/dirty-limits.md"
s3_control_check missing-limits-pointer s3_check_old_preserved "$s3_control_tmp/dirty-limits.md" "$s3_control_clean" dirty-fail
awk 'index($0,"180495") == 0 {print}' "$s3_control_clean" >"$s3_control_tmp/dirty-row-count.md"
s3_control_check wrong-oldshape-row-count s3_check_tables "$s3_control_tmp/dirty-row-count.md" "$s3_control_clean" dirty-fail
sed 's#36095.92#36095.91#' "$s3_control_clean" >"$s3_control_tmp/dirty-oldshape-row.md"
s3_control_check wrong-oldshape-row-value s3_check_tables "$s3_control_tmp/dirty-oldshape-row.md" "$s3_control_clean" dirty-fail
sed 's#req/s = requests \* 1000 / elapsed_ms#synthetic unit#' "$s3_control_clean" >"$s3_control_tmp/dirty-unit.md"
s3_control_check wrong-oldshape-unit-cell s3_check_tables "$s3_control_tmp/dirty-unit.md" "$s3_control_clean" dirty-fail
sed 's#-7,090,395 Ir (-34.3%)#-7,090,395 Ir (-34.2%)#' "$s3_control_clean" >"$s3_control_tmp/dirty-delta.md"
s3_control_check wrong-callgrind-delta s3_check_facts "$s3_control_tmp/dirty-delta.md" "$s3_control_clean" dirty-fail
sed 's#cg-meta timestamp=2026-12-20T08:03:07Z#cg-meta timestamp=2026-12-20T08:03:08Z#' "$s3_control_clean" >"$s3_control_tmp/dirty-cg-ts.md"
s3_control_check wrong-cg-meta-timestamp s3_check_tables "$s3_control_tmp/dirty-cg-ts.md" "$s3_control_clean" dirty-fail
sed 's#callgrind.h1-single-pinned-buffered.out#callgrind.synthetic.out#' "$s3_control_clean" >"$s3_control_tmp/dirty-cg-profile.md"
s3_control_check wrong-cg-meta-profile s3_check_tables "$s3_control_tmp/dirty-cg-profile.md" "$s3_control_clean" dirty-fail
sed 's#cg Ir total=49834517 requests=200 ir_per_req=249172.6#cg Ir total=49834517 requests=200 ir_per_req=249172.7#' "$s3_control_clean" >"$s3_control_tmp/dirty-old-fact.md"
s3_control_check altered-old-fact s3_check_old_preserved "$s3_control_tmp/dirty-old-fact.md" "$s3_control_clean" dirty-fail
sed 's#| h1-shared | d1 | 1 | 216820#| h1-shared | d1 | 1 | 216821#' "$s3_control_clean" >"$s3_control_tmp/dirty-old-row.md"
s3_control_check altered-old-final-row s3_check_old_preserved "$s3_control_tmp/dirty-old-row.md" "$s3_control_clean" dirty-fail
awk 'index($0,"The before arm label h1-shared is the legacy accepted alias") == 0 {print}' "$s3_control_clean" >"$s3_control_tmp/dirty-legacy.md"
s3_control_check missing-legacy-alias s3_check_facts "$s3_control_tmp/dirty-legacy.md" "$s3_control_clean" dirty-fail
sed 's#| arm | side | Ir total |#| arm | side | Instructions |#' "$s3_control_clean" >"$s3_control_tmp/dirty-header.md"
s3_control_check wrong-table-header s3_check_tables "$s3_control_tmp/dirty-header.md" "$s3_control_clean" dirty-fail
awk -v h="$s3_heading" '$0 == h {print; print "planner"; next} {print}' "$s3_control_clean" >"$s3_control_tmp/dirty-vocab.md"
s3_control_check new-section-vocab s3_check_guards "$s3_control_tmp/dirty-vocab.md" "$s3_control_clean" dirty-fail
awk -v h="$s3_heading" '$0 == h {print; print "/home/maren/example"; next} {print}' "$s3_control_clean" >"$s3_control_tmp/dirty-path.md"
s3_control_check new-section-local-path s3_check_guards "$s3_control_tmp/dirty-path.md" "$s3_control_clean" dirty-fail
awk -v h="$s3_heading" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$s3_control_clean" >"$s3_control_tmp/dirty-escape.md"
s3_control_check new-section-escape s3_check_guards "$s3_control_tmp/dirty-escape.md" "$s3_control_clean" dirty-fail
awk -v h="$s3_heading" '$0 == h {print; print "artifacts/V2/example.log"; next} {print}' "$s3_control_clean" >"$s3_control_tmp/dirty-artifacts.md"
s3_control_check new-section-artifacts-v2 s3_check_guards "$s3_control_tmp/dirty-artifacts.md" "$s3_control_clean" dirty-fail
awk -v h="$s3_heading" '$0 == h {print; print "contract runner"; next} {print}' "$s3_control_clean" >"$s3_control_tmp/dirty-contract-runner.md"
s3_control_check new-section-contract-runner s3_check_guards "$s3_control_tmp/dirty-contract-runner.md" "$s3_control_clean" dirty-fail
awk -v h="$s3_heading" '$0 == h {print; print "/tmp/example"; next} {print}' "$s3_control_clean" >"$s3_control_tmp/dirty-tmp.md"
s3_control_check new-section-tmp-path s3_check_guards "$s3_control_tmp/dirty-tmp.md" "$s3_control_clean" dirty-fail
rm -rf -- "$s3_control_tmp"
if [ "$s3_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-s3: H1 cross-document detector controls failed\n' >&2
  fail=1
fi
group_fail=0
if ! s3_check_headings "$s3_doc"; then
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-s3: H1-VERIFICATION headings present once in required order with new heading between old final and historical old LeanIn\n'
fi
group_fail=0
if ! s3_check_facts "$s3_doc"; then
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facts-s3: new H1 verification section measured state, host/scope/tool facts, commands/raw paths, oldshape/callgrind facts, deltas, legacy alias, and limits/cadence facts present\n'
fi
group_fail=0
if ! s3_check_commands "$s3_doc"; then
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS commands-s3: H1 old-shape, before-tree, final callgrind, and shape-contract commands recorded\n'
fi
group_fail=0
if ! s3_check_tables "$s3_doc"; then
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS tables-s3: oldshape 15-line meta and 27 rows, four cg-meta blocks, and 4-row callgrind summary with exact values/units/deltas present\n'
fi
group_fail=0
if ! s3_check_old_preserved "$s3_doc"; then
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS preserved-s3: existing H1 headings/order, intro/Limits pointers, and old preserved facts remain present\n'
fi
group_fail=0
if ! s3_check_guards "$s3_doc"; then
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-s3: new H1 verification section clean of process vocabulary, machine-local paths, and escape artifacts\n'
fi
# --- Recorded LeanIn v0.28.1 pin adoption and runtime verification ---
nv_heading='## Recorded LeanIn v0.28.1 pin adoption and runtime verification'
nv_prev_heading='## Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)'
nv_matched_heading='## Recorded workstation development-loop matched-worker serving matrix (2026-12-21)'
nv_current_heading='## Recorded LeanIn v0.29.0 pin adoption and runtime verification'
nv_latest_heading='## Recorded LeanIn v0.29.1 pin adoption and runtime verification'
nv_latest2_heading='## Recorded LeanIn v0.29.2 pin adoption and runtime verification'
nv_latest3_heading='## Recorded LeanIn v0.29.3 pin adoption and runtime verification'
nv_hist_heading='## Historical benchmark naming'
nv_repro_heading='## Reproducing'
nv_open_pin='The current LeanIn pin is `v0.37.0` at commit `2e26b6a4ba14334a3b6ccef70828019dda986a52`.'
nv_open_sctls='The current `sc_tls` pin is `v0.9.0`'
nv_open_pointer='**Recorded LeanIn v0.37.0 pin adoption and runtime verification**'
nv_open_preserved_pointer_c360='**Recorded LeanIn v0.36.0 pin adoption and runtime verification**'
nv_open_preserved_pointer_c35='**Recorded LeanIn v0.35.0 pin adoption and runtime verification**'
nv_open_preserved_pointer_c342='**Recorded LeanIn v0.34.2 pin adoption and runtime verification**'
nv_open_preserved_pointer_c341='**Recorded LeanIn v0.34.1 pin adoption and runtime verification**'
nv_open_preserved_pointer_c34='**Recorded LeanIn v0.34.0 pin adoption and runtime verification**'
nv_open_preserved_pointer_c298='**Recorded LeanIn v0.30.0 pin adoption and runtime verification**'
nv_open_preserved_pointer_c297='**Recorded LeanIn v0.29.3 pin adoption and runtime verification**'
nv_open_preserved_pointer='**Recorded LeanIn v0.28.1 pin adoption and runtime verification**'
nv_open_preserved_pointer_c29='**Recorded LeanIn v0.29.0 pin adoption and runtime verification**'
nv_open_preserved_pointer_c295='**Recorded LeanIn v0.29.1 pin adoption and runtime verification**'
nv_open_preserved_pointer_c296='**Recorded LeanIn v0.29.2 pin adoption and runtime verification**'
nv_stale_open_pin='The current LeanIn pin is `v0.26.1`'
nv_stale_open_pin_v028='The current LeanIn pin is `v0.28.1`'
nv_stale_open_pin_v029='The current LeanIn pin is `v0.29.0`'
nv_stale_open_pin_v0291='The current LeanIn pin is `v0.29.1`'
nv_stale_open_pin_v0292='The current LeanIn pin is `v0.29.2`'
nv_stale_open_pin_v0293='The current LeanIn pin is `v0.29.3`'
nv_stale_open_pin_v030='The current LeanIn pin is `v0.30.0`'
nv_stale_open_pin_v034='The current LeanIn pin is `v0.34.0`'
nv_stale_open_pin_v0341='The current LeanIn pin is `v0.34.1`'
nv_stale_open_pin_v0342='The current LeanIn pin is `v0.34.2`'
nv_stale_open_pin_v0350='The current LeanIn pin is `v0.35.0`'
nv_stale_open_pin_v0360='The current LeanIn pin is `v0.36.0`'
nv_stale_measured_state='Measured code state is `e2d870c199b572aa557889b2492f2d1c3de44547`'
nv_stale_at_measured_state='at measured code state `e2d870c199b572aa557889b2492f2d1c3de44547`'

nv_section() {
  awk -v h="$nv_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
nv_flat_section() {
  nv_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
nv_opening_flat() {
  awk '/^## Construction$/{exit} {print}' "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}

nv_fact_needles() {
  cat <<'NV_FACTS'
measured-state@@@Measured production and bench code state is `b6a3b1f02e3fa671f450d31ffcb4e405349f9807` (production and bench code final)
measured-composition@@@base `e2d870c199b572aa557889b2492f2d1c3de44547` plus pin commit `6986787805eecc05e22e745daea75f9be8f21e99` and loader/contracts commit `b6a3b1f02e3fa671f450d31ffcb4e405349f9807`
measured-docs@@@documentation was recorded at `23889a14d1b83684bdf8448ec42853c491eb9b94`
leanin-pin@@@LeanIn `v0.28.1` at commit `4f6a2556b3f403a14d7bd8c5ce3f7f0a1b1021f3`
sctls-pin@@@sc_tls `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2`
host@@@Host `guanyin`, Linux `6.18.68` x86_64
scope@@@systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 -p CPUQuota=400%
scope-actual@@@without a separate scope
lean-version@@@Lean 4.35.0 commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`
node-version@@@Node `v24.21.0`
h2load-version@@@h2load `nghttp2/1.70.0`
stress-command@@@bash stress.sh <binary> 2 10 1 1
eof-command@@@bash test_idle_eof2.sh
stress-outcome@@@no SIGSEGV, no exit 139, no server hang, and server exit 0 on stdin EOF
eof-iterations@@@4 iterations
eof-workers@@@workers=2
eof-outcome@@@`EXITED rc=0` in every iteration
eof-no-hang@@@no hang or core
affected-http-server@@@http-server-leanin
affected-transport-leanin@@@transport-leanin
affected-transport-std@@@transport-std
affected-websocket-leanin@@@websocket-leanin
affected-suite@@@tests/suite
affected-result@@@affected contracts exited 0
full-gate-result@@@standard full gate exited 0
import-closure-result@@@root Http import closure exited 0
opaque-result@@@opaque-connection contract holds
limits-workstation@@@workstation development-loop
limits-host@@@shared host
limits-values@@@values are recorded, never asserted
limits-canonical@@@no release or canonical claim
cadence@@@Re-measure this section whenever the LeanIn pin, loader commands, or bench-serving changes.
NV_FACTS
}

nv_command_needles() {
  cat <<'NV_COMMANDS'
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving && lake build bench-h1-compat'
bash stress.sh <binary> 2 10 1 1
bash test_idle_eof2.sh
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
NV_COMMANDS
}

nv_check_opening() {
  local path="$1" flat bad=0
  flat="$(nv_opening_flat "$path")"
  if [[ $flat != *"$nv_open_pin"* ]]; then
    printf 'FAIL opening-nv: current LeanIn v0.36.0 pin statement missing or altered in PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat != *"$nv_open_sctls"* ]]; then
    printf 'FAIL opening-nv: current sc_tls v0.9.0 pin statement missing or altered in PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat != *"$nv_open_pointer"* ]]; then
    printf 'FAIL opening-nv: pointer to the recorded v0.36.0 pin adoption section missing from PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat != *"$nv_open_preserved_pointer_c360"* ]]; then
    printf 'FAIL opening-nv: preserved pointer to the recorded v0.36.0 pin adoption section missing from PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat != *"$nv_open_preserved_pointer_c35"* ]]; then
    printf 'FAIL opening-nv: preserved pointer to the recorded v0.35.0 pin adoption section missing from PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat != *"$nv_open_preserved_pointer_c342"* ]]; then
    printf 'FAIL opening-nv: preserved pointer to the recorded v0.34.2 pin adoption section missing from PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat != *"$nv_open_preserved_pointer_c341"* ]]; then
    printf 'FAIL opening-nv: preserved pointer to the recorded v0.34.1 pin adoption section missing from PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat != *"$nv_open_preserved_pointer_c34"* ]]; then
    printf 'FAIL opening-nv: preserved pointer to the recorded v0.34.0 pin adoption section missing from PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat != *"$nv_open_preserved_pointer_c298"* ]]; then
    printf 'FAIL opening-nv: preserved pointer to the recorded v0.30.0 pin adoption section missing from PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat != *"$nv_open_preserved_pointer_c296"* ]]; then
    printf 'FAIL opening-nv: preserved pointer to the recorded v0.29.2 pin adoption section missing from PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat != *"$nv_open_preserved_pointer_c297"* ]]; then
    printf 'FAIL opening-nv: preserved pointer to the recorded v0.29.3 pin adoption section missing from PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat != *"$nv_open_preserved_pointer_c295"* ]]; then
    printf 'FAIL opening-nv: preserved pointer to the recorded v0.29.1 pin adoption section missing from PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat != *"$nv_open_preserved_pointer_c29"* ]]; then
    printf 'FAIL opening-nv: preserved pointer to the recorded v0.29.0 pin adoption section missing from PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat != *"$nv_open_preserved_pointer"* ]]; then
    printf 'FAIL opening-nv: preserved pointer to the recorded v0.28.1 pin adoption section missing from PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat == *"$nv_stale_open_pin"* ]] || [[ $flat == *"$nv_stale_open_pin_v028"* ]] || [[ $flat == *"$nv_stale_open_pin_v029"* ]] || [[ $flat == *"$nv_stale_open_pin_v0291"* ]] || [[ $flat == *"$nv_stale_open_pin_v0292"* ]] || [[ $flat == *"$nv_stale_open_pin_v0293"* ]] || [[ $flat == *"$nv_stale_open_pin_v030"* ]] || [[ $flat == *"$nv_stale_open_pin_v034"* ]] || [[ $flat == *"$nv_stale_open_pin_v0341"* ]] || [[ $flat == *"$nv_stale_open_pin_v0342"* ]] || [[ $flat == *"$nv_stale_open_pin_v0350"* ]] || [[ $flat == *"$nv_stale_open_pin_v0360"* ]]; then
    printf 'FAIL opening-nv: stale current LeanIn pin statement remains in PERFORMANCE opening\n' >&2
    bad=1
  fi
  if [[ $flat == *"$nv_stale_at_measured_state"* ]]; then
    printf 'FAIL opening-nv: stale measured code state e2d870c statement remains in PERFORMANCE opening\n' >&2
    bad=1
  fi
  return "$bad"
}

nv_check_headings() {
  local path="$1" bad=0 count prev_line new_line matched_line current_line latest_line latest2_line hist_line repro_line
  count="$(grep -cxF -- "$nv_heading" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-nv: recorded v0.28.1 pin adoption heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    bad=1
  fi
  prev_line="$(awk -v h="$nv_prev_heading" '$0 == h {print NR; exit}' "$path")"
  new_line="$(awk -v h="$nv_heading" '$0 == h {print NR; exit}' "$path")"
  matched_line="$(awk -v h="$nv_matched_heading" '$0 == h {print NR; exit}' "$path")"
  current_line="$(awk -v h="$nv_current_heading" '$0 == h {print NR; exit}' "$path")"
  latest_line="$(awk -v h="$nv_latest_heading" '$0 == h {print NR; exit}' "$path")"
  latest2_line="$(awk -v h="$nv_latest2_heading" '$0 == h {print NR; exit}' "$path")"
  hist_line="$(awk -v h="$nv_hist_heading" '$0 == h {print NR; exit}' "$path")"
  repro_line="$(awk -v h="$nv_repro_heading" '$0 == h {print NR; exit}' "$path")"
  if [ -z "$prev_line" ] || [ -z "$new_line" ] || [ -z "$matched_line" ] || [ -z "$current_line" ] || [ -z "$latest_line" ] || [ -z "$latest2_line" ] || [ -z "$hist_line" ] || [ -z "$repro_line" ]; then
    printf 'FAIL headings-nv: required headings missing for line order (final verification, v0.28.1 pin adoption, matched-worker matrix, v0.29.0 pin adoption, v0.29.1 pin adoption, v0.29.2 pin adoption, Historical benchmark naming, Reproducing)\n' >&2
    bad=1
  elif ! { [ "$prev_line" -lt "$new_line" ] && [ "$new_line" -lt "$matched_line" ] && [ "$matched_line" -lt "$current_line" ] && [ "$current_line" -lt "$latest_line" ] && [ "$latest_line" -lt "$latest2_line" ] && [ "$latest2_line" -lt "$hist_line" ] && [ "$hist_line" -lt "$repro_line" ]; }; then
    printf 'FAIL headings-nv: heading line order invalid (final verification %s, v0.28.1 pin adoption %s, matched-worker %s, v0.29.0 pin adoption %s, v0.29.1 pin adoption %s, v0.29.2 pin adoption %s, Historical benchmark naming %s, Reproducing %s)\n' \
      "$prev_line" "$new_line" "$matched_line" "$current_line" "$latest_line" "$latest2_line" "$hist_line" "$repro_line" >&2
    bad=1
  fi
  if [ -z "$(nv_section "$path")" ]; then
    printf 'FAIL headings-nv: recorded v0.28.1 pin adoption section is empty or missing\n' >&2
    bad=1
  fi
  return "$bad"
}

nv_check_facts() {
  local path="$1" flat bad=0 line label needle
  flat="$(nv_flat_section "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-nv: recorded v0.28.1 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL facts-nv: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<<"$(nv_fact_needles)"
  if [[ $flat == *"$nv_stale_measured_state"* ]]; then
    printf 'FAIL facts-nv: stale measured code state e2d870c sentence remains in PERFORMANCE section\n' >&2
    bad=1
  fi
  if [[ $flat == *"$nv_stale_at_measured_state"* ]]; then
    printf 'FAIL facts-nv: stale at measured code state e2d870c phrase remains in PERFORMANCE section\n' >&2
    bad=1
  fi
  return "$bad"
}

nv_check_commands() {
  local path="$1" section bad=0 needle
  section="$(nv_section "$path")"
  if [ -z "$section" ]; then
    printf 'FAIL commands-nv: recorded v0.28.1 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r needle; do
    [ -z "$needle" ] && continue
    if ! printf '%s\n' "$section" | grep -qF -- "$needle"; then
      printf 'FAIL commands-nv: missing recorded command: %s\n' "$needle" >&2
      bad=1
    fi
  done <<<"$(nv_command_needles)"
  return "$bad"
}

nv_guard_process_vocab() {
  nv_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
nv_guard_local_path() {
  nv_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/'
}
nv_guard_escape() {
  nv_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
nv_guard_tmp_path() {
  nv_section "$1" | grep -qF -- '/tmp/'
}
nv_check_guards() {
  local path="$1" bad=0
  if [ -z "$(nv_section "$path")" ]; then
    printf 'FAIL guards-nv: recorded v0.28.1 pin adoption section missing or empty\n' >&2
    return 1
  fi
  if nv_guard_process_vocab "$path"; then
    printf 'FAIL guards-nv: process or plan vocabulary in recorded v0.28.1 pin adoption section\n' >&2
    bad=1
  fi
  if nv_guard_local_path "$path"; then
    printf 'FAIL guards-nv: machine-local or scratch path in recorded v0.28.1 pin adoption section\n' >&2
    bad=1
  fi
  if nv_guard_escape "$path"; then
    printf 'FAIL guards-nv: escape artifact in recorded v0.28.1 pin adoption section\n' >&2
    bad=1
  fi
  if nv_guard_tmp_path "$path"; then
    printf 'FAIL guards-nv: /tmp/ literal in recorded v0.28.1 pin adoption section\n' >&2
    bad=1
  fi
  return "$bad"
}

# --- Recorded LeanIn v0.29.0 pin adoption and runtime verification ---
c29_heading="$nv_current_heading"
c29_prev_heading="$nv_matched_heading"
c29_hist_heading="$nv_hist_heading"
c29_repro_heading="$nv_repro_heading"
c29_stale_pin='LeanIn `v0.28.1` at commit `4f6a2556b3f403a14d7bd8c5ce3f7f0a1b1021f3`'
c29_section() {
  awk -v h="$c29_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
c29_flat_section() {
  c29_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
c29_fact_needles() {
  cat <<'C29_FACTS'
measured-state@@@Measured production and bench code state is `d1aa05eeeca52703b79792daaf3b930afcec08ab` (production and bench code final)
measured-composition@@@base `7f6cefb02c9b9ea7777abb971341494657969195` plus commits `3a7e97e0b344d387a2604f463301e3cbfccc038d`
measured-composition-src@@@`0e2a5a314a52ac32032ddb4f6d537a20c3f1e1a1`
measured-composition-bench@@@`d1aa05eeeca52703b79792daaf3b930afcec08ab`
docs-state@@@documentation is recorded on top of that code state
leanin-pin@@@LeanIn `v0.29.0` at commit `494592a7937e45527a676d200f78b5e298e671c5`
sctls-pin@@@`sc_tls` `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2`
six-declarations@@@Six lakefiles declare LeanIn directly at `v0.29.0`
bench-lakefile@@@`bench/lakefile.lean`
suite-lakefile@@@`tests/suite/lakefile.lean`
contracts-lakefile@@@`packages/http-server-leanin/check/contracts/lakefile.lean`
six-manifests@@@The six LeanIn-bearing manifests
inherited-false@@@`inherited: false`
core-path@@@`.lake/packages/leanin/leanin-core`
core-inherited@@@`inherited: true`
no-proofs@@@no `«leanin-core-proofs»` entry
materialized-head@@@materialized LeanIn checkout reads back HEAD `494592a7937e45527a676d200f78b5e298e671c5` and exact tag `v0.29.0`
upstream-sc-tls@@@declares no `sc_tls` requirement
loader@@@`libleanin_LeanIn.so`
issue-285@@@#285
issue-291@@@#291
issue-290@@@#290
issue-292@@@#292
issue-293@@@#293
issue-294@@@#294
carried-286-287@@@carried #286/#287
deferred-278@@@#278 is deferred
no-adaptation@@@no downstream production Lean source adaptation is needed
no-new-feature@@@no new HTTP feature is adopted
host@@@Host `guanyin`, Linux `6.18.68` x86_64
host-nproc@@@`nproc=32`
host-load@@@`3.58 4.09 3.90`
scope-actual@@@without a separate scope
lean-version@@@Lean 4.35.0 commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`
node-version@@@Node `v24.21.0`
h2load-version@@@h2load `nghttp2/1.70.0`
bench-build@@@411 jobs
stress-command@@@bash stress.sh <binary> 2 10 1 1
eof-command@@@bash test_idle_eof2.sh
stress-outcome@@@no SIGSEGV, no exit 139, no server hang, and server exit 0 on stdin EOF
stress-counts@@@105104, 98963, 99585, 98393, 99256, 103863, 97400, 101801, 98020 and 94307 (996692 succeeded requests total)
eof-iterations@@@4 iterations
eof-workers@@@workers=2
eof-outcome@@@`EXITED rc=0` in every iteration
eof-no-hang@@@no hang or core
full-gate-build@@@root build 51 jobs
full-gate-checks@@@eight `tests/*/Check.lean` checks all assertions passed with 1924 PASS lines
full-gate-suite-build@@@`tests/suite` build 443 jobs
full-gate-suite@@@199 suite PASS rows
full-gate-result@@@total PASS=2123 FAIL=0 GAP=0
import-closure-result@@@Root Http import closure: exit 0 with 6 PASS
import-closure-modules@@@49 discovered modules resolved
import-closure-746@@@746-module transitive closure contains no LeanIn or Std.Async module
import-closure-h2@@@2113 `Http.H2`-family declarations reference no forbidden effects
contracts-result@@@Focused contracts all exited 0 (21 executables)
contracts-http-server@@@h1-route-fastpath (1119 PASS)
contracts-transport@@@OutboundPinnedRecv
contracts-suite@@@spawnshelltrace
contracts-websocket@@@SocketStreamRecv (29 PASS)
limits-workstation@@@workstation development-loop results on a shared host
limits-values@@@values are recorded, never asserted
limits-canonical@@@make no release or canonical claim
limits-history@@@Historical v0.28.1 and earlier sections and rows remain preserved as history
cadence@@@Re-measure this section whenever the LeanIn pin, loader commands, or bench-serving
C29_FACTS
}

c29_command_needles() {
  cat <<'C29_COMMANDS'
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving && lake build bench-h1-compat'
bash stress.sh <binary> 2 10 1 1
bash test_idle_eof2.sh
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
C29_COMMANDS
}

c29_check_headings() {
  local path="$1" bad=0 count prev_line current_line hist_line repro_line
  count="$(grep -cxF -- "$c29_heading" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-c29: recorded v0.29.0 pin adoption heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    bad=1
  fi
  prev_line="$(awk -v h="$c29_prev_heading" '$0 == h {print NR; exit}' "$path")"
  current_line="$(awk -v h="$c29_heading" '$0 == h {print NR; exit}' "$path")"
  hist_line="$(awk -v h="$c29_hist_heading" '$0 == h {print NR; exit}' "$path")"
  repro_line="$(awk -v h="$c29_repro_heading" '$0 == h {print NR; exit}' "$path")"
  if [ -z "$prev_line" ] || [ -z "$current_line" ] || [ -z "$hist_line" ] || [ -z "$repro_line" ]; then
    printf 'FAIL headings-c29: required headings missing for line order (matched-worker matrix, v0.29.0 pin adoption, Historical benchmark naming, Reproducing)\n' >&2
    bad=1
  elif ! { [ "$prev_line" -lt "$current_line" ] && [ "$current_line" -lt "$hist_line" ] && [ "$hist_line" -lt "$repro_line" ]; }; then
    printf 'FAIL headings-c29: heading line order invalid (matched-worker %s, v0.29.0 pin adoption %s, Historical benchmark naming %s, Reproducing %s)\n' \
      "$prev_line" "$current_line" "$hist_line" "$repro_line" >&2
    bad=1
  fi
  if [ -z "$(c29_section "$path")" ]; then
    printf 'FAIL headings-c29: recorded v0.29.0 pin adoption section is empty or missing\n' >&2
    bad=1
  fi
  return "$bad"
}

c29_check_facts() {
  local path="$1" flat bad=0 line label needle
  flat="$(c29_flat_section "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-c29: recorded v0.29.0 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL facts-c29: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<<"$(c29_fact_needles)"
  if [[ $flat == *"$c29_stale_pin"* ]]; then
    printf 'FAIL facts-c29: stale v0.28.1 pin sentence remains in v0.29.0 PERFORMANCE section\n' >&2
    bad=1
  fi
  return "$bad"
}

c29_check_commands() {
  local path="$1" section bad=0 needle
  section="$(c29_section "$path")"
  if [ -z "$section" ]; then
    printf 'FAIL commands-c29: recorded v0.29.0 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r needle; do
    [ -z "$needle" ] && continue
    if ! printf '%s\n' "$section" | grep -qF -- "$needle"; then
      printf 'FAIL commands-c29: missing recorded command: %s\n' "$needle" >&2
      bad=1
    fi
  done <<<"$(c29_command_needles)"
  return "$bad"
}

c29_guard_process_vocab() {
  c29_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
c29_guard_local_path() {
  c29_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/'
}
c29_guard_escape() {
  c29_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
c29_guard_tmp_path() {
  c29_section "$1" | grep -qF -- '/tmp/'
}
c29_check_guards() {
  local path="$1" bad=0
  if [ -z "$(c29_section "$path")" ]; then
    printf 'FAIL guards-c29: recorded v0.29.0 pin adoption section missing or empty\n' >&2
    return 1
  fi
  if c29_guard_process_vocab "$path"; then
    printf 'FAIL guards-c29: process or plan vocabulary in recorded v0.29.0 pin adoption section\n' >&2
    bad=1
  fi
  if c29_guard_local_path "$path"; then
    printf 'FAIL guards-c29: machine-local or scratch path in recorded v0.29.0 pin adoption section\n' >&2
    bad=1
  fi
  if c29_guard_escape "$path"; then
    printf 'FAIL guards-c29: escape artifact in recorded v0.29.0 pin adoption section\n' >&2
    bad=1
  fi
  if c29_guard_tmp_path "$path"; then
    printf 'FAIL guards-c29: /tmp/ literal in recorded v0.29.0 pin adoption section\n' >&2
    bad=1
  fi
  return "$bad"
}

# --- Recorded LeanIn v0.29.1 pin adoption and runtime verification ---
c295_heading="$nv_latest_heading"
c295_prev_heading="$c29_heading"
c295_hist_heading="$nv_hist_heading"
c295_repro_heading="$nv_repro_heading"
c295_stale_pin='LeanIn `v0.29.0` at commit `494592a7937e45527a676d200f78b5e298e671c5`'
c295_section() {
  awk -v h="$c295_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
c295_flat_section() {
  c295_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
c295_fact_needles() {
  cat <<'C295_FACTS'
measured-state@@@Measured production and bench code state is `d959c089eb7eeed36c07e10958facf0579a3b2c6` (production and bench code final)
measured-composition-base@@@base `956c3f966fabea490f395e66dadb46ac9d89cae1`
measured-composition-pin@@@`8990e09bf0cd55e0633835c80a3fa8b2caa3e917` (pin declarations and manifests)
measured-composition-src@@@`d959c089eb7eeed36c07e10958facf0579a3b2c6` (comment-only current-pin source updates)
docs-state@@@documentation is recorded on top of that code state
leanin-pin@@@LeanIn `v0.29.1` at commit `1141cf43eb44188f6f35176e4cd71dced090b129`
release-merge@@@merge PR #296
release-commit@@@release commit `8487eea6a250cfb33ba32fc61457a80546fdc71d`
sctls-pin@@@`sc_tls` `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2` unchanged
six-declarations@@@Six lakefiles declare LeanIn directly at `v0.29.1`
bench-lakefile@@@`bench/lakefile.lean`
suite-lakefile@@@`tests/suite/lakefile.lean`
contracts-lakefile@@@`packages/http-server-leanin/check/contracts/lakefile.lean`
six-manifests@@@The six LeanIn-bearing manifests
inherited-false@@@`inherited: false`
core-path@@@`.lake/packages/leanin/leanin-core`
core-inherited@@@`inherited: true`
no-proofs@@@no `«leanin-core-proofs»` entry
materialized-head@@@materialized LeanIn checkout in all six packages reads back HEAD `1141cf43eb44188f6f35176e4cd71dced090b129` and exact tag `v0.29.1`
upstream-net@@@`LeanIn/Runtime/Net.lean`
upstream-net-symbols@@@`eagerSendGateOpen`, `chunksAfterPrefix` and `ownerLaneRefusalError` feed `sendOnDeliverRoute`, `sendAllOnDeliverRoute`, `send` and `sendAll`
upstream-io@@@`LeanIn/Runtime/Io.lean`
upstream-io-symbols@@@`OwnerWriteOutcome`, `OwnerWritePlan`, `ownerWriteOutcomeOf`, `ownerWritePlan`
upstream-io-externs@@@`np_ctx_owner_try_write`/`np_ctx_owner_try_writev` externs
upstream-netuv@@@`c/netuv.c`
upstream-guard@@@`write_guard` with `conn_write_order_kind`, `conn_write_claim`, `np_ctx_owner_try_write` and `np_ctx_owner_try_writev`
upstream-queue@@@queued write, writev, shutdown, close and rehome paths share the same pending guard
upstream-docs-release@@@`docs/releases/0.29.1.md`
upstream-docs-pinned@@@`docs/pinned-conn.md` (direct pinned sends and limits)
upstream-docs-interface@@@`docs/interface.md` (direct pinned sends)
upstream-tests-md@@@`tests/pinned-owner-lane-contract.md` (OWN9/OWN10)
upstream-tests-sh@@@`tests/pinned-owner-lane-contract.sh`
upstream-tests-files@@@`tests/pinned-owner-lane/OWN9-caller.lean`, `OWN9-measure.lean`, `OWN10-caller.lean`
upstream-perf@@@`docs/PERFORMANCE.md` P295.1-P295.6
lockfree@@@one synchronous owner-thread borrowed `uv_try_write`/`uv_try_writev` settles inline with the existing typed outcome and no per-send `Std.Mutex`/`Std.Condvar`, `Task.Join`, stop/raw/direct registry, `Leaf.watchCancel`, `sub_lock`/wake/`uv_async_send`/wake-all, or payload copy or malloc
write-guard@@@fixed per-connection native atomic write-order guard covers write, writev, shutdown, close and rehome ordering
fallback@@@Decline, `EAGAIN`, partial-prefix exact remainder (never resent), close, stop and cancel preserve the existing fallback engine unchanged
empty-foreign@@@Empty input is a no-op after the owner-lane refusal; a foreign lane is refused before socket work; explicit close reports `.io`, owner stop `.closed`, and context cancel `.cancelled`
callgrind-zero@@@zero forbidden increments per send in the fast modes except the bounded `-1 <= pthread_mutex_lock/unlock setup-floor increment <= 1` band
callgrind-arcs@@@fast export and `uv_try_write` +1000, and zero fast-export to forbidden arcs
callgrind-control@@@fallback-control affirmative control shows the detector symbols non-zero on the non-fast path
walltime@@@wall-time campaign is inconclusive: no throughput ratio or threshold claim is made
own9-own10@@@Upstream OWN9 and OWN10 selectors ran green at `v0.29.1` in a clean LeanIn checkout (exit 0, one validated record line each)
downstream-none@@@no executable direct `sendOnDeliverRoute`/`sendAllOnDeliverRoute` call sites exist downstream
downstream-server@@@`packages/http-server-leanin/HttpServerLeanin/Server.lean` (lines 1174, 1558, 1577-1581, 1594, 1687-1695 and others)
downstream-upgrade@@@`packages/http-server-leanin/HttpServerLeanin/Upgrade.lean:70`
downstream-h2conn@@@`packages/transport-leanin/TransportLeanin/Client/H2Connection.lean:284`
downstream-outbound@@@`packages/transport-leanin/TransportLeanin/H2/Outbound.lean:518`
downstream-async@@@`sendAsync`/`sendAllAsync` callers remain on the existing queued/machine-await path
downstream-nochange@@@No production source behavior changes, no HTTP route is adopted, and the H1P/H2A branches are untouched
residual-scope@@@the eager path covers only open/no-pending/owner-lane/live-route/context-cancel-unset/native-guard-admitted sends
residual-async@@@`sendAsync`/`sendAllAsync` are not on the eager path
residual-fallback@@@the fallback machinery is retained for decline, `EAGAIN`, partial-prefix remainder, close, stop and cancel
residual-nonrecall@@@accepted native bytes or prefix are non-recallable, with no lossless-cancelable write
residual-remainder@@@a partial remainder is exact and never resent
residual-proof@@@no general zero-copy, async-borrow or weak-memory proof
residual-own10@@@OWN10 assumes the 16 MiB parked-payload bound
residual-unreachable@@@the absent-lane and non-admitted ready-close start states are unreachable at the public pinned boundary
residual-wall@@@wall time is inconclusive
residual-cw7@@@upstream release notes record pre-existing CW7/RR8 documentation fixture failures unchanged at base and final (outside this patch)
host@@@Host `guanyin`, Linux `6.18.68` x86_64
host-nproc@@@`nproc=32`
host-load@@@`4.63 3.81 2.94`
scope-actual@@@without a separate scope
lean-version@@@Lean 4.35.0 commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`
node-version@@@Node `v24.22.3`
h2load-version@@@h2load `nghttp2/1.70.0`
bench-build@@@411 jobs
stress-command@@@bash stress.sh <binary> 2 10 1 1
eof-command@@@bash test_idle_eof2.sh
stress-outcome@@@no SIGSEGV, no exit 139, no server hang, and server exit 0 on stdin EOF
stress-counts@@@103774, 103895, 104829, 101712, 99810, 105834, 105365, 105545, 106832 and 104236 (1041832 succeeded requests total)
eof-iterations@@@4 iterations
eof-workers@@@workers=2
eof-outcome@@@`EXITED rc=0` in every iteration
eof-no-hang@@@no hang or core
full-gate-build@@@root build 51 jobs
full-gate-checks@@@eight `tests/*/Check.lean` checks all assertions passed with 1924 PASS lines
full-gate-suite-build@@@`tests/suite` build 443 jobs
full-gate-suite@@@199 suite PASS rows
full-gate-result@@@total PASS=2123 FAIL=0 GAP=0
import-closure-result@@@Root Http import closure: exit 0 with 6 PASS
import-closure-modules@@@49 discovered modules resolved
import-closure-746@@@746-module transitive closure contains no LeanIn or Std.Async module
import-closure-h2@@@2113 `Http.H2`-family declarations reference no forbidden effects
contracts-http-server@@@h1-fastpath-adoption (137 PASS), h1-route-fastpath (1119 PASS) and h2-pinned-raw-op (152 PASS)
contracts-nested@@@mailbox-lanehandoff (4 PASS), server-pinned-recv (5 PASS) and h2-pinned-recv (2 PASS)
contracts-transport@@@OutboundPinnedRecv, OutboundMailbox, H2OutboundLaneHandoff, H2OutboundLaneRelease, OwnerAffinity, ConnectWakeKey, ConnectPlacement and H2OutboundSession (78 PASS total)
contracts-suite@@@spawnshelltrace, pumptrace, servershelltrace, h1trace and h2trace (25 PASS total)
contracts-websocket@@@SocketParkedClose and SocketStreamRecv (36 PASS total)
upstream-build@@@`lake build controls` built 163 jobs
upstream-selectors@@@`bash tests/pinned-owner-lane-contract.sh OWN9` exited 0 and `bash tests/pinned-owner-lane-contract.sh OWN10` exited 0, each printing one validated record line
shape-contracts@@@Shape contracts on the final bytes exited 0 with 572 PASS lines total: performance-doc-shape (336 PASS), route-matrix-shape (33 PASS), agents-inventory (156 PASS) and h1-verification-shape (47 PASS).
limits-workstation@@@workstation development-loop results on a shared host
limits-values@@@values are recorded, never asserted
limits-canonical@@@make no release or canonical claim
limits-history@@@Historical v0.29.0 and earlier sections and rows remain preserved as history
cadence@@@Re-measure this section whenever the LeanIn pin, loader commands, or bench-serving
C295_FACTS
}

c295_command_needles() {
  cat <<'C295_COMMANDS'
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving && lake build bench-h1-compat'
bash stress.sh <binary> 2 10 1 1
bash test_idle_eof2.sh
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
lake build controls
bash tests/pinned-owner-lane-contract.sh OWN9
bash tests/pinned-owner-lane-contract.sh OWN10
C295_COMMANDS
}

c295_check_headings() {
  local path="$1" bad=0 count prev_line current_line hist_line repro_line
  count="$(grep -cxF -- "$c295_heading" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-c295: recorded v0.29.1 pin adoption heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    bad=1
  fi
  prev_line="$(awk -v h="$c295_prev_heading" '$0 == h {print NR; exit}' "$path")"
  current_line="$(awk -v h="$c295_heading" '$0 == h {print NR; exit}' "$path")"
  hist_line="$(awk -v h="$c295_hist_heading" '$0 == h {print NR; exit}' "$path")"
  repro_line="$(awk -v h="$c295_repro_heading" '$0 == h {print NR; exit}' "$path")"
  if [ -z "$prev_line" ] || [ -z "$current_line" ] || [ -z "$hist_line" ] || [ -z "$repro_line" ]; then
    printf 'FAIL headings-c295: required headings missing for line order (v0.29.0 pin adoption, v0.29.1 pin adoption, Historical benchmark naming, Reproducing)\n' >&2
    bad=1
  elif ! { [ "$prev_line" -lt "$current_line" ] && [ "$current_line" -lt "$hist_line" ] && [ "$hist_line" -lt "$repro_line" ]; }; then
    printf 'FAIL headings-c295: heading line order invalid (v0.29.0 pin adoption %s, v0.29.1 pin adoption %s, Historical benchmark naming %s, Reproducing %s)\n' \
      "$prev_line" "$current_line" "$hist_line" "$repro_line" >&2
    bad=1
  fi
  if [ -z "$(c295_section "$path")" ]; then
    printf 'FAIL headings-c295: recorded v0.29.1 pin adoption section is empty or missing\n' >&2
    bad=1
  fi
  return "$bad"
}

c295_check_facts() {
  local path="$1" flat bad=0 line label needle
  flat="$(c295_flat_section "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-c295: recorded v0.29.1 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL facts-c295: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<<"$(c295_fact_needles)"
  if [[ $flat == *"$c295_stale_pin"* ]]; then
    printf 'FAIL facts-c295: stale v0.29.0 pin sentence remains in v0.29.1 PERFORMANCE section\n' >&2
    bad=1
  fi
  return "$bad"
}

c295_check_commands() {
  local path="$1" section bad=0 needle
  section="$(c295_section "$path")"
  if [ -z "$section" ]; then
    printf 'FAIL commands-c295: recorded v0.29.1 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r needle; do
    [ -z "$needle" ] && continue
    if ! printf '%s\n' "$section" | grep -qF -- "$needle"; then
      printf 'FAIL commands-c295: missing recorded command: %s\n' "$needle" >&2
      bad=1
    fi
  done <<<"$(c295_command_needles)"
  return "$bad"
}

c295_guard_process_vocab() {
  c295_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
c295_guard_local_path() {
  c295_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/'
}
c295_guard_escape() {
  c295_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
c295_guard_tmp_path() {
  c295_section "$1" | grep -qF -- '/tmp/'
}
c295_check_guards() {
  local path="$1" bad=0
  if [ -z "$(c295_section "$path")" ]; then
    printf 'FAIL guards-c295: recorded v0.29.1 pin adoption section missing or empty\n' >&2
    return 1
  fi
  if c295_guard_process_vocab "$path"; then
    printf 'FAIL guards-c295: process or plan vocabulary in recorded v0.29.1 pin adoption section\n' >&2
    bad=1
  fi
  if c295_guard_local_path "$path"; then
    printf 'FAIL guards-c295: machine-local or scratch path in recorded v0.29.1 pin adoption section\n' >&2
    bad=1
  fi
  if c295_guard_escape "$path"; then
    printf 'FAIL guards-c295: escape artifact in recorded v0.29.1 pin adoption section\n' >&2
    bad=1
  fi
  if c295_guard_tmp_path "$path"; then
    printf 'FAIL guards-c295: /tmp/ literal in recorded v0.29.1 pin adoption section\n' >&2
    bad=1
  fi
  return "$bad"
}

# --- Recorded LeanIn v0.29.2 pin adoption and runtime verification ---
c296_heading="$nv_latest2_heading"
c296_prev_heading="$c295_heading"
c296_hist_heading="$nv_hist_heading"
c296_repro_heading="$nv_repro_heading"
c296_stale_pin='LeanIn `v0.29.1` at commit `1141cf43eb44188f6f35176e4cd71dced090b129`'
c296_section() {
  awk -v h="$c296_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
c296_flat_section() {
  c296_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
c296_fact_needles() {
  cat <<'C296_FACTS'
measured-state@@@Measured production and bench code state is `2d5d7afa3186e1102e07d3473e5f3d7d1c4648c7` (production and bench code final)
measured-composition-base@@@base `c8fb6cc61bb991c6da0b6696e02eafcfaf09376b`
measured-composition-pin@@@`9e4f2163788b46566fe3507f79475899a0f536e2` (pin declarations and manifests)
measured-composition-src@@@`2d5d7afa3186e1102e07d3473e5f3d7d1c4648c7` (comment-only current-pin source updates)
docs-state@@@documentation is recorded on top of that code state
leanin-pin@@@LeanIn `v0.29.2` at commit `f9f2456d9c563628c08cf2b2bd275c703e232d55`
tag-merge@@@tag `v0.29.2`, merge PR #299
release-ref@@@release ref `origin/release/0.29.2` at commit `af4672c06f66fd9799eefcd61fd5486d87a5c8e7`
sctls-pin@@@`sc_tls` `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2` unchanged
six-declarations@@@Six lakefiles declare LeanIn directly at `v0.29.2`
bench-lakefile@@@`bench/lakefile.lean`
suite-lakefile@@@`tests/suite/lakefile.lean`
contracts-lakefile@@@`packages/http-server-leanin/check/contracts/lakefile.lean`
six-manifests@@@The six LeanIn-bearing manifests
inherited-false@@@`inherited: false`
core-path@@@`.lake/packages/leanin/leanin-core`
core-inherited@@@`inherited: true`
no-proofs@@@no `«leanin-core-proofs»` entry
materialized-head@@@materialized LeanIn checkout in all six packages reads back HEAD `f9f2456d9c563628c08cf2b2bd275c703e232d55` and exact tag `v0.29.2`
receive-five@@@five receive surfaces are `recvOnDeliverRoute` (lines 3208-3211), `recv?` (lines 1978-2010), `recvWithPinned` (lines 2518-2523), `recvWith?` (lines 2480-2485) and `recvAsync` (from line 2582)
receive-helpers@@@`controlledRecv` (lines 2435-2448) dispatches a no-controls owner-lane
fast-controlled@@@`fastControlledRecv` (lines 2084-2161)
general-controlled@@@`generalControlledRecv` (line 2207)
upstream-io-externs@@@`npCtxOwnerRead`/`npCtxOwnerReadTake` (`np_ctx_owner_read`/`np_ctx_owner_read_take`) are at lines 738-742
upstream-ticket@@@the ticket contract and source `npTicketNext`/`np_ticket_next` and `freshTicket` at lines 4096-4118
upstream-owner-done@@@`ownerReadDone` and event 29 dispatch at lines 4612-4635 and 5497
upstream-route-open@@@`ownerReadRouteOpen` at lines 9314-9318
upstream-recvraw@@@`Io.recvRaw` owner-read admission at lines 9387-9397
upstream-withdrawable@@@`Io.recvWithdrawable` owner-read admission with exact-ticket withdrawal at lines 9401-9430
netuv-event@@@`EV_OWNER_READ` (lines 182-184)
netuv-guard@@@`read_guard` (lines 312-316)
netuv-entry@@@`owner_read_entry_t` with its tiny atomic spin lock (lines 555-571)
netuv-ticket@@@lock-free ticket source `np_ticket_next` is at lines 1043-1055
netuv-mirror@@@owner-read array and live mirror are at lines 1118-1119
netuv-sublock@@@`sub_lock` is at line 1161 with its park/wake/application uses at lines 1191-1195 and 1248-1257
netuv-owner-read@@@`np_ctx_owner_read` is at lines 7012-7081 and `np_ctx_owner_read_take` at lines 7087-7112
release-doc@@@`docs/releases/0.29.2.md`
pinned-doc@@@`docs/pinned-conn.md` lines 216-222
p297-doc@@@`docs/PERFORMANCE.md` P297.1-P297.5 lines 6666-6778
own12-md@@@OWN12 lines 1696-1869
own8-md@@@OWN8 lines 1871-1950
own11-md@@@OWN11 lines 1952-2056
own9-10-md@@@retained OWN9/OWN10 lines 1449-1694
contracts-files@@@`tests/pinned-owner-lane-contract.sh`, `tests/pinned-owner-lane/OWN12-caller.lean` and `tests/pinned-owner-lane/OWN9-measure.lean`
eager-removed@@@per-read `carrierLoops` lookup, raw/direct registry registration and withdrawal
ticket-lock-removed@@@the per-read Lean ticket lock (zero `lean_io_basemutex_lock`/`unlock` increments on the fast mode) and per-loop table/poll mutex work are removed
owner-probes@@@OWN12 probes assert `np_ctx_owner_read=1`, `np_ctx_owner_read_take=1` and `np_uv_ctx_take_t=1`
p297-fast@@@P297 records on `recv-fast` N=0 to 1000 increments of +1000 for `np_ctx_owner_read`, `np_ctx_owner_read_take` and `np_uv_ctx_take_t`
p297-with-fast@@@on `recv-with-fast` N=0 to 200 +200 for `np_ctx_owner_read`/`np_ctx_owner_read_take`
sub-lock-plus2@@@+2 `uv_mutex_lock`/read (P297 `uv_mutex_lock` 6000 to 2000
fallback-unchanged@@@The general/fallback path is unchanged for a decline
fallback-probe@@@`recv-fallback` N=0 to 1 records one declined `np_ctx_owner_read`, zero owner take and positive general-path raw-registry increments
no-api-change@@@There is no public API, signature, typed-outcome, awaitability-row or semantic change
net-byte-identical@@@`LeanIn/Runtime/Net.lean` is byte-identical between `v0.29.1` and `v0.29.2`
no-lossless@@@no lossless-cancelable receive promise
callgrind-band@@@bounded `-1 <= lean_io_condvar_wait/notify_all setup-floor increment <= 1` band
walltime@@@no wall time was measured and no threshold, ratio, throughput or cross-invocation claim is made
residual-stop@@@stop registration `onStopItem`/`commitStopItemCore`
residual-watch@@@`Leaf.watchCancel`/context-cancel observer
residual-cancel@@@`Task.Cancel.new`
residual-waits@@@`ProcessWaits.register`
residual-pinned@@@pinned scheduling `pinnedTaken`
residual-mailbox@@@mailbox basemutex 41.07/request and pthread 60.18/request costs
residual-meter@@@`Sched.Executor.newMetered`/`Executor.fireMetered` per-fired-item basemutex lock
residual-fast@@@owner-thread TLS admission and `direct_gate` atomics
residual-spin@@@per-entry atomic spin bit (`owner_read_entry_t.lock`, `owner_read_lock`/`unlock`)
residual-foreign@@@foreign withdrawal's existing context-registry lock (`ctx_acquire`)
downstream-http@@@`packages/http-server-leanin/HttpServerLeanin/H2.lean` (`readDirectMachine` line 798, `readerLoopMachine` line 838)
downstream-server@@@`HttpServerLeanin/Server.lean` (`recvWithMachine` line 179, `readHeadBufferedPinned` line 2920, `bufferBodyPinned` line 2979)
downstream-h2conn@@@`packages/transport-leanin/TransportLeanin/Client/H2Connection.lean` (line 324)
downstream-outbound@@@`packages/transport-leanin/TransportLeanin/H2/Outbound.lean` (line 557)
downstream-benefit@@@benefit without source change when route controls are the default empty controls
downstream-contracts@@@Contract sites in `packages/http-server-leanin/check/H2PinnedRawOpContract.lean`
downstream-ws@@@WebSocket and transport carrier reads (`packages/websocket-leanin/WebSocketLeanin/Socket.lean`, `TransportLeanin/Exchange.lean` and `TransportLeanin/H2/Carrier.lean`)
downstream-no-benefit@@@outside the five `PinnedConn` surfaces and byte-identical between `v0.29.1` and `v0.29.2`
downstream-nochange@@@No production source behavior changes, no HTTP route is adopted, and the H1P/H2A branches are untouched
host@@@Host `guanyin`, Linux `6.18.68` x86_64
host-nproc@@@`nproc=32`
host-load@@@`1.53 2.79 2.26`
scope-actual@@@without a separate scope
lean-version@@@Lean 4.35.0 commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`
node-version@@@Node `v24.21.0`
h2load-version@@@h2load `nghttp2/1.70.0`
bench-build@@@411 jobs
stress-command@@@bash stress.sh <binary> 2 10 1 1
eof-command@@@bash test_idle_eof2.sh
stress-outcome@@@no SIGSEGV, no exit 139, no server hang, and server exit 0 on stdin EOF
stress-counts@@@108610, 109853, 110007, 106568, 104544, 109810, 108781, 104119, 107451 and 109133 (1078876 succeeded requests total)
eof-iterations@@@4 iterations
eof-workers@@@workers=2
eof-outcome@@@`EXITED rc=0` in every iteration
eof-no-hang@@@no hang or core
full-gate-build@@@root build 51 jobs
full-gate-checks@@@eight `tests/*/Check.lean` checks all assertions passed with 1924 PASS lines
full-gate-suite-build@@@`tests/suite` build 443 jobs
full-gate-suite@@@199 suite PASS rows
full-gate-result@@@total PASS=2123 FAIL=0 GAP=0
import-closure-result@@@Root Http import closure: exit 0 with 6 PASS
import-closure-modules@@@49 discovered modules resolved
import-closure-746@@@746-module transitive closure contains no LeanIn or Std.Async module
import-closure-h2@@@2113 `Http.H2`-family declarations reference no forbidden effects
contracts-http-server@@@`http-server-leanin` contracts (1408 PASS total on the recorded run: h1-fastpath-adoption, h1-route-fastpath and h2-pinned-raw-op; the `recv?`/`recvAsync` owner-lane rows print one PASS per received piece, so a rerun printed 1406 with every assertion passed)
contracts-nested@@@nested mailbox-lanehandoff, server-pinned-recv and h2-pinned-recv contracts (12 PASS total)
contracts-transport@@@OutboundPinnedRecv, OutboundMailbox, H2OutboundLaneHandoff, H2OutboundLaneRelease, OwnerAffinity, ConnectWakeKey, ConnectPlacement and H2OutboundSession contracts (78 PASS total)
contracts-suite@@@ten `tests/suite` trace contracts (tracepair, racetrace, sendtrace, pooltrace, wstrace, h1trace, h2trace, spawnshelltrace, pumptrace and servershelltrace; 39 PASS total)
contracts-websocket@@@socket, receive, connect and close contracts (130 PASS total)
upstream-build@@@`lake build controls` built 163 jobs
upstream-selectors@@@`bash tests/pinned-owner-lane-contract.sh OWN8`, `OWN9`, `OWN10`, `OWN11` and `OWN12` each exited 0 and printed one validated record line, including the OWN12 eager-receive callgrind relations
limits-workstation@@@workstation development-loop results on a shared host
limits-values@@@values are recorded, never asserted
limits-canonical@@@make no release or canonical claim
limits-history@@@Historical v0.29.1 and earlier sections and rows remain preserved as history
cadence@@@Re-measure this section whenever the LeanIn pin, loader commands, or bench-serving
C296_FACTS
}

c296_command_needles() {
  cat <<'C296_COMMANDS'
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving && lake build bench-h1-compat'
bash stress.sh <binary> 2 10 1 1
bash test_idle_eof2.sh
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
lake build controls
bash tests/pinned-owner-lane-contract.sh OWN8
bash tests/pinned-owner-lane-contract.sh OWN9
bash tests/pinned-owner-lane-contract.sh OWN10
bash tests/pinned-owner-lane-contract.sh OWN11
bash tests/pinned-owner-lane-contract.sh OWN12
C296_COMMANDS
}

c296_check_headings() {
  local path="$1" bad=0 count prev_line hist_line repro_line
  count="$(grep -cxF -- "$c296_heading" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-c296: recorded v0.29.2 pin adoption heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    bad=1
  fi
  prev_line="$(awk -v h="$c296_prev_heading" '$0 == h {print NR; exit}' "$path")"
  current_line="$(awk -v h="$c296_heading" '$0 == h {print NR; exit}' "$path")"
  hist_line="$(awk -v h="$c296_hist_heading" '$0 == h {print NR; exit}' "$path")"
  repro_line="$(awk -v h="$c296_repro_heading" '$0 == h {print NR; exit}' "$path")"
  if [ -z "$prev_line" ] || [ -z "$current_line" ] || [ -z "$hist_line" ] || [ -z "$repro_line" ]; then
    printf 'FAIL headings-c296: required headings missing for line order (v0.29.1 pin adoption, v0.29.2 pin adoption, Historical benchmark naming, Reproducing)\n' >&2
    bad=1
  elif ! { [ "$prev_line" -lt "$current_line" ] && [ "$current_line" -lt "$hist_line" ] && [ "$hist_line" -lt "$repro_line" ]; }; then
    printf 'FAIL headings-c296: heading line order invalid (v0.29.1 pin adoption %s, v0.29.2 pin adoption %s, Historical benchmark naming %s, Reproducing %s)\n' \
      "$prev_line" "$current_line" "$hist_line" "$repro_line" >&2
    bad=1
  fi
  if [ -z "$(c296_section "$path")" ]; then
    printf 'FAIL headings-c296: recorded v0.29.2 pin adoption section is empty or missing\n' >&2
    bad=1
  fi
  return "$bad"
}

c296_check_facts() {
  local path="$1" flat bad=0 line label needle
  flat="$(c296_flat_section "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-c296: recorded v0.29.2 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL facts-c296: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<<"$(c296_fact_needles)"
  if [[ $flat == *"$c296_stale_pin"* ]]; then
    printf 'FAIL facts-c296: stale v0.29.1 pin sentence remains in v0.29.2 PERFORMANCE section\n' >&2
    bad=1
  fi
  return "$bad"
}

c296_check_commands() {
  local path="$1" section bad=0 needle
  section="$(c296_section "$path")"
  if [ -z "$section" ]; then
    printf 'FAIL commands-c296: recorded v0.29.2 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r needle; do
    [ -z "$needle" ] && continue
    if ! printf '%s\n' "$section" | grep -qF -- "$needle"; then
      printf 'FAIL commands-c296: missing recorded command: %s\n' "$needle" >&2
      bad=1
    fi
  done <<<"$(c296_command_needles)"
  return "$bad"
}

c296_guard_process_vocab() {
  c296_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
c296_guard_local_path() {
  c296_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/'
}
c296_guard_escape() {
  c296_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
c296_guard_tmp_path() {
  c296_section "$1" | grep -qF -- '/tmp/'
}
c296_check_guards() {
  local path="$1" bad=0
  if [ -z "$(c296_section "$path")" ]; then
    printf 'FAIL guards-c296: recorded v0.29.2 pin adoption section missing or empty\n' >&2
    return 1
  fi
  if c296_guard_process_vocab "$path"; then
    printf 'FAIL guards-c296: process or plan vocabulary in recorded v0.29.2 pin adoption section\n' >&2
    bad=1
  fi
  if c296_guard_local_path "$path"; then
    printf 'FAIL guards-c296: machine-local or scratch path in recorded v0.29.2 pin adoption section\n' >&2
    bad=1
  fi
  if c296_guard_escape "$path"; then
    printf 'FAIL guards-c296: escape artifact in recorded v0.29.2 pin adoption section\n' >&2
    bad=1
  fi
  if c296_guard_tmp_path "$path"; then
    printf 'FAIL guards-c296: /tmp/ literal in recorded v0.29.2 pin adoption section\n' >&2
    bad=1
  fi
  return "$bad"
}

# --- Recorded LeanIn v0.29.3 pin adoption and runtime verification ---
c297_heading="$nv_latest3_heading"
c297_prev_heading="$c296_heading"
c297_hist_heading="$nv_hist_heading"
c297_repro_heading="$nv_repro_heading"
c297_stale_pin='LeanIn `v0.29.2` at commit `f9f2456d9c563628c08cf2b2bd275c703e232d55`'
c297_section() {
  awk -v h="$c297_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
c297_flat_section() {
  c297_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
c297_fact_needles() {
  cat <<'C297_FACTS'
measured-state@@@Measured production and bench code state is `c85d481c0db75199f5d39e400bd28704c2a4b532` (production and bench code final)
measured-composition-base@@@base `79256447d94ae227fa2025b7c96dd6f364e1845e`
measured-composition-pin@@@`b66dadcfb7a9ec0c7980485fb1fec1d352c5c983` (pin declarations and manifests)
measured-composition-src@@@`c85d481c0db75199f5d39e400bd28704c2a4b532` (comment-only current-pin source updates)
docs-state@@@documentation is recorded on top of that code state
leanin-pin@@@LeanIn `v0.29.3` at commit `e83aa820b12af55dc103430cdbb37ba3b8d097ae`
tag-merge@@@tag `v0.29.3`, merge PR #301
release-commit@@@release commit `8af4528`
sctls-pin@@@`sc_tls` `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2` unchanged
six-declarations@@@Six lakefiles declare LeanIn directly at `v0.29.3`
bench-lakefile@@@`bench/lakefile.lean`
suite-lakefile@@@`tests/suite/lakefile.lean`
contracts-lakefile@@@`packages/http-server-leanin/check/contracts/lakefile.lean`
six-manifests@@@The six LeanIn-bearing manifests
inherited-false@@@`inherited: false`
core-path@@@`.lake/packages/leanin/leanin-core`
core-inherited@@@`inherited: true`
no-proofs@@@no `«leanin-core-proofs»` entry
sctls-entries@@@Every `sc_tls` entry stays at `v0.8.0` and commit `766d720d0cc55416b634772b192f807265c2e6c2`
materialized-head@@@materialized LeanIn checkout in all six packages reads back HEAD `e83aa820b12af55dc103430cdbb37ba3b8d097ae` and exact tag `v0.29.3`, clean
receive-five@@@five receive surfaces are `recvOnDeliverRoute` (lines 3289-3299), `recv?` (lines 2020-2028), `recvWithPinned` (lines 2583-2588), `recvWith?` (lines 2541-2546) and `recvAsync` (lines 2654-2670)
eager-gate@@@`eagerRecvGateOpen` (lines 1971-1978) checks route live, explicit close unset
controlled-dispatch@@@`recv?`, `recvWithPinned` and `recvWith?` through `controlledRecv` (lines 2483-2503) and `recvAsync` and `recvOnDeliverRoute` attempt `Io.ownerBufferedRead` first
fallback-dispatch@@@a decline or closed gate runs `fastControlledRecv` (line 2132) or the existing read path, while controls-present runs `generalControlledRecv` (line 2255)
classify-lowering@@@`LeanIn/Async.lean` `classifyPinnedRecvOp` (lines 1183-1216)
eager-plan@@@`PinnedConnEagerAwaitPlan` helpers (`LeanIn/Runtime/Net.lean` lines 3599-3606
await-helpers@@@lines 3769-3789 `awaitEagerRecvWith?` and lines 3800-3815 `awaitEagerRecvAsync`
await-fallback@@@otherwise run the existing `(PinnedConn.route c).awaitOp` fallback
io-bridge@@@`OwnerBufferedRead` (lines 9316-9322), `np_ctx_owner_read_buffered` extern (lines 9330-9331), `OwnerBufferedReadPlan` (lines 9339-9341) and `ownerBufferedRead` (lines 9346-9349, declining direct views before the native call)
io-retained@@@existing `npCtxOwnerRead`/`npCtxOwnerReadTake` externs (lines 738-742), `npTicketNext` (line 4107) and the `Io.recvRaw`/`Io.recvWithdrawable` owner-read admissions (lines 9410-9464) are retained
netuv-buffered@@@new `np_ctx_owner_read_buffered` (lines 7119-7182)
netuv-guard@@@declines without consuming on any guard failure
netuv-tag@@@returns constructor 0 declined / 1 eof / 2 data
release-doc@@@`docs/releases/0.29.3.md` lines 1-16
pinned-doc@@@`docs/pinned-conn.md` lines 218, 220 and 222
p300-doc@@@`docs/PERFORMANCE.md` P300 lines 6780-6880
p300-slopes@@@`np_ctx_owner_read_buffered` `1/1000` and `np_ctx_owner_read`/`np_ctx_owner_read_take`/`np_uv_ctx_take_t` `0/0` on every eager mode
own-contract-doc@@@OWN13 lines 1883-2104, OWN14 lines 2105-2195, OWN8 line 2196 and OWN11 line 2277
evidence-files@@@`bench/results/callgrind-p300-df0a20b.txt` and `bench/results/campaign-p300-df0a20b.md`
eager-buffered-result@@@already-buffered bytes or observed end of stream settle inline on the owner lane through `np_ctx_owner_read_buffered`
removed-ops@@@with no per-request `OwnerStop` registration/commit, `Leaf.watchCancel`, `Task.Cancel.new`, `Task.Join`/pinned-lane item, `ProcessWaits.register`, pinned scheduling `pinnedTaken` or native read registration
no-api-change@@@There is no public API, signature, awaitability-row, typed-outcome, stop or fallback-semantics change
no-lossless@@@no lossless-cancelable receive promise, and no general weak-memory proof
callgrind-only@@@callgrind gives deterministic symbol-count evidence only, with no wall-time, throughput, ratio or threshold claim
residuals@@@Retained #298 residuals remain without local change
residual-mailbox@@@mailbox/`Task.Join`/`Drain` costs and the metered executor `Sched.Executor.newMetered`/`Executor.fireMetered` per-fired-item lock
residual-sublock@@@native `sub_lock` park/wake/application handshake (+2 `uv_mutex_lock`/read)
residual-tls@@@owner-thread TLS admission and direct-gate atomics
residual-spin@@@per-entry atomic spin bit (`owner_read_entry_t.lock`, `owner_read_lock`/`unlock`)
residual-ticket@@@lock-free `np_ticket_next`
residual-foreign@@@foreign withdrawal's existing context-registry lock (`ctx_acquire`)
residual-wrapper@@@generic `Pinned.placeOn`/`route.run` wrapper floors
residual-eof-fallback@@@first end of stream before the native end-of-stream flag is observed falls back to the existing typed path
downstream-zero@@@direct `PinnedConn.recvWithPinned` has zero callers in tracked `packages/`, `Http/`, `tests/suite/` and `bench/` (documentation mentions only)
downstream-http@@@`packages/http-server-leanin/HttpServerLeanin/H2.lean` (`readDirectMachine` line 798, `readerLoopMachine` line 838)
downstream-server@@@`packages/http-server-leanin/HttpServerLeanin/Server.lean` (`recvWithMachine` line 179, `readHeadBufferedPinned` line 2920, `bufferBodyPinned` line 2979)
downstream-client@@@`packages/transport-leanin/TransportLeanin/Client/H2Connection.lean` (line 375)
downstream-outbound@@@`packages/transport-leanin/TransportLeanin/H2/Outbound.lean` (line 557)
downstream-benefit@@@default empty route controls on a carried same-identity `PinnedConn` take the eager path without source change
downstream-contracts@@@Contract sites in `packages/http-server-leanin/check/H2PinnedRawOpContract.lean` (`recvAsync` line 648, default `recvWith?` line 682, direct route steps lines 1044, 1092 and 1129)
downstream-ws@@@WebSocket and transport carrier reads (`packages/websocket-leanin/WebSocketLeanin/Socket.lean`, `packages/transport-leanin/TransportLeanin/Exchange.lean` and `TransportLeanin/H2/Carrier.lean`)
downstream-no-benefit@@@outside the five `PinnedConn` surfaces and unchanged between `v0.29.2` and `v0.29.3`
downstream-nochange@@@No production source behavior changes and no HTTP route is adopted
host@@@Host `guanyin`, Linux `6.18.68` x86_64
host-nproc@@@`nproc=32`
scope-actual@@@without a separate scope
lean-version@@@Lean 4.35.0 commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`
node-version@@@Node `v24.21.0`
h2load-version@@@h2load `nghttp2/1.70.0`
upstream-layout@@@in-tree `leanin-core` path dependency left the untracked `.lake/packages` directory absent
pin-result@@@`PIN_OK six lakefiles, six manifests, sc_tls unchanged`
bench-build@@@411 jobs
stress-counts@@@94005, 95134, 92041, 99100, 82267, 89868, 89393, 87661, 95477 and 100223 (925169 succeeded requests total)
stress-outcome@@@no SIGSEGV, no exit 139, no server hang, and server exit 0 on stdin EOF
eof-iterations@@@4 iterations, workers=2
eof-outcome@@@`EXITED rc=0` in every iteration
full-gate@@@root build 51 jobs; eight `tests/*/Check.lean` checks all assertions passed with 2039 PASS lines; `tests/suite` build 443 jobs; 199 suite PASS rows
full-gate-result@@@total PASS=2238 FAIL=0 GAP=0
import-closure@@@exit 0 with 6 PASS; 49 discovered modules resolved; 746-module transitive closure contains no LeanIn or Std.Async module; 2113 `Http.H2`-family declarations reference no forbidden effects
contracts-http-server@@@`http-server-leanin` contracts (1407 PASS total
contracts-nested@@@nested mailbox-lanehandoff, server-pinned-recv and h2-pinned-recv contracts (12 PASS total)
contracts-transport@@@78 PASS total
contracts-suite@@@39 PASS total
contracts-websocket@@@445 PASS total
upstream-build@@@`lake build controls` built 163 jobs
own14-record@@@record:pinnedOwnerLane|case=OWN14|eagerModes=7|probeRecords=8|slopePairs=8|fallbackControls=1|helperPositive=1|ownerReadZero=1|forbiddenZero=1|wrapperFloorRecorded=1|done=1
shape-result@@@the four shape scripts (`performance-doc-shape.sh`, `route-matrix-shape.sh`, `agents-inventory.sh`, `h1-verification-shape.sh`) exited 0 with 609 PASS and 0 FAIL
shape-checks@@@recorded v0.29.3 section checks, stale `v0.29.2` current-pin controls and preserved historical rows
treefmt-changed@@@`treefmt --ci` on the ten other changed paths exited 0 with 0 changed files
treefmt-route-matrix@@@`bench/contracts/route-matrix-shape.sh` carries the same four pre-existing base `shfmt` findings as base with no new formatting finding
treefmt-unrelated@@@Whole-tree `treefmt --ci` observes pre-existing base formatting findings in 26 unrelated tracked files, left untouched
limits-workstation@@@workstation development-loop results on a shared host
limits-values@@@values are recorded, never asserted
limits-canonical@@@make no release or canonical claim
limits-history@@@Historical v0.29.2 and earlier sections and rows remain preserved as history
cadence@@@Re-measure this section whenever the LeanIn pin, loader commands, or bench-serving
C297_FACTS
}

c297_command_needles() {
  cat <<'C297_COMMANDS'
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving && lake build bench-h1-compat'
bash stress.sh <binary> 2 10 1 1
bash test_idle_eof2.sh
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
lake build controls
bash tests/pinned-owner-lane-contract.sh OWN8
bash tests/pinned-owner-lane-contract.sh OWN9
bash tests/pinned-owner-lane-contract.sh OWN10
bash tests/pinned-owner-lane-contract.sh OWN11
bash tests/pinned-owner-lane-contract.sh OWN12
bash tests/pinned-owner-lane-contract.sh OWN13
bash tests/pinned-owner-lane-contract.sh OWN14
bash bench/contracts/performance-doc-shape.sh
bash bench/contracts/route-matrix-shape.sh
bash bench/contracts/agents-inventory.sh
bash bench/contracts/h1-verification-shape.sh
nix develop "path:$PWD" -c treefmt --ci
C297_COMMANDS
}

c297_check_headings() {
  local path="$1" bad=0 count prev_line hist_line repro_line
  count="$(grep -cxF -- "$c297_heading" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-c297: recorded v0.29.3 pin adoption heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    bad=1
  fi
  prev_line="$(awk -v h="$c297_prev_heading" '$0 == h {print NR; exit}' "$path")"
  current_line="$(awk -v h="$c297_heading" '$0 == h {print NR; exit}' "$path")"
  hist_line="$(awk -v h="$c297_hist_heading" '$0 == h {print NR; exit}' "$path")"
  repro_line="$(awk -v h="$c297_repro_heading" '$0 == h {print NR; exit}' "$path")"
  if [ -z "$prev_line" ] || [ -z "$current_line" ] || [ -z "$hist_line" ] || [ -z "$repro_line" ]; then
    printf 'FAIL headings-c297: required headings missing for line order (v0.29.2 pin adoption, v0.29.3 pin adoption, Historical benchmark naming, Reproducing)\n' >&2
    bad=1
  elif ! { [ "$prev_line" -lt "$current_line" ] && [ "$current_line" -lt "$hist_line" ] && [ "$hist_line" -lt "$repro_line" ]; }; then
    printf 'FAIL headings-c297: heading line order invalid (v0.29.2 pin adoption %s, v0.29.3 pin adoption %s, Historical benchmark naming %s, Reproducing %s)\n' \
      "$prev_line" "$current_line" "$hist_line" "$repro_line" >&2
    bad=1
  fi
  if [ -z "$(c297_section "$path")" ]; then
    printf 'FAIL headings-c297: recorded v0.29.3 pin adoption section is empty or missing\n' >&2
    bad=1
  fi
  return "$bad"
}

c297_check_facts() {
  local path="$1" flat bad=0 line label needle
  flat="$(c297_flat_section "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-c297: recorded v0.29.3 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL facts-c297: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<<"$(c297_fact_needles)"
  if [[ $flat == *"$c297_stale_pin"* ]]; then
    printf 'FAIL facts-c297: stale v0.29.2 pin sentence remains in v0.29.3 PERFORMANCE section\n' >&2
    bad=1
  fi
  return "$bad"
}

c297_check_commands() {
  local path="$1" section bad=0 needle
  section="$(c297_section "$path")"
  if [ -z "$section" ]; then
    printf 'FAIL commands-c297: recorded v0.29.3 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r needle; do
    [ -z "$needle" ] && continue
    if ! printf '%s\n' "$section" | grep -qF -- "$needle"; then
      printf 'FAIL commands-c297: missing recorded command: %s\n' "$needle" >&2
      bad=1
    fi
  done <<<"$(c297_command_needles)"
  return "$bad"
}

c297_guard_process_vocab() {
  c297_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
c297_guard_local_path() {
  c297_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/'
}
c297_guard_escape() {
  c297_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
c297_guard_tmp_path() {
  c297_section "$1" | grep -qF -- '/tmp/'
}
c297_check_guards() {
  local path="$1" bad=0
  if [ -z "$(c297_section "$path")" ]; then
    printf 'FAIL guards-c297: recorded v0.29.3 pin adoption section missing or empty\n' >&2
    return 1
  fi
  if c297_guard_process_vocab "$path"; then
    printf 'FAIL guards-c297: process or plan vocabulary in recorded v0.29.3 pin adoption section\n' >&2
    bad=1
  fi
  if c297_guard_local_path "$path"; then
    printf 'FAIL guards-c297: machine-local or scratch path in recorded v0.29.3 pin adoption section\n' >&2
    bad=1
  fi
  if c297_guard_escape "$path"; then
    printf 'FAIL guards-c297: escape artifact in recorded v0.29.3 pin adoption section\n' >&2
    bad=1
  fi
  if c297_guard_tmp_path "$path"; then
    printf 'FAIL guards-c297: /tmp/ literal in recorded v0.29.3 pin adoption section\n' >&2
    bad=1
  fi
  return "$bad"
}

# --- Recorded LeanIn v0.30.0 pin adoption and runtime verification ---
c298_heading='## Recorded LeanIn v0.30.0 pin adoption and runtime verification'
c298_prev_heading="$c297_heading"
c298_hist_heading="$nv_hist_heading"
c298_repro_heading="$nv_repro_heading"
c298_stale_pin='LeanIn `v0.29.3` at commit `e83aa820b12af55dc103430cdbb37ba3b8d097ae`'
c298_section() {
  awk -v h="$c298_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
c298_flat_section() {
  c298_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
c298_fact_needles() {
  cat <<'C298_FACTS'
measured-state@@@Measured production and bench code state is `7feae52927c7df803b70eff1dff4f780010fdddd` (production and bench code final)
measured-composition-base@@@base `b6582d78412046f3323ec1e9902525bad01c3983`
measured-composition-pin@@@`0483407952ff14d257ad8eb2698b45bc551bfb2e` (pin declarations and manifests)
measured-composition-src@@@`7feae52927c7df803b70eff1dff4f780010fdddd` (comment-only current-pin source updates)
docs-state@@@documentation is recorded on top of that code state
leanin-pin@@@LeanIn `v0.30.0` at commit `6d07ef3f43296b257f7798846d05a051069c976c`
tag-merge@@@tag `v0.30.0`, merge PR #306
release-commit@@@release commit `6b58e8c`, release-record commit `7f0d949`
sctls-pin@@@`sc_tls` `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2` unchanged
six-declarations@@@Six lakefiles declare LeanIn directly at `v0.30.0`
bench-lakefile@@@`bench/lakefile.lean`
suite-lakefile@@@`tests/suite/lakefile.lean`
contracts-lakefile@@@`packages/http-server-leanin/check/contracts/lakefile.lean`
six-manifests@@@The six LeanIn-bearing manifests
inherited-false@@@`inherited: false`
core-path@@@`.lake/packages/leanin/leanin-core`
core-inherited@@@`inherited: true`
no-proofs@@@no `«leanin-core-proofs»` entry
sctls-entries@@@Every `sc_tls` entry stays at `v0.8.0` and commit `766d720d0cc55416b634772b192f807265c2e6c2`
materialized-head@@@materialized LeanIn checkout in all six packages reads back HEAD `6d07ef3f43296b257f7798846d05a051069c976c` and exact tag `v0.30.0`, clean
release-doc@@@`docs/releases/0.30.0.md` lines 1-25
carried-release-doc@@@`docs/releases/0.29.3.md` lines 1-16
name-await-task@@@`Pinned.awaitTask` (`LeanIn/Runtime/Net.lean` line 1878); no `Pending.awaitTask` exists
name-write-shutdown-field@@@`PinnedConnState.writeShutdown` field (`LeanIn/Runtime/Net.lean` lines 1271-1284)
name-write-shutdown-shutdown@@@successful `PinnedConn.shutdown` (`LeanIn/Runtime/Net.lean` lines 3670-3675, flag write at line 3674)
stream-job-archive@@@`lakefile.lean` adds `stream_job` to `productionNativeLibs` (line 22) and the `extern_lib stream_job` archive (lines 109-117)
no-sc-tls@@@`v0.30.0` declares no `sc_tls` requirement in any lakefile
read-event@@@`PinnedConn.readEvent` (lines 3034-3068) is a machine-op
read-event-owner@@@checking owner-lane identity first with a refusal naming `PinnedConn.readEvent`
read-event-short@@@short-circuiting sticky `peerReset` then `peerClosed` without submitting a new read
read-event-reset@@@`.error (.io msg)` matching libuv `ECONNRESET`/connection-reset wording marks `peerReset`
state-point@@@`PinnedConn.state` (lines 3072-3085) is a pinned operation (no Awaitable) returning point-in-time monotonic per-flag values
shutdown-flag@@@`PinnedConn.shutdown` (lines 3670-3675) records `writeShutdown` on success
d41@@@`docs/decisions.md` lines 902-910 (D41)
por@@@`tests/proxy-owner-readiness-contract.md`/`tests/proxy-owner-readiness-contract.sh` (POR1-POR9
new-surface-303@@@base observation `new surface` at `edc92e5d20eb927b45a1247c6b07ac4ce715be4e`
limits-303-errno@@@has no typed errno constructor so reset classification is message-text matching
limits-303-flags@@@sticky peer flags are set only by `readEvent`
limits-303-state@@@`state` is a point-in-time per-flag read, not an atomic bundle
limits-303-one@@@at most one read per call with no hidden retry or accumulation
limits-303-lossless@@@no lossless-cancelable receive promise and an accepted native read cannot be recalled
liftio@@@`Pinned.liftIO` is at `LeanIn/Runtime/Net.lean` lines 1847-1857, `Pinned.awaitTask` at lines 1878-1950
liftio-conn@@@connection-bound companion `PinnedConn.liftIO` at lines 2078-2110
tcp-anchors@@@`PinnedBodySource` is lines 3380-3386, `ClientSession` lines 3408-3436
stream-anchors@@@`StreamHandle` lines 3445-3461, `ClientSession.openStream` line 3483
pump@@@`StreamHandle.pumpRequest` line 3816
open-session@@@`PinnedClient.openSession` line 3993 (lines 3987-4005)
liftio-sync@@@`Pinned.liftIO` runs one synchronous owner-lane action after owner-identity, route-live and connection-closed checks
await-task-context@@@`Pinned.awaitTask` runs an arbitrary runtime task on the caller's owner lane with derived context, closed settlement and an outer cancellation watch
one-stream@@@a session admits one active stream at a time
typed-refusals@@@returns typed `.closed`/`.busy`/`.cancelled` states or refusals
one-chunk@@@`pumpRequest` pulls and sends one chunk per call with no background task or prefetch
d40@@@`docs/decisions.md` lines 890-900 (D40)
pcs@@@`tests/pinned-client-streaming-contract.md`/`.sh` (PCS1-PCS8
limits-304-fixtures@@@same-host loopback scripted fixtures, one active stream per session, no real H2/H3 framing, no external network or live-clock assertion
limits-304-liftio@@@the `Pinned.liftIO` action cannot be cancelled or preempted while it runs and a blocking action stalls its owner carrier
limits-304-pinned@@@`Pinned.liftIO`/`Pinned.awaitTask` are pinned, not machine-awaitable
diag@@@public diagnostic messages `workerBindingStoppedMessage`, `workerBindingForeignLaneMessage`, `ownerSessionClosedMessage` and `streamJobOwnerClosedMessage` are `LeanIn/Runtime/Net.lean` lines 8936-8952
binding@@@`WorkerBinding` (lines 9009-9115) binds an exact in-range worker with `forWorker` (line 9024; no modulo normalization or worker-0 fallback
current@@@captures the calling step's registered owner lane with `current` (line 9038
ownersession@@@`OwnerSession` (lines 9149-9360) binds state and actor to one `WorkerBinding`
steponowner@@@owner-only `stepOnOwner` line 9303 (refusing wrong lane `.foreignWorker` without running or mutating state)
streamjobowner@@@`StreamJobOwner` (lines 9393-9612) composes one existing `StreamMailbox` with an owner drain loop bound to the exact worker
strict-wake@@@`start` attaches a strict owner wake to the worker home admission and stores no shared fallback
d42@@@`docs/decisions.md` lines 912-922 (D42)
sjo@@@`tests/stream-job-ownership-contract.md`/`.sh` (SJ1-SJ6) and `tests/chosen-worker-placement-contract.md`/`.sh` (CW1-CW7)
refusal-reuse@@@existing `WorkerPlacementRefusal` constructors `.invalidWorker`, `.foreignWorker` and `.stoppedLane` are reused with no new constructor or refusal row
no-route@@@no proxy route, HTTP/SSE layer, new classifier, Awaitable, timer or loop primitive, or new timer/wake fallback is added
sequential@@@drain is sequential on the chosen worker with no parallelism, fairness, progress, throughput or timing guarantee
sj6-pure@@@SJ6 is a pure-text documentation/awaitability/pin consistency check with no runtime guarantee
streamjob-file@@@`LeanIn/Runtime/StreamJob.lean` lines 1-782 define `PushOutcome` (line 54), `OwnerReady` (line 63)
api-anchors@@@`attachOwner` line 669, `tryPush` line 692, `push` line 707, `awaitOwner` line 721, `takeBatch` line 730, `settle` line 740, `close` line 753, `cancel` line 766 and `destroy` line 777
c-stream@@@`c/stream_job.c` lines 1-14 give the native coordinator design, lines 41-61 the `stream_job_t` fields, lines 119-434 the `np_stream_job_*` exports and lines 199-283 the reserved FIFO batch take
queue-fixed@@@`StreamJob` is a fixed-topology bounded single-producer/single-owner queue over the native coordinator and HCORE `SlotTable`
queue-cap@@@capacity is a fixed positive count of accepted-but-unsettled items (an item taken in-flight still occupies a permit until `settle`)
queue-try@@@`tryPush` returns `.pushed`/`.full`/`.closed`, marks a borrowed payload MT and retains it once on acceptance and leaves it untouched on refusal
queue-push@@@`push` owns its payload, parks a single producer when full, refuses a second parked producer `.busy`, wakes after `settle`, or returns `.closed` after `close`/`cancel`
queue-batch@@@`takeBatch max` moves FIFO into `LaneHandoff.BatchOutcome` without releasing permits
queue-settle@@@`settle` clamps to in-flight, releases those permits and wakes the single parked producer once when permits are released
queue-attach@@@`attachOwner` stores only strict `ownerPush`, refusing missing or duplicate attachment and never falling back
queue-await@@@`awaitOwner` returns `.work`/`.sealed`/`.closed` inline or parks at most one waiter (`.busy` for a second)
queue-close@@@`close` gracefully seals admission, wakes parked producer/owner once, drains queued items and is idempotent
queue-cancel@@@`cancel`/`destroy` claim once idempotently, drop residual queued payloads exactly once outside the coordinator lock, preserve in-flight owner items, wake parked waiters once with `.closed`, and no-op on repeated calls
queue-refs@@@`docs/async-guide.md` lines 264-295, `docs/design/06-io-and-timers.md` lines 148-156, `docs/design/13-runtime-contract.md` line 657 and `tests/stream-job-queue-contract.md`/`.sh`
queue-limits@@@fixed topology and strict route; no per-job ticket, multi-producer/multi-consumer, ownerless or thread-pool shape
queue-fallback@@@`StreamMailbox`, `Task.Sync.Channel`, `Runtime.BlockingPool` and `LaneHandoff.Mpsc` remain unchanged explicit fallbacks
queue-c-unverified@@@no formal refinement, C, weak-memory, linearizability, progress, fairness or throughput proof, and the C coordinator is unverified
queue-measure@@@MEASURE records are paired observations, not thresholds, ratios or timing claims
limits-nonclaims@@@no wall-time, throughput, ratio, latency or timing threshold claim; no C/weak-memory/linearizability/zero-copy/async-borrowed-write proof claim, and accepted concurrent native operations remain non-recallable
limits-callgrind@@@callgrind, lock and registration counts where cited are deterministic symbol-count evidence only under recorded host limits, never thresholds
limits-mailbox@@@The mailbox targeted-wake/`StreamMailbox` residual remains deferred on #298
limits-mailbox-unchanged@@@the existing `StreamMailbox` per-job ticket/waiter-list path is unchanged as the explicit fallback and its targeted-wake improvement is not adopted in v0.30.0
limits-302@@@General client runtime overhead #302 remains next-minor work after remeasurement
limits-308@@@generic pollable fd/IoSource #308 and FUSE-specific primitives remain separate future/0.31.0 work (FUSE adapter-side)
limits-311@@@#311 BlockingPool cooperative cancellation remains a later general candidate
limits-closed@@@#309/#310/#312/#313 are closed with no separate LeanIn work requested
limits-carried@@@Carried from v0.29.3 #300: the eager no-controls receive/settlement fast path and its documented fallback and retained costs remain as recorded in the v0.29.3 section and upstream `docs/releases/0.29.3.md`
limits-carried-no@@@v0.30.0 adds no new claim superseding those limits
downstream-zero@@@the new public v0.30.0 APIs have zero production call sites in tracked `packages/`, `Http/`, `tests/suite/` and `bench/`
downstream-exchange@@@Existing `PinnedClient` uses stay at `packages/transport-leanin/TransportLeanin/Exchange.lean` lines 353-388 and 681
downstream-carrier@@@`packages/transport-leanin/TransportLeanin/H2/Carrier.lean` lines 287-314, 388 and 472
downstream-streamhandle@@@downstream `StreamHandle` matches in `packages/transport-leanin/TransportLeanin/Client/` and `check/` are downstream-owned `TransportLeanin` types, not upstream `LeanIn.Net.Tcp.StreamHandle`
downstream-shutdown@@@Existing `PinnedConn.shutdown` call sites are `packages/http-server-leanin/check/H1FastPathAdoptionContract.lean` line 839 and `packages/transport-leanin/TransportLeanin/Client/H2Connection.lean` line 344
downstream-shutdown-flag@@@successful shutdown additionally records the sticky `writeShutdown` flag on `PinnedConnState`, the return type and owner-lane teardown behavior are unchanged, and no call site reads the new flag or needs source change
downstream-recv@@@Existing `PinnedConn.recvWith?`/`recvAsync` carried sites unchanged by v0.30.0 are `packages/http-server-leanin/HttpServerLeanin/H2.lean` line 912
downstream-server@@@`packages/http-server-leanin/HttpServerLeanin/Server.lean` lines 179 (`recvWithMachine`), 2920 (`readHeadBufferedPinned`) and 2979 (`bufferBodyPinned`)
downstream-client@@@`packages/transport-leanin/TransportLeanin/Client/H2Connection.lean` line 375, `packages/transport-leanin/TransportLeanin/H2/Outbound.lean` line 557
downstream-contract-sites@@@`packages/http-server-leanin/check/H2PinnedRawOpContract.lean` lines 648, 682, 1044, 1092 and 1129
downstream-no@@@No `HttpServerLeanin`, `TransportLeanin` or `WebSocketLeanin` production behavior or source is adopted, and no HTTP route feature is adopted
host@@@Host `guanyin`, Linux `6.18.68` x86_64
host-nproc@@@`nproc=32`
scope@@@without a separate scope
lean-version@@@Lean 4.35.0 commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`
node-version@@@Node `v24.21.0`
h2load-version@@@h2load `nghttp2/1.70.0`
upstream-layout@@@in-tree `leanin-core` path dependency required an empty untracked `.lake/packages` directory
pin-result@@@each materialized `.lake/packages/leanin` reads back `HEAD=6d07ef3f43296b257f7798846d05a051069c976c` and `TAG=v0.30.0` clean
bench-build@@@417 jobs
stress-counts@@@94021, 88306, 55500, 46891, 60066, 61562, 54123, 47603, 51651 and 43821 (603544 succeeded requests total)
stress-outcome@@@no SIGSEGV, no exit 139, no server hang, and server exit 0 on stdin EOF
eof@@@4 iterations, workers=2
eof-outcome@@@`EXITED rc=0` in every iteration, with no hang or core
full-gate@@@root build 51 jobs; eight `tests/*/Check.lean` checks all assertions passed with 2039 PASS lines; `tests/suite` build 449 jobs; 199 suite PASS rows
full-gate-result@@@total PASS=2238 FAIL=0 GAP=0
import-closure@@@exit 0 with 6 PASS; 49 discovered modules resolved; 746-module transitive closure contains no LeanIn or Std.Async module; 2128 `Http.H2`-family declarations reference no forbidden effects
http-contracts@@@`http-server-leanin` contracts (1403 PASS total
nested-contracts@@@nested mailbox-lanehandoff, server-pinned-recv and h2-pinned-recv contracts (12 PASS total)
transport-contracts@@@78 PASS total) exited 0
ws-check@@@`websocket-leanin` check printed `all cases passed` (315 PASS total)
suite-trace-pass@@@`http-spawnshelltrace-contract` passed (32 PASS rows total across the loop)
suite-trace-fail@@@`http-pumptrace-contract` failed two rows, `h2-pump-lookahead-gated-pull-pairs` (`the second DATA frame was "efgh" last=false`) and `h2-pump-reset-during-pull-pairs` (`the reset stream observed 1 stream-1 DATA frames`), and the loop stopped before `http-servershell-trace-contract`
suite-base@@@Both rows fail identically on the clean base `b6582d7` tree with LeanIn `v0.29.3`, so this is a pre-existing base failure and not caused by the pin move
upstream-build@@@`lake build controls` built 167 jobs
pcs8@@@PCS8|ok|closeStream=ok|postCloseRequest=error:closed|postCloseResponse=error:closed|openStream2=ok|dirtyClose=ok|openAfterDirty=error:closed|peerEof=1
sj5@@@mailboxSubmit=submitted|mailboxFull=full|mailboxTakeOrder=a|mailboxPostCancel=closed|channelSend=sent|channelRecv=a|channelClosedSend=closed|channelClosedRecv=closed|poolRan=yes|mpscOfferA=accepted|mpscOfferB=full|mpscTakeOrder=a
sj6-new-rows@@@newRows=16
sj6-awaitability@@@awaitabilityRows=670
sj6-refusal@@@refusalRows=82
cw7@@@CW7 failed on the pristine `v0.30.0` tag: `README.md` line 367 carries the new `0.30.0` release bullet containing `chosen-worker`, which the CW7 forbidden-token regex matches, while the exact-line exclusion at `tests/chosen-worker-placement-contract.sh` lines 350-378 excludes only the historical `0.29.0` release bullet line
measure-not@@@Queue `MEASURE` was not run; no timing, ratio or threshold claim is made
shape-result@@@the four shape scripts (`performance-doc-shape.sh`, `route-matrix-shape.sh`, `agents-inventory.sh`, `h1-verification-shape.sh`) exited 0 with 628 PASS and 0 FAIL (`performance-doc-shape.sh` 391 PASS, `route-matrix-shape.sh` 33 PASS, `agents-inventory.sh` 157 PASS, `h1-verification-shape.sh` 47 PASS)
shape-checks@@@recorded v0.30.0 section checks, stale `v0.29.3` current-pin controls and preserved historical rows
treefmt-result@@@`treefmt --ci` on the changed paths traversed 26 files, emitted 11 files for processing, formatted 11 files (0 changed) and exited 0 with no new formatting finding
limits-workstation@@@workstation development-loop results on a shared host
limits-values@@@values are recorded, never asserted
limits-canonical@@@make no release or canonical claim
limits-history@@@Historical v0.29.3 and earlier sections and rows remain preserved as history
cadence@@@Re-measure this section whenever the LeanIn pin, loader commands, or bench-serving changes.
C298_FACTS
}

c298_command_needles() {
  cat <<'C298_COMMANDS'
nix develop "path:$PWD" -c bash -c 'cd bench && lake build bench-serving && lake build bench-h1-compat'
bash stress.sh <binary> 2 10 1 1
bash test_idle_eof2.sh
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
bash bench/contracts/performance-doc-shape.sh
bash bench/contracts/route-matrix-shape.sh
bash bench/contracts/agents-inventory.sh
bash bench/contracts/h1-verification-shape.sh
nix develop "path:$PWD" -c treefmt --ci
C298_COMMANDS
}

c298_check_headings() {
  local path="$1" bad=0 count prev_line hist_line repro_line
  count="$(grep -cxF -- "$c298_heading" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-c298: recorded v0.30.0 pin adoption heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    bad=1
  fi
  prev_line="$(awk -v h="$c298_prev_heading" '$0 == h {print NR; exit}' "$path")"
  current_line="$(awk -v h="$c298_heading" '$0 == h {print NR; exit}' "$path")"
  hist_line="$(awk -v h="$c298_hist_heading" '$0 == h {print NR; exit}' "$path")"
  repro_line="$(awk -v h="$c298_repro_heading" '$0 == h {print NR; exit}' "$path")"
  if [ -z "$prev_line" ] || [ -z "$current_line" ] || [ -z "$hist_line" ] || [ -z "$repro_line" ]; then
    printf 'FAIL headings-c298: required headings missing for line order (v0.29.3 pin adoption, v0.30.0 pin adoption, Historical benchmark naming, Reproducing)\n' >&2
    bad=1
  elif ! { [ "$prev_line" -lt "$current_line" ] && [ "$current_line" -lt "$hist_line" ] && [ "$hist_line" -lt "$repro_line" ]; }; then
    printf 'FAIL headings-c298: heading line order invalid (v0.29.3 pin adoption %s, v0.30.0 pin adoption %s, Historical benchmark naming %s, Reproducing %s)\n' \
      "$prev_line" "$current_line" "$hist_line" "$repro_line" >&2
    bad=1
  fi
  if [ -z "$(c298_section "$path")" ]; then
    printf 'FAIL headings-c298: recorded v0.30.0 pin adoption section is empty or missing\n' >&2
    bad=1
  fi
  return "$bad"
}

c298_check_facts() {
  local path="$1" flat bad=0 line label needle
  flat="$(c298_flat_section "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-c298: recorded v0.30.0 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL facts-c298: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<<"$(c298_fact_needles)"
  if [[ $flat == *"$c298_stale_pin"* ]]; then
    printf 'FAIL facts-c298: stale v0.29.3 pin sentence remains in v0.30.0 PERFORMANCE section\n' >&2
    bad=1
  fi
  return "$bad"
}

c298_check_commands() {
  local path="$1" section bad=0 needle
  section="$(c298_section "$path")"
  if [ -z "$section" ]; then
    printf 'FAIL commands-c298: recorded v0.30.0 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r needle; do
    [ -z "$needle" ] && continue
    if ! printf '%s\n' "$section" | grep -qF -- "$needle"; then
      printf 'FAIL commands-c298: missing recorded command: %s\n' "$needle" >&2
      bad=1
    fi
  done <<<"$(c298_command_needles)"
  return "$bad"
}

c298_guard_process_vocab() {
  c298_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
c298_guard_local_path() {
  c298_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/'
}
c298_guard_escape() {
  c298_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
c298_guard_tmp_path() {
  c298_section "$1" | grep -qF -- '/tmp/'
}
c298_check_guards() {
  local path="$1" bad=0
  if [ -z "$(c298_section "$path")" ]; then
    printf 'FAIL guards-c298: recorded v0.30.0 pin adoption section missing or empty\n' >&2
    return 1
  fi
  if c298_guard_process_vocab "$path"; then
    printf 'FAIL guards-c298: process or plan vocabulary in recorded v0.30.0 pin adoption section\n' >&2
    bad=1
  fi
  if c298_guard_local_path "$path"; then
    printf 'FAIL guards-c298: machine-local or scratch path in recorded v0.30.0 pin adoption section\n' >&2
    bad=1
  fi
  if c298_guard_escape "$path"; then
    printf 'FAIL guards-c298: escape artifact in recorded v0.30.0 pin adoption section\n' >&2
    bad=1
  fi
  if c298_guard_tmp_path "$path"; then
    printf 'FAIL guards-c298: /tmp/ literal in recorded v0.30.0 pin adoption section\n' >&2
    bad=1
  fi
  return "$bad"
}

# --- Recorded LeanIn v0.34.0 pin adoption and runtime verification ---
c34_heading='## Recorded LeanIn v0.34.0 pin adoption and runtime verification'
c34_prev_heading='## Recorded H1P owner-lane adoption (LeanIn v0.30.0)'
c34_hist_heading="$nv_hist_heading"
c34_repro_heading="$nv_repro_heading"
c34_stale_pin='LeanIn `v0.30.0` at commit `6d07ef3f43296b257f7798846d05a051069c976c`'
c34_section() {
  awk -v h="$c34_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
c34_flat_section() {
  c34_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
c34_fact_needles() {
  cat <<'C34_FACTS'
measured-composition-base@@@base `16680198a223e37e741fc02ef518fb64fc5ffe85` plus pin commit `6ef42e4ddc1564137b3ed6e5d909462d26e2788b` and teardown commit `b5e874fa48b998db325b91c6769f1136b2192d3d`
leanin-pin@@@LeanIn `v0.34.0` at commit `49e73fd50da0d53ab2f9dbf07b659b24ef84397d`
tag-merge@@@tag `v0.34.0`, merge PR #324, release commit `cdde2d77`
commit-date@@@commit date `2026-12-23T17:22:21+01:00`
sctls-pin@@@`sc_tls` `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2` unchanged
seven-declarations@@@Seven LeanIn-bearing Lake workspaces declare LeanIn directly at `v0.34.0`
bench-lakefile@@@`bench/lakefile.lean`
transport-lakefile@@@`packages/transport-leanin/lakefile.lean`
http-lakefile@@@`packages/http-server-leanin/lakefile.lean`
contracts-lakefile@@@`packages/http-server-leanin/check/contracts/lakefile.lean`
websocket-lakefile@@@`packages/websocket-leanin/lakefile.lean`
suite-lakefile@@@`tests/suite/lakefile.lean`
proxy-lakefile@@@`tests/proxy/lakefile.lean`
seven-manifests@@@All seven LeanIn-bearing manifests record LeanIn rev `49e73fd50da0d53ab2f9dbf07b659b24ef84397d` and inputRev `v0.34.0`
inherited-false@@@`inherited: false`
core-path@@@`.lake/packages/leanin/leanin-core`
core-inherited@@@`inherited: true`
no-proofs@@@no `«leanin-core-proofs»` entry
sctls-entries@@@Every `sc_tls` entry stays at `v0.8.0` and commit `766d720d0cc55416b634772b192f807265c2e6c2`
materialized-head@@@materialized LeanIn checkout in all seven workspaces reads back HEAD `49e73fd50da0d53ab2f9dbf07b659b24ef84397d` and exact tag `v0.34.0`, clean
materialized-sctls@@@materialized `sc_tls` checkout reads back `766d720d0cc55416b634772b192f807265c2e6c2`
manifest-assertion@@@manifest assertion reports 7 PASS/0 FAIL
build-shared@@@`@leanin/LeanIn:shared` build ran 214 jobs and exited 0
lib-size@@@`libleanin_LeanIn.so` is 24,437,456 bytes with `file_core` folded in
strings-count@@@`strings` count for `file_core` is 1
needed@@@the only `NEEDED` entries are system `libc`, `libpthread`, `libdl` and `libm`
no-sc-tls@@@Upstream `v0.34.0` declares no `sc_tls` requirement in any lakefile
audit-031@@@`v0.31.0` carries #308 generic pollable fd/`IoSource` and #315 `Pinned.finally` cleanup under owner-executor stop
audit-032@@@`v0.32.0` carries #316 teardown-safe delivery and opt-in `Submitted.cancel`/`drain`/`cancelAndDrain`, #317 `PinnedConnReadiness`/`observeReadiness`/`readinessAsync` with connection-private lookahead drained in order by every receive surface, #298 bounded owner-wake fast path for `StreamJob`/`Mpsc`, and #302 bounded client and internal fast paths with removal of `PinnedClient.requireOwner`
audit-0321@@@`v0.32.1` carries #319 `FastRecvState` allocation trim
audit-033@@@`v0.33.0` carries #311 cooperative `BlockingToken` cancellation and #319/#322 design notes
audit-034@@@`v0.34.0` carries #322 the caller-owned `BlockingPool` filesystem File bridge and #323 path-based `LeanIn.FS.Namespace`, plus `libfile_core.a` added to five upstream whole-archive loader fixtures
limits-mailbox@@@`StreamMailbox` list bookkeeping remains deferred under #298
limits-302@@@broader client runtime #302 asks and the `Pinned` representation cleanup remain deferred
limits-319@@@#319 makes no strict lock-free sequential-receive claim
limits-311@@@#311 is cooperative only with no forced syscall preemption
limits-fs@@@#322/#323 cover POSIX regular files and directories only, with no `io_uring`, no FIFO/buffered sequential wrapper, no `openat` or fd-relative handles, and cancellation cannot recall an admitted syscall
limits-nonclaims@@@no timing, ratio, throughput or weak-memory claim is made
requireowner-removed@@@`PinnedClient.requireOwner` is removed with zero downstream call sites
requireowner-doc@@@the only `requireOwner` mention in the repository is the unrelated `PinnedConnRoute.requireOwner` route capability in `docs/PERFORMANCE.md`
downstream-audit@@@Existing `PinnedClient` uses in `Exchange.lean` and `H2/Carrier.lean`
teardown-finally@@@`LeanIn.Runtime.Pinned.finally driver (teardownStreamingDriver pc rt)`
teardown-wrapper-deleted@@@former try/catch `runStreamingDriverWithTeardown` wrapper and inline teardown outside `Pinned.finally` are deleted
teardown-awaitleaf@@@`Pinned.liftIO`/`PinnedConn.liftIO` refuse when `env.routeLive` is false
teardown-preserved@@@all unrelated mailbox and `PinnedConn.awaitLeaf` uses are preserved
no-route@@@No `HttpServerLeanin`, `TransportLeanin` or `WebSocketLeanin` route feature is adopted
teardown-n233-submitted@@@adopts the `#316` submission primitives `Submitted.start`, `SelectArm.submitted` and `Submitted.cancelAndDrain`
teardown-n233-waits@@@retained read wait (machine op `PinnedConn.recvAsync`) and its job wait (`StreamJob.awaitOwner`)
teardown-n233-producer@@@response-body producer stays a `Pinned.spawn` child
teardown-n233-cancel@@@cancels/drains the retained slots through the once-bound owner-lane `PinnedConn` context (`PinnedConn.awaitLeaf` and the route `opCtx`)
teardown-n233-preserved@@@`pinnedClosedMessage`, the sink/job/producer/`WakeRegistration` cleanup and the existing capacity-1 `StreamJob` queue are preserved
teardown-n233-no-claim@@@No public route or signature changed and no new feature route or new performance claim is introduced
sc7-green@@@on pristine `v0.34.0`, `tests/pinned-conn-contract.sh SC7` exited 0
sc7-green-record@@@`handlerRan=1|finalizerCount=1|finalizerTid=ownerTid|finalizeResult=userError|closedCausePreserved=1`
sc7-red@@@On an isolated base `eb4b065` production tree with the fix-commit test files overlaid, SC7 exited 1 with
sc7-red-record@@@`handlerRan=1|finalizerCount=0|finalizerTid=0|finalizeMessage=pinnedFinallyRefusedMessage|closedCausePreserved=0`
sc7-limits@@@Off-owner or absent-lane refusal keeps `pinnedFinallyRefusedMessage`, and SC7 covers only the one-carrier accepted-route stop drain
upstream-build@@@pristine upstream `lake build controls` completed 169 jobs and exited 0
focused-proxy@@@`http-server-leanin-proxy-streaming-sink-contract` 1316 PASS, 0 FAIL
focused-single@@@`http-server-leanin-h1-single-pinned-streaming-contract` 346 PASS, 0 FAIL
focused-route@@@`http-server-leanin-h1-route-fastpath-contract` 1135 PASS, 0 FAIL
focused-adoption@@@`http-server-leanin-h1-fastpath-adoption-contract` 412 PASS
focused-total@@@combined total 3209 PASS, 0 FAIL, including the PS3/R8 stop-drain rows that observe the exact `pinnedClosedMessage` once on `onBodyFailure` and the closed-cause stop drain
limits-workstation@@@workstation development-loop results on a shared host
limits-values@@@values are recorded, never asserted
limits-canonical@@@make no release or canonical claim
limits-history@@@recorded `v0.30.0` section and earlier sections and rows remain preserved as history
cadence@@@Re-measure this section whenever the LeanIn pin, loader commands, or bench-serving changes.
C34_FACTS
}

c34_command_needles() {
  cat <<'C34_COMMANDS'
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
bash stress.sh <binary> 2 10 1 1
bash test_idle_eof2.sh
bash bench/contracts/performance-doc-shape.sh
bash bench/contracts/route-matrix-shape.sh
bash bench/contracts/agents-inventory.sh
bash bench/contracts/h1-verification-shape.sh
nix develop "path:$PWD" -c treefmt --ci
nix develop -c lake build controls
nix develop -c bash tests/pinned-conn-contract.sh SC7
C34_COMMANDS
}

c34_check_headings() {
  local path="$1" bad=0 count prev_line current_line hist_line repro_line
  count="$(grep -cxF -- "$c34_heading" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-c34: recorded v0.34.0 pin adoption heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    bad=1
  fi
  prev_line="$(awk -v h="$c34_prev_heading" '$0 == h {print NR; exit}' "$path")"
  current_line="$(awk -v h="$c34_heading" '$0 == h {print NR; exit}' "$path")"
  hist_line="$(awk -v h="$c34_hist_heading" '$0 == h {print NR; exit}' "$path")"
  repro_line="$(awk -v h="$c34_repro_heading" '$0 == h {print NR; exit}' "$path")"
  if [ -z "$prev_line" ] || [ -z "$current_line" ] || [ -z "$hist_line" ] || [ -z "$repro_line" ]; then
    printf 'FAIL headings-c34: required headings missing for line order (H1P owner-lane adoption, v0.34.0 pin adoption, Historical benchmark naming, Reproducing)\n' >&2
    bad=1
  elif ! { [ "$prev_line" -lt "$current_line" ] && [ "$current_line" -lt "$hist_line" ] && [ "$hist_line" -lt "$repro_line" ]; }; then
    printf 'FAIL headings-c34: heading line order invalid (H1P owner-lane adoption %s, v0.34.0 pin adoption %s, Historical benchmark naming %s, Reproducing %s)\n' \
      "$prev_line" "$current_line" "$hist_line" "$repro_line" >&2
    bad=1
  fi
  if [ -z "$(c34_section "$path")" ]; then
    printf 'FAIL headings-c34: recorded v0.34.0 pin adoption section is empty or missing\n' >&2
    bad=1
  fi
  return "$bad"
}

c34_check_facts() {
  local path="$1" flat bad=0 line label needle
  flat="$(c34_flat_section "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-c34: recorded v0.34.0 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL facts-c34: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<<"$(c34_fact_needles)"
  if [[ $flat == *"$c34_stale_pin"* ]]; then
    printf 'FAIL facts-c34: stale v0.30.0 pin sentence remains in v0.34.0 PERFORMANCE section\n' >&2
    bad=1
  fi
  return "$bad"
}

c34_check_commands() {
  local path="$1" section bad=0 needle
  section="$(c34_section "$path")"
  if [ -z "$section" ]; then
    printf 'FAIL commands-c34: recorded v0.34.0 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r needle; do
    [ -z "$needle" ] && continue
    if ! printf '%s\n' "$section" | grep -qF -- "$needle"; then
      printf 'FAIL commands-c34: missing recorded command: %s\n' "$needle" >&2
      bad=1
    fi
  done <<<"$(c34_command_needles)"
  return "$bad"
}

c34_guard_process_vocab() {
  c34_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
c34_guard_local_path() {
  c34_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/'
}
c34_guard_escape() {
  c34_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
c34_guard_tmp_path() {
  c34_section "$1" | grep -qF -- '/tmp/'
}
c34_check_guards() {
  local path="$1" bad=0
  if [ -z "$(c34_section "$path")" ]; then
    printf 'FAIL guards-c34: recorded v0.34.0 pin adoption section missing or empty\n' >&2
    return 1
  fi
  if c34_guard_process_vocab "$path"; then
    printf 'FAIL guards-c34: process or plan vocabulary in recorded v0.34.0 pin adoption section\n' >&2
    bad=1
  fi
  if c34_guard_local_path "$path"; then
    printf 'FAIL guards-c34: machine-local or scratch path in recorded v0.34.0 pin adoption section\n' >&2
    bad=1
  fi
  if c34_guard_escape "$path"; then
    printf 'FAIL guards-c34: escape artifact in recorded v0.34.0 pin adoption section\n' >&2
    bad=1
  fi
  if c34_guard_tmp_path "$path"; then
    printf 'FAIL guards-c34: /tmp/ literal in recorded v0.34.0 pin adoption section\n' >&2
    bad=1
  fi
  return "$bad"
}

# --- Recorded H1P owner-lane adoption (LeanIn v0.30.0) ---
h1p_heading='## Recorded H1P owner-lane adoption (LeanIn v0.30.0)'
h1p_prev_heading="$c298_heading"
h1p_hist_heading="$nv_hist_heading"
h1p_repro_heading="$nv_repro_heading"
h1p_section() {
  awk -v h="$h1p_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
h1p_flat_section() {
  h1p_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
h1p_fact_needles() {
  cat <<'H1P_FACTS'
measured-base@@@base `c8f963d75af0aa9411fbfcefcef28805bddc6aa6`
measured-final@@@commit `506fdb8e0b3a0558490bb4d545466cb192f9966f`
measured-blobs@@@identical `Server.lean` and `H1FastPathAdoptionContract.lean` blobs
measured-commits@@@rebased as commits `28e625a` (pinned streaming), `695fdf5` (gated handoff), `829eff9` (pinned buffered group) and `82a2d19` (dispatch inline)
base-revision@@@base revision `0558378ee35544ff2d3e3f7db27b8969e5d26137`
final-bytes@@@The final callgrind, strace and throughput rows below were measured on the post-cleanup final bytes on base `0558378ee35544ff2d3e3f7db27b8969e5d26137`
contract-sha@@@`dcc1ed129ec3ca80b8b33cfd18408a6a0817c372706ce268bf35d52ece782039`
host@@@Host `guanyin`, Linux `6.18.68` x86_64, `nproc=32`, a shared host
tool-versions@@@Lean 4.35.0 commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`, Node `v24.21.0` and h2load `nghttp2/1.70.0`
no-threshold@@@No wall-time, throughput, ratio, latency or timing threshold claim
adopted-recv@@@`PinnedConn.recvWithPinned` (direct receive)
adopted-send@@@`PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`
adopted-liftio@@@`PinnedConn.liftIO` bookkeeping and `OwnerLaneCell` state
buffered-direct-loop@@@the pinned buffered group runs a direct owner-lane `Pinned` loop (not a compiled `recvWith?`/`sendAsync` machine) with the owner context bound once per connection
inline-fused@@@dispatch inline uses fused owner-lane bookkeeping and `OwnerLaneCell` state
mailbox-deferred@@@The dispatch mailbox selection remains the merged base implementation
mailbox-issues@@@deferred on `#298`/`#302`/`#316` and is not claimed lock-free or faster
p2-preserved@@@The pinned P2 `ResponseSink`/`StreamJob`/`PinnedResponsePlan` routes and their behavior remain unchanged
criterion@@@Approved acceptance criterion (revision 11): the owner-lane eager/ready fast path is lock-free with no per-request route/runtime mutex, condvar, global registry, stop-table lock or wake-all
criterion-path@@@attested eager/fixed response sources, already-buffered or parse-pending bodyless requests, and ready owner-lane send/receive carry none of those per request, with bounded targeted handoff only for gated or off-owner sources
residual@@@Sequential empty-buffer keep-alive fallback remains documented residual `#319`
contract-result@@@Final state `412 PASS / 0 FAIL`; base `408 PASS / 4 FAIL` on the scenarios' own `pinnedTaken` assertions
contract-rows@@@pinned streaming single and group `40 > 16`, pinned buffered `96 > 16`, dispatch inline `80 > 16`
contract-deltas@@@Final steady deltas: pinned streaming single and group `16/16` bound `16`, pinned buffered `16/16`, dispatch inline `16/16`
contract-broadcast@@@`pinnedBroadcasts` delta `0`
contract-fallback@@@sequential fallback control records `14` bound `64` final versus `35` bound `64` base
callgrind-sequential@@@group pinned streaming `125599.6 -> 91836.2` Ir/req (`-26.9%`)
callgrind-single@@@single pinned streaming `129037.1 -> 93568.4` (`-27.5%`)
callgrind-inline@@@dispatch inline `244797.8 -> 124553.4` (`-49.1%`)
callgrind-pipelined@@@group pinned streaming `55908.5 -> 59435.2` Ir/req (`+6.3%`, alloc `603.7 -> 673.0`, `+11.5%`)
callgrind-pipelined-single@@@single pinned streaming `55921.6 -> 59525.0` (`+6.4%`, alloc `603.6 -> 673.9`, `+11.6%`)
callgrind-pipelined-inline@@@dispatch inline `175000.7 -> 93556.2` (`-46.5%`, alloc `2141.4 -> 1329.5`)
symbol-writev@@@strace `write` `0.01/req` and eager response `writev` `1.00/req`
symbol-recv@@@receive `np_ctx_owner_read_buffered` `1.000` (`2.000`), `np_ctx_owner_read` `3.000` (`4.000`)
symbol-stop@@@`onStopItem` family `3.000` (`9.000`), `commitStopItemCore` `3.000` (`9.000`)
symbol-watch@@@`Leaf.watchCancel` observer lock (symbol `Leaf_watchCancel`) `8.000` (`0.000`)
symbol-basemutex@@@`std::mutex`/`lean_io_basemutex` lock `5.000` group streaming, `8.015` single streaming, `5.000` dispatch inline (base `6.000`/`12.015`/`31.000`)
symbol-mutexnew@@@`Std_Mutex_new` `0`/`0`/`2` (base `4`/`4`/`11`)
symbol-inline-cancel@@@dispatch inline pipelined keeps `Task_Cancel_new` `1.000/req` and `Std_Mutex_new`/`basemutex_new` `2.000/req`
strace@@@Strace (per request, all rows `requests=400` both sequential and pipelined): sequential total `10.07-10.24` syscalls/req (base `10.10-10.32`), `read` ~`1.03-1.04`, `epoll_pwait` ~`1.02`, `gettid` ~`1.06`, `write` `0.01`, eager response `writev` `1.00`
strace-futex-seq@@@final group/single/inline sequential show no futex while base sequential single shows `48` futex (`0.12/req`)
strace-pipelined@@@Pipelined total `4.09-4.36` syscalls/req (base `4.14-4.28`)
strace-futex-pipe@@@final pipelined group/inline and base pipelined group/single/inline show no futex
strace-futex-pipe-single@@@recorded final pipelined single series log shows `45` futex calls (`0.11/req`) and a repeat pipelined single run measured `4.12` syscalls/req total with no futex
throughput-group@@@group pinned streaming `62223 -> 64857` (`1.042x`)
throughput-single@@@single pinned streaming `57943 -> 60435` (`1.043x`)
throughput-inline@@@dispatch inline `36728 -> 50182` (`1.366x`)
throughput-mailbox@@@dispatch mailbox (deferred baseline) `24108 -> 29651` (`1.230x`)
throughput-buffered@@@pinned buffered `29658 -> 58187` (`1.962x`)
paired-params@@@h2load `-n 2000 -c 4`, 3 rounds, warmup 500, workers=1
pipelined-client@@@Pipelined external Node client (`N=10000` one-write batches, 3 rounds
pipelined-group@@@group pinned streaming `75028 -> 81719` (`+8.9%`)
pipelined-single@@@single pinned streaming `75424 -> 83466` (`+10.6%`)
adverse-inline@@@dispatch inline `55785 -> 43009` (`-22.9%`, adverse row disclosed)
residual-table-basemutex@@@| `std::mutex`/`lean_io_basemutex` lock | `5.000/req` group streaming, `8.015/req` single streaming, `5.000/req` dispatch inline | `6.000`/`12.015`/`31.000` | `#319` fallback observation |
residual-table-watch@@@| `Leaf.watchCancel` observer lock (symbol `Leaf_watchCancel`) | `8.000/req` wrapper-inclusive | `0.000/req` | `#319` fallback observation |
residual-table-pinned@@@| `pinnedTaken` | `2/req` (`16` over `N=8`) | `40` single/group, `96` buffered, `80` inline | contract bound `16` |
residual-table-cancel@@@| `Task.Cancel.new` (dispatch inline downstream) | `2.000/req` `Std_Mutex_new`/`lean_io_basemutex_new` cells, not locked on the fast path | `11`/`12` cells | `#319` downstream observation |
adverse-disclosed@@@Adverse rows disclosed: pipelined group streaming Ir `+6.3%` and alloc `+11.5%`; pipelined single streaming Ir `+6.4%` and alloc `+11.6%`; dispatch inline pipelined throughput `-22.9%`.
limits@@@workstation development-loop observations on a shared host; values are recorded, never asserted; no release or canonical claim and no reference-instance rows
preserved@@@The historical v0.30.0 pin section and earlier sections and rows remain preserved as history and are not re-measured
cadence@@@Re-measure this section whenever the H1 pinned routes, `H1FastPathAdoptionContract`, the LeanIn pin or `bench-serving` changes.
H1P_FACTS
}
h1p_command_needles() {
  cat <<'H1P_COMMANDS'
nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h1-fastpath-adoption-contract && timeout --kill-after=1s 120s lake exe http-server-leanin-h1-fastpath-adoption-contract'
bash bench/contracts/performance-doc-shape.sh
bash bench/contracts/route-matrix-shape.sh
bash bench/contracts/agents-inventory.sh
bash bench/contracts/h1-verification-shape.sh
nix develop "path:$PWD" -c treefmt --ci
H1P_COMMANDS
}
h1p_check_opening() {
  local path="$1" flat
  flat="$(awk '/^## Construction$/{exit} {print}' "$path" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  if [[ $flat != *'A recorded H1P owner-lane adoption run at LeanIn `v0.30.0` is recorded under **Recorded H1P owner-lane adoption (LeanIn v0.30.0)**; earlier sections are preserved as history.'* ]]; then
    printf 'FAIL opening-h1p: recorded H1P owner-lane adoption pointer missing or altered in PERFORMANCE opening\n' >&2
    return 1
  fi
  return 0
}
h1p_check_headings() {
  local path="$1" bad=0 count prev_line new_line hist_line repro_line
  count="$(grep -cxF -- "$h1p_heading" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-h1p: recorded H1P owner-lane adoption heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    bad=1
  fi
  prev_line="$(awk -v h="$h1p_prev_heading" '$0 == h {print NR; exit}' "$path")"
  new_line="$(awk -v h="$h1p_heading" '$0 == h {print NR; exit}' "$path")"
  hist_line="$(awk -v h="$h1p_hist_heading" '$0 == h {print NR; exit}' "$path")"
  repro_line="$(awk -v h="$h1p_repro_heading" '$0 == h {print NR; exit}' "$path")"
  if [ -z "$prev_line" ] || [ -z "$new_line" ] || [ -z "$hist_line" ] || [ -z "$repro_line" ]; then
    printf 'FAIL headings-h1p: required headings missing for line order (v0.30.0 pin adoption, H1P owner-lane adoption, Historical benchmark naming, Reproducing)\n' >&2
    bad=1
  elif ! { [ "$prev_line" -lt "$new_line" ] && [ "$new_line" -lt "$hist_line" ] && [ "$hist_line" -lt "$repro_line" ]; }; then
    printf 'FAIL headings-h1p: heading line order invalid (v0.30.0 pin adoption %s, H1P owner-lane adoption %s, Historical benchmark naming %s, Reproducing %s)\n' \
      "$prev_line" "$new_line" "$hist_line" "$repro_line" >&2
    bad=1
  fi
  if [ -z "$(h1p_section "$path")" ]; then
    printf 'FAIL headings-h1p: recorded H1P owner-lane adoption section is empty or missing\n' >&2
    bad=1
  fi
  return "$bad"
}
h1p_check_facts() {
  local path="$1" flat bad=0 line label needle
  flat="$(h1p_flat_section "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-h1p: recorded H1P owner-lane adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL facts-h1p: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<<"$(h1p_fact_needles)"
  if [[ $flat == *'compiled pinned-body connection machine runs through `PinnedConn.route.run`'* ]]; then
    printf 'FAIL facts-h1p: stale compiled pinned-body machine description remains in H1P section\n' >&2
    bad=1
  fi
  return "$bad"
}
h1p_check_commands() {
  local path="$1" section bad=0 needle
  section="$(h1p_section "$path")"
  if [ -z "$section" ]; then
    printf 'FAIL commands-h1p: recorded H1P owner-lane adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r needle; do
    [ -z "$needle" ] && continue
    if ! printf '%s\n' "$section" | grep -qF -- "$needle"; then
      printf 'FAIL commands-h1p: missing recorded command: %s\n' "$needle" >&2
      bad=1
    fi
  done <<<"$(h1p_command_needles)"
  return "$bad"
}
h1p_guard_process_vocab() {
  h1p_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
h1p_guard_local_path() {
  h1p_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/'
}
h1p_guard_escape() {
  h1p_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
h1p_guard_tmp_path() {
  h1p_section "$1" | grep -qF -- '/tmp/'
}
h1p_check_guards() {
  local path="$1" bad=0
  if [ -z "$(h1p_section "$path")" ]; then
    printf 'FAIL guards-h1p: recorded H1P owner-lane adoption section missing or empty\n' >&2
    return 1
  fi
  if h1p_guard_process_vocab "$path"; then
    printf 'FAIL guards-h1p: process or plan vocabulary in recorded H1P owner-lane adoption section\n' >&2
    bad=1
  fi
  if h1p_guard_local_path "$path"; then
    printf 'FAIL guards-h1p: machine-local or scratch path in recorded H1P owner-lane adoption section\n' >&2
    bad=1
  fi
  if h1p_guard_escape "$path"; then
    printf 'FAIL guards-h1p: escape artifact in recorded H1P owner-lane adoption section\n' >&2
    bad=1
  fi
  if h1p_guard_tmp_path "$path"; then
    printf 'FAIL guards-h1p: /tmp/ literal in recorded H1P owner-lane adoption section\n' >&2
    bad=1
  fi
  return "$bad"
}

v037_heading='## Recorded LeanIn v0.37.0 pin adoption and runtime verification'
v036_heading='## Recorded LeanIn v0.36.0 pin adoption and runtime verification'
v037_section() {
  awk -v h="$v037_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
v036_section() {
  awk -v h="$v036_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
v037_fact_needles() {
  cat <<'V037_FACTS'
pin@@@LeanIn `v0.37.0` is at commit `2e26b6a4ba14334a3b6ccef70828019dda986a52`
merge@@@merge PR #342
peer-credentials@@@#337
unix-abstraction@@@#338
workspaces@@@All ten LeanIn-bearing Lake workspaces declare LeanIn directly at `v0.37.0`
core-path@@@.lake/packages/leanin/leanin-core
bundle@@@leanin-v0.37.0.bundle
shape@@@bench/contracts/leanin-0370-shape.sh
sctls@@@sc_tls remains `v0.9.0` at commit `d6496a88f9a08288b9fb418a40144095175deb86`
cadence@@@Re-measure this section whenever the LeanIn pin
v036-pointer@@@Recorded LeanIn v0.36.0 pin adoption and runtime verification
V037_FACTS
}
v036_preserved_fact_needles() {
  cat <<'V036_FACTS'
pin@@@LeanIn `v0.36.0` is at commit `02b5feb520ee03e2a33eef7cb38591c84be6e70a`
workspaces@@@All eight LeanIn-bearing Lake workspaces declare LeanIn directly at `v0.36.0`
bundle@@@leanin-v0.36.0.bundle
shape@@@bench/contracts/leanin-0360-shape.sh
V036_FACTS
}
v037_check_section() {
  local path="$1" flat bad=0 line label needle count
  count="$(grep -cxF -- "$v037_heading" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-v037: recorded v0.37.0 pin adoption heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    bad=1
  fi
  flat="$(v037_section "$path" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-v037: recorded v0.37.0 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL facts-v037: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<<"$(v037_fact_needles)"
  if v037_section "$path" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal)\b'; then
    printf 'FAIL guards-v037: process vocabulary in recorded v0.37.0 pin adoption section\n' >&2
    bad=1
  fi
  if v037_section "$path" | grep -qF -e '/home/maren' -e 'scratch/' -e '/tmp/'; then
    printf 'FAIL guards-v037: machine-local or temporary path in recorded v0.37.0 pin adoption section\n' >&2
    bad=1
  fi
  if v037_section "$path" | grep -qF -e '\u2014' -e '\u2192'; then
    printf 'FAIL guards-v037: escape artifact in recorded v0.37.0 pin adoption section\n' >&2
    bad=1
  fi
  return "$bad"
}
v036_check_preserved() {
  local path="$1" flat bad=0 line label needle count
  count="$(grep -cxF -- "$v036_heading" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-v036: recorded v0.36.0 pin adoption heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    bad=1
  fi
  flat="$(v036_section "$path" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  if [ -z "$flat" ]; then
    printf 'FAIL preserved-v036: recorded v0.36.0 pin adoption section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL preserved-v036: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<<"$(v036_preserved_fact_needles)"
  return "$bad"
}

nv_emit_clean_fixture() {
  printf '# Performance fixture\n\n%s %s at commit `d6496a88f9a08288b9fb418a40144095175deb86`. A recorded workstation development-loop pin adoption and runtime verification run is recorded under %s; earlier sections are preserved as history. The earlier runs are preserved under %s, %s, %s, %s, %s, %s, %s, %s, %s, %s and %s.\n\n' "$nv_open_pin" "$nv_open_sctls" "$nv_open_pointer" "$nv_open_preserved_pointer_c360" "$nv_open_preserved_pointer_c35" "$nv_open_preserved_pointer_c342" "$nv_open_preserved_pointer_c341" "$nv_open_preserved_pointer_c34" "$nv_open_preserved_pointer_c298" "$nv_open_preserved_pointer_c297" "$nv_open_preserved_pointer_c296" "$nv_open_preserved_pointer_c295" "$nv_open_preserved_pointer_c29" "$nv_open_preserved_pointer"
  printf '## Construction\n\nConstruction text.\n\n'
  printf '## Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)\n\nPrevious section text.\n\n'
  printf '%s\n\n' "$nv_heading"
  while IFS= read -r nv_line; do
    [ -z "$nv_line" ] && continue
    printf '%s\n' "${nv_line#*@@@}"
  done <<<"$(nv_fact_needles)"
  printf '\n```bash\n'
  while IFS= read -r nv_line; do
    [ -z "$nv_line" ] && continue
    printf '%s\n' "$nv_line"
  done <<<"$(nv_command_needles)"
  printf '```\n\n'
  printf '%s\n\n' "$nv_matched_heading"
  printf 'Matched-worker matrix text.\n\n'
  printf '%s\n\n' "$c29_heading"
  while IFS= read -r nv_line; do
    [ -z "$nv_line" ] && continue
    printf '%s\n' "${nv_line#*@@@}"
  done <<<"$(c29_fact_needles)"
  printf '\n```bash\n'
  while IFS= read -r nv_line; do
    [ -z "$nv_line" ] && continue
    printf '%s\n' "$nv_line"
  done <<<"$(c29_command_needles)"
  printf '```\n\n'
  printf '%s\n\n' "$c295_heading"
  while IFS= read -r nv_line; do
    [ -z "$nv_line" ] && continue
    printf '%s\n' "${nv_line#*@@@}"
  done <<<"$(c295_fact_needles)"
  printf '\n```bash\n'
  while IFS= read -r nv_line; do
    [ -z "$nv_line" ] && continue
    printf '%s\n' "$nv_line"
  done <<<"$(c295_command_needles)"
  printf '```\n\n'
  printf '%s\n\n' "$c296_heading"
  while IFS= read -r nv_line; do
    [ -z "$nv_line" ] && continue
    printf '%s\n' "${nv_line#*@@@}"
  done <<<"$(c296_fact_needles)"
  printf '\n```bash\n'
  while IFS= read -r nv_line; do
    [ -z "$nv_line" ] && continue
    printf '%s\n' "$nv_line"
  done <<<"$(c296_command_needles)"
  printf '```\n\n'
  printf '%s\n\n' "$c297_heading"
  while IFS= read -r nv_line; do
    [ -z "$nv_line" ] && continue
    printf '%s\n' "${nv_line#*@@@}"
  done <<<"$(c297_fact_needles)"
  printf '\n```bash\n'
  while IFS= read -r nv_line; do
    [ -z "$nv_line" ] && continue
    printf '%s\n' "$nv_line"
  done <<<"$(c297_command_needles)"
  printf '```\n\n'
  printf '%s\n\n' "$c298_heading"
  while IFS= read -r nv_line; do
    [ -z "$nv_line" ] && continue
    printf '%s\n' "${nv_line#*@@@}"
  done <<<"$(c298_fact_needles)"
  printf '\n```bash\n'
  while IFS= read -r nv_line; do
    [ -z "$nv_line" ] && continue
    printf '%s\n' "$nv_line"
  done <<<"$(c298_command_needles)"
  printf '```\n\n'
  printf '%s\n\nH1P section text.\n\n' "$c34_prev_heading"
  printf '%s\n\n' "$c34_heading"
  while IFS= read -r nv_line; do
    [ -z "$nv_line" ] && continue
    printf '%s\n' "${nv_line#*@@@}"
  done <<<"$(c34_fact_needles)"
  printf '\n```bash\n'
  while IFS= read -r nv_line; do
    [ -z "$nv_line" ] && continue
    printf '%s\n' "$nv_line"
  done <<<"$(c34_command_needles)"
  printf '```\n\n'
  cat <<'NV_CLEAN_TAIL'
## Historical benchmark naming

Historical benchmark naming text.

## Reproducing

Reproduce text.
NV_CLEAN_TAIL
}

nv_remove_literal() {
  local needle="$1" src="$2" dst="$3"
  awk -v needle="$needle" '
    {
      line = $0
      out = ""
      while ((idx = index(line, needle)) > 0) {
        out = out substr(line, 1, idx - 1) "NV-MISSING"
        line = substr(line, idx + length(needle))
      }
      print out line
    }
  ' "$src" >"$dst"
}

nv_control_tmp="$(mktemp -d)"
nv_control_clean="$nv_control_tmp/clean.md"
nv_control_fail=0
nv_emit_clean_fixture >"$nv_control_clean"
nv_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = "dirty-fail" ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then
      ok=0
    fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then
      ok=0
    fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-nv: %s detector result unexpected\n' "$name" >&2
    nv_control_fail=1
    return 0
  fi
  printf 'PASS self-control-nv: %s\n' "$name"
}
nv_control_check clean-opening nv_check_opening "$nv_control_clean" "$nv_control_clean" clean-pass
nv_control_check clean-headings nv_check_headings "$nv_control_clean" "$nv_control_clean" clean-pass
nv_control_check clean-facts nv_check_facts "$nv_control_clean" "$nv_control_clean" clean-pass
nv_control_check clean-commands nv_check_commands "$nv_control_clean" "$nv_control_clean" clean-pass
nv_control_check clean-guards nv_check_guards "$nv_control_clean" "$nv_control_clean" clean-pass

awk -v h="$nv_heading" '$0 == h {next} {print}' "$nv_control_clean" >"$nv_control_tmp/dirty-missing-heading.md"
nv_control_check missing-heading nv_check_headings "$nv_control_tmp/dirty-missing-heading.md" "$nv_control_clean" dirty-fail
awk -v prev="$nv_prev_heading" -v new="$nv_heading" '$0 == prev {print new; next} $0 == new {print prev; next} {print}' "$nv_control_clean" >"$nv_control_tmp/dirty-order-heading.md"
nv_control_check wrong-heading-order nv_check_headings "$nv_control_tmp/dirty-order-heading.md" "$nv_control_clean" dirty-fail
nv_remove_literal 'LeanIn `v0.28.1` at commit `4f6a2556b3f403a14d7bd8c5ce3f7f0a1b1021f3`' "$nv_control_clean" "$nv_control_tmp/dirty-fact.md"
nv_control_check missing-pin-fact nv_check_facts "$nv_control_tmp/dirty-fact.md" "$nv_control_clean" dirty-fail
nv_remove_literal 'Measured production and bench code state is `b6a3b1f02e3fa671f450d31ffcb4e405349f9807` (production and bench code final)' "$nv_control_clean" "$nv_control_tmp/dirty-measured-state.md"
nv_control_check missing-measured-state nv_check_facts "$nv_control_tmp/dirty-measured-state.md" "$nv_control_clean" dirty-fail
nv_remove_literal 'base `e2d870c199b572aa557889b2492f2d1c3de44547` plus pin commit `6986787805eecc05e22e745daea75f9be8f21e99` and loader/contracts commit `b6a3b1f02e3fa671f450d31ffcb4e405349f9807`' "$nv_control_clean" "$nv_control_tmp/dirty-measured-composition.md"
nv_control_check missing-measured-composition nv_check_facts "$nv_control_tmp/dirty-measured-composition.md" "$nv_control_clean" dirty-fail
nv_remove_literal 'documentation was recorded at `23889a14d1b83684bdf8448ec42853c491eb9b94`' "$nv_control_clean" "$nv_control_tmp/dirty-measured-docs.md"
nv_control_check missing-measured-docs nv_check_facts "$nv_control_tmp/dirty-measured-docs.md" "$nv_control_clean" dirty-fail
nv_remove_literal 'bash stress.sh <binary> 2 10 1 1' "$nv_control_clean" "$nv_control_tmp/dirty-command.md"
nv_control_check missing-stress-command nv_check_commands "$nv_control_tmp/dirty-command.md" "$nv_control_clean" dirty-fail
sed 's/The current LeanIn pin is `v0.37.0`/The current LeanIn pin is `v0.26.1`/' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-open-pin.md"
nv_control_check stale-opening-pin nv_check_opening "$nv_control_tmp/dirty-stale-open-pin.md" "$nv_control_clean" dirty-fail
sed 's/The current LeanIn pin is `v0.37.0`/The current LeanIn pin is `v0.28.1`/' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-open-pin-v028.md"
nv_control_check stale-opening-pin-v028 nv_check_opening "$nv_control_tmp/dirty-stale-open-pin-v028.md" "$nv_control_clean" dirty-fail
sed 's/The current LeanIn pin is `v0.37.0`/The current LeanIn pin is `v0.29.0`/' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-open-pin-v029.md"
nv_control_check stale-opening-pin-v029 nv_check_opening "$nv_control_tmp/dirty-stale-open-pin-v029.md" "$nv_control_clean" dirty-fail
sed 's/The current LeanIn pin is `v0.37.0`/The current LeanIn pin is `v0.29.1`/' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-open-pin-v0291.md"
nv_control_check stale-opening-pin-v0291 nv_check_opening "$nv_control_tmp/dirty-stale-open-pin-v0291.md" "$nv_control_clean" dirty-fail
sed 's/The current LeanIn pin is `v0.37.0`/The current LeanIn pin is `v0.29.2`/' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-open-pin-v0292.md"
nv_control_check stale-opening-pin-v0292 nv_check_opening "$nv_control_tmp/dirty-stale-open-pin-v0292.md" "$nv_control_clean" dirty-fail
sed 's/The current LeanIn pin is `v0.37.0`/The current LeanIn pin is `v0.29.3`/' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-open-pin-v0293.md"
nv_control_check stale-opening-pin-v0293 nv_check_opening "$nv_control_tmp/dirty-stale-open-pin-v0293.md" "$nv_control_clean" dirty-fail
sed 's/The current LeanIn pin is `v0.37.0`/The current LeanIn pin is `v0.30.0`/' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-open-pin-v030.md"
nv_control_check stale-opening-pin-v030 nv_check_opening "$nv_control_tmp/dirty-stale-open-pin-v030.md" "$nv_control_clean" dirty-fail
sed 's/The current LeanIn pin is `v0.37.0`/The current LeanIn pin is `v0.34.0`/' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-open-pin-v034.md"
nv_control_check stale-opening-pin-v034 nv_check_opening "$nv_control_tmp/dirty-stale-open-pin-v034.md" "$nv_control_clean" dirty-fail
sed 's/The current LeanIn pin is `v0.37.0`/The current LeanIn pin is `v0.34.1`/' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-open-pin-v0341.md"
nv_control_check stale-opening-pin-v0341 nv_check_opening "$nv_control_tmp/dirty-stale-open-pin-v0341.md" "$nv_control_clean" dirty-fail
sed 's/The current LeanIn pin is `v0.37.0`/The current LeanIn pin is `v0.34.2`/' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-open-pin-v0342.md"
nv_control_check stale-opening-pin-v0342 nv_check_opening "$nv_control_tmp/dirty-stale-open-pin-v0342.md" "$nv_control_clean" dirty-fail
sed 's/The current LeanIn pin is `v0.37.0`/The current LeanIn pin is `v0.35.0`/' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-open-pin-v0350.md"
nv_control_check stale-opening-pin-v0350 nv_check_opening "$nv_control_tmp/dirty-stale-open-pin-v0350.md" "$nv_control_clean" dirty-fail
sed 's/The current LeanIn pin is `v0.37.0`/The current LeanIn pin is `v0.36.0`/' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-open-pin-v0360.md"
nv_control_check stale-opening-pin-v0360 nv_check_opening "$nv_control_tmp/dirty-stale-open-pin-v0360.md" "$nv_control_clean" dirty-fail
nv_remove_literal '**Recorded LeanIn v0.35.0 pin adoption and runtime verification**' "$nv_control_clean" "$nv_control_tmp/dirty-missing-preserved-v0350-pointer.md"
nv_control_check missing-preserved-v0350-pointer nv_check_opening "$nv_control_tmp/dirty-missing-preserved-v0350-pointer.md" "$nv_control_clean" dirty-fail
nv_remove_literal '**Recorded LeanIn v0.34.2 pin adoption and runtime verification**' "$nv_control_clean" "$nv_control_tmp/dirty-missing-preserved-v0342-pointer.md"
nv_control_check missing-preserved-v0342-pointer nv_check_opening "$nv_control_tmp/dirty-missing-preserved-v0342-pointer.md" "$nv_control_clean" dirty-fail
nv_remove_literal '**Recorded LeanIn v0.34.1 pin adoption and runtime verification**' "$nv_control_clean" "$nv_control_tmp/dirty-missing-preserved-v0341-pointer.md"
nv_control_check missing-preserved-v0341-pointer nv_check_opening "$nv_control_tmp/dirty-missing-preserved-v0341-pointer.md" "$nv_control_clean" dirty-fail
nv_remove_literal '**Recorded LeanIn v0.34.0 pin adoption and runtime verification**' "$nv_control_clean" "$nv_control_tmp/dirty-missing-preserved-v034-pointer.md"
nv_control_check missing-preserved-v034-pointer nv_check_opening "$nv_control_tmp/dirty-missing-preserved-v034-pointer.md" "$nv_control_clean" dirty-fail
nv_remove_literal '**Recorded LeanIn v0.29.1 pin adoption and runtime verification**' "$nv_control_clean" "$nv_control_tmp/dirty-missing-preserved-v0291-pointer.md"
nv_control_check missing-preserved-v0291-pointer nv_check_opening "$nv_control_tmp/dirty-missing-preserved-v0291-pointer.md" "$nv_control_clean" dirty-fail
awk '/^## Construction$/{print "at measured code state `e2d870c199b572aa557889b2492f2d1c3de44547`."; print; next} {print}' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-opening-measured-state.md"
nv_control_check stale-opening-measured-state nv_check_opening "$nv_control_tmp/dirty-stale-opening-measured-state.md" "$nv_control_clean" dirty-fail
awk -v h="$nv_heading" '$0 == h {print; print "Measured code state is `e2d870c199b572aa557889b2492f2d1c3de44547`."; next} {print}' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-section-measured-state.md"
nv_control_check stale-section-measured-state nv_check_facts "$nv_control_tmp/dirty-stale-section-measured-state.md" "$nv_control_clean" dirty-fail
awk -v h="$nv_heading" '$0 == h {print; print "at measured code state `e2d870c199b572aa557889b2492f2d1c3de44547`."; next} {print}' "$nv_control_clean" >"$nv_control_tmp/dirty-stale-section-at-measured-state.md"
nv_control_check stale-section-at-measured-state nv_check_facts "$nv_control_tmp/dirty-stale-section-at-measured-state.md" "$nv_control_clean" dirty-fail
awk -v h="$nv_heading" '$0 == h {print; print "planner"; next} {print}' "$nv_control_clean" >"$nv_control_tmp/dirty-vocab.md"
nv_control_check new-section-vocab nv_check_guards "$nv_control_tmp/dirty-vocab.md" "$nv_control_clean" dirty-fail
awk -v h="$nv_heading" '$0 == h {print; print "/home/maren/example"; next} {print}' "$nv_control_clean" >"$nv_control_tmp/dirty-path.md"
nv_control_check new-section-local-path nv_check_guards "$nv_control_tmp/dirty-path.md" "$nv_control_clean" dirty-fail
awk -v h="$nv_heading" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$nv_control_clean" >"$nv_control_tmp/dirty-escape.md"
nv_control_check new-section-escape nv_check_guards "$nv_control_tmp/dirty-escape.md" "$nv_control_clean" dirty-fail
awk -v h="$nv_heading" '$0 == h {print; print "/tmp/example"; next} {print}' "$nv_control_clean" >"$nv_control_tmp/dirty-tmp.md"
nv_control_check new-section-tmp-path nv_check_guards "$nv_control_tmp/dirty-tmp.md" "$nv_control_clean" dirty-fail

c29_control_clean="$nv_control_clean"
c29_control_fail=0
c29_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = "dirty-fail" ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then
      ok=0
    fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then
      ok=0
    fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-c29: %s detector result unexpected\n' "$name" >&2
    c29_control_fail=1
    return 0
  fi
  printf 'PASS self-control-c29: %s\n' "$name"
}
c29_control_check clean-headings c29_check_headings "$c29_control_clean" "$c29_control_clean" clean-pass
c29_control_check clean-facts c29_check_facts "$c29_control_clean" "$c29_control_clean" clean-pass
c29_control_check clean-commands c29_check_commands "$c29_control_clean" "$c29_control_clean" clean-pass
c29_control_check clean-guards c29_check_guards "$c29_control_clean" "$c29_control_clean" clean-pass
awk -v h="$c29_heading" '$0 == h {next} {print}' "$c29_control_clean" >"$nv_control_tmp/c29-dirty-missing-heading.md"
c29_control_check missing-heading c29_check_headings "$nv_control_tmp/c29-dirty-missing-heading.md" "$c29_control_clean" dirty-fail
awk -v prev="$c29_prev_heading" -v new="$c29_heading" '$0 == prev {print new; next} $0 == new {print prev; next} {print}' "$c29_control_clean" >"$nv_control_tmp/c29-dirty-order-heading.md"
c29_control_check wrong-heading-order c29_check_headings "$nv_control_tmp/c29-dirty-order-heading.md" "$c29_control_clean" dirty-fail
nv_remove_literal 'LeanIn `v0.29.0` at commit `494592a7937e45527a676d200f78b5e298e671c5`' "$c29_control_clean" "$nv_control_tmp/c29-dirty-fact.md"
c29_control_check missing-pin-fact c29_check_facts "$nv_control_tmp/c29-dirty-fact.md" "$c29_control_clean" dirty-fail
nv_remove_literal 'bash stress.sh <binary> 2 10 1 1' "$c29_control_clean" "$nv_control_tmp/c29-dirty-command.md"
c29_control_check missing-stress-command c29_check_commands "$nv_control_tmp/c29-dirty-command.md" "$c29_control_clean" dirty-fail
awk -v h="$c29_heading" '$0 == h {print; print "planner"; next} {print}' "$c29_control_clean" >"$nv_control_tmp/c29-dirty-vocab.md"
c29_control_check new-section-vocab c29_check_guards "$nv_control_tmp/c29-dirty-vocab.md" "$c29_control_clean" dirty-fail
awk -v h="$c29_heading" '$0 == h {print; print "/home/maren/example"; next} {print}' "$c29_control_clean" >"$nv_control_tmp/c29-dirty-path.md"
c29_control_check new-section-local-path c29_check_guards "$nv_control_tmp/c29-dirty-path.md" "$c29_control_clean" dirty-fail
awk -v h="$c29_heading" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$c29_control_clean" >"$nv_control_tmp/c29-dirty-escape.md"
c29_control_check new-section-escape c29_check_guards "$nv_control_tmp/c29-dirty-escape.md" "$c29_control_clean" dirty-fail
awk -v h="$c29_heading" '$0 == h {print; print "/tmp/example"; next} {print}' "$c29_control_clean" >"$nv_control_tmp/c29-dirty-tmp.md"
c29_control_check new-section-tmp-path c29_check_guards "$nv_control_tmp/c29-dirty-tmp.md" "$c29_control_clean" dirty-fail

c295_control_clean="$nv_control_clean"
c295_control_fail=0
c295_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = "dirty-fail" ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then
      ok=0
    fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then
      ok=0
    fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-c295: %s detector result unexpected\n' "$name" >&2
    c295_control_fail=1
    return 0
  fi
  printf 'PASS self-control-c295: %s\n' "$name"
}
c295_control_check clean-headings c295_check_headings "$c295_control_clean" "$c295_control_clean" clean-pass
c295_control_check clean-facts c295_check_facts "$c295_control_clean" "$c295_control_clean" clean-pass
c295_control_check clean-commands c295_check_commands "$c295_control_clean" "$c295_control_clean" clean-pass
c295_control_check clean-guards c295_check_guards "$c295_control_clean" "$c295_control_clean" clean-pass
awk -v h="$c295_heading" '$0 == h {next} {print}' "$c295_control_clean" >"$nv_control_tmp/c295-dirty-missing-heading.md"
c295_control_check missing-heading c295_check_headings "$nv_control_tmp/c295-dirty-missing-heading.md" "$c295_control_clean" dirty-fail
awk -v prev="$c295_prev_heading" -v new="$c295_heading" '$0 == prev {print new; next} $0 == new {print prev; next} {print}' "$c295_control_clean" >"$nv_control_tmp/c295-dirty-order-heading.md"
c295_control_check wrong-heading-order c295_check_headings "$nv_control_tmp/c295-dirty-order-heading.md" "$c295_control_clean" dirty-fail
nv_remove_literal 'LeanIn `v0.29.1` at commit `1141cf43eb44188f6f35176e4cd71dced090b129`' "$c295_control_clean" "$nv_control_tmp/c295-dirty-fact.md"
c295_control_check missing-pin-fact c295_check_facts "$nv_control_tmp/c295-dirty-fact.md" "$c295_control_clean" dirty-fail
nv_remove_literal 'bash stress.sh <binary> 2 10 1 1' "$c295_control_clean" "$nv_control_tmp/c295-dirty-command.md"
c295_control_check missing-stress-command c295_check_commands "$nv_control_tmp/c295-dirty-command.md" "$c295_control_clean" dirty-fail
awk -v h="$c295_heading" '$0 == h {print; print "planner"; next} {print}' "$c295_control_clean" >"$nv_control_tmp/c295-dirty-vocab.md"
c295_control_check new-section-vocab c295_check_guards "$nv_control_tmp/c295-dirty-vocab.md" "$c295_control_clean" dirty-fail
awk -v h="$c295_heading" '$0 == h {print; print "/home/maren/example"; next} {print}' "$c295_control_clean" >"$nv_control_tmp/c295-dirty-path.md"
c295_control_check new-section-local-path c295_check_guards "$nv_control_tmp/c295-dirty-path.md" "$c295_control_clean" dirty-fail
awk -v h="$c295_heading" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$c295_control_clean" >"$nv_control_tmp/c295-dirty-escape.md"
c295_control_check new-section-escape c295_check_guards "$nv_control_tmp/c295-dirty-escape.md" "$c295_control_clean" dirty-fail
awk -v h="$c295_heading" '$0 == h {print; print "/tmp/example"; next} {print}' "$c295_control_clean" >"$nv_control_tmp/c295-dirty-tmp.md"
c295_control_check new-section-tmp-path c295_check_guards "$nv_control_tmp/c295-dirty-tmp.md" "$c295_control_clean" dirty-fail

c296_control_clean="$nv_control_clean"
c296_control_fail=0
c296_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = "dirty-fail" ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then
      ok=0
    fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then
      ok=0
    fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-c296: %s detector result unexpected\n' "$name" >&2
    c296_control_fail=1
    return 0
  fi
  printf 'PASS self-control-c296: %s\n' "$name"
}
c296_control_check clean-headings c296_check_headings "$c296_control_clean" "$c296_control_clean" clean-pass
c296_control_check clean-facts c296_check_facts "$c296_control_clean" "$c296_control_clean" clean-pass
c296_control_check clean-commands c296_check_commands "$c296_control_clean" "$c296_control_clean" clean-pass
c296_control_check clean-guards c296_check_guards "$c296_control_clean" "$c296_control_clean" clean-pass
awk -v h="$c296_heading" '$0 == h {next} {print}' "$c296_control_clean" >"$nv_control_tmp/c296-dirty-missing-heading.md"
c296_control_check missing-heading c296_check_headings "$nv_control_tmp/c296-dirty-missing-heading.md" "$c296_control_clean" dirty-fail
awk -v prev="$c296_prev_heading" -v new="$c296_heading" '$0 == prev {print new; next} $0 == new {print prev; next} {print}' "$c296_control_clean" >"$nv_control_tmp/c296-dirty-order-heading.md"
c296_control_check wrong-heading-order c296_check_headings "$nv_control_tmp/c296-dirty-order-heading.md" "$c296_control_clean" dirty-fail
nv_remove_literal 'LeanIn `v0.29.2` at commit `f9f2456d9c563628c08cf2b2bd275c703e232d55`' "$c296_control_clean" "$nv_control_tmp/c296-dirty-fact.md"
c296_control_check missing-pin-fact c296_check_facts "$nv_control_tmp/c296-dirty-fact.md" "$c296_control_clean" dirty-fail
awk -v h="$c296_heading" '$0 == h {print; print "LeanIn `v0.29.1` at commit `1141cf43eb44188f6f35176e4cd71dced090b129`."; next} {print}' "$c296_control_clean" >"$nv_control_tmp/c296-dirty-stale-pin.md"
c296_control_check stale-v0291-pin-fact c296_check_facts "$nv_control_tmp/c296-dirty-stale-pin.md" "$c296_control_clean" dirty-fail
nv_remove_literal 'bash stress.sh <binary> 2 10 1 1' "$c296_control_clean" "$nv_control_tmp/c296-dirty-command.md"
c296_control_check missing-stress-command c296_check_commands "$nv_control_tmp/c296-dirty-command.md" "$c296_control_clean" dirty-fail
awk -v h="$c296_heading" '$0 == h {print; print "planner"; next} {print}' "$c296_control_clean" >"$nv_control_tmp/c296-dirty-vocab.md"
c296_control_check new-section-vocab c296_check_guards "$nv_control_tmp/c296-dirty-vocab.md" "$c296_control_clean" dirty-fail
awk -v h="$c296_heading" '$0 == h {print; print "/home/maren/example"; next} {print}' "$c296_control_clean" >"$nv_control_tmp/c296-dirty-path.md"
c296_control_check new-section-local-path c296_check_guards "$nv_control_tmp/c296-dirty-path.md" "$c296_control_clean" dirty-fail
awk -v h="$c296_heading" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$c296_control_clean" >"$nv_control_tmp/c296-dirty-escape.md"
c296_control_check new-section-escape c296_check_guards "$nv_control_tmp/c296-dirty-escape.md" "$c296_control_clean" dirty-fail
awk -v h="$c296_heading" '$0 == h {print; print "/tmp/example"; next} {print}' "$c296_control_clean" >"$nv_control_tmp/c296-dirty-tmp.md"
c296_control_check new-section-tmp-path c296_check_guards "$nv_control_tmp/c296-dirty-tmp.md" "$c296_control_clean" dirty-fail

c297_control_clean="$nv_control_clean"
c297_control_fail=0
c297_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = "dirty-fail" ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then
      ok=0
    fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then
      ok=0
    fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-c297: %s detector result unexpected\n' "$name" >&2
    c297_control_fail=1
    return 0
  fi
  printf 'PASS self-control-c297: %s\n' "$name"
}
c297_control_check clean-headings c297_check_headings "$c297_control_clean" "$c297_control_clean" clean-pass
c297_control_check clean-facts c297_check_facts "$c297_control_clean" "$c297_control_clean" clean-pass
c297_control_check clean-commands c297_check_commands "$c297_control_clean" "$c297_control_clean" clean-pass
c297_control_check clean-guards c297_check_guards "$c297_control_clean" "$c297_control_clean" clean-pass
awk -v h="$c297_heading" '$0 == h {next} {print}' "$c297_control_clean" >"$nv_control_tmp/c297-dirty-missing-heading.md"
c297_control_check missing-heading c297_check_headings "$nv_control_tmp/c297-dirty-missing-heading.md" "$c297_control_clean" dirty-fail
awk -v prev="$c297_prev_heading" -v new="$c297_heading" '$0 == prev {print new; next} $0 == new {print prev; next} {print}' "$c297_control_clean" >"$nv_control_tmp/c297-dirty-order-heading.md"
c297_control_check wrong-heading-order c297_check_headings "$nv_control_tmp/c297-dirty-order-heading.md" "$c297_control_clean" dirty-fail
nv_remove_literal 'LeanIn `v0.29.3` at commit `e83aa820b12af55dc103430cdbb37ba3b8d097ae`' "$c297_control_clean" "$nv_control_tmp/c297-dirty-fact.md"
c297_control_check missing-pin-fact c297_check_facts "$nv_control_tmp/c297-dirty-fact.md" "$c297_control_clean" dirty-fail
awk -v h="$c297_heading" '$0 == h {print; print "LeanIn `v0.29.2` at commit `f9f2456d9c563628c08cf2b2bd275c703e232d55`."; next} {print}' "$c297_control_clean" >"$nv_control_tmp/c297-dirty-stale-pin.md"
c297_control_check stale-v0292-pin-fact c297_check_facts "$nv_control_tmp/c297-dirty-stale-pin.md" "$c297_control_clean" dirty-fail
nv_remove_literal 'bash stress.sh <binary> 2 10 1 1' "$c297_control_clean" "$nv_control_tmp/c297-dirty-command.md"
c297_control_check missing-stress-command c297_check_commands "$nv_control_tmp/c297-dirty-command.md" "$c297_control_clean" dirty-fail
awk -v h="$c297_heading" '$0 == h {print; print "planner"; next} {print}' "$c297_control_clean" >"$nv_control_tmp/c297-dirty-vocab.md"
c297_control_check new-section-vocab c297_check_guards "$nv_control_tmp/c297-dirty-vocab.md" "$c297_control_clean" dirty-fail
awk -v h="$c297_heading" '$0 == h {print; print "/home/maren/example"; next} {print}' "$c297_control_clean" >"$nv_control_tmp/c297-dirty-path.md"
c297_control_check new-section-local-path c297_check_guards "$nv_control_tmp/c297-dirty-path.md" "$c297_control_clean" dirty-fail
awk -v h="$c297_heading" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$c297_control_clean" >"$nv_control_tmp/c297-dirty-escape.md"
c297_control_check new-section-escape c297_check_guards "$nv_control_tmp/c297-dirty-escape.md" "$c297_control_clean" dirty-fail
awk -v h="$c297_heading" '$0 == h {print; print "/tmp/example"; next} {print}' "$c297_control_clean" >"$nv_control_tmp/c297-dirty-tmp.md"
c297_control_check new-section-tmp-path c297_check_guards "$nv_control_tmp/c297-dirty-tmp.md" "$c297_control_clean" dirty-fail
c298_control_clean="$nv_control_clean"
c298_control_fail=0
c298_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = "dirty-fail" ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then
      ok=0
    fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then
      ok=0
    fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-c298: %s detector result unexpected\n' "$name" >&2
    c298_control_fail=1
    return 0
  fi
  printf 'PASS self-control-c298: %s\n' "$name"
}
c298_control_check clean-headings c298_check_headings "$c298_control_clean" "$c298_control_clean" clean-pass
c298_control_check clean-facts c298_check_facts "$c298_control_clean" "$c298_control_clean" clean-pass
c298_control_check clean-commands c298_check_commands "$c298_control_clean" "$c298_control_clean" clean-pass
c298_control_check clean-guards c298_check_guards "$c298_control_clean" "$c298_control_clean" clean-pass
awk -v h="$c298_heading" '$0 == h {next} {print}' "$c298_control_clean" >"$nv_control_tmp/c298-dirty-missing-heading.md"
c298_control_check missing-heading c298_check_headings "$nv_control_tmp/c298-dirty-missing-heading.md" "$c298_control_clean" dirty-fail
awk -v prev="$c298_prev_heading" -v new="$c298_heading" '$0 == prev {print new; next} $0 == new {print prev; next} {print}' "$c298_control_clean" >"$nv_control_tmp/c298-dirty-order-heading.md"
c298_control_check wrong-heading-order c298_check_headings "$nv_control_tmp/c298-dirty-order-heading.md" "$c298_control_clean" dirty-fail
nv_remove_literal 'LeanIn `v0.30.0` at commit `6d07ef3f43296b257f7798846d05a051069c976c`' "$c298_control_clean" "$nv_control_tmp/c298-dirty-fact.md"
c298_control_check missing-pin-fact c298_check_facts "$nv_control_tmp/c298-dirty-fact.md" "$c298_control_clean" dirty-fail
awk -v h="$c298_heading" '$0 == h {print; print "LeanIn `v0.29.3` at commit `e83aa820b12af55dc103430cdbb37ba3b8d097ae`."; next} {print}' "$c298_control_clean" >"$nv_control_tmp/c298-dirty-stale-pin.md"
c298_control_check stale-v0293-pin-fact c298_check_facts "$nv_control_tmp/c298-dirty-stale-pin.md" "$c298_control_clean" dirty-fail
nv_remove_literal 'bash stress.sh <binary> 2 10 1 1' "$c298_control_clean" "$nv_control_tmp/c298-dirty-command.md"
c298_control_check missing-stress-command c298_check_commands "$nv_control_tmp/c298-dirty-command.md" "$c298_control_clean" dirty-fail
awk -v h="$c298_heading" '$0 == h {print; print "planner"; next} {print}' "$c298_control_clean" >"$nv_control_tmp/c298-dirty-vocab.md"
c298_control_check new-section-vocab c298_check_guards "$nv_control_tmp/c298-dirty-vocab.md" "$c298_control_clean" dirty-fail
awk -v h="$c298_heading" '$0 == h {print; print "/home/maren/example"; next} {print}' "$c298_control_clean" >"$nv_control_tmp/c298-dirty-path.md"
c298_control_check new-section-local-path c298_check_guards "$nv_control_tmp/c298-dirty-path.md" "$c298_control_clean" dirty-fail
awk -v h="$c298_heading" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$c298_control_clean" >"$nv_control_tmp/c298-dirty-escape.md"
c298_control_check new-section-escape c298_check_guards "$nv_control_tmp/c298-dirty-escape.md" "$c298_control_clean" dirty-fail
awk -v h="$c298_heading" '$0 == h {print; print "/tmp/example"; next} {print}' "$c298_control_clean" >"$nv_control_tmp/c298-dirty-tmp.md"
c298_control_check new-section-tmp-path c298_check_guards "$nv_control_tmp/c298-dirty-tmp.md" "$c298_control_clean" dirty-fail
c34_control_clean="$nv_control_clean"
c34_control_fail=0
c34_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = "dirty-fail" ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then
      ok=0
    fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then
      ok=0
    fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-c34: %s detector result unexpected\n' "$name" >&2
    c34_control_fail=1
    return 0
  fi
  printf 'PASS self-control-c34: %s\n' "$name"
}
c34_control_check clean-headings c34_check_headings "$c34_control_clean" "$c34_control_clean" clean-pass
c34_control_check clean-facts c34_check_facts "$c34_control_clean" "$c34_control_clean" clean-pass
c34_control_check clean-commands c34_check_commands "$c34_control_clean" "$c34_control_clean" clean-pass
c34_control_check clean-guards c34_check_guards "$c34_control_clean" "$c34_control_clean" clean-pass
awk -v h="$c34_heading" '$0 == h {next} {print}' "$c34_control_clean" >"$nv_control_tmp/c34-dirty-missing-heading.md"
c34_control_check missing-heading c34_check_headings "$nv_control_tmp/c34-dirty-missing-heading.md" "$c34_control_clean" dirty-fail
awk -v prev="$c34_prev_heading" -v new="$c34_heading" '$0 == prev {print new; next} $0 == new {print prev; next} {print}' "$c34_control_clean" >"$nv_control_tmp/c34-dirty-order-heading.md"
c34_control_check wrong-heading-order c34_check_headings "$nv_control_tmp/c34-dirty-order-heading.md" "$c34_control_clean" dirty-fail
nv_remove_literal 'LeanIn `v0.34.0` at commit `49e73fd50da0d53ab2f9dbf07b659b24ef84397d`' "$c34_control_clean" "$nv_control_tmp/c34-dirty-fact.md"
c34_control_check missing-pin-fact c34_check_facts "$nv_control_tmp/c34-dirty-fact.md" "$c34_control_clean" dirty-fail
awk -v h="$c34_heading" '$0 == h {print; print "LeanIn `v0.30.0` at commit `6d07ef3f43296b257f7798846d05a051069c976c`."; next} {print}' "$c34_control_clean" >"$nv_control_tmp/c34-dirty-stale-pin.md"
c34_control_check stale-v030-pin-fact c34_check_facts "$nv_control_tmp/c34-dirty-stale-pin.md" "$c34_control_clean" dirty-fail
nv_remove_literal 'bash stress.sh <binary> 2 10 1 1' "$c34_control_clean" "$nv_control_tmp/c34-dirty-command.md"
c34_control_check missing-stress-command c34_check_commands "$nv_control_tmp/c34-dirty-command.md" "$c34_control_clean" dirty-fail
awk -v h="$c34_heading" '$0 == h {print; print "planner"; next} {print}' "$c34_control_clean" >"$nv_control_tmp/c34-dirty-vocab.md"
c34_control_check new-section-vocab c34_check_guards "$nv_control_tmp/c34-dirty-vocab.md" "$c34_control_clean" dirty-fail
awk -v h="$c34_heading" '$0 == h {print; print "/home/maren/example"; next} {print}' "$c34_control_clean" >"$nv_control_tmp/c34-dirty-path.md"
c34_control_check new-section-local-path c34_check_guards "$nv_control_tmp/c34-dirty-path.md" "$c34_control_clean" dirty-fail
awk -v h="$c34_heading" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$c34_control_clean" >"$nv_control_tmp/c34-dirty-escape.md"
c34_control_check new-section-escape c34_check_guards "$nv_control_tmp/c34-dirty-escape.md" "$c34_control_clean" dirty-fail
awk -v h="$c34_heading" '$0 == h {print; print "/tmp/example"; next} {print}' "$c34_control_clean" >"$nv_control_tmp/c34-dirty-tmp.md"
c34_control_check new-section-tmp-path c34_check_guards "$nv_control_tmp/c34-dirty-tmp.md" "$c34_control_clean" dirty-fail
h1p_control_clean="$nv_control_tmp/h1p-clean.md"
{
  printf '# Performance fixture\n\n%s A recorded H1P owner-lane adoption run at LeanIn `v0.30.0` is recorded under **Recorded H1P owner-lane adoption (LeanIn v0.30.0)**; earlier sections are preserved as history.\n\n' "$nv_open_pin"
  printf '## Construction\n\nConstruction text.\n\n'
  printf '%s\n\nPrevious section text.\n\n' "$c298_heading"
  printf '%s\n' "$h1p_heading"
  h1p_section "$doc"
  printf '## Historical benchmark naming\n\nHistorical text.\n\n## Reproducing\n\nReproduce.\n'
} >"$h1p_control_clean"
h1p_control_fail=0
h1p_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = "dirty-fail" ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then
      ok=0
    fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then
      ok=0
    fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-h1p: %s detector result unexpected\n' "$name" >&2
    h1p_control_fail=1
    return 0
  fi
  printf 'PASS self-control-h1p: %s\n' "$name"
}
h1p_control_check clean-opening h1p_check_opening "$h1p_control_clean" "$h1p_control_clean" clean-pass
h1p_control_check clean-headings h1p_check_headings "$h1p_control_clean" "$h1p_control_clean" clean-pass
h1p_control_check clean-facts h1p_check_facts "$h1p_control_clean" "$h1p_control_clean" clean-pass
h1p_control_check clean-commands h1p_check_commands "$h1p_control_clean" "$h1p_control_clean" clean-pass
h1p_control_check clean-guards h1p_check_guards "$h1p_control_clean" "$h1p_control_clean" clean-pass
nv_remove_literal 'A recorded H1P owner-lane adoption run at LeanIn `v0.30.0` is recorded' "$h1p_control_clean" "$nv_control_tmp/h1p-dirty-opening.md"
h1p_control_check missing-opening-pointer h1p_check_opening "$nv_control_tmp/h1p-dirty-opening.md" "$h1p_control_clean" dirty-fail
awk -v h="$h1p_heading" '$0 == h {next} {print}' "$h1p_control_clean" >"$nv_control_tmp/h1p-dirty-missing-heading.md"
h1p_control_check missing-heading h1p_check_headings "$nv_control_tmp/h1p-dirty-missing-heading.md" "$h1p_control_clean" dirty-fail
awk -v prev="$h1p_prev_heading" -v new="$h1p_heading" '$0 == prev {print new; next} $0 == new {print prev; next} {print}' "$h1p_control_clean" >"$nv_control_tmp/h1p-dirty-order-heading.md"
h1p_control_check wrong-heading-order h1p_check_headings "$nv_control_tmp/h1p-dirty-order-heading.md" "$h1p_control_clean" dirty-fail
nv_remove_literal 'Final state `412 PASS / 0 FAIL`' "$h1p_control_clean" "$nv_control_tmp/h1p-dirty-fact.md"
h1p_control_check missing-contract-fact h1p_check_facts "$nv_control_tmp/h1p-dirty-fact.md" "$h1p_control_clean" dirty-fail
awk -v h="$h1p_heading" '$0 == h {print; print "compiled pinned-body connection machine runs through `PinnedConn.route.run`"; next} {print}' "$h1p_control_clean" >"$nv_control_tmp/h1p-dirty-stale.md"
h1p_control_check stale-compiled-description h1p_check_facts "$nv_control_tmp/h1p-dirty-stale.md" "$h1p_control_clean" dirty-fail
nv_remove_literal 'bash bench/contracts/performance-doc-shape.sh' "$h1p_control_clean" "$nv_control_tmp/h1p-dirty-command.md"
h1p_control_check missing-command h1p_check_commands "$nv_control_tmp/h1p-dirty-command.md" "$h1p_control_clean" dirty-fail
awk -v h="$h1p_heading" '$0 == h {print; print "planner"; next} {print}' "$h1p_control_clean" >"$nv_control_tmp/h1p-dirty-vocab.md"
h1p_control_check new-section-vocab h1p_check_guards "$nv_control_tmp/h1p-dirty-vocab.md" "$h1p_control_clean" dirty-fail
awk -v h="$h1p_heading" '$0 == h {print; print "/home/maren/example"; next} {print}' "$h1p_control_clean" >"$nv_control_tmp/h1p-dirty-path.md"
h1p_control_check new-section-local-path h1p_check_guards "$nv_control_tmp/h1p-dirty-path.md" "$h1p_control_clean" dirty-fail
awk -v h="$h1p_heading" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$h1p_control_clean" >"$nv_control_tmp/h1p-dirty-escape.md"
h1p_control_check new-section-escape h1p_check_guards "$nv_control_tmp/h1p-dirty-escape.md" "$h1p_control_clean" dirty-fail
awk -v h="$h1p_heading" '$0 == h {print; print "/tmp/example"; next} {print}' "$h1p_control_clean" >"$nv_control_tmp/h1p-dirty-tmp.md"
h1p_control_check new-section-tmp-path h1p_check_guards "$nv_control_tmp/h1p-dirty-tmp.md" "$h1p_control_clean" dirty-fail
rm -rf -- "$nv_control_tmp"
if [ "$nv_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-nv: recorded v0.28.1 pin adoption detector controls failed\n' >&2
  fail=1
fi
if [ "$c29_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-c29: recorded v0.29.0 pin adoption detector controls failed\n' >&2
  fail=1
fi
if [ "$c295_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-c295: recorded v0.29.1 pin adoption detector controls failed\n' >&2
  fail=1
fi
if [ "$c296_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-c296: recorded v0.29.2 pin adoption detector controls failed\n' >&2
  fail=1
fi
if [ "$c297_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-c297: recorded v0.29.3 pin adoption detector controls failed\n' >&2
  fail=1
fi
if [ "$c298_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-c298: recorded v0.30.0 pin adoption detector controls failed\n' >&2
  fail=1
fi
if [ "$c34_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-c34: recorded v0.34.0 pin adoption detector controls failed\n' >&2
  fail=1
fi
if [ "$h1p_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-h1p: recorded H1P owner-lane adoption detector controls failed\n' >&2
  fail=1
fi

group_fail=0
nv_check_opening "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS opening-nv: PERFORMANCE opening carries the LeanIn v0.37.0 current pin, sc_tls v0.9.0 current pin, current and preserved pin-adoption pointers\n'
fi
group_fail=0
nv_check_headings "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-nv: recorded LeanIn v0.28.1, v0.29.0, v0.29.1 and v0.29.2 pin adoption headings appear once in order around the matched-worker section before Historical benchmark naming\n'
fi
group_fail=0
nv_check_facts "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facts-nv: measured state/pins, host/scope/tool facts, #217 outcomes, affected-contract/full-gate results, and limits/cadence facts present\n'
fi
group_fail=0
nv_check_commands "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS commands-nv: build, #217 stress/idle-peer EOF, full-gate, and import-closure commands recorded\n'
fi
group_fail=0
nv_check_guards "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-nv: recorded v0.28.1 pin adoption section clean of process vocabulary, local paths, /tmp literals, and escape artifacts\n'
fi
group_fail=0
c29_check_headings "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-c29: recorded LeanIn v0.29.0 pin adoption heading appears once after matched-worker and before Historical benchmark naming\n'
fi
group_fail=0
c29_check_facts "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facts-c29: measured state/pins, declarations/manifests/core facts, audit summary, host/scope/tool facts, #217 outcomes, full-gate/import-closure/contract results, and limits/cadence facts present\n'
fi
group_fail=0
c29_check_commands "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS commands-c29: bench build, #217 stress/idle-peer EOF, full-gate, and import-closure commands recorded\n'
fi
group_fail=0
c29_check_guards "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-c29: recorded v0.29.0 pin adoption section clean of process vocabulary, local paths, /tmp literals, and escape artifacts\n'
fi
group_fail=0
c295_check_headings "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-c295: recorded LeanIn v0.29.1 pin adoption heading appears once after v0.29.0 and before Historical benchmark naming\n'
fi
group_fail=0
c295_check_facts "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facts-c295: measured state/pins, declarations/manifests/core facts, #295 audit references, lock-free and fallback facts, downstream audit, residuals, host/tool facts, #217 outcomes, full-gate/import-closure/contract/upstream results, and limits/cadence facts present\n'
fi
group_fail=0
c295_check_commands "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS commands-c295: bench build, #217 stress/idle-peer EOF, full-gate, import-closure, and upstream OWN9/OWN10 commands recorded\n'
fi
group_fail=0
c295_check_guards "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-c295: recorded v0.29.1 pin adoption section clean of process vocabulary, local paths, /tmp literals, and escape artifacts\n'
fi
group_fail=0
c296_check_headings "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-c296: recorded LeanIn v0.29.2 pin adoption heading appears once after v0.29.1 and before Historical benchmark naming\n'
fi
group_fail=0
c296_check_facts "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facts-c296: measured state/pins, declarations/manifests/core facts, #297 audit references, lock-free and fallback facts, residuals, downstream audit, host/tool facts, #217 outcomes, full-gate/import-closure/contract/upstream results, and limits/cadence facts present\n'
fi
group_fail=0
c296_check_commands "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS commands-c296: bench build, #217 stress/idle-peer EOF, full-gate, import-closure, and upstream OWN8-OWN12 commands recorded\n'
fi
group_fail=0
c296_check_guards "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-c296: recorded v0.29.2 pin adoption section clean of process vocabulary, local paths, /tmp literals, and escape artifacts\n'
fi
group_fail=0
c297_check_headings "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-c297: recorded LeanIn v0.29.3 pin adoption heading appears once after v0.29.2 and before Historical benchmark naming\n'
fi
group_fail=0
c297_check_facts "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facts-c297: measured state/pins, declarations/manifests/core facts, #300 audit references, eager and fallback facts, residuals, downstream audit, host/tool facts, #217 outcomes, full-gate/import-closure/contract/upstream results, and limits/cadence facts present\n'
fi
group_fail=0
c297_check_commands "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS commands-c297: bench build, #217 stress/idle-peer EOF, full-gate, import-closure, upstream OWN8-OWN14, shape and treefmt commands recorded\n'
fi
group_fail=0
c297_check_guards "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-c297: recorded v0.29.3 pin adoption section clean of process vocabulary, local paths, /tmp literals, and escape artifacts\n'
fi
group_fail=0
c298_check_headings "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-c298: recorded LeanIn v0.30.0 pin adoption heading appears once after v0.29.3 and before Historical benchmark naming\n'
fi
group_fail=0
c298_check_facts "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facts-c298: measured state/pins, declarations/manifests/core facts, #303/#304/#305/#298 audit references, limits/residuals, downstream audit, host/tool facts, #217 outcomes, full-gate/import-closure/contract/upstream results, and limits/cadence facts present\n'
fi
group_fail=0
c298_check_commands "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS commands-c298: bench build, #217 stress/idle-peer EOF, full-gate, import-closure, shape and treefmt commands recorded\n'
fi
group_fail=0
c298_check_guards "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-c298: recorded v0.30.0 pin adoption section clean of process vocabulary, local paths, /tmp literals, and escape artifacts\n'
fi
group_fail=0
c34_check_headings "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-c34: recorded LeanIn v0.34.0 pin adoption heading appears once after the recorded H1P section and before Historical benchmark naming\n'
fi
group_fail=0
c34_check_facts "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facts-c34: measured composition/pins, seven declarations/manifests/core facts, upstream audit/limits, teardown adoption, SC7 red/green, focused contracts, and limits/cadence facts present\n'
fi
group_fail=0
c34_check_commands "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS commands-c34: full gate, import closure, #217 stress/idle-peer EOF, four shape scripts, treefmt, and upstream SC7 commands recorded\n'
fi
group_fail=0
c34_check_guards "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-c34: recorded v0.34.0 pin adoption section clean of process vocabulary, local paths, /tmp literals, and escape artifacts\n'
fi
group_fail=0
h1p_check_opening "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS opening-h1p: PERFORMANCE opening carries the recorded H1P owner-lane adoption pointer\n'
fi
group_fail=0
h1p_check_headings "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-h1p: recorded H1P owner-lane adoption heading appears once after v0.30.0 pin adoption and before Historical benchmark naming\n'
fi
group_fail=0
h1p_check_facts "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facts-h1p: measured state, adopted paths, revision-11 criterion, residual #319, adverse rows, contract results, paired parameters, limits, and cadence facts present\n'
fi
group_fail=0
h1p_check_commands "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS commands-h1p: contract, shape and treefmt commands recorded in the H1P owner-lane adoption section\n'
fi
group_fail=0
h1p_check_guards "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-h1p: recorded H1P owner-lane adoption section clean of process vocabulary, local paths, /tmp literals, and escape artifacts\n'
fi
# --- Recorded LeanIn v0.37.0 pin adoption and preserved v0.36.0 section ---
v037_tmp="$(mktemp -d)"
v037_clean="$v037_tmp/clean.md"
cat >"$v037_clean" <<'V037_FIXTURE'
## Recorded LeanIn v0.37.0 pin adoption and runtime verification

LeanIn `v0.37.0` is at commit `2e26b6a4ba14334a3b6ccef70828019dda986a52` (merge PR #342).
Upstream #337 and #338.
All ten LeanIn-bearing Lake workspaces declare LeanIn directly at `v0.37.0`, with the inherited
`.lake/packages/leanin/leanin-core` entry.
The offline fixture bundle is `leanin-v0.37.0.bundle`; the focused shape contract is
`bench/contracts/leanin-0370-shape.sh`.
sc_tls remains `v0.9.0` at commit `d6496a88f9a08288b9fb418a40144095175deb86`.
The v0.36.0 adoption remains under **Recorded LeanIn v0.36.0 pin adoption and runtime
verification**.
Re-measure this section whenever the LeanIn pin changes.

## Recorded LeanIn v0.36.0 pin adoption and runtime verification

LeanIn `v0.36.0` is at commit `02b5feb520ee03e2a33eef7cb38591c84be6e70a`.
All eight LeanIn-bearing Lake workspaces declare LeanIn directly at `v0.36.0`.
The offline fixture bundle is `leanin-v0.36.0.bundle` and the shape contract is
`bench/contracts/leanin-0360-shape.sh`.
V037_FIXTURE
v037_control_fail=0
v037_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = "dirty-fail" ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then ok=0; fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then ok=0; fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-v037: %s detector result unexpected\n' "$name" >&2
    v037_control_fail=1
    return 0
  fi
  printf 'PASS self-control-v037: %s\n' "$name"
}
v037_control_check clean-v037 v037_check_section "$v037_clean" "$v037_clean" clean-pass
v037_control_check clean-v036 v036_check_preserved "$v037_clean" "$v037_clean" clean-pass
awk -v h="$v037_heading" '$0 == h {next} {print}' "$v037_clean" >"$v037_tmp/dirty-missing-heading.md"
v037_control_check missing-heading v037_check_section "$v037_tmp/dirty-missing-heading.md" "$v037_clean" dirty-fail
nv_remove_literal 'leanin-v0.37.0.bundle' "$v037_clean" "$v037_tmp/dirty-fact.md"
v037_control_check missing-fact v037_check_section "$v037_tmp/dirty-fact.md" "$v037_clean" dirty-fail
awk -v h="$v037_heading" '$0 == h {print; print "synthetic planner note"; next} {print}' "$v037_clean" >"$v037_tmp/dirty-vocab.md"
v037_control_check section-vocab v037_check_section "$v037_tmp/dirty-vocab.md" "$v037_clean" dirty-fail
awk -v h="$v036_heading" '$0 == h {next} {print}' "$v037_clean" >"$v037_tmp/dirty-missing-v036-heading.md"
v037_control_check missing-v036-heading v036_check_preserved "$v037_tmp/dirty-missing-v036-heading.md" "$v037_clean" dirty-fail
nv_remove_literal 'leanin-v0.36.0.bundle' "$v037_clean" "$v037_tmp/dirty-missing-v036-fact.md"
v037_control_check missing-v036-fact v036_check_preserved "$v037_tmp/dirty-missing-v036-fact.md" "$v037_clean" dirty-fail
if [ "$v037_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-v037: recorded v0.37.0/v0.36.0 pin adoption detector controls failed\n' >&2
  fail=1
fi
rm -rf -- "$v037_tmp"
group_fail=0
v037_check_section "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS section-v037: recorded LeanIn v0.37.0 pin adoption section carries the pin, upstream adoption, ten-workspace, bundle, shape-contract, sc_tls, preserved-pointer and cadence facts\n'
fi
group_fail=0
v036_check_preserved "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS preserved-v036: recorded LeanIn v0.36.0 pin adoption section remains present with its pin, eight-workspace, bundle and shape-contract facts\n'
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
  'HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink' \
  'HttpServerLeanin.serveH1SinglePinnedStreamingSink' \
  'HttpServerLeanin.serveH2CarrierGroupPinnedStreamingSink' \
  'HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInlineSink' \
  'HttpServerLeanin.serveH2SinglePinnedStreamingSink' \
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

# --- Recorded workstation development-loop matched-worker serving matrix (2026-12-21) ---
b16_heading='## Recorded workstation development-loop matched-worker serving matrix (2026-12-21)'
b16_prev_heading='## Recorded LeanIn v0.28.1 pin adoption and runtime verification'
b16_next_heading='## Recorded LeanIn v0.29.0 pin adoption and runtime verification'
b16_matched_client_heading='## Recorded workstation development-loop matched-client reference matrix (2026-12-22)'
b16_hist_heading='## Historical benchmark naming'
b16_table_header='| Arm | workers/runtime | req/s median (min–max) | p50 | p99 | max | Lean connection distribution per round (loops descending) |'
b16_table_sep='| --- | --- | ---: | ---: | ---: | ---: | --- |'
b16_title='Recorded workstation development-loop matched-worker serving matrix (2026-12-21)'

b16_section() {
  awk -v h="$b16_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
b16_flat_section() {
  b16_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
b16_section_flat_needles() {
  cat <<'B16_FACTS'
label@@@26-arm matched-worker serving matrix
profile@@@--profile matched
rounds@@@--rounds 3
nrequests@@@--nrequests 2000
h1-h2load@@@--h1 -n 2000 -c 4
h2-h2load@@@-p h2c -m 8 -n 2000 -c 4
warmup@@@One discard 1000-request warmup
external-raw@@@external measurements directory outside the tracked repository
no-pinning@@@No CPU pinning, CPU affinity, or CPUQuota is used.
runs@@@26 arms × 3 rounds
measured-runs@@@78 measured runs
node-cluster@@@Node cluster worker processes
hyper-single@@@hyper current-thread runtime at `workers=1` (`--runtime single`)
hyper-multi@@@multi-thread Tokio with explicit worker count `N` (`--runtime multi --tokio-workers N`)
lean-routes@@@`bench-serving --mode h1-carrier-group-queued-buffered --workers N` for H1 and `--mode h2-carrier-group-pinned-streaming-inline --workers N` for H2
carriers-acceptors@@@workers = `N` carriers = `N` acceptors
only-worker-axis@@@Only the server worker count varies between matched siblings.
cpu-budget@@@Worker-count matching is not CPU-budget matching: no CPU pinning or CPU budget is portioned across arms.
server-attestation@@@serve-server runtime=<token> workers=<N> declared_workers=<N>
matrix-server@@@matrix-server round=<r> arm=<arm> runtime=<token> workers=<N> declared_workers=<N>
matrix-fields@@@the `matrix` row carries `url_port`, `workers`, `runtime`, `req_s`, `p50`, `p99`, and `max`
matrix-connection@@@`matrix-connection` rows and one `matrix-connection-total` row
anchors-none@@@anchors emit none
unmatched-rule@@@A comparison between servers with different request-processing worker/thread counts is diagnostic only and is never headline or acceptance evidence.
equal-thread@@@Only the matched-worker rows in this section pair equal server worker counts
equal-thread-phrase@@@are equal-thread comparisons
supersedes@@@the matched-worker section supersedes them for equal-thread comparisons.
mechanism@@@Node cluster workers are separate OS processes with one event loop each, hyper workers are Tokio runtime threads, and Lean workers are LeanIn executor carrier threads that also run acceptors on a carrier-group route.
limits-workstation@@@workstation development-loop rows on a shared 32-CPU host
limits-canonical@@@not canonical reference-instance figures
limits-no-claim@@@no release or canonical claim
limits-cadence@@@Re-measure this section when the serving routes, anchor servers, LeanIn pin, serving-matrix driver construction, or host changes
limits-reference@@@leased-reference-instance run replaces it as the canonical record
B16_FACTS
}
b16_check_heading() {
  local path="$1" bad=0 count new_line hist_line prev_line next_heading next_heading_line
  count="$(grep -cxF -- "$b16_heading" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-b16: matched-worker section heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    return 1
  fi
  new_line="$(grep -nxF -- "$b16_heading" "$path" | cut -d: -f1 | head -n 1)"
  hist_line="$(grep -nxF -- "$b16_hist_heading" "$path" | cut -d: -f1 | head -n 1)"
  prev_line="$(grep -nxF -- "$b16_prev_heading" "$path" | cut -d: -f1 | head -n 1)"
  if [ -z "$new_line" ] || [ -z "$hist_line" ] || [ -z "$prev_line" ]; then
    printf 'FAIL headings-b16: required headings missing for line order (v0.28.1 pin adoption, matched-worker matrix, v0.29.0 pin adoption, Historical benchmark naming)\n' >&2
    return 1
  fi
  if [ "$new_line" -le "$prev_line" ] || [ "$new_line" -ge "$hist_line" ]; then
    printf 'FAIL headings-b16: matched-worker heading order invalid (v0.28.1 pin adoption %s, matched-worker %s, Historical benchmark naming %s)\n' \
      "$prev_line" "$new_line" "$hist_line" >&2
    bad=1
  fi
  next_heading="$(awk -v n="$new_line" 'NR > n && /^## / {print; exit}' "$path")"
  next_heading_line="$(awk -v n="$new_line" 'NR > n && /^## / {print NR; exit}' "$path")"
  if [ "$next_heading" != "$b16_matched_client_heading" ]; then
    printf 'FAIL headings-b16: matched-worker section is not immediately before the matched-client section (next heading: %s)\n' "${next_heading:-none}" >&2
    bad=1
  fi
  if [ -z "$next_heading_line" ] || [ "$next_heading_line" -ge "$hist_line" ]; then
    printf 'FAIL headings-b16: matched-client section is not before Historical benchmark naming\n' >&2
    bad=1
  fi
  local matched_client_line next_after_client
  matched_client_line="$(grep -nxF -- "$b16_matched_client_heading" "$path" | cut -d: -f1 | head -n 1)"
  next_after_client="$(awk -v n="$matched_client_line" 'NR > n && /^## / {print; exit}' "$path")"
  if [ -z "$matched_client_line" ] || [ "$next_after_client" != "$b16_next_heading" ]; then
    printf 'FAIL headings-b16: matched-client section is not immediately before the v0.29.0 pin adoption section (next heading: %s)\n' "${next_after_client:-none}" >&2
    bad=1
  fi
  if [ -z "$(b16_section "$path")" ]; then
    printf 'FAIL headings-b16: matched-worker section is empty or missing\n' >&2
    bad=1
  fi
  return "$bad"
}
b16_check_paragraphs() {
  local path="$1" bad=0 construction_flat headline_flat
  construction_flat="$(awk '/^## Construction$/{on=1; next} on && /^## /{exit} on' "$path" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  headline_flat="$(awk '/^## Headline rows$/{on=1; next} on && /^## /{exit} on' "$path" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  if [[ $construction_flat != *"Earlier recorded rows in this document that compare servers with different request-processing worker/thread counts"* ]]; then
    printf 'FAIL construction-b16: Construction diagnostic note does not name unmatched-thread rows\n' >&2
    bad=1
  fi
  if [[ $construction_flat != *"are diagnostic-only: they are not equal-thread comparisons and are never headline or acceptance evidence."* ]]; then
    printf 'FAIL construction-b16: Construction diagnostic note missing diagnostic-only/not-equal-thread/never-headline wording\n' >&2
    bad=1
  fi
  if [[ $construction_flat != *"The dated **$b16_title** section supersedes them for equal-thread comparisons; all historical rows, figures, headings, and annotations remain preserved as recorded."* ]]; then
    printf 'FAIL construction-b16: Construction diagnostic note missing matched-section supersession and preservation wording\n' >&2
    bad=1
  fi
  if [[ $headline_flat != *"Rows below that compare different server worker/thread counts are diagnostic-only and are never headline or acceptance evidence"* ]]; then
    printf 'FAIL headline-b16: Headline diagnostic note missing diagnostic-only/never-headline wording\n' >&2
    bad=1
  fi
  if [[ $headline_flat != *"the dated **$b16_title** section records the equal-thread matched-worker comparisons"* ]]; then
    printf 'FAIL headline-b16: Headline diagnostic note missing matched-section pointer\n' >&2
    bad=1
  fi
  if [[ $headline_flat != *"these historical rows remain preserved as recorded"* ]]; then
    printf 'FAIL headline-b16: Headline diagnostic note missing historical preservation wording\n' >&2
    bad=1
  fi
  return "$bad"
}
b16_check_facts() {
  local path="$1" flat bad=0 line label needle
  flat="$(b16_flat_section "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-b16: matched-worker section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL facts-b16: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<<"$(b16_section_flat_needles)"
  return "$bad"
}
b16_check_table() {
  local path="$1" rows_tsv line_no arm wr kind expected_line bad=0
  local -a expected=()
  expected[0]='node-h1-cluster-1|1/cluster|anchor'
  expected[1]='node-h1-cluster-2|2/cluster|anchor'
  expected[2]='node-h1-cluster-4|4/cluster|anchor'
  expected[3]='node-h1-cluster-8|8/cluster|anchor'
  expected[4]='hyper-h1-single|1/single|anchor'
  expected[5]='hyper-h1-multi-1|1/multi|anchor'
  expected[6]='hyper-h1-multi-2|2/multi|anchor'
  expected[7]='hyper-h1-multi-4|4/multi|anchor'
  expected[8]='hyper-h1-multi-8|8/multi|anchor'
  expected[9]='h1-carrier-group-queued-buffered-w1|1/leanin|lean'
  expected[10]='h1-carrier-group-queued-buffered-w2|2/leanin|lean'
  expected[11]='h1-carrier-group-queued-buffered-w4|4/leanin|lean'
  expected[12]='h1-carrier-group-queued-buffered-w8|8/leanin|lean'
  expected[13]='node-h2-cluster-1|1/cluster|anchor'
  expected[14]='node-h2-cluster-2|2/cluster|anchor'
  expected[15]='node-h2-cluster-4|4/cluster|anchor'
  expected[16]='node-h2-cluster-8|8/cluster|anchor'
  expected[17]='hyper-h2-single|1/single|anchor'
  expected[18]='hyper-h2-multi-1|1/multi|anchor'
  expected[19]='hyper-h2-multi-2|2/multi|anchor'
  expected[20]='hyper-h2-multi-4|4/multi|anchor'
  expected[21]='hyper-h2-multi-8|8/multi|anchor'
  expected[22]='h2-carrier-group-pinned-streaming-inline-w1|1/leanin|lean'
  expected[23]='h2-carrier-group-pinned-streaming-inline-w2|2/leanin|lean'
  expected[24]='h2-carrier-group-pinned-streaming-inline-w4|4/leanin|lean'
  expected[25]='h2-carrier-group-pinned-streaming-inline-w8|8/leanin|lean'
  rows_tsv="$b16_tmp/matched-rows.tsv"
  awk -v h="$b16_heading" -v hdr="$b16_table_header" -v sep="$b16_table_sep" '
    $0 == h {insec=1; next}
    insec && /^## / {exit}
    insec && $0 == hdr {state=1; next}
    state == 1 && $0 == sep {state=2; next}
    state == 2 && /^\|/ {print; next}
    state == 2 {exit}
  ' "$path" >"$b16_tmp/matched-rows.raw"
  awk -F'|' '
    {
      out = ""
      for (i = 2; i < NF; i++) {
        cell = $i
        gsub(/^[ \t]+|[ \t]+$/, "", cell)
        out = (i == 2) ? cell : out "\t" cell
      }
      print out
    }
  ' "$b16_tmp/matched-rows.raw" >"$rows_tsv"
  local row_count
  row_count="$(wc -l <"$rows_tsv" | tr -d ' ')"
  if [ "$row_count" -ne 26 ]; then
    printf 'FAIL table-b16: matched-worker table has %s rows, expected exactly 26\n' "$row_count" >&2
    bad=1
  fi
  if ! grep -qxF -- "$b16_table_header" "$path"; then
    printf 'FAIL table-b16: matched-worker table header missing or altered\n' >&2
    bad=1
  fi
  if ! grep -qxF -- "$b16_table_sep" "$path"; then
    printf 'FAIL table-b16: matched-worker table separator missing or altered\n' >&2
    bad=1
  fi
  local col
  for ((line_no = 0; line_no < 26; line_no++)); do
    expected_line="${expected[$line_no]}"
    IFS='|' read -r arm wr kind <<<"$expected_line"
    local row c1 c2 c3 c4 c5 c6 c7
    row="$(sed -n "$((line_no + 1))p" "$rows_tsv")"
    if [ -z "$row" ]; then
      printf 'FAIL table-b16: missing row %s (%s)\n' "$((line_no + 1))" "$arm" >&2
      bad=1
      continue
    fi
    IFS=$'\t' read -r c1 c2 c3 c4 c5 c6 c7 <<<"$row"
    c1="${c1#\`}"
    c1="${c1%\`}"
    if [ "$c1" != "$arm" ]; then
      printf 'FAIL table-b16: row %s arm is %s, expected %s\n' "$((line_no + 1))" "$c1" "$arm" >&2
      bad=1
    fi
    if [ "$c2" != "$wr" ]; then
      printf 'FAIL table-b16: row %s (%s) workers/runtime is %s, expected %s\n' "$((line_no + 1))" "$arm" "$c2" "$wr" >&2
      bad=1
    fi
    if ! [[ $c3 =~ ^[0-9]+\.[0-9]+\ \([0-9]+\.[0-9]+.*[0-9]+\.[0-9]+\)$ ]]; then
      printf 'FAIL table-b16: row %s (%s) req/s median (min–max) shape invalid: %s\n' "$((line_no + 1))" "$arm" "$c3" >&2
      bad=1
    fi
    for col in "$c4" "$c5" "$c6"; do
      if ! [[ $col =~ ^[0-9]+(\.[0-9]+)?(ns|us|ms|s)$ ]]; then
        printf 'FAIL table-b16: row %s (%s) latency token shape invalid: %s\n' "$((line_no + 1))" "$arm" "$col" >&2
        bad=1
      fi
    done
    if [ "$kind" = lean ]; then
      local lean_dist_re='^\[[0-9]+(,[0-9]+)*\] / \[[0-9]+(,[0-9]+)*\] / \[[0-9]+(,[0-9]+)*\]$'
      if ! [[ $c7 =~ $lean_dist_re ]]; then
        printf 'FAIL table-b16: row %s (%s) Lean connection distribution shape invalid: %s\n' "$((line_no + 1))" "$arm" "${c7:-<empty>}" >&2
        bad=1
      fi
    elif [ "$c7" != 'n/a' ]; then
      printf 'FAIL table-b16: row %s (%s) anchor connection cell is %s, expected n/a\n' "$((line_no + 1))" "$arm" "${c7:-<empty>}" >&2
      bad=1
    fi
  done
  return "$bad"
}
b16_guard_process_vocab() {
  b16_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
b16_guard_local_path() {
  b16_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/' -e '/tmp/'
}
b16_guard_escape() {
  b16_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
b16_check_guards() {
  local path="$1" bad=0
  if [ -z "$(b16_section "$path")" ]; then
    printf 'FAIL guards-b16: matched-worker section missing or empty\n' >&2
    return 1
  fi
  if b16_guard_process_vocab "$path"; then
    printf 'FAIL guards-b16: process or plan vocabulary in matched-worker section\n' >&2
    bad=1
  fi
  if b16_guard_local_path "$path"; then
    printf 'FAIL guards-b16: machine-local, scratch, or /tmp path in matched-worker section\n' >&2
    bad=1
  fi
  if b16_guard_escape "$path"; then
    printf 'FAIL guards-b16: escape artifact in matched-worker section\n' >&2
    bad=1
  fi
  return "$bad"
}

b16_tmp="$(mktemp -d)"
b16_control_fail=0
b16_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = dirty-fail ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then ok=0; fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then ok=0; fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-b16: %s detector result unexpected\n' "$name" >&2
    b16_control_fail=1
    return 0
  fi
  printf 'PASS self-control-b16: %s\n' "$name"
}
b16_clean="$b16_tmp/clean.md"
cp -- "$doc" "$b16_clean"
if grep -qF -- "$b16_heading" "$b16_clean"; then
  b16_control_check clean-heading b16_check_heading "$b16_clean" "$b16_clean" clean-pass
  b16_control_check clean-paragraphs b16_check_paragraphs "$b16_clean" "$b16_clean" clean-pass
  b16_control_check clean-facts b16_check_facts "$b16_clean" "$b16_clean" clean-pass
  b16_control_check clean-table b16_check_table "$b16_clean" "$b16_clean" clean-pass
  b16_control_check clean-guards b16_check_guards "$b16_clean" "$b16_clean" clean-pass
  awk -v h="$b16_heading" '$0 == h {next} {print}' "$b16_clean" >"$b16_tmp/dirty-missing-heading.md"
  b16_control_check missing-heading b16_check_heading "$b16_tmp/dirty-missing-heading.md" "$b16_clean" dirty-fail
  nv_remove_literal 'not equal-thread comparisons' "$b16_clean" "$b16_tmp/dirty-paragraph.md"
  b16_control_check missing-paragraph b16_check_paragraphs "$b16_tmp/dirty-paragraph.md" "$b16_clean" dirty-fail
  nv_remove_literal '--profile matched' "$b16_clean" "$b16_tmp/dirty-fact.md"
  b16_control_check missing-fact b16_check_facts "$b16_tmp/dirty-fact.md" "$b16_clean" dirty-fail
  awk -v h="$b16_heading" '$0 == h {print; print "synthetic planner note"; next} {print}' "$b16_clean" >"$b16_tmp/dirty-vocab.md"
  b16_control_check section-vocab b16_check_guards "$b16_tmp/dirty-vocab.md" "$b16_clean" dirty-fail
  awk -v h="$b16_heading" '$0 == h {print; print "synthetic /home/maren/example"; next} {print}' "$b16_clean" >"$b16_tmp/dirty-path.md"
  b16_control_check section-local-path b16_check_guards "$b16_tmp/dirty-path.md" "$b16_clean" dirty-fail
  awk -v h="$b16_heading" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$b16_clean" >"$b16_tmp/dirty-escape.md"
  b16_control_check section-escape b16_check_guards "$b16_tmp/dirty-escape.md" "$b16_clean" dirty-fail
fi
if [ "$b16_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-b16: matched-worker doc detector controls failed\n' >&2
  fail=1
fi

group_fail=0
b16_check_heading "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-b16: matched-worker section heading appears once immediately before the v0.29.0 pin adoption section\n'
fi
group_fail=0
b16_check_paragraphs "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS paragraphs-b16: Construction and Headline rows carry diagnostic-only unmatched-thread notes pointing at the matched section\n'
fi
group_fail=0
b16_check_facts "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facts-b16: matched-worker construction, definition, limits, cadence, and unmatched-thread rule facts present\n'
fi
group_fail=0
b16_check_table "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS table-b16: 26 matched-worker table rows in declared order with worker/runtime bindings, numeric latency shapes, and Lean/anchor connection cells\n'
fi
group_fail=0
b16_check_guards "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-b16: matched-worker section clean of process vocabulary, local paths, /tmp literals, and escape artifacts\n'
fi
rm -rf -- "$b16_tmp"

# --- Recorded workstation development-loop matched-client reference matrix (2026-12-22) ---
b17_heading='## Recorded workstation development-loop matched-client reference matrix (2026-12-22)'
b17_prev_heading='## Recorded workstation development-loop matched-worker serving matrix (2026-12-21)'
b17_next_heading='## Recorded LeanIn v0.29.0 pin adoption and runtime verification'
b17_hist_heading='## Historical benchmark naming'
b17_repro_heading='## Reproducing'
b17_table_header='| Arm | Protocol | Workers | Connections | Concurrency | m | req_s | p50_ns | p99_ns | client_cpu_s | wall_s | total_wall_s | role/match |'
b17_table_sep='| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |'

b17_section() {
  awk -v h="$b17_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
b17_flat_section() {
  b17_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
b17_section_flat_needles() {
  cat <<'B17_FACTS'
label@@@28-row matched-client reference matrix
date@@@on 2026-12-22
git-head@@@9a8967575164034bc15c97887319cff37f3a58e0
run-metadata-git-head@@@run metadata `git_head` recorded the preceding commit `2e237c19616f0ec0ce7f6679edb3f77584a47df7`
timestamp@@@2026-12-22T11:01:30Z
workstation@@@workstation development-loop rows, not canonical reference-instance figures
host@@@host `guanyin`, Linux `6.18.68` (x86_64), `32` CPUs (`0-31`)
cpu@@@AMD Ryzen 9 7950X3D 16-Core Processor
ram@@@RAM `127907` MB total and `99752` MB available
threads-env@@@thread environment variables `OMP_NUM_THREADS`, `LEAN_NUM_THREADS`, `RAYON_NUM_THREADS`, and `TOKIO_WORKER_THREADS` unset
quota@@@`cpu_quota=unavailable` with `cpu_quota_source=none`
disclosure@@@`nproc=32;nproc_all=32;affinity_count=32;cpu_quota=unavailable;usable_cpus=32`
load@@@`6.27` before and `9.12` after the run
lean@@@Lean `4.35.0` commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`
leanin@@@LeanIn `v0.29.2`, `sc_tls` `v0.8.0`
node@@@Node `v24.21.0`
cargo@@@cargo `1.98.0 (797e8a9bc 2026-08-05)`
rustc@@@rustc `1.98.1 (48a229cea 2026-09-01)`
hyper@@@hyper `1.13.1`, and Tokio `1.54.2`
external-raw@@@raw outputs directed to an external measurements directory outside the tracked repository
command@@@nix develop "path:$PWD" -c bash bench/scripts/run-client-scaling.sh --matrix matched --workloads bodyless --rounds 1 --warmup-seconds 0.3 --measure-seconds 1.0 --out <external measurements directory>
matched-arms@@@The `--matrix matched` arm set has 24 arms: 22 matched-reference arms plus the two loadgen ceiling arms `loadgen-anchor-h1`, `loadgen-anchor-h2`.
node-arms@@@Node single-process `node-h1`, `node-h2` and Node cluster `node-h1-cluster-c2`, `node-h1-cluster-c4`, `node-h1-cluster-c8`, `node-h2-cluster-c2`, `node-h2-cluster-c4`, `node-h2-cluster-c8`
hyper-arms@@@hyper single-runtime `hyper-h1-single`, `hyper-h2-single` and hyper multi-runtime `hyper-h1-multi-t1`, `hyper-h1-multi-t2`, `hyper-h1-multi-t4`, `hyper-h1-multi-t8`, `hyper-h2-multi-t1`, `hyper-h2-multi-t2`, `hyper-h2-multi-t4`, `hyper-h2-multi-t8`
rows-count@@@giving 26 matched-reference rows across both protocols plus the two loadgen ceiling rows (28 rows total)
construction@@@`connections=workers`, `concurrency=8`, `m=1` for HTTP/1.1 and `m=8` for HTTP/2, `max_connections=default`, workload `bodyless`, warmup `0.3` s, measure `1.0` s, rounds `1`
no-pinning@@@no CPU pinning (`pinning=none`, `server_cpus=none`, `client_cpus=none`)
server-construction@@@`anchor-hyper;runtime=multi;workers=32;declared_workers=auto;workload=bodyless;max_streams=0`
server-construction-h2@@@`anchor-hyper;runtime=multi;workers=32;declared_workers=auto;workload=bodyless;max_streams=8`
failed-busy@@@All 28 rows completed with `failed=0` and `busy=0`.
loadgen-not-serving@@@load-generator/anchor-server ceiling references, not the server-side h2load rows of `bench/scripts/run-serving-matrix.sh`
role-separation@@@the `client-vs-anchor` rows here measure each client arm against the shared `anchor-hyper` server
loadgen-role@@@`loadgen-anchor-server-ceiling` rows are the loadgen ceiling references
diagnostic@@@Unmatched worker, thread, connection, concurrency, `m`, `max_connections`, workload, handshake, or non-distributed-client rows are classified `diagnostic-only` with `matched_against=none` and a reason, and are never matched-reference evidence.
metric-wall@@@`wall_s` is the measured-window wall seconds; `client_cpu_s` equals `window_cpu_s` and is the measured-window process CPU seconds
metric-pre@@@`pre_window_cpu_s` is process CPU from process start through warmup; `total_cpu_s` is process CPU at measure end; and `total_wall_s` is driver-entry-to-row wall seconds
cpu-construction@@@`cpu_construction` is `client-window-self` (direct LeanIn and single-process anchor client window CPU), `client-window-child-sum` (Node cluster child window sum), `loadgen-window-proc-tree` (h2load measured-invocation proc-tree CPU), or `std-invocation-proc-tree` (delegated `std-standalone` backpressure external proc-tree CPU)
server-cpu@@@`server_cpu_s` is the peer process-tree from before client start through the row, with `server_cpu_construction=peer-proc-tree-invocation`
sidecar@@@`window_cpu_s`, `pre_window_cpu_s`, `total_cpu_s`, `total_wall_s`, and `measure_wall_s` through the opt-in `ANCHOR_METRICS_DIR` sidecar while their default 21-key `cperf-client` stdout row is unchanged
histogram@@@bounded 514-bucket log histogram (`sampler_kind=bounded-log-histogram`, `sampler_buckets=514`) and expose `max_ns`, `task_count`, and `lane_loops`
profile-parity@@@pinned profile mode distributes the request quota across the offered concurrency loops per worker lane the same way timing mode does (profile concurrency parity), with lane loop counts summing to `task_count`
quota-accepted@@@`cpu_quota=unavailable` is accepted as an explicit token with `cpu_quota_source=none`
strict-completed@@@strict `completed>0` is retained
issue-225@@@the earlier `completed=0` observation under issue #225 came from warmup in-flight work consuming the measured window and is fixed by separating the warmup and measure phases
table-p50@@@`p50_ns` and `p99_ns` are printed integer nanoseconds from the bounded 514-bucket log histogram and are quoted as printed without conversion
limits-workstation@@@workstation development-loop rows on a shared 32-CPU host with desktop and host background load
limits-not-canonical@@@not canonical reference-instance figures
limits-no-claim@@@no release or canonical claim is made from them
limits-never@@@No contract asserts these measured values
limits-cadence@@@Re-measure this section when the host, topology, CPU quota, toolchain, LeanIn pin, or scaling driver/script/workload construction changes
limits-replaced@@@a later leased-reference-instance run replaces this matrix as the canonical record only when canonical rows are recorded
B17_FACTS
}

b17_check_heading() {
  local path="$1" bad=0 count client_line prev_line next_heading next_line hist_line repro_line
  count="$(grep -cxF -- "$b17_heading" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-b17: matched-client section heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    return 1
  fi
  client_line="$(grep -nxF -- "$b17_heading" "$path" | cut -d: -f1 | head -n 1)"
  prev_line="$(grep -nxF -- "$b17_prev_heading" "$path" | cut -d: -f1 | head -n 1)"
  hist_line="$(grep -nxF -- "$b17_hist_heading" "$path" | cut -d: -f1 | head -n 1)"
  repro_line="$(grep -nxF -- "$b17_repro_heading" "$path" | cut -d: -f1 | head -n 1)"
  if [ -z "$client_line" ] || [ -z "$prev_line" ] || [ -z "$hist_line" ] || [ -z "$repro_line" ]; then
    printf 'FAIL headings-b17: required headings missing for line order (matched-worker, matched-client, Historical benchmark naming, Reproducing)\n' >&2
    return 1
  fi
  if [ "$client_line" -le "$prev_line" ] || [ "$client_line" -ge "$hist_line" ] || [ "$hist_line" -ge "$repro_line" ]; then
    printf 'FAIL headings-b17: matched-client heading order invalid (matched-worker %s, matched-client %s, Historical benchmark naming %s, Reproducing %s)\n' \
      "$prev_line" "$client_line" "$hist_line" "$repro_line" >&2
    bad=1
  fi
  next_heading="$(awk -v n="$client_line" 'NR > n && /^## / {print; exit}' "$path")"
  next_line="$(awk -v n="$client_line" 'NR > n && /^## / {print NR; exit}' "$path")"
  if [ "$next_heading" != "$b17_next_heading" ]; then
    printf 'FAIL headings-b17: matched-client section is not immediately before the v0.29.0 pin adoption section (next heading: %s)\n' "${next_heading:-none}" >&2
    bad=1
  fi
  if [ -z "$next_line" ] || [ "$next_line" -ge "$hist_line" ]; then
    printf 'FAIL headings-b17: v0.29.0 pin adoption section is not before Historical benchmark naming\n' >&2
    bad=1
  fi
  if [ -z "$(b17_section "$path")" ]; then
    printf 'FAIL headings-b17: matched-client section is empty or missing\n' >&2
    bad=1
  fi
  return "$bad"
}

b17_check_facts() {
  local path="$1" flat bad=0 line label needle
  flat="$(b17_flat_section "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-b17: matched-client section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qF -- "$needle"; then
      printf 'FAIL facts-b17: missing %s\n' "$label" >&2
      bad=1
    fi
  done <<<"$(b17_section_flat_needles)"
  return "$bad"
}

b17_check_table() {
  local path="$1" rows_tsv row_count line_no expected_line bad=0
  local -a expected=()
  expected[0]='lean-client-n1|h1|1|1|8|1|client-vs-anchor/matched-reference'
  expected[1]='lean-client-n1|h2|1|1|8|8|client-vs-anchor/matched-reference'
  expected[2]='lean-client-n2|h1|2|2|8|1|client-vs-anchor/matched-reference'
  expected[3]='lean-client-n2|h2|2|2|8|8|client-vs-anchor/matched-reference'
  expected[4]='lean-client-n4|h1|4|4|8|1|client-vs-anchor/matched-reference'
  expected[5]='lean-client-n4|h2|4|4|8|8|client-vs-anchor/matched-reference'
  expected[6]='lean-client-n8|h1|8|8|8|1|client-vs-anchor/matched-reference'
  expected[7]='lean-client-n8|h2|8|8|8|8|client-vs-anchor/matched-reference'
  expected[8]='node-h1|h1|1|1|8|1|client-vs-anchor/matched-reference'
  expected[9]='node-h2|h2|1|1|8|8|client-vs-anchor/matched-reference'
  expected[10]='node-h1-cluster-c2|h1|2|2|8|1|client-vs-anchor/matched-reference'
  expected[11]='node-h1-cluster-c4|h1|4|4|8|1|client-vs-anchor/matched-reference'
  expected[12]='node-h1-cluster-c8|h1|8|8|8|1|client-vs-anchor/matched-reference'
  expected[13]='node-h2-cluster-c2|h2|2|2|8|8|client-vs-anchor/matched-reference'
  expected[14]='node-h2-cluster-c4|h2|4|4|8|8|client-vs-anchor/matched-reference'
  expected[15]='node-h2-cluster-c8|h2|8|8|8|8|client-vs-anchor/matched-reference'
  expected[16]='hyper-h1-single|h1|1|1|8|1|client-vs-anchor/matched-reference'
  expected[17]='hyper-h1-multi-t1|h1|1|1|8|1|client-vs-anchor/matched-reference'
  expected[18]='hyper-h1-multi-t2|h1|2|2|8|1|client-vs-anchor/matched-reference'
  expected[19]='hyper-h1-multi-t4|h1|4|4|8|1|client-vs-anchor/matched-reference'
  expected[20]='hyper-h1-multi-t8|h1|8|8|8|1|client-vs-anchor/matched-reference'
  expected[21]='hyper-h2-single|h2|1|1|8|8|client-vs-anchor/matched-reference'
  expected[22]='hyper-h2-multi-t1|h2|1|1|8|8|client-vs-anchor/matched-reference'
  expected[23]='hyper-h2-multi-t2|h2|2|2|8|8|client-vs-anchor/matched-reference'
  expected[24]='hyper-h2-multi-t4|h2|4|4|8|8|client-vs-anchor/matched-reference'
  expected[25]='hyper-h2-multi-t8|h2|8|8|8|8|client-vs-anchor/matched-reference'
  expected[26]='loadgen-anchor-h1|h1|1|1|1|1|loadgen-anchor-server-ceiling/ceiling-reference'
  expected[27]='loadgen-anchor-h2|h2|1|1|8|8|loadgen-anchor-server-ceiling/ceiling-reference'
  rows_tsv="$b17_tmp/matched-client-rows.tsv"
  awk -v h="$b17_heading" -v hdr="$b17_table_header" -v sep="$b17_table_sep" '
    $0 == h {insec=1; next}
    insec && /^## / {exit}
    insec && $0 == hdr {state=1; next}
    state == 1 && $0 == sep {state=2; next}
    state == 2 && /^\|/ {print; next}
    state == 2 {exit}
  ' "$path" >"$b17_tmp/matched-client-rows.raw"
  awk -F'|' '
    {
      out = ""
      for (i = 2; i < NF; i++) {
        cell = $i
        gsub(/^[ \t]+|[ \t]+$/, "", cell)
        out = (i == 2) ? cell : out "\t" cell
      }
      print out
    }
  ' "$b17_tmp/matched-client-rows.raw" >"$rows_tsv"
  row_count="$(wc -l <"$rows_tsv" | tr -d ' ')"
  if [ "$row_count" -ne 28 ]; then
    printf 'FAIL table-b17: matched-client table has %s rows, expected exactly 28\n' "$row_count" >&2
    bad=1
  fi
  if ! grep -qxF -- "$b17_table_header" "$path"; then
    printf 'FAIL table-b17: matched-client table header missing or altered\n' >&2
    bad=1
  fi
  if ! grep -qxF -- "$b17_table_sep" "$path"; then
    printf 'FAIL table-b17: matched-client table separator missing or altered\n' >&2
    bad=1
  fi
  for ((line_no = 0; line_no < 28; line_no++)); do
    expected_line="${expected[$line_no]}"
    local row c1 c2 c3 c4 c5 c6 c13
    row="$(sed -n "$((line_no + 1))p" "$rows_tsv")"
    if [ -z "$row" ]; then
      printf 'FAIL table-b17: missing row %s\n' "$((line_no + 1))" >&2
      bad=1
      continue
    fi
    local -a cells=()
    IFS=$'\t' read -r -a cells <<<"$row"
    if [ "${#cells[@]}" -ne 13 ]; then
      printf 'FAIL table-b17: row %s has %s cells, expected 13\n' "$((line_no + 1))" "${#cells[@]}" >&2
      bad=1
      continue
    fi
    c1="${cells[0]#\`}"
    c1="${c1%\`}"
    c2="${cells[1]}"
    c3="${cells[2]}"
    c4="${cells[3]}"
    c5="${cells[4]}"
    c6="${cells[5]}"
    c13="${cells[12]}"
    if [ "$c1|$c2|$c3|$c4|$c5|$c6|$c13" != "$expected_line" ]; then
      printf 'FAIL table-b17: row %s construction/classification is %s/%s/%s/%s/%s/%s/%s, expected %s\n' \
        "$((line_no + 1))" "$c1" "$c2" "$c3" "$c4" "$c5" "$c6" "$c13" "$expected_line" >&2
      bad=1
    fi
    if ! [[ ${cells[6]} =~ ^[0-9]+\.[0-9]{3}$ ]]; then
      printf 'FAIL table-b17: row %s req/s shape invalid: %s\n' "$((line_no + 1))" "${cells[6]}" >&2
      bad=1
    fi
    if ! [[ ${cells[7]} =~ ^[0-9]+$ && ${cells[8]} =~ ^[0-9]+$ ]]; then
      printf 'FAIL table-b17: row %s latency shape invalid: %s/%s\n' "$((line_no + 1))" "${cells[7]}" "${cells[8]}" >&2
      bad=1
    fi
    if ! [[ ${cells[9]} =~ ^[0-9]+\.[0-9]{3}$ && ${cells[10]} =~ ^[0-9]+\.[0-9]{3}$ && ${cells[11]} =~ ^[0-9]+\.[0-9]{3}$ ]]; then
      printf 'FAIL table-b17: row %s CPU/wall shape invalid: %s/%s/%s\n' "$((line_no + 1))" "${cells[9]}" "${cells[10]}" "${cells[11]}" >&2
      bad=1
    fi
  done
  return "$bad"
}

b17_guard_process_vocab() {
  b17_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
b17_guard_local_path() {
  b17_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/' -e '/tmp/'
}
b17_guard_escape() {
  b17_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
b17_check_guards() {
  local path="$1" bad=0
  if [ -z "$(b17_section "$path")" ]; then
    printf 'FAIL guards-b17: matched-client section missing or empty\n' >&2
    return 1
  fi
  if b17_guard_process_vocab "$path"; then
    printf 'FAIL guards-b17: process or plan vocabulary in matched-client section\n' >&2
    bad=1
  fi
  if b17_guard_local_path "$path"; then
    printf 'FAIL guards-b17: machine-local, scratch, or /tmp path in matched-client section\n' >&2
    bad=1
  fi
  if b17_guard_escape "$path"; then
    printf 'FAIL guards-b17: escape artifact in matched-client section\n' >&2
    bad=1
  fi
  return "$bad"
}

# --- Streaming proxy fixture benchmark in Reproducing ---
group_fail=0
proxy_streaming_bullet_count="$(printf '%s\n' "$repro_section" | grep -cF -- '- Streaming proxy fixture benchmark (' || true)"
if [ "${proxy_streaming_bullet_count:-0}" -ne 1 ]; then
  printf 'FAIL reproducing-proxy-streaming: streaming proxy fixture bullet appears %s times in Reproducing, expected exactly 1\n' "${proxy_streaming_bullet_count:-0}" >&2
  fail=1
  group_fail=1
fi
proxy_streaming_driver_count="$(printf '%s\n' "$repro_section" | grep -cF -- 'nix develop "path:$PWD" -c bash bench/scripts/run-proxy-streaming.sh --out bench/results/proxy-streaming' || true)"
if [ "${proxy_streaming_driver_count:-0}" -ne 1 ]; then
  printf 'FAIL reproducing-proxy-streaming: streaming proxy fixture driver command appears %s times in Reproducing, expected exactly 1\n' "${proxy_streaming_driver_count:-0}" >&2
  fail=1
  group_fail=1
fi
proxy_streaming_shape_count="$(printf '%s\n' "$repro_section" | grep -cF -- 'nix develop "path:$PWD" -c bash bench/contracts/proxy-streaming-shape.sh' || true)"
if [ "${proxy_streaming_shape_count:-0}" -ne 1 ]; then
  printf 'FAIL reproducing-proxy-streaming: streaming proxy shape contract command appears %s times in Reproducing, expected exactly 1\n' "${proxy_streaming_shape_count:-0}" >&2
  fail=1
  group_fail=1
fi
repro_proxy_flat="$(printf '%s\n' "$repro_section" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
require_repro_proxy_fact() {
  if ! printf '%s' "$repro_proxy_flat" | grep -qF -- "$2"; then
    printf 'FAIL reproducing-proxy-streaming: missing %s\n' "$1" >&2
    fail=1
    group_fail=1
  fi
}
require_repro_proxy_fact cell-h1h1 '`h1_to_h1`'
require_repro_proxy_fact cell-h1h2 '`h1_to_h2`'
require_repro_proxy_fact cell-h2h1 '`h2_to_h1`'
require_repro_proxy_fact cell-h2h2 '`h2_to_h2`'
require_repro_proxy_fact fixed-counts '8 streams per cell, concurrency 4, 4 tokens per stream'
require_repro_proxy_fact output-shape 'asserting fixture/bench output shape only and never measured values'
require_repro_proxy_fact no-reference-rows 'no reference rows are recorded here'
require_repro_proxy_fact test-fixture 'The test-only consumer fixture under `tests/proxy` covers delayed-token head/no-lookahead ordering'
require_repro_proxy_fact fixture-coverage 'headers/status/trailers, more than four concurrent streams, bounded backpressure and credit, cancel/abort, upstream reset/timeout/GOAWAY mapping, H1 request streaming/limits, the H2 bodyful deterministic finite 502 refusal with a bodyless control, and connection reuse/drain'
require_repro_proxy_fact h2-unsupported 'H2 request-body streaming/duplex is unsupported over the public primitives'
require_repro_proxy_fact no-library-route 'no library proxy route, policy, or configuration is shipped'
require_repro_proxy_fact parser-controls 'positive and negative parser self-controls'
require_repro_proxy_fact bounded-runner 'a bounded runner, exact row/key/fixed-count and stdout/`--out` identity checks, and covers fixture/bench output only'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS reproducing-proxy-streaming: streaming proxy fixture benchmark bullet, driver/shape commands, four cells, fixed counts, output-shape-only wording, no reference rows, fixture coverage, H2 limitation, and no library proxy route present\n'
fi

b17_tmp="$(mktemp -d)"
b17_control_fail=0
b17_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = dirty-fail ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then ok=0; fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then ok=0; fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-b17: %s detector result unexpected\n' "$name" >&2
    b17_control_fail=1
    return 0
  fi
  printf 'PASS self-control-b17: %s\n' "$name"
}
b17_clean="$b17_tmp/clean.md"
cp -- "$doc" "$b17_clean"
if grep -qF -- "$b17_heading" "$b17_clean"; then
  b17_control_check clean-heading b17_check_heading "$b17_clean" "$b17_clean" clean-pass
  b17_control_check clean-facts b17_check_facts "$b17_clean" "$b17_clean" clean-pass
  b17_control_check clean-table b17_check_table "$b17_clean" "$b17_clean" clean-pass
  b17_control_check clean-guards b17_check_guards "$b17_clean" "$b17_clean" clean-pass
  awk -v h="$b17_heading" '$0 == h {next} {print}' "$b17_clean" >"$b17_tmp/dirty-missing-heading.md"
  b17_control_check missing-heading b17_check_heading "$b17_tmp/dirty-missing-heading.md" "$b17_clean" dirty-fail
  nv_remove_literal '--matrix matched --workloads bodyless' "$b17_clean" "$b17_tmp/dirty-fact.md"
  b17_control_check missing-fact b17_check_facts "$b17_tmp/dirty-fact.md" "$b17_clean" dirty-fail
  nv_remove_literal '| `hyper-h2-multi-t8` | h2 | 8 | 8 | 8 | 8 |' "$b17_clean" "$b17_tmp/dirty-table.md"
  b17_control_check missing-table-row b17_check_table "$b17_tmp/dirty-table.md" "$b17_clean" dirty-fail
  awk -v h="$b17_heading" '$0 == h {print; print "synthetic planner note"; next} {print}' "$b17_clean" >"$b17_tmp/dirty-vocab.md"
  b17_control_check section-vocab b17_check_guards "$b17_tmp/dirty-vocab.md" "$b17_clean" dirty-fail
  awk -v h="$b17_heading" '$0 == h {print; print "synthetic /home/maren/example"; next} {print}' "$b17_clean" >"$b17_tmp/dirty-path.md"
  b17_control_check section-local-path b17_check_guards "$b17_tmp/dirty-path.md" "$b17_clean" dirty-fail
  awk -v h="$b17_heading" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$b17_clean" >"$b17_tmp/dirty-escape.md"
  b17_control_check section-escape b17_check_guards "$b17_tmp/dirty-escape.md" "$b17_clean" dirty-fail
fi
if [ "$b17_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-b17: matched-client doc detector controls failed\n' >&2
  fail=1
fi

group_fail=0
b17_check_heading "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS headings-b17: matched-client section heading appears once immediately after matched-worker and before v0.29.0 pin adoption\n'
fi
group_fail=0
b17_check_facts "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facts-b17: matched-client construction, metrics, roles, loadgen ceiling, #225 status, table notes, limits, and cadence facts present\n'
fi
group_fail=0
b17_check_table "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS table-b17: 28 matched-client table rows in declared order with construction, classification, and numeric shapes\n'
fi
group_fail=0
b17_check_guards "$doc" || {
  fail=1
  group_fail=1
}
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-b17: matched-client section clean of process vocabulary, local paths, /tmp literals, and escape artifacts\n'
fi
rm -rf -- "$b17_tmp"

# --- v0.27.0 recorded sections, scope rulings, and current-prose guards ---
v027_h2a='## Recorded H2A inline owner-lane adoption (LeanIn v0.30.0)'
v027_h1q='## Recorded H1Q queued placement and rehome (LeanIn v0.30.0)'
v027_proxy='## Recorded v0.27.0 streaming proxy primitives and fixture (LeanIn v0.30.0)'
v027_ws='## Recorded v0.27.0 WebSocket client surface (LeanIn v0.30.0)'
v027_client='## Recorded v0.27.0 client work (LeanIn v0.30.0)'
v027_scope='## Scope rulings and open follow-ups'
v027_hist='## Historical benchmark naming'
v027_repro='## Reproducing'
v027_section() {
  awk -v h="$1" '$0 == h {on=1; next} on && /^## / {exit} on' "$2"
}
v027_section_flat() {
  v027_section "$1" "$2" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
v027_guard_blanket_lockfree() {
  grep -qiE 'strictly lock-free on every path|all routes are lock-free|every path is lock-free|no locks anywhere' "$1"
}
v027_guard_library_proxy() {
  grep -qiE 'shipped library proxy route|provides a library proxy route|library proxy route is shipped|ships a library proxy (route|policy|config)|library proxy policy is (provided|shipped)' "$1"
}
v027_tmp="$(mktemp -d)"
v027_control_fail=0
printf '%s\n' 'no strict lock-free claim is made; the test-only fixture ships no library proxy route, policy, or configuration.' >"$v027_tmp/clean.md"
printf '%s\n' 'every path is lock-free' >"$v027_tmp/dirty-lockfree.md"
if ! v027_guard_blanket_lockfree "$v027_tmp/dirty-lockfree.md" || v027_guard_blanket_lockfree "$v027_tmp/clean.md"; then
  printf 'FAIL self-control-v027: blanket-lockfree detector unexpected result\n' >&2
  v027_control_fail=1
else
  printf 'PASS self-control-v027: blanket-lockfree detector rejects dirty and accepts clean\n'
fi
printf '%s\n' 'provides a library proxy route' >"$v027_tmp/dirty-proxy.md"
if ! v027_guard_library_proxy "$v027_tmp/dirty-proxy.md" || v027_guard_library_proxy "$v027_tmp/clean.md"; then
  printf 'FAIL self-control-v027: library-proxy detector unexpected result\n' >&2
  v027_control_fail=1
else
  printf 'PASS self-control-v027: library-proxy detector rejects dirty and accepts clean\n'
fi
if [ "$v027_control_fail" -ne 0 ]; then
  fail=1
fi

group_fail=0
v027_headings_ok=1
for v027_h in "$v027_h2a" "$v027_h1q" "$v027_proxy" "$v027_ws" "$v027_client" "$v027_scope"; do
  v027_count="$(grep -cxF -- "$v027_h" "$doc" || true)"
  if [ "${v027_count:-0}" -ne 1 ]; then
    printf 'FAIL headings-v027: heading %s appears %s times, expected exactly 1\n' "$v027_h" "${v027_count:-0}" >&2
    fail=1
    group_fail=1
    v027_headings_ok=0
  fi
  if [ -z "$(v027_section "$v027_h" "$doc")" ]; then
    printf 'FAIL headings-v027: section %s is empty or missing\n' "$v027_h" >&2
    fail=1
    group_fail=1
    v027_headings_ok=0
  fi
done
v027_lineno() {
  awk -v h="$1" '$0 == h {print NR; exit}' "$doc"
}
v027_h2a_line="$(v027_lineno "$v027_h2a")"
v027_h1q_line="$(v027_lineno "$v027_h1q")"
v027_proxy_line="$(v027_lineno "$v027_proxy")"
v027_ws_line="$(v027_lineno "$v027_ws")"
v027_client_line="$(v027_lineno "$v027_client")"
v027_scope_line="$(v027_lineno "$v027_scope")"
v027_hist_line="$(v027_lineno "$v027_hist")"
v027_repro_line="$(v027_lineno "$v027_repro")"
if [ "$v027_h2a_line" -ge "$v027_h1q_line" ] || [ "$v027_h1q_line" -ge "$v027_proxy_line" ] ||
  [ "$v027_proxy_line" -ge "$v027_ws_line" ] || [ "$v027_ws_line" -ge "$v027_client_line" ] ||
  [ "$v027_client_line" -ge "$v027_scope_line" ] || [ "$v027_scope_line" -ge "$v027_hist_line" ] ||
  [ "$v027_hist_line" -ge "$v027_repro_line" ]; then
  printf 'FAIL headings-v027: section order invalid (H2A %s, H1Q %s, proxy %s, WebSocket %s, client %s, scope %s, Historical %s, Reproducing %s)\n' \
    "$v027_h2a_line" "$v027_h1q_line" "$v027_proxy_line" "$v027_ws_line" "$v027_client_line" "$v027_scope_line" "$v027_hist_line" "$v027_repro_line" >&2
  fail=1
  group_fail=1
elif [ "$v027_headings_ok" -eq 1 ]; then
  printf 'PASS headings-v027: six new recorded/scope sections present once in order before Historical benchmark naming and Reproducing\n'
fi

v027_require_section_fact() {
  local section="$1" label="$2" text="$3" flat bad
  flat="$(v027_section_flat "$section" "$doc")"
  if [[ $flat != *"$text"* ]]; then
    printf 'FAIL facts-v027: missing %s (%s)\n' "$label" "$text" >&2
    fail=1
    group_fail=1
  fi
}
group_fail=0
v027_require_section_fact "$v027_h2a" h2a-base 'Measured base: `c8f963d75af0aa9411fbfcefcef28805bddc6aa6`'
v027_require_section_fact "$v027_h2a" h2a-final-h2 'Final rebased alignment commit `4802275183c4edbf85d0b936ad48b4e193873165`'
v027_require_section_fact "$v027_h2a" h2a-final-h2-sha '`287a47645b5a66757eeee2b15fcf5c9d4375d2a91bebcc604221bb28bfca08cc`'
v027_require_section_fact "$v027_h2a" h2a-measured-h2 '`b6e5f7928224baf87637868fe600d978d037f5d4e9a30c9848b8ae689d8c15a9`'
v027_require_section_fact "$v027_h2a" h2a-final-contract '`dcaa15d548036d42df900215c218dfa911ff36784d7cea1b66bd1833716a17db`'
v027_require_section_fact "$v027_h2a" h2a-measured-contract '`92668d2669dc80028abbfc00ccdb072450c69fd4f9b763664735d0b64dfa8632`'
v027_require_section_fact "$v027_h2a" h2a-pin 'LeanIn `v0.30.0` at commit `6d07ef3f43296b257f7798846d05a051069c976c`'
v027_require_section_fact "$v027_h2a" h2a-fp21 'H2FP21'
v027_require_section_fact "$v027_h2a" h2a-fp22 'H2FP22'
v027_require_section_fact "$v027_h2a" h2a-fp23 'H2FP23'
v027_require_section_fact "$v027_h2a" h2a-stage-keys '`spawns`, `channel`, `outcome-awaits`, `locks`, `waits`, `wake-alls`, `owner-stops`, `targeted-wakes`, `ring`, `sync-handlers`, `deferred-handlers`'
v027_require_section_fact "$v027_h2a" h2a-scope 'The approved eager/ready owner-lane fast path covers attested eager/fixed response sources'
v027_require_section_fact "$v027_h2a" h2a-319 'residual `#319`'
v027_require_section_fact "$v027_h2a" h2a-mutex-inc 'increment `0.381/req`'
v027_require_section_fact "$v027_h2a" h2a-notepoll-inc 'increment `0.127/req` with floor `3`'
v027_require_section_fact "$v027_h2a" h2a-basemutex 'basemutex approximately `5/req`'
v027_require_section_fact "$v027_h2a" h2a-watch '`Leaf.watchCancel` observer locks `3/req`, `8` wrapper-inclusive'
v027_require_section_fact "$v027_h2a" h2a-pinned 'pinned scheduling `pinnedTaken` `2/req`'
v027_require_section_fact "$v027_h2a" h2a-cancel '`Task.Cancel.new` allocating `2` internal `Std.Mutex` cells/req'
v027_require_section_fact "$v027_h2a" h2a-adverse-alloc 'inline allocator entry calls/req 1138.93 -> 1195.36'
v027_require_section_fact "$v027_h2a" h2a-adverse-dispatch 'dispatch-inline 1151.93 -> 1195.05'
v027_require_section_fact "$v027_h2a" h2a-ir 'Ir/req 196155.1 -> 141093.3 and 198503.8 -> 141050.6'
v027_require_section_fact "$v027_h2a" h2a-mailbox 'Ir/req 225984.7 -> 239104.6 and allocator calls/req 1380.967 -> 1457.863'
v027_require_section_fact "$v027_h2a" h2a-p2 'The P2 `ResponseSink`/`StreamJob`/`PinnedResponsePlan` routes and their behavior are preserved'
v027_require_section_fact "$v027_h2a" h2a-mailbox-deferred 'Mailbox route adoption and speedups remain deferred (#298 option 2+1 / scope ruling, #302/#316)'
v027_require_section_fact "$v027_h2a" h2a-paired '55363.32 (56269.08, 52912.85, 55363.32)'
v027_require_section_fact "$v027_h2a" h2a-scaling '216813.92 | 3.9162'
v027_require_section_fact "$v027_h2a" h2a-cadence 'Re-measure this section whenever `H2.lean`, the LeanIn pin, `bench-serving`, or the H2 inline route changes'
v027_require_section_fact "$v027_h1q" h1q-placement 'each accepted fresh connection is rehomed through public `Conn.rehome`'
v027_require_section_fact "$v027_h1q" h1q-spawn-on 'placed on that target worker'"'"'s owner lane through `Spawn.spawnOn`'
v027_require_section_fact "$v027_h1q" h1q-g1 'G1 (`queued-carrier-rehome-placement`'
v027_require_section_fact "$v027_h1q" h1q-g1-red 'isolated base `14e6109` is red on the off-acceptor assertion'
v027_require_section_fact "$v027_h1q" h1q-g1-green 'green `242 PASS / 0 FAIL` (G1 `78/0`)'
v027_require_section_fact "$v027_h1q" h1q-direct-slot '`hits=0 fallbacks=0`'
v027_require_section_fact "$v027_h1q" h1q-fixed-work '2000 | 41.692 | 47971'
v027_require_section_fact "$v027_h1q" h1q-scaling '107214; 119686'
v027_require_section_fact "$v027_h1q" h1q-callgrind-single '61709.8 (-38.4%)'
v027_require_section_fact "$v027_h1q" h1q-callgrind-single4 '61710.2 (-39.7%)'
v027_require_section_fact "$v027_h1q" h1q-callgrind-adverse '68414.0 (+9.8%)'
v027_require_section_fact "$v027_h1q" h1q-callgrind-adverse4 '68601.9 (+9.6%)'
v027_require_section_fact "$v027_h1q" h1q-strace-single '3811 | 415 | 405 | 835 | 1670'
v027_require_section_fact "$v027_h1q" h1q-strace-single-final '53 | 415 | 405 | 851 | 1687'
v027_require_section_fact "$v027_h1q" h1q-strace-group '43 | 415 | 405 | 848 | 873'
v027_require_section_fact "$v027_h1q" h1q-strace-group-final '45 | 419 | 409 | 856 | 879'
v027_require_section_fact "$v027_h1q" h1q-eof 'all return rc 0 within 1-3 ms of EOF'
v027_require_section_fact "$v027_h1q" h1q-contract-counts '`242 PASS / 0 FAIL` shared-group and `215 PASS / 0 FAIL` single-queued'
v027_require_section_fact "$v027_h1q" h1q-no-100ms 'no strict 100 ms-elimination claim is made'
v027_require_section_fact "$v027_proxy" proxy-sink '`HttpServerLeanin.ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status`)'
v027_require_section_fact "$v027_proxy" proxy-h2sink '`HttpServerLeanin.H2ResponseSink`'
v027_require_section_fact "$v027_proxy" proxy-plans '`PinnedResponsePlan`'
v027_require_section_fact "$v027_proxy" proxy-h2plan '`H2ResponsePlan`'
v027_require_section_fact "$v027_proxy" proxy-streamjob 'capacity-1 `StreamJob`'
v027_require_section_fact "$v027_proxy" proxy-cs '`check/ClientStreamingContract.lean` prints one PASS line per row for CS1-CS5'
v027_require_section_fact "$v027_proxy" proxy-policy '`packages/transport-leanin/check/ClientStreamPolicyContract.lean` pins 18 rows'
v027_require_section_fact "$v027_proxy" proxy-fixture '`tests/proxy/ProxyStreamingFixtureCheck.lean`'
v027_require_section_fact "$v027_proxy" proxy-cells 'cells `h1_to_h1`, `h1_to_h2`, `h2_to_h1` and `h2_to_h2`'
v027_require_section_fact "$v027_proxy" proxy-shape '`bench/contracts/proxy-streaming-shape.sh`'
v027_require_section_fact "$v027_proxy" proxy-no-library 'ship no library proxy route, policy, or configuration'
v027_require_section_fact "$v027_proxy" proxy-235 'issue `#235` is deferred'
v027_require_section_fact "$v027_proxy" proxy-h2-unsupported 'H2 request-body streaming/duplex is unsupported over the public primitives'
v027_require_section_fact "$v027_ws" ws-w1 'W1 concurrent-writer admission, close-while-read, and close timeout'
v027_require_section_fact "$v027_ws" ws-w2 'W2 canonical neutral session core and carrier seam'
v027_require_section_fact "$v027_ws" ws-w3 'W3 additive long-lived and multiplexed surface'
v027_require_section_fact "$v027_ws" ws-session '`Http.WebSocket.Session`'
v027_require_section_fact "$v027_ws" ws-consolidation '`websocket-std` shares the same neutral session under `Policy.exclusive`'
v027_require_section_fact "$v027_ws" ws-sendqueue '`Http.WebSocket.SendQueue`'
v027_require_section_fact "$v027_ws" ws-pump '`startPump`/`Pump`'
v027_require_section_fact "$v027_ws" ws-batch '`receiveBatch?`/`receiveBatchWith?`'
v027_require_section_fact "$v027_ws" ws-retained '`Socket` view (`readView?`/`readWithView?`'
v027_require_section_fact "$v027_ws" ws-fragment 'outbound fragmentation'
v027_require_section_fact "$v027_ws" ws-eighteen 'Eighteen standalone contracts under `packages/websocket-leanin/check/`'
v027_require_section_fact "$v027_ws" ws-nats '`packages/websocket-leanin/check/fixtures/nats-shape-peer.c`'
v027_require_section_fact "$v027_ws" ws-client-shape '`bench/contracts/websocket-client-shape.sh`'
v027_require_section_fact "$v027_ws" ws-no-nats 'Neither ships NATS protocol policy or a NATS server route'
v027_require_section_fact "$v027_ws" ws-preserve 'All historical WebSocket echo, concurrent echo, and paired sections and rows remain preserved as history'
v027_require_section_fact "$v027_client" client-c1 'C1 HTTP/2 client stream-handle table fix (`#222`)'
v027_require_section_fact "$v027_client" client-c2 'C2 HTTP/1.1 single-pass response parser (`#223`)'
v027_require_section_fact "$v027_client" client-c3 'C3 client owner-lane and runtime fast path'
v027_require_section_fact "$v027_client" client-overhead '`packages/transport-leanin/check/ClientRuntimeOverheadEvidence.md`'
v027_require_section_fact "$v027_client" client-paired '`558255.4` -> `502700.1`'
v027_require_section_fact "$v027_client" client-paired-h1 '`357096.3` -> `351407.2`'
v027_require_section_fact "$v027_client" client-302 'general zero-allocation `Pinned.liftIO`'
v027_require_section_fact "$v027_client" client-cv 'CV1-CV12'
v027_require_section_fact "$v027_client" client-policy '`check/ClientStreamPolicyContract.lean` pins 18 rows'
v027_require_section_fact "$v027_client" client-cs 'CS1-CS5'
v027_require_section_fact "$v027_client" client-tests '`tests/client/StreamContract.lean`, `tests/client/ClientCoreContract.lean` and `tests/client/SignerContract.lean`'
v027_require_section_fact "$v027_client" client-sv 'SV1-SV5'
v027_require_section_fact "$v027_client" client-preserve 'Historical client sections remain preserved'
v027_require_section_fact "$v027_scope" scope-approved 'Strict lock-free scope ruling approved (2026-12-23)'
v027_require_section_fact "$v027_scope" scope-319 '`#319`'
v027_require_section_fact "$v027_scope" scope-mailbox 'Mailbox route adoption and speedups remain deferred (#298 option 2+1 / scope ruling, #302, #316)'
v027_require_section_fact "$v027_scope" scope-e1h2r 'existing merged E1/H2R mailbox behavior and rows are preserved and not claimed lock-free or faster'
v027_require_section_fact "$v027_scope" scope-mailbox-034 'LeanIn `v0.34.0` carries the bounded owner-wake fast path for `StreamJob`/`Mpsc` and bounded client and internal fast paths'
v027_require_section_fact "$v027_scope" scope-unmatched 'unmatched-thread rows (including single-process `node-h1` rows) are diagnostic-only'
v027_require_section_fact "$v027_scope" scope-matched 'Matched-thread rows are the only accepted Node and hyper comparison'
v027_require_section_fact "$v027_scope" scope-235 '`#235` stays open/deferred'
v027_require_section_fact "$v027_scope" scope-233 '`#233` adopts LeanIn `v0.34.0` `#316` `Submitted.start`/`SelectArm.submitted`/`Submitted.cancelAndDrain` for the streaming-response-sink driver'
v027_require_section_fact "$v027_scope" scope-leanin-follow 'preserving `pinnedClosedMessage`, the synchronous `pinnedCallback` bookkeeping'
v027_require_section_fact "$v027_scope" scope-234 '`#234` remains a follow-up item for teardown workaround removal'
v027_require_section_fact "$v027_scope" scope-pin 'LeanIn `v0.37.0` at commit `2e26b6a4ba14334a3b6ccef70828019dda986a52` is the current pin'
v027_require_section_fact "$v027_scope" scope-334 'LeanIn `v0.36.0` carries upstream #334 `Pinned.local`/`Pinned.withLocal` for ambient `Task.Local` in Pinned computations'
v027_require_section_fact "$v027_scope" scope-327 'LeanIn `v0.35.0` carries upstream #327/#328 `Task.Local`/`TraceContext`'
v027_require_section_fact "$v027_scope" scope-329 'LeanIn `v0.35.0` carries upstream #327/#328 `Task.Local`/`TraceContext`, #329 metered lifecycle counters'
v027_require_section_fact "$v027_scope" scope-319 '#319 bounded owner-wait Stage 0 and carried #332'
v027_require_section_fact "$v027_scope" scope-332 'LeanIn `v0.34.2` carries upstream #332 (IoSource cross-carrier wake)'
v027_require_section_fact "$v027_scope" scope-325 'LeanIn `v0.34.1` carries upstream #325 `Pinned.spawn` first-step owner-lane placement'
v027_require_section_fact "$v027_scope" scope-v034 'LeanIn `v0.34.0` carries the `#315` `Pinned.finally` owner-stop teardown cleanup'
v027_require_section_fact "$v027_scope" scope-issues '`#142`/`#143` are recommended to close once final acceptance holds and the matched-thread reference rows recorded under **Recorded v0.27.0 matched-thread reference instance (LeanIn v0.34.0)** are in place'
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS facts-v027: H2A/H1Q/proxy/WebSocket/client recorded facts and scope rulings present\n'
fi

group_fail=0
v027_opening_flat="$(awk '/^## Construction$/{exit} {print}' "$doc" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
if [[ $v027_opening_flat != *'**Recorded H2A inline owner-lane adoption (LeanIn v0.30.0)**'* ]]; then
  printf 'FAIL opening-v027: opening pointer to H2A recorded section missing\n' >&2
  fail=1
  group_fail=1
fi
if [[ $v027_opening_flat != *'**Recorded H1Q queued placement and rehome (LeanIn v0.30.0)**'* ]]; then
  printf 'FAIL opening-v027: opening pointer to H1Q recorded section missing\n' >&2
  fail=1
  group_fail=1
fi
if [[ $v027_opening_flat != *'**Recorded v0.27.0 streaming proxy primitives and fixture (LeanIn v0.30.0)**'* ]]; then
  printf 'FAIL opening-v027: opening pointer to proxy recorded section missing\n' >&2
  fail=1
  group_fail=1
fi
if [[ $v027_opening_flat != *'**Recorded v0.27.0 WebSocket client surface (LeanIn v0.30.0)**'* ]]; then
  printf 'FAIL opening-v027: opening pointer to WebSocket recorded section missing\n' >&2
  fail=1
  group_fail=1
fi
if [[ $v027_opening_flat != *'**Recorded v0.27.0 client work (LeanIn v0.30.0)**'* ]]; then
  printf 'FAIL opening-v027: opening pointer to client work recorded section missing\n' >&2
  fail=1
  group_fail=1
fi
if [[ $v027_opening_flat != *'**Scope rulings and open follow-ups**'* ]]; then
  printf 'FAIL opening-v027: opening pointer to scope rulings section missing\n' >&2
  fail=1
  group_fail=1
fi
if [[ $v027_opening_flat != *'the v0.27.0 matched-thread reference record is recorded under **Recorded v0.27.0 matched-thread reference instance (LeanIn v0.34.0)**'* ]]; then
  printf 'FAIL opening-v027: opening pointer to v0.27.0 matched-thread reference record missing\n' >&2
  fail=1
  group_fail=1
fi
v027_guard_stale_reference_prose() {
  grep -qF -e 'will be added after the reference run' -e 'no v0.27.0 reference rows are claimed' -e 'the focused client performance harness baseline is prepared but not yet recorded' "$1"
}
printf '%s\n' 'the v0.27.0 matched-thread reference record is recorded under **Recorded v0.27.0 matched-thread reference instance (LeanIn v0.34.0)**.' >"$v027_tmp/clean-reference.md"
printf '%s\n' 'the v0.27.0 matched-thread reference record will be added after the reference run' >"$v027_tmp/dirty-reference.md"
v027_stale_control_fail=0
if ! v027_guard_stale_reference_prose "$v027_tmp/dirty-reference.md" || v027_guard_stale_reference_prose "$v027_tmp/clean-reference.md"; then
  printf 'FAIL self-control-v027: stale-reference-prose detector unexpected result\n' >&2
  fail=1
  v027_stale_control_fail=1
fi
if v027_guard_stale_reference_prose "$doc"; then
  printf 'FAIL stale-reference-v027: stale pending reference prose remains in current document\n' >&2
  fail=1
  group_fail=1
fi
if [ "$v027_stale_control_fail" -eq 0 ] && [ "$group_fail" -eq 0 ]; then
  printf 'PASS self-control-v027: stale-reference-prose detector rejects dirty and accepts clean; current document clean\n'
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS opening-v027: opening points to new recorded sections and the recorded reference section\n'
fi

v027_tmp_guards="$v027_tmp/guards.md"
{
  for v027_h in "$v027_h2a" "$v027_h1q" "$v027_proxy" "$v027_ws" "$v027_client" "$v027_scope"; do
    v027_section "$v027_h" "$doc"
  done
  awk '/^## Construction$/{exit} {print}' "$doc"
} >"$v027_tmp_guards"
group_fail=0
if v027_guard_blanket_lockfree "$v027_tmp_guards"; then
  printf 'FAIL guards-v027: blanket strict-lock-free claim in new current prose\n' >&2
  fail=1
  group_fail=1
fi
if v027_guard_library_proxy "$v027_tmp_guards"; then
  printf 'FAIL guards-v027: positive library proxy route/policy/config claim in new current prose\n' >&2
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS guards-v027: new current prose contains no blanket strict-lock-free or positive library-proxy claim\n'
fi
rm -rf -- "$v027_tmp"

# --- Recorded v0.27.0 matched-thread reference instance section ---
v027_ref='## Recorded v0.27.0 matched-thread reference instance (LeanIn v0.34.0)'
v027_ref_tmp="$(mktemp -d)"
v027_ref_ok=1
v027_ref_count="$(grep -cxF -- "$v027_ref" "$doc" || true)"
if [ "${v027_ref_count:-0}" -ne 1 ]; then
  printf 'FAIL headings-v027-ref: reference section heading appears %s times, expected exactly 1\n' "${v027_ref_count:-0}" >&2
  fail=1
  v027_ref_ok=0
fi
v027_ref_line="$(v027_lineno "$v027_ref")"
if [ -z "$v027_ref_line" ] || [ "$v027_ref_line" -le "$v027_scope_line" ] || [ "$v027_ref_line" -ge "$v027_hist_line" ]; then
  printf 'FAIL headings-v027-ref: reference section not ordered after Scope rulings and before Historical benchmark naming\n' >&2
  fail=1
  v027_ref_ok=0
fi
v027_ref_section_flat="$(v027_section_flat "$v027_ref" "$doc")"
v027_ref_needles() {
  cat <<'V027_REF_FACTS'
code-state@@@collector commit `834f2e3`
leanin-pin@@@LeanIn `v0.34.0` at commit `49e73fd50da0d53ab2f9dbf07b659b24ef84397d`
sctls-pin@@@`sc_tls` `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2`
docs-commits@@@documentation-only commits `b541ddd`, `44c5d6a`, `f86739c`, `8d162f4`, `7164a64`, `c997329`, `58f3505`, and all subsequent documentation-only commits through the final documentation commit do not change code or bench binaries
deleted-instance@@@The leased instance `v027-final-reference-v034-01a275e6` was deleted after the results were returned
raw-external@@@raw outputs stay external and untracked
host@@@leased spot `c4-highcpu-8` with 8 vCPU / 16 GB cloud shape (`ram_total_mb=15992`) in `europe-west9-a`
kernel@@@NixOS Linux `6.18.64` x86_64
nproc@@@`nproc=8`
cpu@@@INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.30GHz
kvm@@@under KVM
load-start@@@0.77/1.00/0.57
load-main@@@2.73/2.63/2.25
load-resume@@@1.87/1.86/2.02
threads-env@@@`LEAN_NUM_THREADS` and `OMP_NUM_THREADS` were unset
offline@@@`CARGO_NET_OFFLINE=true`
tool-valgrind@@@valgrind `3.27.1`
tool-node@@@Node `v24.21.0`
tool-hyper@@@hyper `1.13.1`
tool-tokio@@@tokio `1.54.2`
tool-nix@@@Nix `2.34.9`
serving-command@@@bench/scripts/run-serving-matrix.sh --profile matched --rounds 3 --nrequests 10000
shared-command@@@bench/scripts/run-shared-scaling.sh --rounds 3 --warmup-seconds 2 --measure-seconds 10
h1-cg-command@@@bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered --requests 200
h1-compat-cg-command@@@bench/scripts/run-h1-callgrind.sh --arm h1-compat --requests 200
h2-cg-command@@@bench/scripts/run-h2-callgrind.sh --arm h2-carrier-group-pinned-streaming-inline --workers 1 --requests 200
h2-dispatch-cg-command@@@bench/scripts/run-h2-callgrind.sh --arm h2-carrier-group-pinned-streaming-dispatch-inline --workers 1 --requests 200
h2-stage-command@@@bench/scripts/run-stage-decomposition.sh --mode h2-carrier-group-pinned-streaming-inline --workers 1 --passes 2 --requests 800
h1-old-command@@@bench/scripts/run-h1-old-shape.sh --out
client-scaling-command@@@bench/scripts/run-client-scaling.sh --matrix matched --workloads bodyless --rounds 3 --warmup-seconds 2 --measure-seconds 5
client-perf-command@@@bench/scripts/run-client-perf.sh --rounds 3 --warmup-seconds 2 --measure-seconds 5 --workloads
proxy-command@@@bench/scripts/run-proxy-streaming.sh --out
ws-client-command@@@bench/scripts/run-websocket-client-bench.sh --out
ws-command@@@bench/scripts/run-websocket-bench.sh --rounds 3 --messages 500 --upgrades 100 --warmup 20 --connections 4 --in-flight 4 --workers 4
split@@@The main series was split across a master invocation and two continuation invocations
status-exit@@@all exited 0
partial-bodyless@@@`client-perf-bodyless` produced 67 row files and `client-perf-small` produced 19 row files, each only a round-1 partial
partial-small@@@`client-perf-small` produced 19 row files
anchor-error@@@anchor-hyper client failure: h2 request: http2 error
anchor-independent@@@independent of our client
handshake-files@@@`handshake` produced 114 row files
backpressure-files@@@`backpressure` produced 57 row files
matched-rule@@@Matched-thread rows are the only accepted Node and hyper comparison
diag-rule@@@any unmatched-thread row, including the `node-h1` old-shape rows below, is diagnostic-only
matrix-78@@@The 78 measured runs (26 arms × 3 rounds)
attestation@@@carry `matrix-server` `serve-server` attestation
lean-4-connections@@@Lean arms use 4 client connections per arm
carrier-zero@@@`queue_depth=0` and `pinned_depth=0`
park-unpark@@@park counts 6, 2, and 3 with equal unpark counts
shared-construction@@@three rounds in alternating order, 2 s warmup, 10 s measure, 4 clients, HTTP/2 rows at `m=8`
callgrind-unit@@@Ir/request = Ir total / 200
callgrind-alloc-unit@@@alloc Ir/request = alloc Ir / 200
callgrind-categories@@@http 32.7%, runtime 37.7%, alloc 13.2%, system 5.2%, other 11.2%
callgrind-no-claims@@@no strict sequential-lock-free, zero-allocation, or speedup claim is made
callgrind-deterministic@@@Callgrind symbol counts are deterministic only under the fixed workload
residual-319@@@Residual `#319` and the deferred `#298`/`#302`/`#316` mailbox work remain
h1-single-pthread@@@`h1-single-pinned-buffered` | `pthread_mutex_lock` | 14.260
h1-single-watch-absent@@@no symbol calls in window
h1-compat-pthread@@@`h1-compat` | `pthread_mutex_lock` | 39.300
h1-compat-watch@@@`Leaf_watchCancel_spec` atomically spec | 0.475
h1-compat-watch-lams@@@`Leaf_watchCancel`, lam0, lam0_boxed, lam1, lam1_boxed symbols | 0.160 / 0.160 / 0.160 / 0.160 / 0.160
h2-inline-ownerstop@@@`h2-carrier-group-pinned-streaming-inline` | `OwnerStop_firesOnRegisteredLane` | 1.000
h2-dispatch-ownerstop@@@`h2-carrier-group-pinned-streaming-dispatch-inline` | `OwnerStop_firesOnRegisteredLane` | 1.000
h2-inline-pthread@@@`h2-carrier-group-pinned-streaming-inline` | `pthread_mutex_lock` / `uv_mutex_lock` | 3.030 / 3.030
h2-dispatch-direct@@@`h2-carrier-group-pinned-streaming-dispatch-inline` | `direct_gate_enter` | 3.000
stage-provenance@@@route-counter provenance for the route stage timestamps and crossing counts
stage-route-level@@@These are route-level counters, not runtime lock counts
stage-crossings@@@Both passes report crossing rows `spawns=0`, `channel=0`, and `outcome-awaits=0`
stage-client@@@client p50/p99 is 32.000us/43.000us in pass 1 and 32.000us/40.000us in pass 2
oldshape-meta-arms@@@oldshape-meta arms=h1-single-pinned-buffered,h1-compat,node-h1
oldshape-meta-nproc@@@oldshape-meta nproc=8
oldshape-meta-cpu@@@oldshape-meta cpu_model=INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.30GHz
oldshape-meta-caveat@@@values are recorded, never asserted
oldshape-27@@@The 27 old-shape rows as printed
oldshape-unit@@@req_s` is requests per second computed as `requests * 1000 / elapsed_ms`
oldshape-node-diag@@@The `node-h1` single-process rows here are unmatched-thread diagnostic-only rows
client-scaling-construction@@@concurrency=8`, `connections=workers`, `m=1` for HTTP/1.1 and `m=8` for HTTP/2
client-scaling-ceiling@@@ceiling-reference` loadgen rows (labelled ceiling references, not serving comparisons)
client-scaling-failed@@@all 28 rows completed with `failed=0` and `busy=0`
client-scaling-node-diag@@@unmatched construction rows are diagnostic-only
client-perf-coverage@@@`client-perf-handshake` has 114 row files with full 3-round coverage, `client-perf-backpressure` has 57 row files with full 3-round coverage
client-perf-partial@@@`bodyless` and `small` are not full 3-round results
client-perf-anchor@@@`bodyless` failed at `hyper-h2-single` round 1 and `small` failed at `hyper-h2-multi` round 1
proxy-fixture@@@Test-only fixture `proxy-streaming-fixture`: 8 streams per cell, 4 tokens per stream, concurrency 4
proxy-summary@@@scenarios=4 ok=4 fail=0
proxy-no-library@@@no library proxy route, policy, or configuration is shipped
proxy-235@@@Issue `#235` remains deferred
proxy-h2-unsupported@@@H2 downstream request-body streaming/duplex is unsupported over the public primitives
ws-client-summary@@@scenarios=6 ok=6 fail=0
ws-meta@@@timestamp=2026-12-23T19:16:05Z
ws-rounds@@@rounds 3, messages 500, upgrades 100, warmup 20, connections 4, in-flight 4, workers 4
ws-ceiling-ref@@@ceiling rows are reference-only raw TCP echo controls, not server route rows
ws-32@@@The 32-arm table has 5 ceiling, 10 concurrent, 10 echo, 5 socket, and 2 upgrade rows
final-root@@@Root standard gate (`lake build`, every `tests/*/Check.lean`, `tests/suite` build and `http-suite`): 2238 `PASS` / 0 `FAIL` / 0 `GAP`, exit 0.
final-earlier@@@documentation-only commit `f86739c` on the identical collector code state `834f2e3`
final-suite@@@1685 `PASS` / 0 `FAIL` / 0 `GAP`, exit 0
final-package@@@9919 `PASS` / 0 `FAIL` / 0 `GAP`, exit 0
final-c9b@@@the known pre-existing `C9b` `ECONNRESET` flake was observed once
final-c9b-retry@@@the immediate retry passed
final-h1-shape@@@49 `PASS` / 0 `FAIL` / 0 `GAP`, `H1_SHAPE_RC=0`
final-cv@@@FAIL CV3: CV3 h2 await streamId? mismatch
final-cv-rerun@@@an immediate rerun of the client verification contract printed `PASS CV3`
final-downstream@@@the full downstream run printed 5345 `PASS` / 0 `FAIL` / 1 `GAP`, exit 0
final-pumptrace@@@the two `http-pumptrace-contract` rows
final-pumptrace-base@@@pre-existing and reproduced identically on the clean base `b9b5c17`
final-pumptrace-omitted@@@`http-pumptrace-contract` was omitted
final-pumptrace-ref@@@no reference-run status is claimed for it
final-docs@@@`performance-doc-shape.sh` 453 `PASS` / 0 `FAIL`, `agents-inventory.sh` 187 `PASS` / 0 `FAIL`, and `route-matrix-shape.sh` 34 `PASS` / 0 `FAIL`, all exit 0, and scoped `treefmt --ci` reported 0 changed files
limits-host@@@values are from one shared leased reference instance with host-load variance recorded above and target noise
limits-route-counters@@@H2 stage rows are route-level counters, not runtime lock counts
limits-open@@@`#319`, the deferred mailbox work (`#298`/`#302`/`#316`), and `#235` remain open
limits-deleted@@@the leased instance was deleted after results
limits-external@@@raw outputs stay external and untracked
limits-no-threshold@@@no thresholds are asserted
limits-preserved@@@every historical row, heading, command, meta block, and annotation remains preserved
limits-cadence@@@Re-measure this section whenever the tested serving, client, H1, H2, proxy, WebSocket, bench driver, LeanIn pin, or host surface changes
V027_REF_FACTS
}
v027_ref_facts_fail=0
while IFS= read -r line; do
  [ -z "$line" ] && continue
  label="${line%%@@@*}"
  needle="${line#*@@@}"
  if [[ $v027_ref_section_flat != *"$needle"* ]]; then
    printf 'FAIL facts-v027-ref: missing %s (%s)\n' "$label" "$needle" >&2
    fail=1
    v027_ref_ok=0
    v027_ref_facts_fail=1
  fi
done <<<"$(v027_ref_needles)"
if [ "$v027_ref_facts_fail" -eq 0 ]; then
  printf 'PASS facts-v027-ref: reference code state, host, commands, matched rule, matrix, callgrind, stage, H1, client, proxy, WebSocket, verification, and limits facts present\n'
fi
v027_ref_table_rows() {
  awk -v hdr="$1" '$0 == hdr {on=1; next} on && /^\|/ {rows++; next} on {exit} END {print rows+0}' "$doc"
}
v027_ref_table_check() {
  local label="$1" hdr="$2" expected_rows="$3" got
  got="$(v027_ref_table_rows "$hdr")"
  if [ "$got" -ne "$expected_rows" ]; then
    printf 'FAIL tables-v027-ref: %s table has %s rows including separator, expected %s\n' "$label" "$got" "$expected_rows" >&2
    fail=1
    v027_ref_ok=0
  elif ! grep -qxF -- "$hdr" "$doc"; then
    printf 'FAIL tables-v027-ref: %s header missing or altered\n' "$label" >&2
    fail=1
    v027_ref_ok=0
  fi
}
v027_ref_table_check serving '| Arm | workers/runtime | req/s median (min-max) | p50 | p99 | max | Lean connection distribution per round (loops descending) |' 27
v027_ref_table_check shared '| Arm | workers | req/s median (min-max) | p50 | p99 | server_connections |' 18
v027_ref_table_check callgrind '| Arm | Ir total | Ir/req | alloc calls | alloc Ir | alloc Ir/req | Category shares | Ir/req unit and construction | alloc Ir/req unit and construction |' 5
v027_ref_table_check oldshape '| arm | workload | connections | requests | elapsed_ms | req_s | errors | req_s unit and construction |' 28
v027_ref_table_check client-scaling '| Arm | client | protocol | workload | m | match_class | req/s median (min-max) | p50 | p99 | connections |' 29
v027_ref_table_check client-perf '| Arm | proto | workload | handshake | max_connections | connections | m | conc | req/s median (min-max) | p50 | p99 | completed | failed | busy | rows |' 144
v027_ref_table_check proxy '| cell | downstream | upstream | token p50 | token p99 | ttfb | streams_per_sec | concurrent_streams | rss_kb | client_cpu_s | server_cpu_s |' 5
v027_ref_table_check websocket '| kind | arm | size | msgs_s median (min-max) | p50 median | p99 median | rounds |' 33
if [ "$v027_ref_ok" -eq 1 ]; then
  printf 'PASS tables-v027-ref: serving 26, shared 17, callgrind 4, old-shape 27, client-scaling 28, client-perf 143 rows, proxy 4, WebSocket 32 rows present with headers\n'
fi
rm -rf -- "$v027_ref_tmp"

# --- Recorded v0.27.0 default-profile and streaming-scaling supplement section ---
v027_supp='## Recorded v0.27.0 default-profile and streaming-scaling supplement (LeanIn v0.34.0)'
v027_supp_ok=1
v027_supp_count="$(grep -cxF -- "$v027_supp" "$doc" || true)"
if [ "${v027_supp_count:-0}" -ne 1 ]; then
  printf 'FAIL headings-v027-supp: supplement section heading appears %s times, expected exactly 1\n' "${v027_supp_count:-0}" >&2
  fail=1
  v027_supp_ok=0
fi
v027_supp_line="$(v027_lineno "$v027_supp")"
if [ -z "$v027_supp_line" ] || [ "$v027_supp_line" -le "$v027_ref_line" ] || [ "$v027_supp_line" -ge "$v027_hist_line" ]; then
  printf 'FAIL headings-v027-supp: supplement section not ordered after the matched reference section and before Historical benchmark naming\n' >&2
  fail=1
  v027_supp_ok=0
fi
v027_supp_section_flat="$(v027_section_flat "$v027_supp" "$doc")"
v027_supp_needles() {
  cat <<'V027_SUPP_FACTS'
code-state@@@same code state `834f2e3`
leanin-pin@@@LeanIn `v0.34.0` at commit `49e73fd50da0d53ab2f9dbf07b659b24ef84397d`
sctls-pin@@@`sc_tls` `v0.8.0` at commit `766d720d0cc55416b634772b192f807265c2e6c2`
host@@@two leased spot `c4-highcpu-8` instances (8 vCPU / 16 GB cloud shape, `ram_total_mb=15992`, `europe-west9-a`, NixOS Linux `6.18.64` x86_64, `nproc=8`, CPU `INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.30GHz`, under KVM)
threads-env@@@`LEAN_NUM_THREADS` and `OMP_NUM_THREADS` unset and `CARGO_NET_OFFLINE=true`
deleted-workers@@@`v027-v034-default-ref-01a275e6` and `v027-streaming-ref-01a275e6` were deleted
raw-external@@@raw outputs stay external and untracked
diag-rule@@@default-profile diagnostic rows and are not a matched-worker comparison
default-meta@@@`matrix-meta timestamp=2026-12-23T22:06:36Z`, `profile=default`, 20 arms, 3 rounds, 10000 requests, 4 clients, 1000-request warmup on `h1-carrier-group-pinned-streaming`
default-command@@@bench/scripts/run-serving-matrix.sh --profile default --rounds 3 --nrequests 10000
h1-default@@@`h1-carrier-group-pinned-streaming` | 1/leanin | 62,529.31 (59,487.34-64,018.44) | 52us | 122us | 434us
h2-m1@@@`h2-carrier-group-pinned-streaming-inline-m1` | 1/leanin | 43,395.43 (40,485.17-44,156.74) | 68us | 150us | 777us
h2-inline@@@`h2-carrier-group-pinned-streaming-inline` | 1/leanin | 63,710.09 (60,965.94-63,765.34) | 479us | 589us | 1.92ms
no-h2-buffered@@@H2 has no buffered-handler route; its response path is the streaming handler with the attested eager response fast path and bounded internal pending-response and inline-prefetch buffers.
scaling-meta@@@`matrix-meta timestamp=2026-12-23T22:20:17Z`, `profile=default`, eight `-wN` arms, 3 rounds, 10000 requests, 4 clients, 1000-request warmup on `h1-carrier-group-pinned-streaming`
h1-w4@@@`h1-carrier-group-pinned-streaming-w4` | 4 | 117,962.09 (97,743.11-123,386.72) | 31us | 48us | 371us
h1-w8@@@`h1-carrier-group-pinned-streaming-w8` | 8 | 106,229.29 (101,441.48-129,612.59) | 29us | 66us | 270us
h2-w8@@@`h2-carrier-group-pinned-streaming-inline-w8` | 8 | 120,412.29 (111,482.72-133,091.99) | 159us | 391us | 786us
consistency@@@62,529 req/s in the default-profile run and 63,664 req/s in the focused scaling run
in-flight-h2@@@32 in-flight requests across four connections
in-flight-h1@@@4 in-flight requests across four connections
no-threshold@@@no thresholds are asserted
cadence@@@re-measure when the H1 or H2 streaming routes, `bench-serving`, the LeanIn pin, or the host surface changes
V027_SUPP_FACTS
}
v027_supp_facts_fail=0
while IFS= read -r line; do
  [ -z "$line" ] && continue
  label="${line%%@@@*}"
  needle="${line#*@@@}"
  if [[ $v027_supp_section_flat != *"$needle"* ]]; then
    printf 'FAIL facts-v027-supp: missing %s (%s)\n' "$label" "$needle" >&2
    fail=1
    v027_supp_ok=0
    v027_supp_facts_fail=1
  fi
done <<<"$(v027_supp_needles)"
if [ "$v027_supp_facts_fail" -eq 0 ]; then
  printf 'PASS facts-v027-supp: supplement code state, hosts, commands, tables, streaming comparison, and limits facts present\n'
fi
v027_supp_table_check() {
  local label="$1" hdr="$2" expected_rows="$3" got
  got="$(v027_ref_table_rows "$hdr")"
  if [ "$got" -ne "$expected_rows" ]; then
    printf 'FAIL tables-v027-supp: %s table has %s rows including separator, expected %s\n' "$label" "$got" "$expected_rows" >&2
    fail=1
    v027_supp_ok=0
  elif ! grep -qxF -- "$hdr" "$doc"; then
    printf 'FAIL tables-v027-supp: %s header missing or altered\n' "$label" >&2
    fail=1
    v027_supp_ok=0
  fi
}
v027_supp_table_check default '| Arm | workers/runtime | req/s median (min-max) | p50 | p99 | max |' 21
v027_supp_table_check scaling '| Protocol | Arm | workers | req/s median (min-max) | p50 | p99 | max |' 9
if [ "$v027_supp_ok" -eq 1 ]; then
  printf 'PASS tables-v027-supp: default-profile 20 rows and focused streaming-scaling 8 rows present with headers\n'
fi

# --- Recorded non-retaining H1 client streaming benchmark section ---
nr_h='## Recorded non-retaining H1 client streaming benchmark (LeanIn v0.34.0)'
nr_table_header='| mode | route | MiB/stream | streams | body_bytes | chunks | completed | failed | wall_s (s) | mib_per_s | mib_per_s unit and construction | client_cpu_s (s) | cpu_s_per_mib | cpu_s_per_mib unit and construction | rss_before_kib | rss_after_kib | rss_peak_kib | rss (KiB) unit and construction |'
nr_section() {
  awk -v h="$nr_h" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
nr_section_flat() {
  nr_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
nr_line_of() {
  awk -v h="$1" '$0 == h {print NR; exit}' "$2"
}
nr_required_facts() {
  cat <<'NR_FACTS'
construction-standalone@@@`standalone` (one worker, one `Standalone`, one stream on one HTTP/1.1 connection)
construction-client-n2@@@`client-n2` (a two-worker `Client` with `maxConnections := 1`, one stream pinned on each worker driven concurrently
construction-originpool@@@`originpool` (one worker, one `OriginPool` shared by two `Client`s with `maxConnections := 1`, two streams run sequentially on the shared entry over one connection)
sizes@@@Sizes were 1, 4 and 16 MiB of response body per stream served by the loopback peer in 32768-byte chunks
warmup@@@`warmup=1` discard pass and one measured round
modes@@@`retain` (`options := {}`, the default retaining `.streaming` path) and `no-retain` (`options := { retainBody := false }`)
host@@@host `guanyin`
kernel@@@Linux `6.18.68` x86_64, `nproc=32`, CPU `AMD Ryzen 9 7950X3D 16-Core Processor`, Lean `4.35.0`
lean-commit@@@Lean `4.35.0` at commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`
leanin-pin@@@LeanIn pin `v0.34.0` at commit `49e73fd50da0d53ab2f9dbf07b659b24ef84397d`, pinning `none`
load@@@`/proc/loadavg` first field `9.27` before and `10.15` after
git-head@@@at git head `05a07bc1fcbfb9d7a7f31d989f3ecfc7f0480230`
timestamp@@@2026-12-24T04:21:52Z
command@@@nix develop "path:$PWD" -c bash bench/scripts/run-client-large-body.sh --sizes 1,4,16 --rounds 1 --warmup 1 --out <external raw output directory>/n237-clarge-final
script-provenance@@@script `bench/scripts/run-client-large-body.sh` sha256 `c0cace933d1d33f3916ffc917149613f921dcf63043f8eff9a3120c4bd7556b4`
driver-provenance@@@driver template `bench/scripts/client-large-body-driver.lean` sha256 `fdd57f2554efa09805c4ae51f17a5e70a074ea3936e58ec2c4014a07183f61c7`
peer-provenance@@@loopback peer `bench/scripts/large-body-peer.c` sha256 `49f594cf7b6263f96e7b9f123d05608b3670847041972afecd4f9851a662d32d`
raw-external@@@raw `clarge-meta` and `clarge` rows stay external and untracked
no-measured-assertion@@@checks this section's structure, commands and provenance only and asserts no measured values
throughput@@@Throughput: at 16 MiB per stream the non-retaining rows recorded higher throughput
rss-observation@@@RSS: the retaining peak resident delta
cpu-observation@@@CPU and copy behavior: process client CPU time at 16 MiB per stream
no-allocation-counter@@@no public allocation or copy counter
limits@@@process-level RSS (`VmRSS`/`VmHWM`) and CPU (`/proc/self/stat` ticks), no allocation or copy
non-canonical@@@not canonical reference-instance figures
cadence@@@Re-measure this section when the client streaming path, LeanIn pin or benchmark driver/peer changes.
NR_FACTS
}
nr_check_heading() {
  local path="$1" count line supp_line hist_line
  count="$(grep -cxF -- "$nr_h" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-nr: benchmark section heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    return 1
  fi
  line="$(nr_line_of "$nr_h" "$path")"
  supp_line="$(nr_line_of "$v027_supp" "$path")"
  hist_line="$(nr_line_of "$v027_hist" "$path")"
  if [ -z "$line" ] || [ -z "$supp_line" ] || [ -z "$hist_line" ] ||
    [ "$line" -le "$supp_line" ] || [ "$line" -ge "$hist_line" ]; then
    printf 'FAIL headings-nr: benchmark section not ordered after the default-profile supplement and before Historical benchmark naming\n' >&2
    return 1
  fi
  return 0
}
nr_check_opening() {
  local path="$1" flat
  flat="$(awk '/^## Construction$/{exit} {print}' "$path" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  if [[ $flat != *'**Recorded non-retaining H1 client streaming benchmark (LeanIn v0.34.0)**'* ]]; then
    printf 'FAIL opening-nr: opening pointer to non-retaining benchmark section missing\n' >&2
    return 1
  fi
  return 0
}
nr_check_facts() {
  local path="$1" flat line needle label bad=0
  flat="$(nr_section_flat "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-nr: benchmark section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if [[ $flat != *"$needle"* ]]; then
      printf 'FAIL facts-nr: missing %s (%s)\n' "$label" "$needle" >&2
      bad=1
    fi
  done <<<"$(nr_required_facts)"
  return "$bad"
}
nr_check_table() {
  local path="$1" counts data missing
  if ! grep -qxF -- "$nr_table_header" "$path"; then
    printf 'FAIL tables-nr: raw table header missing or altered\n' >&2
    return 1
  fi
  counts="$(awk -v hdr="$nr_table_header" '
    $0 == hdr {on=1; next}
    on && /^\|/ {
      if ($0 ~ /^\|[[:space:]]*:?-+:?([[:space:]]*\|[[:space:]]*:?-+:?)+[[:space:]]*\|$/) next
      data++
      if ($0 !~ /MiB\/s; body_bytes \/ \(1048576 \* wall_s\)/ ||
          $0 !~ /CPU-s\/MiB; client_cpu_s \/ \(body_bytes \/ 1048576\)/ ||
          $0 !~ /KiB; VmRSS before, after and VmHWM peak from \/proc\/self\/status/) missing++
      next
    }
    on {exit}
    END {print data+0 " " missing+0}' "$path")"
  data="${counts%% *}"
  missing="${counts#* }"
  if [ "$data" -ne 18 ]; then
    printf 'FAIL tables-nr: raw table has %s data rows, expected 18\n' "$data" >&2
    return 1
  fi
  if [ "$missing" -ne 0 ]; then
    printf 'FAIL tables-nr: %s data rows lack a row-local unit/construction cell\n' "$missing" >&2
    return 1
  fi
  return 0
}
nr_guard_process_vocab() {
  nr_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
nr_guard_local_path() {
  nr_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/' -e '/tmp/'
}
nr_guard_escape() {
  nr_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
nr_check_guards() {
  local path="$1" bad=0
  if [ -z "$(nr_section "$path")" ]; then
    printf 'FAIL guards-nr: benchmark section missing or empty\n' >&2
    return 1
  fi
  if nr_guard_process_vocab "$path"; then
    printf 'FAIL guards-nr: process or plan vocabulary in benchmark section\n' >&2
    bad=1
  fi
  if nr_guard_local_path "$path"; then
    printf 'FAIL guards-nr: machine-local, scratch, or /tmp path in benchmark section\n' >&2
    bad=1
  fi
  if nr_guard_escape "$path"; then
    printf 'FAIL guards-nr: escape artifact in benchmark section\n' >&2
    bad=1
  fi
  return "$bad"
}
nr_tmp="$(mktemp -d)"
nr_control_fail=0
nr_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = dirty-fail ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then ok=0; fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then ok=0; fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-nr: %s detector result unexpected\n' "$name" >&2
    nr_control_fail=1
    return 0
  fi
  printf 'PASS self-control-nr: %s\n' "$name"
}
nr_clean="$nr_tmp/clean.md"
cp -- "$doc" "$nr_clean"
if grep -qF -- "$nr_h" "$nr_clean"; then
  nr_control_check clean-heading nr_check_heading "$nr_clean" "$nr_clean" clean-pass
  nr_control_check clean-opening nr_check_opening "$nr_clean" "$nr_clean" clean-pass
  nr_control_check clean-facts nr_check_facts "$nr_clean" "$nr_clean" clean-pass
  nr_control_check clean-table nr_check_table "$nr_clean" "$nr_clean" clean-pass
  nr_control_check clean-guards nr_check_guards "$nr_clean" "$nr_clean" clean-pass
  awk -v h="$nr_h" '$0 == h {next} {print}' "$nr_clean" >"$nr_tmp/dirty-missing-heading.md"
  nr_control_check missing-heading nr_check_heading "$nr_tmp/dirty-missing-heading.md" "$nr_clean" dirty-fail
  nv_remove_literal '**Recorded non-retaining H1 client streaming benchmark (LeanIn v0.34.0)**' "$nr_clean" "$nr_tmp/dirty-opening.md"
  nr_control_check missing-opening nr_check_opening "$nr_tmp/dirty-opening.md" "$nr_clean" dirty-fail
  nv_remove_literal '05a07bc1fcbfb9d7a7f31d989f3ecfc7f0480230' "$nr_clean" "$nr_tmp/dirty-fact.md"
  nr_control_check missing-fact nr_check_facts "$nr_tmp/dirty-fact.md" "$nr_clean" dirty-fail
  awk -v hdr="$nr_table_header" '
    $0 == hdr { print; if ((getline sep) > 0) print sep; if ((getline row) > 0) next; next }
    { print }
  ' "$nr_clean" >"$nr_tmp/dirty-table-row.md"
  nr_control_check missing-table-row nr_check_table "$nr_tmp/dirty-table-row.md" "$nr_clean" dirty-fail
  nv_remove_literal 'MiB/s; body_bytes' "$nr_clean" "$nr_tmp/dirty-table-construction.md"
  nr_control_check missing-row-construction nr_check_table "$nr_tmp/dirty-table-construction.md" "$nr_clean" dirty-fail
  awk -v h="$nr_h" '$0 == h {print; print "synthetic planner note"; next} {print}' "$nr_clean" >"$nr_tmp/dirty-vocab.md"
  nr_control_check section-vocab nr_check_guards "$nr_tmp/dirty-vocab.md" "$nr_clean" dirty-fail
  awk -v h="$nr_h" '$0 == h {print; print "synthetic /tmp/example"; next} {print}' "$nr_clean" >"$nr_tmp/dirty-path.md"
  nr_control_check section-local-path nr_check_guards "$nr_tmp/dirty-path.md" "$nr_clean" dirty-fail
  awk -v h="$nr_h" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$nr_clean" >"$nr_tmp/dirty-escape.md"
  nr_control_check section-escape nr_check_guards "$nr_tmp/dirty-escape.md" "$nr_clean" dirty-fail
fi
if [ "$nr_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-nr: benchmark section detector controls failed\n' >&2
  fail=1
fi
rm -rf -- "$nr_tmp"

group_fail=0
if ! nr_check_heading "$doc"; then
  fail=1
  group_fail=1
fi
if ! nr_check_opening "$doc"; then
  fail=1
  group_fail=1
fi
if ! nr_check_facts "$doc"; then
  fail=1
  group_fail=1
fi
if ! nr_check_table "$doc"; then
  fail=1
  group_fail=1
fi
if ! nr_check_guards "$doc"; then
  fail=1
  group_fail=1
fi
if [ "$group_fail" -eq 0 ]; then
  printf 'PASS section-nr: non-retaining benchmark heading, opening pointer, construction/host/command/provenance/limits/cadence facts, 18-row table with row-local unit/construction cells, and section guards present\n'
fi

# --- Recorded HTTPS/TLS client H2 vs H1 benchmark section ---
tc_h='## Recorded HTTPS/TLS client H2 vs H1 benchmark (LeanIn v0.34.0)'
tc_table_header='| arm | route | protocol | workload | concurrency | workers | connections | requests | completed | failed | wall_s (s) | req_per_s | req/s unit and construction | p50_us (us) | p99_us (us) | latency unit and construction | client_cpu_s (s) | execution |'
tc_section() {
  awk -v h="$tc_h" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
tc_section_flat() {
  tc_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
tc_line_of() {
  awk -v h="$1" '$0 == h {print NR; exit}' "$2"
}
tc_required_facts() {
  cat <<'TC_FACTS'
intro@@@This section records a workstation loopback run comparing HTTPS over TLS with explicit `.http2`
h2-arms@@@`h2-tls-c1` and `h2-tls-c8` use protocol `.http2` at concurrency 1 and 8 over one reused TLS connection
h1-arms@@@`h1-tls-c1` and `h1-tls-c8` use protocol `.http1` with `maxConnections := concurrency` at concurrency 1 and 8
certs@@@The loopback CA and `DNS:localhost` leaf certificate were generated at run time with `openssl` in a temporary directory outside the repository
peer@@@The peer `bench/scripts/tls-client-peer.c` selects ALPN `h2`
host@@@host `guanyin`
kernel@@@Linux `6.18.68` x86_64, `nproc=32`, CPU `AMD Ryzen 9 7950X3D 16-Core Processor`, Lean `4.35.0`
lean-commit@@@Lean `4.35.0` at commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`
pins@@@LeanIn pin `v0.34.0`, sc_tls pin `v0.8.0`
load@@@`/proc/loadavg` first field `11.12` before and `10.81` after
git-head@@@at git head `855f7f2806ccbb78a5ccfad50ab5dc7c49c1106d`
timestamp@@@2026-12-24T07:06:58Z
warmup@@@`warmup=1` discard pass and one measured round (`--requests 1000 --rounds 1 --warmup 1`)
completed@@@Every row completed with `failed=0` and `execution=interpreted`
command@@@nix develop "path:$PWD" -c bash bench/scripts/run-tls-client-bench.sh --requests 1000 --rounds 1 --warmup 1 --out <external raw output directory>/tls-client-bench-final
script-provenance@@@script `bench/scripts/run-tls-client-bench.sh` sha256 `446069eadef067ec2e314e913318f7e91c40a342698294506f8889717803a005`
driver-provenance@@@driver template `bench/scripts/tls-client-driver.lean` sha256 `7086696222e436a9ca7d5471f208d47e65697c8a9051e17e542e126d5cab2f48`
peer-provenance@@@loopback peer `bench/scripts/tls-client-peer.c` sha256 `734f13a8a2852f54c1d6f44269340a4961dcc4f7c907a9b463625abe70e8af83`
provenance-scope@@@The cited git head names the implementation source state the rows exercise; the harness script, driver template and loopback peer are the bytes under `bench/scripts` identified by the sha256 values above
raw-external@@@raw `tlsmeta` and `tlsbench` rows stay external and untracked
no-measured-assertion@@@checks this section's structure, commands and provenance only and asserts no measured values
observed-throughput@@@Throughput and connections:
observed-limits@@@Limits and cadence:
no-threshold@@@no thresholds asserted
not-reference@@@not a reference-instance baseline
explicit-http2@@@explicit `.http2` over HTTPS offers ALPN `["h2"]` with no silent HTTP/1.1 fallback (an absent selection is refused as `unsupportedAlpn "none"`)
negotiate-adaptive@@@HTTPS `.negotiate` performs one verified TLS handshake offering ALPN `["h2", "http/1.1"]` and selects one HTTP/2 connection actor for `h2` or the bounded HTTP/1.1 TLS pool seeded with that connection for `http/1.1` or no ALPN (later pool connections offer ALPN `["http/1.1"]` only)
negotiate-cache@@@caching the choice per `(worker, origin, PoolKey)` with single-flight first negotiation, no probe or second handshake, no post-selection protocol fallback (an H2 replacement offers ALPN `["h2"]` only) and a failed first negotiation not cached
explicit-http1@@@explicit `.http1` keeps the bounded HTTP/1.1 TLS pool with ALPN `["http/1.1"]`
no-fallback@@@offers ALPN `["h2"]` with no silent HTTP/1.1 fallback
one-shot@@@the one-shot `TransportLeanin.openStream`/`openExchange` route stays HTTP/1.1 TLS only
h2-cleartext@@@`H2.Pool` and `H2.Outbound` stay unchanged and cleartext
std-override@@@`TransportStd` and `WebSocketStd` carry the same `tlsServerName` override with `.tls .setup` validation before any resolver lookup or socket (WebSocketStd phase `.setup` with cause `.transport (.tls .setup)`) and Upgrade `Host` from the URL authority
server-name-override@@@The client TLS server-name override is `Http.Client.TlsConfig.serverName` on the pooled/multiplexed
resolver-workaround@@@The resolver/hosts workaround that mapped a certificate DNS name to loopback is superseded.
h2-streaming-followup@@@HTTP/2 non-retaining large-body streaming is served by the `TransportLeanin.Client` HTTP/2 `.streaming` route (`retainBody := false`) with its benchmark recorded under **Recorded non-retaining HTTP/2 client streaming benchmark (LeanIn v0.34.0)**
post-handshake-auth@@@`postHandshakeAuth` remains unmapped
cadence@@@Re-measure this section when the client TLS/H2 path, LeanIn or sc_tls pin, or the benchmark peer/driver changes.
TC_FACTS
}
tc_check_heading() {
  local path="$1" count line nr_line hist_line
  count="$(grep -cxF -- "$tc_h" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-tc: TLS benchmark section heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    return 1
  fi
  line="$(tc_line_of "$tc_h" "$path")"
  nr_line="$(tc_line_of "$nr_h" "$path")"
  hist_line="$(tc_line_of "$v027_hist" "$path")"
  if [ -z "$line" ] || [ -z "$nr_line" ] || [ -z "$hist_line" ] ||
    [ "$line" -le "$nr_line" ] || [ "$line" -ge "$hist_line" ]; then
    printf 'FAIL headings-tc: TLS benchmark section not ordered after the non-retaining section and before Historical benchmark naming\n' >&2
    return 1
  fi
  return 0
}
tc_check_opening() {
  local path="$1" flat
  flat="$(awk '/^## Construction$/{exit} {print}' "$path" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  if [[ $flat != *'**Recorded HTTPS/TLS client H2 vs H1 benchmark (LeanIn v0.34.0)**'* ]]; then
    printf 'FAIL opening-tc: opening pointer to TLS benchmark section missing\n' >&2
    return 1
  fi
  return 0
}
tc_check_reproducing() {
  local path="$1" fixing
  fixing="$(awk '/^## Reproducing$/ {on=1} on' "$path")"
  if [[ $fixing != *'- HTTPS/TLS client H2 vs H1 benchmark (builds `TransportLeanin` once'* ]]; then
    printf 'FAIL reproducing-tc: Reproducing bullet for the TLS benchmark missing\n' >&2
    return 1
  fi
  return 0
}
tc_check_facts() {
  local path="$1" flat line needle label bad=0
  flat="$(tc_section_flat "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-tc: TLS benchmark section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if [[ $flat != *"$needle"* ]]; then
      printf 'FAIL facts-tc: missing %s (%s)\n' "$label" "$needle" >&2
      bad=1
    fi
  done <<<"$(tc_required_facts)"
  return "$bad"
}
tc_check_table() {
  local path="$1" counts data missing arms_missing
  if ! grep -qxF -- "$tc_table_header" "$path"; then
    printf 'FAIL tables-tc: raw table header missing or altered\n' >&2
    return 1
  fi
  counts="$(awk -v hdr="$tc_table_header" '
    $0 == hdr {on=1; next}
    on && /^\|/ {
      if ($0 ~ /^\|[[:space:]]*:?-+:?([[:space:]]*\|[[:space:]]*:?-+:?)+[[:space:]]*\|$/) next
      data++
      if ($0 !~ /req\/s; completed \/ wall_s, printed by driver/ ||
          $0 !~ /us; nearest-rank ceil\(p\/100\*n\) over per-request Client\.run durations/) missing++
      next
    }
    on {exit}
    END {print data+0 " " missing+0}' "$path")"
  data="${counts%% *}"
  missing="${counts#* }"
  if [ "$data" -ne 4 ]; then
    printf 'FAIL tables-tc: raw table has %s data rows, expected 4\n' "$data" >&2
    return 1
  fi
  if [ "$missing" -ne 0 ]; then
    printf 'FAIL tables-tc: %s data rows lack a row-local unit/construction cell\n' "$missing" >&2
    return 1
  fi
  arms_missing=0
  for arm in h2-tls-c1 h2-tls-c8 h1-tls-c1 h1-tls-c8; do
    if ! tc_section "$path" | grep -qE "^\| $arm \|"; then
      printf 'FAIL tables-tc: missing data row for arm %s\n' "$arm" >&2
      arms_missing=1
    fi
  done
  return "$arms_missing"
}
tc_guard_process_vocab() {
  tc_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
tc_guard_local_path() {
  tc_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/' -e '/tmp/'
}
tc_guard_escape() {
  tc_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
tc_check_guards() {
  local path="$1" bad=0
  if [ -z "$(tc_section "$path")" ]; then
    printf 'FAIL guards-tc: TLS benchmark section missing or empty\n' >&2
    return 1
  fi
  if tc_guard_process_vocab "$path"; then
    printf 'FAIL guards-tc: process or plan vocabulary in TLS benchmark section\n' >&2
    bad=1
  fi
  if tc_guard_local_path "$path"; then
    printf 'FAIL guards-tc: machine-local, scratch, or /tmp path in TLS benchmark section\n' >&2
    bad=1
  fi
  if tc_guard_escape "$path"; then
    printf 'FAIL guards-tc: escape artifact in TLS benchmark section\n' >&2
    bad=1
  fi
  return "$bad"
}
tc_tmp="$(mktemp -d)"
tc_control_fail=0
tc_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = dirty-fail ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then ok=0; fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then ok=0; fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-tc: %s detector result unexpected\n' "$name" >&2
    tc_control_fail=1
    return 0
  fi
  printf 'PASS self-control-tc: %s\n' "$name"
}
tc_clean="$tc_tmp/clean.md"
cp -- "$doc" "$tc_clean"
if grep -qF -- "$tc_h" "$tc_clean"; then
  tc_control_check clean-heading tc_check_heading "$tc_clean" "$tc_clean" clean-pass
  tc_control_check clean-opening tc_check_opening "$tc_clean" "$tc_clean" clean-pass
  tc_control_check clean-reproducing tc_check_reproducing "$tc_clean" "$tc_clean" clean-pass
  tc_control_check clean-facts tc_check_facts "$tc_clean" "$tc_clean" clean-pass
  tc_control_check clean-table tc_check_table "$tc_clean" "$tc_clean" clean-pass
  tc_control_check clean-guards tc_check_guards "$tc_clean" "$tc_clean" clean-pass
  awk -v h="$tc_h" '$0 == h {next} {print}' "$tc_clean" >"$tc_tmp/dirty-missing-heading.md"
  tc_control_check missing-heading tc_check_heading "$tc_tmp/dirty-missing-heading.md" "$tc_clean" dirty-fail
  nv_remove_literal '**Recorded HTTPS/TLS client H2 vs H1 benchmark (LeanIn v0.34.0)**' "$tc_clean" "$tc_tmp/dirty-opening.md"
  tc_control_check missing-opening tc_check_opening "$tc_tmp/dirty-opening.md" "$tc_clean" dirty-fail
  nv_remove_literal '- HTTPS/TLS client H2 vs H1 benchmark (builds `TransportLeanin` once' "$tc_clean" "$tc_tmp/dirty-reproducing.md"
  tc_control_check missing-reproducing tc_check_reproducing "$tc_tmp/dirty-reproducing.md" "$tc_clean" dirty-fail
  nv_remove_literal '2026-12-24T07:06:58Z' "$tc_clean" "$tc_tmp/dirty-fact.md"
  tc_control_check missing-fact tc_check_facts "$tc_tmp/dirty-fact.md" "$tc_clean" dirty-fail
  nv_remove_literal 'no probe or second handshake' "$tc_clean" "$tc_tmp/dirty-adaptive-fact.md"
  tc_control_check missing-adaptive-fact tc_check_facts "$tc_tmp/dirty-adaptive-fact.md" "$tc_clean" dirty-fail
  awk -v hdr="$tc_table_header" '
    $0 == hdr { print; if ((getline sep) > 0) print sep; if ((getline row) > 0) next; next }
    { print }
  ' "$tc_clean" >"$tc_tmp/dirty-table-row.md"
  tc_control_check missing-table-row tc_check_table "$tc_tmp/dirty-table-row.md" "$tc_clean" dirty-fail
  nv_remove_literal 'req/s; completed / wall_s' "$tc_clean" "$tc_tmp/dirty-table-construction.md"
  tc_control_check missing-row-construction tc_check_table "$tc_tmp/dirty-table-construction.md" "$tc_clean" dirty-fail
  awk -v h="$tc_h" '$0 == h {print; print "synthetic planner note"; next} {print}' "$tc_clean" >"$tc_tmp/dirty-vocab.md"
  tc_control_check section-vocab tc_check_guards "$tc_tmp/dirty-vocab.md" "$tc_clean" dirty-fail
  awk -v h="$tc_h" '$0 == h {print; print "synthetic /tmp/example"; next} {print}' "$tc_clean" >"$tc_tmp/dirty-path.md"
  tc_control_check section-local-path tc_check_guards "$tc_tmp/dirty-path.md" "$tc_clean" dirty-fail
  awk -v h="$tc_h" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$tc_clean" >"$tc_tmp/dirty-escape.md"
  tc_control_check section-escape tc_check_guards "$tc_tmp/dirty-escape.md" "$tc_clean" dirty-fail
fi
if [ "$tc_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-tc: TLS benchmark section detector controls failed\n' >&2
  fail=1
fi
rm -rf -- "$tc_tmp"

tc_group_fail=0
if ! tc_check_heading "$doc"; then
  fail=1
  tc_group_fail=1
fi
if ! tc_check_opening "$doc"; then
  fail=1
  tc_group_fail=1
fi
if ! tc_check_reproducing "$doc"; then
  fail=1
  tc_group_fail=1
fi
if ! tc_check_facts "$doc"; then
  fail=1
  tc_group_fail=1
fi
if ! tc_check_table "$doc"; then
  fail=1
  tc_group_fail=1
fi
if ! tc_check_guards "$doc"; then
  fail=1
  tc_group_fail=1
fi
if [ "$tc_group_fail" -eq 0 ]; then
  printf 'PASS section-tc: TLS benchmark heading, opening pointer, Reproducing bullet, construction/host/command/provenance/limits/cadence facts, 4-row table with row-local unit/construction cells, and section guards present\n'
fi

# --- Recorded non-retaining HTTP/2 client streaming benchmark section ---
h2nr_h='## Recorded non-retaining HTTP/2 client streaming benchmark (LeanIn v0.34.0)'
h2nr_table_header='| workload | mode | route | connections | streams | active_streams | paused_streams | frames_per_stream | total_frames | body_bytes_per_stream | total_bytes | wall_s (s) | mib_per_s | mib_per_s unit and construction | frames_per_s | frames_per_s unit and construction | client_cpu_s (s) | client_cpu_s unit and construction | cpu_s_per_mib | cpu_s_per_mib unit and construction | rss_before_kib | rss_paused_kib | rss_after_kib | rss_peak_kib | rss (KiB) unit and construction | execution | chunk_bytes | interval_ms |'
h2nr_meta_header='| key | command A | command B |'
h2nr_section() {
  awk -v h="$h2nr_h" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
h2nr_section_flat() {
  h2nr_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
h2nr_line_of() {
  awk -v h="$1" '$0 == h {print NR; exit}' "$2"
}
h2nr_required_facts() {
  cat <<'H2NR_FACTS'
intro@@@This section records a workstation loopback run of the opt-in non-retaining HTTP/2
retain-mode@@@(`StreamOptions.retainBody := false`) beside the default retaining mode
options@@@(`options := {}`)
sse@@@streams (8, 16 and 32 concurrent streams per row, 256 frames of 128 bytes per stream with 1 ms
sse-trailers@@@pacing and final `usage`/`done` trailers
large@@@1 MiB and 4 MiB large-body rows (16384-byte DATA
large-trailers@@@frames with `x-checksum`/`x-tail` trailers
16mib@@@16 MiB non-retaining-only large-body row
retaining-budget@@@1024 DATA frames plus head and trailers = 1026 frames
retaining-budget-not-runtime@@@not because of a runtime
paused@@@paused 4 MiB stream A plus one active 4 MiB sibling B on one connection
rss-paused@@@with a `rss_paused_kib` sample while A is held
worker@@@one worker with one public `Client` configured `protocol := .http2` and
max-connections@@@`maxConnections := 1`
warmup@@@`--warmup 1` discard pass and one measured round
modes@@@`options := { retainBody := false }`
interpreted@@@`execution=interpreted`
host@@@host `guanyin`
kernel@@@Linux `6.18.68` x86_64, `nproc=32`, CPU
cpu@@@`AMD Ryzen 9 7950X3D 16-Core Processor`, Lean `4.35.0` at commit
lean-commit@@@`eb6cafb7290e8bd5f2937522d8d804f58f02bafc`
pins@@@LeanIn pin `v0.34.0`, sc_tls pin `v0.8.0`,
pinning@@@pinning `none`
load-a@@@`9.73` before and `9.67` after
load-b@@@`9.67` before and `9.62` after
timestamp-a@@@`2026-12-24T14:47:59Z`
timestamp-b@@@`2026-12-24T14:48:50Z`
git-head@@@`2744d123bc948ea32a2ea8801493809916a60c44`
certs-none@@@| certs | none | none |
command-line@@@nix develop "path:$PWD" -c bash bench/scripts/run-client-http2-nonretaining-bench.sh
command-a-options@@@--workloads sse,large,paused --modes retain,no-retain --routes h2c
command-a-sse@@@--sse-streams 8,16,32 --sse-frames 256 --sse-frame-bytes 128 --sse-interval-ms 1
command-a-sizes@@@--sizes 1,4 --paused-bytes 4194304 --chunk-bytes 16384 --rounds 1 --warmup 1
command-a-out@@@--out <external raw output directory>/n240-h2nonretaining-final
command-b-options@@@--workloads large --modes no-retain --routes h2c --sizes 16 --chunk-bytes 16384
command-b-out@@@--out <external raw output directory>/n240-h2nonretaining-16mib
exit-status@@@Both commands exited 0; the first took 51 s and the second 9 s
script-provenance@@@script `bench/scripts/run-client-http2-nonretaining-bench.sh` sha256 `84033655327d32d3c9b4bf91b63cd39e0e720c00d9de25a66c79368b60eeef25`
driver-provenance@@@driver template `bench/scripts/client-http2-streaming-driver.lean` sha256 `a4a6e972f9555fbd6ade567dcd4c609efe20c80082395bc7eb50dd51941773d7`
peer-provenance@@@loopback peer `bench/scripts/http2-streaming-peer.c` sha256 `8b82e90e70a6b79142e368f7aa934e9276ac02a274ee846de8a1d6b7d3b5f4d5`
raw-external@@@rows stay external and untracked
no-measured@@@measured values are recorded, never asserted
no-allocation@@@no public allocation or copy counter
tls-not-measured@@@TLS HTTP/2 benchmark rows were not measured in this section
h1-not-measured@@@same-workload HTTP/1.1 comparison was not measured in this section
limits@@@single-round interpreted sample
load-limit@@@host load around 9.6-9.7 during the run
sse-bounded@@@not a 10-60 minute provider SSE session
paused-limit@@@one paused stream plus one active sibling per row
cadence@@@Re-measure this section when the HTTP/2 client streaming path, its flow-control or transport code, the LeanIn pin, or the benchmark driver, peer or script changes.
H2NR_FACTS
}
h2nr_check_heading() {
  local path="$1" count line tc_line hist_line
  count="$(grep -cxF -- "$h2nr_h" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-h2nr: benchmark section heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    return 1
  fi
  line="$(h2nr_line_of "$h2nr_h" "$path")"
  tc_line="$(h2nr_line_of "$tc_h" "$path")"
  hist_line="$(h2nr_line_of "$v027_hist" "$path")"
  if [ -z "$line" ] || [ -z "$tc_line" ] || [ -z "$hist_line" ] ||
    [ "$line" -le "$tc_line" ] || [ "$line" -ge "$hist_line" ]; then
    printf 'FAIL headings-h2nr: benchmark section not ordered after the TLS section and before Historical benchmark naming\n' >&2
    return 1
  fi
  return 0
}
h2nr_check_opening() {
  local path="$1" flat
  flat="$(awk '/^## Construction$/{exit} {print}' "$path" | tr '\n' ' ' | tr -s '[:space:]' ' ')"
  if [[ $flat != *'**Recorded non-retaining HTTP/2 client streaming benchmark (LeanIn v0.34.0)**'* ]]; then
    printf 'FAIL opening-h2nr: opening pointer to HTTP/2 non-retaining benchmark section missing\n' >&2
    return 1
  fi
  return 0
}
h2nr_check_facts() {
  local path="$1" flat line needle label bad=0
  flat="$(h2nr_section_flat "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-h2nr: benchmark section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if [[ $flat != *"$needle"* ]]; then
      printf 'FAIL facts-h2nr: missing %s (%s)\n' "$label" "$needle" >&2
      bad=1
    fi
  done <<<"$(h2nr_required_facts)"
  if ! h2nr_section "$path" | grep -qxF -- "$h2nr_meta_header"; then
    printf 'FAIL facts-h2nr: observed h2bmeta table header missing or altered\n' >&2
    bad=1
  fi
  local key
  for key in timestamp host kernel arch nproc cpu_model lean_version lean_commit git_head \
    leanin_pin sc_tls_pin pinning load_before load_after workloads modes routes sse_streams \
    sse_frames sse_frame_bytes sse_interval_ms sizes paused_bytes chunk_bytes rounds warmup \
    execution certs out_dir script_sha256 driver_sha256 peer_sha256 cadence caveat; do
    if ! h2nr_section "$path" | grep -qE "^\| $key \| "; then
      printf 'FAIL facts-h2nr: h2bmeta table missing key %s\n' "$key" >&2
      bad=1
    fi
  done
  return "$bad"
}
h2nr_check_table() {
  local path="$1" counts data missing identity_missing
  if ! grep -qxF -- "$h2nr_table_header" "$path"; then
    printf 'FAIL tables-h2nr: raw h2bench table header missing or altered\n' >&2
    return 1
  fi
  counts="$(awk -v hdr="$h2nr_table_header" '
    $0 == hdr {on=1; next}
    on && /^\|/ {
      if ($0 ~ /^\|[[:space:]]*:?-+:?([[:space:]]*\|[[:space:]]*:?-+:?)+[[:space:]]*\|$/) next
      data++
      if (index($0, "MiB/s; total_bytes / (1048576 * wall_s)") == 0 ||
          index($0, "frames/s; total_frames / wall_s") == 0 ||
          index($0, "s; /proc/self/stat utime+stime ticks / clkTck") == 0 ||
          index($0, "CPU-s/MiB; client_cpu_s / (total_bytes / 1048576)") == 0 ||
          index($0, "KiB; VmRSS before/paused/after and VmHWM peak from /proc/self/status; rss_paused_kib is 0 except the paused workload") == 0) missing++
      next
    }
    on {exit}
    END {print data+0 " " missing+0}' "$path")"
  data="${counts%% *}"
  missing="${counts#* }"
  if [ "$data" -ne 13 ]; then
    printf 'FAIL tables-h2nr: raw table has %s data rows, expected 13\n' "$data" >&2
    return 1
  fi
  if [ "$missing" -ne 0 ]; then
    printf 'FAIL tables-h2nr: %s data rows lack a row-local unit/construction cell\n' "$missing" >&2
    return 1
  fi
  identity_missing=0
  local sec n mode frames body
  sec="$(h2nr_section "$path")"
  for n in 8 16 32; do
    for mode in retain no-retain; do
      if ! printf '%s\n' "$sec" | grep -qE "^\| sse \| $mode \| client-1w-h2c \| 1 \| $n \|"; then
        printf 'FAIL tables-h2nr: missing sse %s row for %s streams\n' "$mode" "$n" >&2
        identity_missing=1
      fi
    done
  done
  for mode in retain no-retain; do
    for spec in '64 1048576' '256 4194304'; do
      frames="${spec%% *}"
      body="${spec#* }"
      if ! printf '%s\n' "$sec" | grep -qE "^\| large \| $mode \| client-1w-h2c \| 1 \| 1 \| 1 \| 0 \| $frames \| $frames \| $body \|"; then
        printf 'FAIL tables-h2nr: missing large %s %s MiB row\n' "$mode" "$((body / 1048576))" >&2
        identity_missing=1
      fi
    done
    if ! printf '%s\n' "$sec" | grep -qE "^\| paused \| $mode \| client-1w-h2c \| 1 \| 2 \| 1 \| 1 \| 256 \| 512 \| 4194304 \| 8388608 \|"; then
      printf 'FAIL tables-h2nr: missing paused %s row\n' "$mode" >&2
      identity_missing=1
    fi
  done
  if ! printf '%s\n' "$sec" | grep -qE '^\| large \| no-retain \| client-1w-h2c \| 1 \| 1 \| 1 \| 0 \| 1024 \| 1024 \| 16777216 \|'; then
    printf 'FAIL tables-h2nr: missing 16 MiB non-retaining-only row\n' >&2
    identity_missing=1
  fi
  if printf '%s\n' "$sec" | grep -qE '^\| large \| retain \|.*\| 16777216 \|'; then
    printf 'FAIL tables-h2nr: unexpected large retain 16 MiB row\n' >&2
    identity_missing=1
  fi
  return "$identity_missing"
}
h2nr_guard_process_vocab() {
  h2nr_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
h2nr_guard_local_path() {
  h2nr_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/' -e '/tmp/'
}
h2nr_guard_escape() {
  h2nr_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
h2nr_guard_measured_assertion() {
  h2nr_section "$1" | grep -qiE '\b(asserts? (a |an )?measured|measured (value|values?) (are|is) asserted)\b'
}
h2nr_check_guards() {
  local path="$1" bad=0
  if [ -z "$(h2nr_section "$path")" ]; then
    printf 'FAIL guards-h2nr: benchmark section missing or empty\n' >&2
    return 1
  fi
  if h2nr_guard_process_vocab "$path"; then
    printf 'FAIL guards-h2nr: process or plan vocabulary in benchmark section\n' >&2
    bad=1
  fi
  if h2nr_guard_local_path "$path"; then
    printf 'FAIL guards-h2nr: machine-local, scratch, or /tmp path in benchmark section\n' >&2
    bad=1
  fi
  if h2nr_guard_escape "$path"; then
    printf 'FAIL guards-h2nr: escape artifact in benchmark section\n' >&2
    bad=1
  fi
  if h2nr_guard_measured_assertion "$path"; then
    printf 'FAIL guards-h2nr: declared measured assertion in benchmark section\n' >&2
    bad=1
  fi
  return "$bad"
}
h2nr_tmp="$(mktemp -d)"
h2nr_control_fail=0
h2nr_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = dirty-fail ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then ok=0; fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then ok=0; fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-h2nr: %s detector result unexpected\n' "$name" >&2
    h2nr_control_fail=1
    return 0
  fi
  printf 'PASS self-control-h2nr: %s\n' "$name"
}
h2nr_clean="$h2nr_tmp/clean.md"
cp -- "$doc" "$h2nr_clean"
if grep -qF -- "$h2nr_h" "$h2nr_clean"; then
  h2nr_control_check clean-heading h2nr_check_heading "$h2nr_clean" "$h2nr_clean" clean-pass
  h2nr_control_check clean-opening h2nr_check_opening "$h2nr_clean" "$h2nr_clean" clean-pass
  h2nr_control_check clean-facts h2nr_check_facts "$h2nr_clean" "$h2nr_clean" clean-pass
  h2nr_control_check clean-table h2nr_check_table "$h2nr_clean" "$h2nr_clean" clean-pass
  h2nr_control_check clean-guards h2nr_check_guards "$h2nr_clean" "$h2nr_clean" clean-pass
  awk -v h="$h2nr_h" '$0 == h {next} {print}' "$h2nr_clean" >"$h2nr_tmp/dirty-missing-heading.md"
  h2nr_control_check missing-heading h2nr_check_heading "$h2nr_tmp/dirty-missing-heading.md" "$h2nr_clean" dirty-fail
  awk -v h="$h2nr_h" -v tc="$tc_h" '$0 == h {next} {if ($0 == tc && !done) {print h; done=1} print}' \
    "$h2nr_clean" >"$h2nr_tmp/dirty-before-tls.md"
  h2nr_control_check wrong-order-before-tls h2nr_check_heading "$h2nr_tmp/dirty-before-tls.md" "$h2nr_clean" dirty-fail
  awk -v h="$h2nr_h" -v hist="$v027_hist" '$0 == h {next} {print; if ($0 == hist && !done) {print h; done=1}}' \
    "$h2nr_clean" >"$h2nr_tmp/dirty-after-historical.md"
  h2nr_control_check wrong-order-after-historical h2nr_check_heading "$h2nr_tmp/dirty-after-historical.md" "$h2nr_clean" dirty-fail
  nv_remove_literal '**Recorded non-retaining HTTP/2 client streaming benchmark (LeanIn v0.34.0)**' "$h2nr_clean" "$h2nr_tmp/dirty-opening.md"
  h2nr_control_check missing-opening h2nr_check_opening "$h2nr_tmp/dirty-opening.md" "$h2nr_clean" dirty-fail
  nv_remove_literal '84033655327d32d3c9b4bf91b63cd39e0e720c00d9de25a66c79368b60eeef25' "$h2nr_clean" "$h2nr_tmp/dirty-fact.md"
  h2nr_control_check missing-fact h2nr_check_facts "$h2nr_tmp/dirty-fact.md" "$h2nr_clean" dirty-fail
  awk -v hdr="$h2nr_table_header" '
    $0 == hdr { print; if ((getline sep) > 0) print sep; if ((getline row) > 0) next; next }
    { print }
  ' "$h2nr_clean" >"$h2nr_tmp/dirty-table-row.md"
  h2nr_control_check missing-table-row h2nr_check_table "$h2nr_tmp/dirty-table-row.md" "$h2nr_clean" dirty-fail
  nv_remove_literal 'frames/s; total_frames / wall_s' "$h2nr_clean" "$h2nr_tmp/dirty-table-construction.md"
  h2nr_control_check missing-row-construction h2nr_check_table "$h2nr_tmp/dirty-table-construction.md" "$h2nr_clean" dirty-fail
  awk -v h="$h2nr_h" '$0 == h {print; print "synthetic planner note"; next} {print}' "$h2nr_clean" >"$h2nr_tmp/dirty-vocab.md"
  h2nr_control_check section-vocab h2nr_check_guards "$h2nr_tmp/dirty-vocab.md" "$h2nr_clean" dirty-fail
  awk -v h="$h2nr_h" '$0 == h {print; print "synthetic /tmp/example"; next} {print}' "$h2nr_clean" >"$h2nr_tmp/dirty-path.md"
  h2nr_control_check section-local-path h2nr_check_guards "$h2nr_tmp/dirty-path.md" "$h2nr_clean" dirty-fail
  awk -v h="$h2nr_h" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$h2nr_clean" >"$h2nr_tmp/dirty-escape.md"
  h2nr_control_check section-escape h2nr_check_guards "$h2nr_tmp/dirty-escape.md" "$h2nr_clean" dirty-fail
  awk -v h="$h2nr_h" '$0 == h {print; print "the benchmark asserts measured values"; next} {print}' "$h2nr_clean" >"$h2nr_tmp/dirty-measured-assertion.md"
  h2nr_control_check section-measured-assertion h2nr_check_guards "$h2nr_tmp/dirty-measured-assertion.md" "$h2nr_clean" dirty-fail
fi
if [ "$h2nr_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-h2nr: benchmark section detector controls failed\n' >&2
  fail=1
fi
rm -rf -- "$h2nr_tmp"

h2nr_group_fail=0
if ! h2nr_check_heading "$doc"; then
  fail=1
  h2nr_group_fail=1
fi
if ! h2nr_check_opening "$doc"; then
  fail=1
  h2nr_group_fail=1
fi
if ! h2nr_check_facts "$doc"; then
  fail=1
  h2nr_group_fail=1
fi
if ! h2nr_check_table "$doc"; then
  fail=1
  h2nr_group_fail=1
fi
if ! h2nr_check_guards "$doc"; then
  fail=1
  h2nr_group_fail=1
fi
if [ "$h2nr_group_fail" -eq 0 ]; then
  printf 'PASS section-h2nr: HTTP/2 non-retaining benchmark heading, opening pointer, construction/host/command/provenance/limits/cadence facts, 13-row h2bench table with row-local unit/construction cells, h2bmeta keys, and section guards present\n'
fi

# --- Recorded adaptive ALPN HTTPS client benchmark section ---
ad_h='## Recorded adaptive ALPN HTTPS client benchmark (LeanIn v0.34.0)'
ad_table_header='| arm | route | protocol | workload | concurrency | workers | connections | requests | completed | failed | wall_s (s) | req_per_s | req/s unit and construction | p50_us (us) | p99_us (us) | latency unit and construction | client_cpu_s (s) | execution |'
ad_section() {
  awk -v h="$ad_h" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
ad_section_flat() {
  ad_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
ad_line_of() {
  awk -v h="$1" '$0 == h {print NR; exit}' "$2"
}
ad_required_facts() {
  cat <<'AD_FACTS'
intro@@@This section records a workstation loopback run of the adaptive `.negotiate` HTTPS route through the public `TransportLeanin.Client`: one verified TLS handshake offers ALPN `["h2", "http/1.1"]` and the loopback peer selects `h2` or `http/1.1` according to its mode, so the adaptive H2-selected rows and adaptive H1-selected rows run the same bodyless GET workload and concurrency with the same driver and peer.
diagnostics@@@The rows are workstation development-loop diagnostics, not canonical reference-instance figures; raw `tlsmeta` and `tlsbench` rows stay external and untracked.
construction-script@@@Construction: the run used `bench/scripts/run-client-adaptive-alpn-bench.sh` with `bench/scripts/client-adaptive-alpn-driver.lean` and the unchanged loopback peer `bench/scripts/tls-client-peer.c` from the repository root in one dev-shell invocation
timestamp@@@2026-12-24T18:57:09Z
git-head@@@at git head `1c363174e7694d98b6b7dabdd218147fd17aa76f`
pins@@@LeanIn pin `v0.34.0`, sc_tls pin `v0.8.0`
host@@@on host `guanyin` (Linux `6.18.68` x86_64, `nproc=32`, CPU `AMD Ryzen 9 7950X3D 16-Core Processor`, Lean `4.35.0` at commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`)
load@@@`/proc/loadavg` first field `10.08` before and `9.98` after the measured rows
certs@@@The loopback CA and `DNS:localhost` leaf certificate were generated at run time with `openssl` in a temporary directory outside the repository (no certificate is written into the repository)
endpoints@@@requests used `https://localhost:<port>` with that CA trusted through `caFile` and the peer bound `127.0.0.1:<port>`
peer-modes@@@The peer `bench/scripts/tls-client-peer.c` selects ALPN `h2` from the offered list in `h2` mode and answers each HTTP/2 HEADERS with a bodyless 200 response, or selects ALPN `http/1.1` in `http1` mode and answers keep-alive requests with `HTTP/1.1 200 OK`.
arms-common@@@Each arm ran one worker, one `Client`, one shared owner worker lane, protocol `.negotiate`, `maxConnections := concurrency`, bodyless GET `/bench` requests, `warmup=1` discard pass and one measured round (`--requests 1000 --rounds 1 --warmup 1`) against a fresh peer
h2-arms@@@`adaptive-h2-tls-c1` and `adaptive-h2-tls-c8` use the peer `h2` mode at concurrency 1 and 8 and the driver expects response version major 2
h1-arms@@@`adaptive-h1-tls-c1` and `adaptive-h1-tls-c8` use the peer `http1` mode at concurrency 1 and 8 and the driver expects response version major 1.
completed@@@Every row completed with `failed=0` and `execution=interpreted`
connections-def@@@`connections` is the peer-observed accept count during the measured pass, and `p50_us`/`p99_us` are nearest-rank percentiles over per-request durations from just before `Client.run` until it returned.
command@@@nix develop "path:$PWD" -c bash bench/scripts/run-client-adaptive-alpn-bench.sh --requests 1000 --rounds 1 --warmup 1 --out <external raw output directory>/adaptive-alpn-final
script-provenance@@@script `bench/scripts/run-client-adaptive-alpn-bench.sh` sha256 `f22bbef8262caf1390dafa546ede01166ed2d74a3f0fd574314973d5221f8172`
driver-provenance@@@driver template `bench/scripts/client-adaptive-alpn-driver.lean` sha256 `3046b09f66b6c5f0f05bfc86014876753dfbeda10570948fa91af212c4b39387`
peer-provenance@@@loopback peer `bench/scripts/tls-client-peer.c` sha256 `734f13a8a2852f54c1d6f44269340a4961dcc4f7c907a9b463625abe70e8af83` (unchanged from the explicit HTTPS/TLS benchmark section)
provenance-scope@@@The cited git head names the implementation source state the rows exercise; the harness script, driver template and loopback peer are the bytes under `bench/scripts` identified by the sha256 values above.
raw-files@@@Raw outputs were one `round1-<arm>.{row,err,peer.out,peer.err}` file set per arm beside the metadata file.
shape-no-measured@@@The shape contract `bench/contracts/performance-doc-shape.sh` checks this section's structure, commands and provenance only and asserts no measured values.
table-intro@@@Recorded rows (each cell records the row-local unit and construction):
observed-throughput@@@Throughput and connections:
observed-limits@@@Limits and cadence:
no-threshold@@@no thresholds asserted
limit-sample@@@these are same-host loopback workstation development-loop diagnostic rows with one measured round per arm, an interpreted Lean driver (`execution=interpreted`), run-time generated loopback certificates, host load around 10 during the run, and no thresholds asserted
not-reference@@@they are not a reference-instance baseline and measured values are recorded, never asserted.
scope-limits@@@it does not measure no-ALPN selection, certificate/hostname refusal, unoffered ALPN refusal, post-selection no-fallback behavior, explicit `.http1`/`.http2` routes, one-shot `openStream`/`openExchange`, streaming bodies or server workloads, which are covered by the contract rows and the other recorded benchmark sections.
cadence@@@Re-measure this section when the adaptive client TLS/ALPN selection path, LeanIn or sc_tls pin, or the benchmark peer/driver changes.
AD_FACTS
}
ad_check_heading() {
  local path="$1" count line tc_line h2nr_line
  count="$(grep -cxF -- "$ad_h" "$path" || true)"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-ad: adaptive benchmark section heading appears %s times, expected exactly 1\n' "${count:-0}" >&2
    return 1
  fi
  line="$(ad_line_of "$ad_h" "$path")"
  tc_line="$(ad_line_of "$tc_h" "$path")"
  h2nr_line="$(ad_line_of "$h2nr_h" "$path")"
  if [ -z "$line" ] || [ -z "$tc_line" ] || [ -z "$h2nr_line" ] ||
    [ "$line" -le "$tc_line" ] || [ "$line" -ge "$h2nr_line" ]; then
    printf 'FAIL headings-ad: adaptive benchmark section not ordered after the TLS section and before the non-retaining HTTP/2 section\n' >&2
    return 1
  fi
  return 0
}
ad_check_facts() {
  local path="$1" flat line needle label bad=0
  flat="$(ad_section_flat "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-ad: adaptive benchmark section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if [[ $flat != *"$needle"* ]]; then
      printf 'FAIL facts-ad: missing %s (%s)\n' "$label" "$needle" >&2
      bad=1
    fi
  done <<<"$(ad_required_facts)"
  return "$bad"
}
ad_flat_peer_sha() {
  local flat="$1"
  printf '%s\n' "$flat" |
    grep -oE 'loopback peer `bench/scripts/tls-client-peer\.c` sha256 `[0-9a-f]{64}`' |
    head -n 1 | grep -oE '[0-9a-f]{64}'
}
ad_check_peer_unchanged() {
  local path="$1" tc_sha ad_sha
  local expected_peer_sha='734f13a8a2852f54c1d6f44269340a4961dcc4f7c907a9b463625abe70e8af83'
  tc_sha="$(ad_flat_peer_sha "$(tc_section_flat "$path")")"
  ad_sha="$(ad_flat_peer_sha "$(ad_section_flat "$path")")"
  if [ "$tc_sha" != "$expected_peer_sha" ] || [ "$ad_sha" != "$expected_peer_sha" ] || [ "$ad_sha" != "$tc_sha" ]; then
    printf 'FAIL provenance-ad: unchanged loopback peer sha256 not bound across TLS and adaptive sections (tls=%s adaptive=%s)\n' "${tc_sha:-missing}" "${ad_sha:-missing}" >&2
    return 1
  fi
  return 0
}
ad_row_specs() {
  cat <<'AD_ROWS'
adaptive-h2-tls-c1 adaptive-h2-tls negotiate bodyless 1 1 1000
adaptive-h2-tls-c8 adaptive-h2-tls negotiate bodyless 8 1 1000
adaptive-h1-tls-c1 adaptive-h1-tls negotiate bodyless 1 1 1000
adaptive-h1-tls-c8 adaptive-h1-tls negotiate bodyless 8 1 1000
AD_ROWS
}
ad_check_table() {
  local path="$1" counts data missing arms_missing arm route proto workload conc workers reqs pattern
  if ! grep -qxF -- "$ad_table_header" "$path"; then
    printf 'FAIL tables-ad: adaptive table header missing or altered\n' >&2
    return 1
  fi
  counts="$(awk -v hdr="$ad_table_header" '
    $0 == hdr {on=1; next}
    on && /^\|/ {
      if ($0 ~ /^\|[[:space:]]*:?-+:?([[:space:]]*\|[[:space:]]*:?-+:?)+[[:space:]]*\|$/) next
      data++
      if ($0 !~ /req\/s; completed \/ wall_s, printed by driver/ ||
          $0 !~ /us; nearest-rank ceil\(p\/100\*n\) over per-request Client\.run durations/) missing++
      next
    }
    on {exit}
    END {print data+0 " " missing+0}' "$path")"
  data="${counts%% *}"
  missing="${counts#* }"
  if [ "$data" -ne 4 ]; then
    printf 'FAIL tables-ad: adaptive table has %s data rows, expected 4\n' "$data" >&2
    return 1
  fi
  if [ "$missing" -ne 0 ]; then
    printf 'FAIL tables-ad: %s data rows lack a row-local unit/construction cell\n' "$missing" >&2
    return 1
  fi
  arms_missing=0
  while read -r arm route proto workload conc workers reqs; do
    [ -z "$arm" ] && continue
    pattern="^\| $arm \| $route \| $proto \| $workload \| $conc \| $workers \| [0-9]+ \| $reqs \| [0-9]+ \| [0-9]+ \| [0-9.]+ \| [0-9.]+ \| req/s; completed / wall_s, printed by driver \| [0-9.]+ \| [0-9.]+ \| us; nearest-rank ceil\(p/100\*n\) over per-request Client\.run durations \| [0-9.]+ \| interpreted \|$"
    if ! ad_section "$path" | grep -qE "$pattern"; then
      printf 'FAIL tables-ad: missing or malformed data row for arm %s\n' "$arm" >&2
      arms_missing=1
    fi
  done <<<"$(ad_row_specs)"
  return "$arms_missing"
}
ad_guard_process_vocab() {
  ad_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
ad_guard_local_path() {
  ad_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/' -e '/tmp/'
}
ad_guard_escape() {
  ad_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
ad_guard_measured_assertion() {
  ad_section "$1" | grep -qiE '\b(asserts? (a |an )?measured|measured (value|values?) (are|is) asserted)\b'
}
ad_check_guards() {
  local path="$1" bad=0
  if [ -z "$(ad_section "$path")" ]; then
    printf 'FAIL guards-ad: adaptive benchmark section missing or empty\n' >&2
    return 1
  fi
  if ad_guard_process_vocab "$path"; then
    printf 'FAIL guards-ad: process or plan vocabulary in adaptive benchmark section\n' >&2
    bad=1
  fi
  if ad_guard_local_path "$path"; then
    printf 'FAIL guards-ad: machine-local, scratch, or /tmp path in adaptive benchmark section\n' >&2
    bad=1
  fi
  if ad_guard_escape "$path"; then
    printf 'FAIL guards-ad: escape artifact in adaptive benchmark section\n' >&2
    bad=1
  fi
  if ad_guard_measured_assertion "$path"; then
    printf 'FAIL guards-ad: declared measured assertion in adaptive benchmark section\n' >&2
    bad=1
  fi
  return "$bad"
}
ad_tmp="$(mktemp -d)"
ad_control_fail=0
ad_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = dirty-fail ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then ok=0; fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then ok=0; fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-ad: %s detector result unexpected\n' "$name" >&2
    ad_control_fail=1
    return 0
  fi
  printf 'PASS self-control-ad: %s\n' "$name"
}
ad_clean="$ad_tmp/clean.md"
cp -- "$doc" "$ad_clean"
if grep -qF -- "$ad_h" "$ad_clean"; then
  ad_control_check clean-heading ad_check_heading "$ad_clean" "$ad_clean" clean-pass
  ad_control_check clean-facts ad_check_facts "$ad_clean" "$ad_clean" clean-pass
  ad_control_check clean-peer-unchanged ad_check_peer_unchanged "$ad_clean" "$ad_clean" clean-pass
  ad_control_check clean-table ad_check_table "$ad_clean" "$ad_clean" clean-pass
  ad_control_check clean-guards ad_check_guards "$ad_clean" "$ad_clean" clean-pass
  awk -v h="$ad_h" '$0 == h {next} {print}' "$ad_clean" >"$ad_tmp/dirty-missing-heading.md"
  ad_control_check missing-heading ad_check_heading "$ad_tmp/dirty-missing-heading.md" "$ad_clean" dirty-fail
  awk -v h="$ad_h" -v tc="$tc_h" '$0 == h {next} {if ($0 == tc && !done) {print h; done=1} print}' \
    "$ad_clean" >"$ad_tmp/dirty-before-tls.md"
  ad_control_check wrong-order-before-tls ad_check_heading "$ad_tmp/dirty-before-tls.md" "$ad_clean" dirty-fail
  awk -v h="$ad_h" -v nr="$h2nr_h" '$0 == h {next} {print; if ($0 == nr && !done) {print h; done=1}}' \
    "$ad_clean" >"$ad_tmp/dirty-after-h2nr.md"
  ad_control_check wrong-order-after-h2nr ad_check_heading "$ad_tmp/dirty-after-h2nr.md" "$ad_clean" dirty-fail
  nv_remove_literal '2026-12-24T18:57:09Z' "$ad_clean" "$ad_tmp/dirty-fact.md"
  ad_control_check missing-fact ad_check_facts "$ad_tmp/dirty-fact.md" "$ad_clean" dirty-fail
  nv_remove_literal 'f22bbef8262caf1390dafa546ede01166ed2d74a3f0fd574314973d5221f8172' "$ad_clean" "$ad_tmp/dirty-provenance.md"
  ad_control_check missing-provenance ad_check_facts "$ad_tmp/dirty-provenance.md" "$ad_clean" dirty-fail
  awk -v h="$ad_h" -v old='734f13a8a2852f54c1d6f44269340a4961dcc4f7c907a9b463625abe70e8af83' \
    -v new='1111111111111111111111111111111111111111111111111111111111111111' '
    $0 == h {on=1}
    on && /^## / && $0 != h {on=0}
    on && index($0, old) { sub(old, new) }
    {print}
  ' "$ad_clean" >"$ad_tmp/dirty-peer-sha.md"
  ad_control_check changed-peer-sha ad_check_peer_unchanged "$ad_tmp/dirty-peer-sha.md" "$ad_clean" dirty-fail
  awk -v hdr="$ad_table_header" '
    $0 == hdr { print; if ((getline sep) > 0) print sep; if ((getline row) > 0) next; next }
    { print }
  ' "$ad_clean" >"$ad_tmp/dirty-table-row.md"
  ad_control_check missing-table-row ad_check_table "$ad_tmp/dirty-table-row.md" "$ad_clean" dirty-fail
  nv_remove_literal 'req/s; completed / wall_s' "$ad_clean" "$ad_tmp/dirty-table-construction.md"
  ad_control_check missing-row-construction ad_check_table "$ad_tmp/dirty-table-construction.md" "$ad_clean" dirty-fail
  awk '/^\| adaptive-h1-tls-c8 \|/{sub(/^\| adaptive-h1-tls-c8 \|/,"| adaptive-h1-tls-cX |")} {print}' \
    "$ad_clean" >"$ad_tmp/dirty-arm-name.md"
  ad_control_check unexpected-arm-row ad_check_table "$ad_tmp/dirty-arm-name.md" "$ad_clean" dirty-fail
  awk -v h="$ad_h" '$0 == h {print; print "synthetic planner note"; next} {print}' "$ad_clean" >"$ad_tmp/dirty-vocab.md"
  ad_control_check section-vocab ad_check_guards "$ad_tmp/dirty-vocab.md" "$ad_clean" dirty-fail
  awk -v h="$ad_h" '$0 == h {print; print "synthetic /tmp/example"; next} {print}' "$ad_clean" >"$ad_tmp/dirty-path.md"
  ad_control_check section-local-path ad_check_guards "$ad_tmp/dirty-path.md" "$ad_clean" dirty-fail
  awk -v h="$ad_h" -v e='\\u2014' '$0 == h {print; print e; next} {print}' "$ad_clean" >"$ad_tmp/dirty-escape.md"
  ad_control_check section-escape ad_check_guards "$ad_tmp/dirty-escape.md" "$ad_clean" dirty-fail
  awk -v h="$ad_h" '$0 == h {print; print "the benchmark asserts measured values"; next} {print}' "$ad_clean" >"$ad_tmp/dirty-measured-assertion.md"
  ad_control_check section-measured-assertion ad_check_guards "$ad_tmp/dirty-measured-assertion.md" "$ad_clean" dirty-fail
fi
if [ "$ad_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-ad: adaptive benchmark section detector controls failed\n' >&2
  fail=1
fi
rm -rf -- "$ad_tmp"

ad_group_fail=0
if ! ad_check_heading "$doc"; then
  fail=1
  ad_group_fail=1
fi
if ! ad_check_facts "$doc"; then
  fail=1
  ad_group_fail=1
fi
if ! ad_check_peer_unchanged "$doc"; then
  fail=1
  ad_group_fail=1
fi
if ! ad_check_table "$doc"; then
  fail=1
  ad_group_fail=1
fi
if ! ad_check_guards "$doc"; then
  fail=1
  ad_group_fail=1
fi
if [ "$ad_group_fail" -eq 0 ]; then
  printf 'PASS section-ad: adaptive ALPN benchmark heading, construction/host/command/provenance/limits/cadence facts, unchanged peer sha256 relation, 4-row table with row-local unit/construction cells, and section guards present\n'
fi

# --- Recorded workstation development-loop HTTP/3 end-to-end client benchmark section ---
h3e2e_pure_heading='## Recorded workstation development-loop HTTP/3 pure-codec microbenchmarks'
h3e2e_heading='## Recorded workstation development-loop HTTP/3 end-to-end client benchmark (leanin-quic c0e1c747, provisional)'
h3e2e_hist_heading='## Historical benchmark naming'
h3e2e_lakefile='packages/transport-quic/lakefile.lean'
h3e2e_quic_pin="$(sed -n 's/.*require «quic-driver» from git "[^"]*" @ "\([^"]*\)".*/\1/p' "$h3e2e_lakefile" | head -n 1)"
h3e2e_pin_provisional=0
if [ "$h3e2e_quic_pin" = "c0e1c747cc8051aea057573b5f2c1610e278fc1a" ]; then
  h3e2e_pin_provisional=1
fi
h3e2e_table_header='| Round | Scenario | Arm | Concurrency | Requests | Completed | Failed | Cancelled | Deadline exceeded | Reset | Body bytes | Upload bytes | Wall s (s) | Req/s (req/s) | Req/s unit and construction | MiB/s (MiB/s) | MiB/s unit and construction | p50_us (us) | p99_us (us) | Latency unit and construction | handshake_us (us) | Handshake unit and construction | Connections | Handshakes | Client CPU (s) | Client CPU unit and construction | Client RSS peak (KiB) | Client RSS unit and construction | Execution | Pin status |'
h3e2e_peer_header='| Round | Accepted connections | Requests | Request body bytes | Response body bytes | Resets | Stops | Peer CPU (s) | Peer CPU unit and construction | Peer RSS peak (KiB) | Peer RSS unit and construction |'
h3e2e_section() {
  awk -v h="$h3e2e_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$1"
}
h3e2e_section_flat() {
  h3e2e_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
h3e2e_line_of() {
  awk -v h="$1" '$0 == h {print NR; exit}' "$2"
}
h3e2e_section_rows() {
  local path="$1" header="$2"
  awk -v h="$h3e2e_heading" -v hdr="$header" '
    $0 == h {sec=1; next}
    sec && /^## / {exit}
    sec && $0 == hdr {on=1; next}
    on && /^\|/ {
      if ($0 ~ /^\|[[:space:]]*:?-+:?([[:space:]]*\|[[:space:]]*:?-+:?)*[[:space:]]*\|$/) next
      print
      next
    }
    on {exit}
  ' "$path"
}
h3e2e_final_heading_of() {
  grep -E '^## Recorded workstation development-loop HTTP/3 end-to-end client benchmark \(.*final\)$' "$1" |
    grep -vF 'provisional' | head -n 1
}
h3e2e_final_section_rows() {
  local path="$1" header="$2" final_heading
  final_heading="$(h3e2e_final_heading_of "$path" || true)"
  [ -n "$final_heading" ] || return 0
  awk -v h="$final_heading" -v hdr="$header" '
    $0 == h {sec=1; next}
    sec && /^## / {exit}
    sec && $0 == hdr {on=1; next}
    on && /^\|/ {
      if ($0 ~ /^\|[[:space:]]*:?-+:?([[:space:]]*\|[[:space:]]*:?-+:?)*[[:space:]]*\|$/) next
      print
      next
    }
    on {exit}
  ' "$path"
}
h3e2e_required_facts() {
  cat <<'H3E2E_FACTS'
heading-token@@@HTTP/3 end-to-end client benchmark
provisional@@@provisional
pending-final@@@pending-final
pin-short@@@leanin-quic c0e1c747
pin-full@@@c0e1c747cc8051aea057573b5f2c1610e278fc1a
pin-status@@@pin_status=provisional
host@@@Host
kernel@@@kernel
cpu@@@CPU
lean@@@Lean
git-head@@@git head
load@@@load
pins-leanin@@@leanin v0.30.0
pins-tls@@@sc_tls v0.8.0
pins-crypto@@@sc-crypto-ffi v0.2.0
certs-runtime@@@runtime-generated
certs-ca@@@loopback CA
certs-dns@@@DNS:localhost
certs-mtls@@@mTLS
peer-owned@@@benchmark-owned
peer-loopback@@@loopback-only
peer-independent@@@not an independent HTTP/3 implementation
qpack@@@QPACK
qpack-static@@@static-table/literal-only
lane@@@one owner lane
processes@@@separate client and peer processes
workload-requests@@@requests=10
workload-warmup@@@warmup=0
workload-rounds@@@rounds=1
workload-large@@@large-mib 1,4
workload-idle@@@idle-ms 10
workload-timeout@@@timeout-seconds 600
command@@@nix develop "path:$PWD" -c bash bench/scripts/run-h3-client-bench.sh
provenance-sha@@@sha256
provenance-script@@@bench/scripts/run-h3-client-bench.sh
provenance-sources@@@packages/transport-quic/bench/
raw@@@bench/results/
schema-meta@@@h3bench-meta
schema-peer@@@h3bench-peer
scenario-handshake@@@handshake
scenario-small@@@small-request
scenario-concurrent@@@concurrent
scenario-large@@@large-body
scenario-paused@@@paused-backpressure
scenario-upload@@@upload-flow-control
scenario-cancel@@@cancel-deadline-reset
scenario-reuse@@@reuse-idle
metric-p50@@@p50_us
metric-p99@@@p99_us
metric-handshake@@@handshake_us
metric-req@@@req_per_s
metric-mib@@@mib_per_s
metric-client-cpu@@@client_cpu_s
metric-peer-cpu@@@peer_cpu_s
metric-client-rss@@@client_rss_peak_kib
metric-peer-rss@@@peer_rss_peak_kib
unit-req@@@req/s; completed / wall_s
unit-mib@@@MiB/s; body_bytes / wall_s / 1048576
unit-latency@@@us; nearest-rank ceil(p/100*n) over per-request durations from just before openRequest until the terminal event
unit-handshake@@@us; around Client.start
unit-client-cpu@@@s; /proc/self/stat utime+stime delta over the measured window
unit-client-rss@@@KiB; /proc/self/status VmHWM
unit-peer-cpu@@@s; /proc/<peer_pid>/stat delta over the measured pass
unit-peer-rss@@@KiB; /proc/<peer_pid>/status VmHWM at round end
h1h2-cite@@@Recorded HTTPS/TLS client H2 vs H1 benchmark
h1h2-not-apples@@@not an apples-to-apples
h1h2-tcp@@@TCP+TLS
h1h2-udp@@@UDP+QUIC
h1h2-peer@@@C TLS peer
h1h2-hpack@@@HPACK
limits-independent@@@no independent HTTP/3 peer
limits-22@@@leanin-quic#22
limits-quadratic@@@quadratic
limits-16mib@@@16 MiB
limits-16mib-supported@@@supported but not recorded
limits-paused@@@paused 4 MiB
limits-80s@@@80 s
limits-datagram@@@maxDatagramSize
limits-pacing@@@pacing
limits-retry@@@retry
limits-254@@@#254
limits-congestion@@@congestion
limits-no-threshold@@@no thresholds
limits-not-reference@@@not reference-instance
cadence@@@re-measure this section when
cadence-adapter@@@adapter
cadence-h3@@@Http.H3
cadence-pins@@@leanin-quic pin
cadence-peer@@@benchmark peer
H3E2E_FACTS
}
h3e2e_check_headings() {
  local path="$1" pure_count prov_count pure_line prov_line hist_line final_count final_line final_heading
  pure_count="$(grep -cxF -- "$h3e2e_pure_heading" "$path" || true)"
  prov_count="$(grep -cxF -- "$h3e2e_heading" "$path" || true)"
  if [ "${pure_count:-0}" -ne 1 ]; then
    printf 'FAIL headings-h3e2e: pure-codec HTTP/3 heading appears %s times, expected exactly 1\n' "${pure_count:-0}" >&2
    return 1
  fi
  if [ "${prov_count:-0}" -ne 1 ]; then
    printf 'FAIL headings-h3e2e: provisional HTTP/3 end-to-end heading appears %s times, expected exactly 1\n' "${prov_count:-0}" >&2
    return 1
  fi
  pure_line="$(h3e2e_line_of "$h3e2e_pure_heading" "$path")"
  prov_line="$(h3e2e_line_of "$h3e2e_heading" "$path")"
  hist_line="$(h3e2e_line_of "$h3e2e_hist_heading" "$path")"
  if [ -z "$pure_line" ] || [ -z "$prov_line" ] || [ -z "$hist_line" ] ||
    [ "$pure_line" -ge "$prov_line" ] || [ "$prov_line" -ge "$hist_line" ]; then
    printf 'FAIL headings-h3e2e: provisional end-to-end heading not ordered after pure-codec HTTP/3 and before Historical benchmark naming\n' >&2
    return 1
  fi
  final_count="$(grep -E '^## Recorded workstation development-loop HTTP/3 end-to-end client benchmark \(.*final\)$' "$path" |
    grep -vF 'provisional' | awk 'END {print NR}')"
  if [ "$h3e2e_pin_provisional" -eq 1 ]; then
    if [ "${final_count:-0}" -ne 0 ]; then
      printf 'FAIL headings-h3e2e: final heading present while lakefile pins leanin-quic c0e1c747\n' >&2
      return 1
    fi
    if ! h3e2e_section "$path" | grep -qiF -- 'pending-final'; then
      printf 'FAIL headings-h3e2e: provisional section lacks explicit pending-final note\n' >&2
      return 1
    fi
  else
    if [ "${final_count:-0}" -ne 1 ]; then
      printf 'FAIL headings-h3e2e: lakefile pin moved past c0e1c747 but final heading count is %s, expected 1\n' "${final_count:-0}" >&2
      return 1
    fi
    final_heading="$(grep -E '^## Recorded workstation development-loop HTTP/3 end-to-end client benchmark \(.*final\)$' "$path" |
      grep -vF 'provisional' | head -n 1)"
    final_line="$(h3e2e_line_of "$final_heading" "$path")"
    if [ -z "$final_line" ] || [ "$final_line" -le "$prov_line" ] || [ "$final_line" -ge "$hist_line" ]; then
      printf 'FAIL headings-h3e2e: final end-to-end heading not ordered between provisional heading and Historical benchmark naming\n' >&2
      return 1
    fi
    local final_body final_needle
    final_body="$(awk -v h="$final_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path")"
    for final_needle in 'pin_status=final' 'sha256' 'h3bench'; do
      if ! printf '%s' "$final_body" | grep -qF -- "$final_needle"; then
        printf 'FAIL headings-h3e2e: final section lacks %s\n' "$final_needle" >&2
        return 1
      fi
    done
  fi
  return 0
}
h3e2e_check_provisional_facts() {
  local path="$1" flat line needle label bad=0
  flat="$(h3e2e_section_flat "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-h3e2e: provisional end-to-end benchmark section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if ! printf '%s' "$flat" | grep -qiF -- "$needle"; then
      printf 'FAIL facts-h3e2e: missing %s (%s)\n' "$label" "$needle" >&2
      bad=1
    fi
  done <<<"$(h3e2e_required_facts)"
  return "$bad"
}
h3e2e_check_table() {
  local path="$1" rows count row needle rows_flat missing
  if ! h3e2e_section "$path" | grep -qxF -- "$h3e2e_table_header"; then
    printf 'FAIL tables-h3e2e: h3bench table header missing or altered\n' >&2
    return 1
  fi
  if ! h3e2e_section "$path" | grep -qxF -- "$h3e2e_peer_header"; then
    printf 'FAIL tables-h3e2e: h3bench-peer table header missing or altered\n' >&2
    return 1
  fi
  rows="$(h3e2e_section_rows "$path" "$h3e2e_table_header")"
  count="$(printf '%s\n' "$rows" | grep -c '^|' || true)"
  if [ "${count:-0}" -lt 14 ]; then
    printf 'FAIL tables-h3e2e: h3bench table has %s data rows, expected at least 14\n' "${count:-0}" >&2
    return 1
  fi
  missing=0
  while IFS= read -r row; do
    [ -z "$row" ] && continue
    if ! [[ $row =~ ^\|[[:space:]]*[0-9]+[[:space:]]*\| ]]; then
      missing=$((missing + 1))
      continue
    fi
    for needle in \
      'req/s; completed / wall_s' \
      'MiB/s; body_bytes / wall_s / 1048576' \
      'us; nearest-rank ceil(p/100*n) over per-request durations from just before openRequest until the terminal event' \
      'us; around Client.start' \
      's; /proc/self/stat utime+stime delta over the measured window' \
      'KiB; /proc/self/status VmHWM' \
      '| native | provisional |'; do
      if [[ $row != *"$needle"* ]]; then
        missing=$((missing + 1))
        break
      fi
    done
  done <<<"$rows"
  if [ "$missing" -ne 0 ]; then
    printf 'FAIL tables-h3e2e: %s h3bench data rows lack a numeric start or row-local unit/construction cell\n' "$missing" >&2
    return 1
  fi
  rows_flat=" $(printf '%s\n' "$rows" | tr '\n' ' ') "
  for needle in \
    '| handshake |' '| small-request |' '| concurrent | c1 |' '| concurrent | c4 |' \
    '| concurrent | c16 |' '| concurrent | c32 |' '| large-body | 1mib |' '| large-body | 4mib |' \
    '| paused-backpressure | paused |' '| upload-flow-control | upload |' \
    '| cancel-deadline-reset | cancel |' '| cancel-deadline-reset | deadline |' \
    '| cancel-deadline-reset | reset |' '| reuse-idle | reuse |'; do
    if [[ $rows_flat != *"$needle"* ]]; then
      printf 'FAIL tables-h3e2e: missing recorded row for %s\n' "$needle" >&2
      return 1
    fi
  done
  if [[ $rows_flat == *'| 16mib |'* ]]; then
    printf 'FAIL tables-h3e2e: provisional table records a 16mib row, but the 16 MiB arm is supported and not recorded\n' >&2
    return 1
  fi
  rows="$(h3e2e_section_rows "$path" "$h3e2e_peer_header")"
  count="$(printf '%s\n' "$rows" | grep -c '^|' || true)"
  if [ "${count:-0}" -lt 1 ]; then
    printf 'FAIL tables-h3e2e: h3bench-peer table has no data rows\n' >&2
    return 1
  fi
  while IFS= read -r row; do
    [ -z "$row" ] && continue
    if ! [[ $row =~ ^\|[[:space:]]*[0-9]+[[:space:]]*\| ]] ||
      [[ $row != *'s; /proc/<peer_pid>/stat delta over the measured pass'* ]] ||
      [[ $row != *'KiB; /proc/<peer_pid>/status VmHWM at round end'* ]]; then
      printf 'FAIL tables-h3e2e: h3bench-peer row lacks numeric start or row-local CPU/RSS unit and construction cells\n' >&2
      return 1
    fi
  done <<<"$rows"
  return 0
}
h3e2e_check_final() {
  local path="$1" final_heading final_body rows count row
  final_heading="$(h3e2e_final_heading_of "$path" || true)"
  if [ -z "$final_heading" ]; then
    printf 'FAIL final-h3e2e: final end-to-end heading missing while lakefile pin is not c0e1c747\n' >&2
    return 1
  fi
  final_body="$(awk -v h="$final_heading" '$0 == h {on=1; next} on && /^## / {exit} on' "$path")"
  if ! printf '%s\n' "$final_body" | grep -qxF -- "$h3e2e_table_header"; then
    printf 'FAIL final-h3e2e: final h3bench table header missing or altered\n' >&2
    return 1
  fi
  if ! printf '%s\n' "$final_body" | grep -qxF -- "$h3e2e_peer_header"; then
    printf 'FAIL final-h3e2e: final h3bench-peer table header missing or altered\n' >&2
    return 1
  fi
  rows="$(h3e2e_final_section_rows "$path" "$h3e2e_table_header")"
  count="$(printf '%s\n' "$rows" | grep -c '^|' || true)"
  if [ "${count:-0}" -lt 14 ]; then
    printf 'FAIL final-h3e2e: final h3bench table has %s data rows, expected at least 14\n' "${count:-0}" >&2
    return 1
  fi
  while IFS= read -r row; do
    [ -z "$row" ] && continue
    if [[ $row =~ \|[[:space:]]*provisional[[:space:]]*\| ]]; then
      printf 'FAIL final-h3e2e: final h3bench table contains a provisional-labelled data row\n' >&2
      return 1
    fi
    if [[ ! $row =~ \|[[:space:]]*final[[:space:]]*\|[[:space:]]*$ ]]; then
      printf 'FAIL final-h3e2e: final h3bench data row does not end with | final |\n' >&2
      return 1
    fi
  done <<<"$rows"
  if ! printf '%s\n' "$final_body" | grep -qF -- 'bench/scripts/run-h3-client-bench.sh'; then
    printf 'FAIL final-h3e2e: final section lacks runner path provenance\n' >&2
    return 1
  fi
  if ! printf '%s\n' "$final_body" | grep -qF -- 'nix develop "path:$PWD" -c bash bench/scripts/run-h3-client-bench.sh'; then
    printf 'FAIL final-h3e2e: final section lacks rerun command provenance\n' >&2
    return 1
  fi
  if [ -z "$h3e2e_quic_pin" ] || ! printf '%s\n' "$final_body" | grep -qF -- "$h3e2e_quic_pin"; then
    printf 'FAIL final-h3e2e: final section lacks the final lakefile pin %s\n' "$h3e2e_quic_pin" >&2
    return 1
  fi
  return 0
}
h3e2e_guard_process_vocab() {
  h3e2e_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
h3e2e_guard_local_path() {
  h3e2e_section "$1" | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/' -e '/tmp/'
}
h3e2e_guard_escape() {
  h3e2e_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
h3e2e_guard_threshold_claim() {
  h3e2e_section_flat "$1" | grep -qiE '\b(row|rows|result|results|benchmark|benchmarks|upload|download|throughput|latency|handshake|req_per_s|mib_per_s|p50|p99|cpu|rss)\b[^.]{0,100}\b(must|should|shall) (be|stay|remain) (above|below|under|at least|at most|over|exceed)\b|\b(must|should|shall) (be|stay|remain) (above|below|under|at least|at most|over|exceed)\b[^.]{0,100}\b(threshold|MiB/s|req/s|us|ns|%)|\bfails? (when|if)\b[^.]{0,160}\b(above|below|under|at least|at most)\b'
}
h3e2e_guard_public_network_claim() {
  h3e2e_section_flat "$1" | grep -qiE '\b(runs?|benchmarks?|measures?|executes?) (over|on|against|through) (a |an |the )?(public (network|internet)|remote public)|\bpublic (network|internet)\b[^.]{0,80}\b(HTTP/3 )?(server|endpoint)\b'
}
h3e2e_guard_measured_assertion() {
  h3e2e_section "$1" | grep -qiE '\b(asserts? (a |an )?measured|measured (value|values?) (are|is) asserted)\b'
}
h3e2e_check_guards() {
  local path="$1" bad=0
  if [ -z "$(h3e2e_section "$path")" ]; then
    printf 'FAIL guards-h3e2e: end-to-end benchmark section missing or empty\n' >&2
    return 1
  fi
  if h3e2e_guard_process_vocab "$path"; then
    printf 'FAIL guards-h3e2e: process or plan vocabulary in end-to-end benchmark section\n' >&2
    bad=1
  fi
  if h3e2e_guard_local_path "$path"; then
    printf 'FAIL guards-h3e2e: machine-local, scratch, or /tmp path in end-to-end benchmark section\n' >&2
    bad=1
  fi
  if h3e2e_guard_escape "$path"; then
    printf 'FAIL guards-h3e2e: escape artifact in end-to-end benchmark section\n' >&2
    bad=1
  fi
  if h3e2e_guard_threshold_claim "$path"; then
    printf 'FAIL guards-h3e2e: threshold claim in end-to-end benchmark section\n' >&2
    bad=1
  fi
  if h3e2e_guard_public_network_claim "$path"; then
    printf 'FAIL guards-h3e2e: public-network claim in end-to-end benchmark section\n' >&2
    bad=1
  fi
  if h3e2e_guard_measured_assertion "$path"; then
    printf 'FAIL guards-h3e2e: declared measured assertion in end-to-end benchmark section\n' >&2
    bad=1
  fi
  return "$bad"
}
h3e2e_tmp="$(mktemp -d)"
h3e2e_control_fail=0
h3e2e_check_control() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = dirty-fail ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then ok=0; fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then ok=0; fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-h3e2e: %s detector result unexpected\n' "$name" >&2
    h3e2e_control_fail=1
    return 0
  fi
  printf 'PASS self-control-h3e2e: %s\n' "$name"
}
h3e2e_absence_control() {
  local name="$1" detector="$2" dirty="$3" clean="$4" ok=1
  if ! "$detector" "$dirty" >/dev/null 2>&1; then ok=0; fi
  if "$detector" "$clean" >/dev/null 2>&1; then ok=0; fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-h3e2e: %s detector result unexpected\n' "$name" >&2
    h3e2e_control_fail=1
    return 0
  fi
  printf 'PASS self-control-h3e2e: %s\n' "$name"
}
h3e2e_clean="$h3e2e_tmp/clean.md"
cp -- "$doc" "$h3e2e_clean"
if grep -qF -- "$h3e2e_heading" "$h3e2e_clean"; then
  h3e2e_check_control clean-headings h3e2e_check_headings "$h3e2e_clean" "$h3e2e_clean" clean-pass
  h3e2e_check_control clean-facts h3e2e_check_provisional_facts "$h3e2e_clean" "$h3e2e_clean" clean-pass
  h3e2e_check_control clean-table h3e2e_check_table "$h3e2e_clean" "$h3e2e_clean" clean-pass
  h3e2e_check_control clean-guards h3e2e_check_guards "$h3e2e_clean" "$h3e2e_clean" clean-pass
  awk -v h="$h3e2e_heading" '$0 == h {next} {print}' "$h3e2e_clean" >"$h3e2e_tmp/dirty-missing-section.md"
  h3e2e_check_control missing-section h3e2e_check_headings "$h3e2e_tmp/dirty-missing-section.md" "$h3e2e_clean" dirty-fail
  awk -v h="$h3e2e_heading" '$0 == h {print "## Recorded workstation development-loop HTTP/3 end-to-end client benchmark (leanin-quic c0e1c747, pending)"; next} {print}' \
    "$h3e2e_clean" >"$h3e2e_tmp/dirty-missing-provisional-label.md"
  h3e2e_check_control missing-provisional-label h3e2e_check_headings "$h3e2e_tmp/dirty-missing-provisional-label.md" "$h3e2e_clean" dirty-fail
  nv_remove_literal 'req/s; completed / wall_s' "$h3e2e_clean" "$h3e2e_tmp/dirty-missing-unit.md"
  h3e2e_check_control missing-unit-construction h3e2e_check_table "$h3e2e_tmp/dirty-missing-unit.md" "$h3e2e_clean" dirty-fail
  if [ "$h3e2e_pin_provisional" -eq 1 ]; then
    awk -v h="$h3e2e_hist_heading" -v f='## Recorded workstation development-loop HTTP/3 end-to-end client benchmark (leanin-quic bumped, final)' \
      '$0 == h {print f; print ""} {print}' "$h3e2e_clean" >"$h3e2e_tmp/dirty-fake-final.md"
    h3e2e_check_control fake-final-on-provisional-pin h3e2e_check_headings "$h3e2e_tmp/dirty-fake-final.md" "$h3e2e_clean" dirty-fail
  else
    h3e2e_check_control clean-final h3e2e_check_final "$h3e2e_clean" "$h3e2e_clean" clean-pass
    final_heading="$(h3e2e_final_heading_of "$h3e2e_clean" || true)"
    awk -v h="$final_heading" -v hdr="$h3e2e_table_header" '
      $0 == h {in_final=1; next}
      in_final && /^## / {in_final=0}
      in_final && $0 == hdr {next}
      {print}
    ' "$h3e2e_clean" >"$h3e2e_tmp/dirty-final-missing-table.md"
    h3e2e_check_control final-missing-table h3e2e_check_final \
      "$h3e2e_tmp/dirty-final-missing-table.md" "$h3e2e_clean" dirty-fail
    awk -v h="$final_heading" '
      $0 == h {in_final=1; print; next}
      in_final && /^## / {in_final=0}
      in_final && !changed && $0 ~ /\| final \|$/ {
        sub(/\|[[:space:]]*final[[:space:]]*\|$/, "| provisional |")
        changed=1
      }
      {print}
    ' "$h3e2e_clean" >"$h3e2e_tmp/dirty-final-provisional-row.md"
    h3e2e_check_control final-provisional-row h3e2e_check_final \
      "$h3e2e_tmp/dirty-final-provisional-row.md" "$h3e2e_clean" dirty-fail
    awk -v h="$final_heading" -v pin="$h3e2e_quic_pin" '
      $0 == h {in_final=1; print; next}
      in_final && /^## / {in_final=0}
      in_final && ($0 ~ /bench\/scripts\/run-h3-client-bench\.sh/ || index($0, pin) > 0) {next}
      {print}
    ' "$h3e2e_clean" >"$h3e2e_tmp/dirty-final-missing-rerun-provenance.md"
    h3e2e_check_control final-missing-rerun-provenance h3e2e_check_final \
      "$h3e2e_tmp/dirty-final-missing-rerun-provenance.md" "$h3e2e_clean" dirty-fail
  fi
  awk -v h="$h3e2e_heading" '$0 == h {print; print "The upload row must stay above 100 MiB/s."; next} {print}' \
    "$h3e2e_clean" >"$h3e2e_tmp/dirty-threshold.md"
  h3e2e_absence_control threshold-claim h3e2e_guard_threshold_claim "$h3e2e_tmp/dirty-threshold.md" "$h3e2e_clean"
  awk -v h="$h3e2e_heading" '$0 == h {print; print "The benchmark runs against a public internet HTTP/3 server."; next} {print}' \
    "$h3e2e_clean" >"$h3e2e_tmp/dirty-public-network.md"
  h3e2e_absence_control public-network-claim h3e2e_guard_public_network_claim "$h3e2e_tmp/dirty-public-network.md" "$h3e2e_clean"
  awk -v h="$h3e2e_heading" '$0 == h {print; print "synthetic planner note"; next} {print}' \
    "$h3e2e_clean" >"$h3e2e_tmp/dirty-vocab.md"
  h3e2e_absence_control process-vocabulary h3e2e_guard_process_vocab "$h3e2e_tmp/dirty-vocab.md" "$h3e2e_clean"
  awk -v h="$h3e2e_heading" '$0 == h {print; print "synthetic /tmp/example path"; next} {print}' \
    "$h3e2e_clean" >"$h3e2e_tmp/dirty-local-path.md"
  h3e2e_absence_control local-path h3e2e_guard_local_path "$h3e2e_tmp/dirty-local-path.md" "$h3e2e_clean"
  awk -v h="$h3e2e_heading" -v e='\\u2014' '$0 == h {print; print e; next} {print}' \
    "$h3e2e_clean" >"$h3e2e_tmp/dirty-escape.md"
  h3e2e_absence_control escape-artifact h3e2e_guard_escape "$h3e2e_tmp/dirty-escape.md" "$h3e2e_clean"
  awk -v h="$h3e2e_heading" '$0 == h {print; print "the benchmark asserts measured values"; next} {print}' \
    "$h3e2e_clean" >"$h3e2e_tmp/dirty-measured-assertion.md"
  h3e2e_absence_control measured-assertion h3e2e_guard_measured_assertion \
    "$h3e2e_tmp/dirty-measured-assertion.md" "$h3e2e_clean"
fi
if [ "$h3e2e_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-h3e2e: end-to-end benchmark section detector controls failed\n' >&2
  fail=1
fi
rm -rf -- "$h3e2e_tmp"

h3e2e_group_fail=0
if ! h3e2e_check_headings "$doc"; then
  fail=1
  h3e2e_group_fail=1
fi
if ! h3e2e_check_provisional_facts "$doc"; then
  fail=1
  h3e2e_group_fail=1
fi
if ! h3e2e_check_table "$doc"; then
  fail=1
  h3e2e_group_fail=1
fi
if [ "$h3e2e_pin_provisional" -eq 0 ]; then
  if ! h3e2e_check_final "$doc"; then
    fail=1
    h3e2e_group_fail=1
  fi
fi
if ! h3e2e_check_guards "$doc"; then
  fail=1
  h3e2e_group_fail=1
fi
if [ "$h3e2e_group_fail" -eq 0 ]; then
  if [ "$h3e2e_pin_provisional" -eq 0 ]; then
    printf 'PASS section-h3e2e: provisional and final HTTP/3 end-to-end client benchmark headings, construction/provenance/command facts, 14-row h3bench tables with row-local units and constructions, final exact table headers, final-labelled data rows and rerun provenance, peer summary tables, H1/H2 and limit facts, cadence, and section guards present\n'
  else
    printf 'PASS section-h3e2e: provisional HTTP/3 end-to-end client benchmark heading order, construction/provenance/command facts, 14-row h3bench and peer summary tables with row-local units and constructions, H1/H2 and limit facts, cadence, and section guards present\n'
  fi
fi

# --- Recorded workstation development-loop mixed HTTP/2 and HTTP/1.1 client benchmark section ---
mx_h_prefix='## Recorded workstation development-loop mixed HTTP/2 and HTTP/1.1 client benchmark'
mx_section() {
  awk -v p="$mx_h_prefix" 'index($0, p) == 1 {on=1; next} on && /^## / {exit} on' "$1"
}
mx_section_flat() {
  mx_section "$1" | tr '\n' ' ' | tr -s '[:space:]' ' '
}
mx_check_heading() {
  local path="$1" count
  count="$(awk -v p="$mx_h_prefix" 'index($0, p) == 1 {n++} END {print n+0}' "$path")"
  if [ "${count:-0}" -ne 1 ]; then
    printf 'FAIL headings-mx: mixed benchmark section heading prefix appears %s times, expected exactly 1\n' "${count:-0}" >&2
    return 1
  fi
  if [ -z "$(mx_section "$path")" ]; then
    printf 'FAIL headings-mx: mixed benchmark section missing or empty\n' >&2
    return 1
  fi
  return 0
}
mx_required_facts() {
  cat <<'MX_FACTS'
script@@@bench/scripts/run-client-h2-mixed-bench.sh
peer@@@bench/scripts/http2-mixed-peer.c
driver@@@bench/scripts/client-h2-mixed-driver.lean
shape@@@bench/contracts/h2-client-flow-shape.sh
meta-row@@@h2mixmeta
mix-row@@@h2mix
script-sha@@@script_sha256
driver-sha@@@driver_sha256
peer-sha@@@peer_sha256
git-head@@@git_head
certs@@@certs=generated
public-network@@@public_network=none
execution@@@execution=interpreted
out@@@--out
loopback-addr@@@127.0.0.1
flock@@@flock /run/current-system/sw/bin/flock /tmp/maren-heavy-build.lock
p50@@@p50_us
p99@@@p99_us
ttfb-p50@@@ttfb_p50_us
ttfb-p99@@@ttfb_p99_us
connections@@@connections
peer-bytes@@@peer_bytes
stream-window@@@h2_stream_window
connection-window@@@h2_connection_window
update-threshold@@@h2_update_threshold
coalesce@@@coalesce_chunk_size
loopback@@@loopback
runtime-generated@@@runtime-generated
openssl@@@openssl
MX_FACTS
}
mx_check_facts() {
  local path="$1" flat line needle label bad=0
  flat="$(mx_section_flat "$path")"
  if [ -z "$flat" ]; then
    printf 'FAIL facts-mx: mixed benchmark section missing or empty\n' >&2
    return 1
  fi
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    label="${line%%@@@*}"
    needle="${line#*@@@}"
    if [[ $flat != *"$needle"* ]]; then
      printf 'FAIL facts-mx: missing %s (%s)\n' "$label" "$needle" >&2
      bad=1
    fi
  done <<<"$(mx_required_facts)"
  if ! mx_section "$path" | grep -qiE 're-measure'; then
    printf 'FAIL facts-mx: missing re-measure cadence wording\n' >&2
    bad=1
  fi
  if ! mx_section "$path" | grep -qiE 'no thresholds|never asserted|not asserted|no measured threshold'; then
    printf 'FAIL facts-mx: missing no-thresholds wording\n' >&2
    bad=1
  fi
  if ! mx_section "$path" | grep -qiE 'runtime-generated|openssl'; then
    printf 'FAIL facts-mx: missing runtime-generated/openssl certificate wording\n' >&2
    bad=1
  fi
  return "$bad"
}
mx_row_count() {
  mx_section "$1" | awk '
    /^\| row \| workers \| concurrency \|/ { in_table = 1; next }
    in_table && /^\|/ {
      if ($0 ~ /^\|[[:space:]]*:?-+:?([[:space:]]*\|[[:space:]]*:?-+:?)*[[:space:]]*\|$/) next
      count++
      next
    }
    in_table { in_table = 0 }
    END { print count + 0 }
  '
}
mx_check_rows() {
  local path="$1" count
  count="$(mx_row_count "$path")"
  if [ "$count" -ne 28 ]; then
    printf 'FAIL rows-mx: recorded h2mix table has %s data rows, expected 28\n' "$count" >&2
    return 1
  fi
  return 0
}
mx_guard_process_vocab() {
  mx_section "$1" | grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal|W13|S1|S2|S3b|S3|S4)\b'
}
mx_guard_local_path() {
  mx_section "$1" | sed 's#/tmp/maren-heavy-build\.lock##g' | grep -qF -e '/home/maren' -e 'dag-v023' -e 'scratch/' -e '/tmp/'
}
mx_guard_escape() {
  mx_section "$1" | grep -qF -e '\u2014' -e '\u2192'
}
mx_guard_measured_assertion() {
  mx_section "$1" | grep -qiE '\b(asserts? (a |an )?measured|measured (value|values?) (are|is) asserted)\b'
}
mx_guard_threshold_claim() {
  mx_section_flat "$1" | grep -qiE '\b(row|rows|result|results|benchmark|benchmarks|upload|download|throughput|latency|req_per_s|mib_per_s|p50|p99|ttfb|cpu|rss|connections)\b[^.]{0,100}\b(must|should|shall) (be|stay|remain) (above|below|under|at least|at most|over|exceed)\b|\b(must|should|shall) (be|stay|remain) (above|below|under|at least|at most|over|exceed)\b[^.]{0,100}\b(threshold|MiB/s|req/s|us|ns|%)|\bfails? (when|if)\b[^.]{0,160}\b(above|below|under|at least|at most)\b'
}
mx_guard_public_network_claim() {
  mx_section_flat "$1" | grep -qiE '\b(runs?|benchmarks?|measures?|executes?) (over|on|against|through) (a |an |the )?(public (network|internet)|remote public)|\bpublic (network|internet)\b[^.]{0,80}\b(HTTP/[23] )?(server|endpoint)\b'
}
mx_check_guards() {
  local path="$1" bad=0
  if [ -z "$(mx_section "$path")" ]; then
    printf 'FAIL guards-mx: mixed benchmark section missing or empty\n' >&2
    return 1
  fi
  if mx_guard_process_vocab "$path"; then
    printf 'FAIL guards-mx: process or plan vocabulary in mixed benchmark section\n' >&2
    bad=1
  fi
  if mx_guard_local_path "$path"; then
    printf 'FAIL guards-mx: machine-local, scratch, or /tmp path in mixed benchmark section\n' >&2
    bad=1
  fi
  if mx_guard_escape "$path"; then
    printf 'FAIL guards-mx: escape artifact in mixed benchmark section\n' >&2
    bad=1
  fi
  if mx_guard_measured_assertion "$path"; then
    printf 'FAIL guards-mx: declared measured assertion in mixed benchmark section\n' >&2
    bad=1
  fi
  if mx_guard_threshold_claim "$path"; then
    printf 'FAIL guards-mx: threshold claim in mixed benchmark section\n' >&2
    bad=1
  fi
  if mx_guard_public_network_claim "$path"; then
    printf 'FAIL guards-mx: public-network claim in mixed benchmark section\n' >&2
    bad=1
  fi
  return "$bad"
}
mx_tmp="$(mktemp -d)"
mx_control_fail=0
mx_control_check() {
  local name="$1" detector="$2" dirty="$3" clean="$4" expect="$5" ok=1
  if [ "$expect" = dirty-fail ]; then
    if "$detector" "$dirty" >/dev/null 2>&1; then ok=0; fi
  else
    if ! "$detector" "$clean" >/dev/null 2>&1; then ok=0; fi
  fi
  if [ "$ok" -eq 0 ]; then
    printf 'FAIL self-control-mx: %s detector result unexpected\n' "$name" >&2
    mx_control_fail=1
    return 0
  fi
  printf 'PASS self-control-mx: %s\n' "$name"
}
mx_clean="$mx_tmp/clean.md"
cp -- "$doc" "$mx_clean"
if awk -v p="$mx_h_prefix" 'index($0, p) == 1 {found=1} END {exit !found}' "$mx_clean"; then
  mx_control_check clean-heading mx_check_heading "$mx_clean" "$mx_clean" clean-pass
  mx_control_check clean-facts mx_check_facts "$mx_clean" "$mx_clean" clean-pass
  mx_control_check clean-rows mx_check_rows "$mx_clean" "$mx_clean" clean-pass
  mx_control_check clean-guards mx_check_guards "$mx_clean" "$mx_clean" clean-pass
  awk -v p="$mx_h_prefix" 'index($0, p) == 1 {next} {print}' "$mx_clean" >"$mx_tmp/dirty-missing-heading.md"
  mx_control_check missing-heading mx_check_heading "$mx_tmp/dirty-missing-heading.md" "$mx_clean" dirty-fail
  nv_remove_literal 'h2mixmeta' "$mx_clean" "$mx_tmp/dirty-fact.md"
  mx_control_check missing-fact mx_check_facts "$mx_tmp/dirty-fact.md" "$mx_clean" dirty-fail
  awk '/^\| blob-small-h1-c16-mc1 \|/ {next} {print}' "$mx_clean" >"$mx_tmp/dirty-row.md"
  mx_control_check missing-table-row mx_check_rows "$mx_tmp/dirty-row.md" "$mx_clean" dirty-fail
  awk -v p="$mx_h_prefix" 'index($0, p) == 1 {print; print "synthetic planner note"; next} {print}' "$mx_clean" >"$mx_tmp/dirty-vocab.md"
  mx_control_check section-vocab mx_check_guards "$mx_tmp/dirty-vocab.md" "$mx_clean" dirty-fail
  awk -v p="$mx_h_prefix" 'index($0, p) == 1 {print; print "synthetic /tmp/example path"; next} {print}' "$mx_clean" >"$mx_tmp/dirty-path.md"
  mx_control_check section-local-path mx_check_guards "$mx_tmp/dirty-path.md" "$mx_clean" dirty-fail
  awk -v p="$mx_h_prefix" -v e='\\u2014' 'index($0, p) == 1 {print; print e; next} {print}' "$mx_clean" >"$mx_tmp/dirty-escape.md"
  mx_control_check section-escape mx_check_guards "$mx_tmp/dirty-escape.md" "$mx_clean" dirty-fail
  awk -v p="$mx_h_prefix" 'index($0, p) == 1 {print; print "the benchmark asserts measured values"; next} {print}' "$mx_clean" >"$mx_tmp/dirty-measured-assertion.md"
  mx_control_check section-measured-assertion mx_check_guards "$mx_tmp/dirty-measured-assertion.md" "$mx_clean" dirty-fail
  awk -v p="$mx_h_prefix" 'index($0, p) == 1 {print; print "The upload row must stay above 100 MiB/s."; next} {print}' "$mx_clean" >"$mx_tmp/dirty-threshold.md"
  mx_control_check section-threshold-claim mx_check_guards "$mx_tmp/dirty-threshold.md" "$mx_clean" dirty-fail
  awk -v p="$mx_h_prefix" 'index($0, p) == 1 {print; print "The benchmark runs against a public internet HTTP/2 server."; next} {print}' "$mx_clean" >"$mx_tmp/dirty-public.md"
  mx_control_check section-public-network-claim mx_check_guards "$mx_tmp/dirty-public.md" "$mx_clean" dirty-fail
fi
if [ "$mx_control_fail" -ne 0 ]; then
  printf 'FAIL self-control-mx: mixed benchmark section detector controls failed\n' >&2
  fail=1
fi
rm -rf -- "$mx_tmp"

mx_group_fail=0
if ! mx_check_heading "$doc"; then
  fail=1
  mx_group_fail=1
fi
if ! mx_check_facts "$doc"; then
  fail=1
  mx_group_fail=1
fi
if ! mx_check_rows "$doc"; then
  fail=1
  mx_group_fail=1
fi
if ! mx_check_guards "$doc"; then
  fail=1
  mx_group_fail=1
fi
if [ "$mx_group_fail" -eq 0 ]; then
  printf 'PASS section-mx: recorded mixed HTTP/2 and HTTP/1.1 benchmark heading, script/peer/driver/shape facts, h2mixmeta/h2mix row keys, 28 recorded rows, and section guards present\n'
fi

exit "$fail"

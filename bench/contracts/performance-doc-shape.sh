#!/usr/bin/env bash
# shellcheck disable=SC2016
# Contract: the performance document carries the recorded baseline with its
# construction, fairness rule, cadence, and reproduction commands.
#
# Actor: a reader of docs/PERFORMANCE.md — the repository's first performance
# record and the documented entry point for reproducing it.
# Boundary: the document's bytes — headings, required facts, reproduction
# commands, vocabulary. Figure values are workstation baselines that shift and
# are deliberately never asserted.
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
# cross-run two-column h2-serve-4 headline row.
# Run from the repository root.
set -u

fail=0
doc="docs/PERFORMANCE.md"

if ! [ -f "$doc" ]; then
  printf 'FAIL doc: %s does not exist\n' "$doc" >&2
  exit 1
fi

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

if grep -qi 'busy-spin' "$doc"; then
  printf 'FAIL supersession: busy-spin construction or figures present\n' >&2
  fail=1
fi
if grep -qiE '\b(planner|coder|reviewer|conductor|ledger|journal)\b' "$doc"; then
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

if grep -qF '| `h2-serve-4` | 7450.125 (7128.55–7771.70) | 4183.57' "$doc"; then
  printf 'FAIL supersession: cross-run two-column h2-serve-4 row present as headline\n' >&2
  fail=1
fi
v021_section="$(sed -n '/^## Recorded workstation development-loop run at LeanIn v0\.21\.0$/,/^## Paired workstation run:/{/^## Paired workstation run:/d;p}' "$doc")"
if printf '%s\n' "$v021_section" | grep -qE '^\| `h2-serve-4` \|'; then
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
require_reproducing_h1_command h1-peer 'lake exe bench-serving --mode h1-shared'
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

require_ws_doc_fact() {
  if ! grep -qF -- "$2" "$doc"; then
    printf 'FAIL ws-doc-facts: missing %s\n' "$1" >&2
    fail=1
  fi
}
require_ws_doc_fact ws-intro 'a recorded workstation development-loop WebSocket echo and throughput run is'
require_ws_doc_fact ws-intro-heading 'recorded under **Recorded workstation development-loop WebSocket echo and throughput**, and a'
require_ws_doc_fact ws-construction-bullet '**WebSocket echo and throughput rows (msgs/s and p50/p99 latency).**'
require_ws_doc_fact ws-bullet-peer '`bench-serving --mode ws-serve` over `HttpServerLeanin.serveUpgrade`'
require_ws_doc_fact ws-bullet-validate 'handshake validated by `validateServerRequest` and echo continuation over `UpgradeChannel`).'
require_ws_doc_fact ws-bullet-client '(`sendBinary`/`receive?`) on `TransportLeanin.Config.clientKind` pinned and ordinary, the socket'
require_ws_doc_fact ws-bullet-socket 'arms through `WebSocketLeanin.Socket.connect` + `Socket.write` + `Socket.stream` +'
require_ws_doc_fact ws-bullet-bufreader '`LeanIn.Net.BufReader` pinned, the upgrade arms as fresh-connection'
require_ws_doc_fact ws-bullet-ceiling '`bench/scripts/ws-ceiling-peer.c`, a raw TCP `127.0.0.1` octet echo peer using the same'
require_ws_doc_fact ws-bullet-no-upgrade 'masked-frame encode/write/read/decode loop per size, with no HTTP upgrade and no `serveUpgrade`'
require_ws_doc_fact ws-bullet-sizes 'route. Sizes are `16`, `64`, `256`, `512`, and `65536` bytes across 22 declared arms; each round'
require_ws_doc_fact ws-bullet-order 'runs all 22 arms in declared order. Echo, socket, and ceiling arms open one fresh connection per'
require_ws_doc_fact ws-bullet-warmup '(arm, round), discard 20 warmup echoes, then run 500 sequential one-in-flight echoes validating'
require_ws_doc_fact ws-bullet-load 'each echoed payload byte-for-byte. Host load is the first field of `/proc/loadavg`, read before'
require_ws_doc_fact ws-bullet-percentiles "and after every pass. p50 and p99 are nearest-rank percentiles over the pass's samples, and"
require_ws_doc_fact ws-bullet-rate '`msgs_s` is messages divided by elapsed time; no CPU pinning is used. These are workstation'
require_ws_doc_fact ws-bullet-caveat 'development-loop baselines whose values are never asserted in contracts.'
if [ "$fail" -eq 0 ]; then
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
require_ws_repro_fact ws-repro-peer '`bench-serving --mode ws-serve` with FIFO-held stdin and the raw TCP octet echo peer on loopback,'
require_ws_repro_fact ws-repro-output 'and runs `bench-websocket` against both, printing keyed `wsbench-meta`, `wsbench validation`,'
require_ws_repro_fact ws-repro-command 'nix develop "path:$PWD" -c bash bench/scripts/run-websocket-bench.sh --rounds 3 --messages 500 --upgrades 100 --warmup 20 --out bench/results/websocket'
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

exit "$fail"

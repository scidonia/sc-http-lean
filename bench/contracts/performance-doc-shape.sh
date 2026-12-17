#!/usr/bin/env bash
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
# section heading and its construction facts, names the real reproduction
# commands including both paired commands, keeps the historical cross-run note
# with its old figures and commits, contains no superseded busy-spin figures,
# no process vocabulary, and no cross-run two-column h2-serve-4 headline row.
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
require_fact carrier-dispatcher-adjacency "immediately before its \`dispatcher <arm> <pass>\` summary line"
require_fact carrier-matrix-adjacency "immediately after that arm's \`matrix\` row"
require_fact carrier-anchors-warmup-none 'anchors and warmup rounds emit none'
if [ "$fail" -eq 0 ]; then
  printf 'PASS facts: required construction facts present\n'
fi

paired_section="$(sed -n '/^## Paired workstation run: h2-serve-4 (LeanIn v0\.20\.0 vs v0\.21\.0)$/,/^## Reproducing$/{/^## Reproducing$/d;p}' "$doc")"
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

exit "$fail"

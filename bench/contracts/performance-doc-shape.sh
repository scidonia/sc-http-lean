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

exit "$fail"

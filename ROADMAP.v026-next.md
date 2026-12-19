# v0.26.0 next wave: focused shared-serving benchmark baseline first

This release starts with one benchmark work package before any serving optimization. H2 serving is still around 14% of node-h2 and h1-shared is fast enough that the previous fixed-request matrix ran 30-170 ms for the fastest arms; this wave first makes the comparison between `h1-shared-n` and `h2-shared-n` trustworthy with longer fixed-duration runs and per-arm warmup. Performance improvement items (buffered inline H2 response delivery, LeanIn #261 raw-op fast-out adoption, buffered/compiled H2 connection path, and scaling follow-ups) are added after the pre-optimization baseline is recorded.

## Items

- **B1 -- Focused `h1-shared-n` / `h2-shared-n` long-duration benchmark harness (issue #190).**
  Adds a focused serving-scaling driver for only `h1-shared-n` and `h2-shared-n`, with `n` values including `1` (proposed powers of two `{1,2,4,8}`; the usable CPU topology is recorded at run time rather than assuming the previously observed `nproc=7`). Each arm/round uses a same-process discard warmup and a fixed 10 s measured window across 5 alternating rounds, records actual completed requests, zero errors/timeouts, CPU/load/topology/connection distribution, and updates the focused contracts and documentation inventories. The old short-run 20-arm matrix and its recorded rows remain intact as history. No hot-path optimization and no reference-instance baseline claims belong to B1; the corrected baseline is run and recorded after this harness lands.

## Not yet in this wave

The performance items from the H2 investigation are deliberately not scheduled until the focused baseline exists. The expected follow-on set is: buffered inline H2 response fast path (one bounded body drain plus coalesced HEADERS+DATA write with streaming fallback), LeanIn #261 slice A adoption, a buffered/compiled inline H2 connection fast path, and scale-specific `h1-shared-n` / `h2-shared-n` follow-ups based on the baseline. Node-cluster and hyper anchor comparisons are revisited with the same focused benchmark later.

```json
{
  "version": 2,
  "amendments": [],
  "collector": "dag/v026-next",
  "base": "6a52b27da32228571c1337a20661fd7ee40c193e",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run \"$f\"; done && cd tests/suite && lake build && lake exe http-suite'",
  "items": [
    {
      "id": "B1",
      "overlap": "advisory",
      "overlapNote": "Benchmark harness/contracts/docs and any benchmark-enabling route support share bench, README, AGENTS, PERFORMANCE, and package check surfaces with later performance items; additive, advisory; no other item exists in this initial wave.",
      "title": "Focused h1-shared-n / h2-shared-n long-duration benchmark harness",
      "outcome": "A focused serving-scaling driver measures only h1-shared-n and h2-shared-n for n in {1,2,4,8} (n=1 included; usable CPU topology recorded at run time, no hardcoded 7): each arm/round runs a same-process discard warmup (at least 2 s) followed by a fixed 10 s measured window (h2load duration mode or equivalent), 5 alternating rounds, recording actual completed requests, zero errors/timeouts, wall time, server/client CPU, loadavg, nproc/lscpu/affinity, connection count, and worker/connection distribution; the arms exercise real N in-process shared workers/carriers (n=1 is the existing single-owner route; h2-shared-n explicitly names its shared H2 route shape, resolving serveH2Shared vs serveH2Inline), including any benchmark-enabling route support needed; focused matrix shape/mode/duration contracts and reader-facing inventories updated; old short-run 20-arm matrix/rows preserved; local dry-run and standard full gate green; no hot-path optimization and no reference-run claims yet; #190 closes.",
      "dependsOn": [],
      "ownedPaths": [
        "bench/ServeBench.lean",
        "bench/lakefile.lean",
        "bench/scripts/",
        "bench/contracts/",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/",
        "packages/http-server-leanin/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "focused driver command runs only h1-shared-n/h2-shared-n for n in {1,2,4,8}, with same-process warmup, fixed-duration measured window, 5 alternating rounds, metadata/CPU/distribution output; local dry-run clean",
        "focused matrix/mode/duration contracts and doc inventories pass; standard full gate green; existing 20-arm historical matrix unchanged"
      ],
      "commit": "bench: add focused shared-serving scaling harness"
    }
  ]
}
```

# Bench attribution wave

Closing the h1/h2 serving comparison gaps (#107) and decomposing the h2 serving cost on the owner
lane (#108), both measured on the leased reference instance and recorded in `docs/PERFORMANCE.md`.

## Decisions and scope

- The existing canonical serving matrix mixes protocol, dispatch shape, worker count, and in-flight
  concurrency. B1 removes those confounds: an `h1-dispatched` `.mailbox` arm isolates the mailbox
  offer/await cost; an inline (no-mailbox) h2 arm isolates the per-stream mailbox/spawn cost;
  `h2-serve` takes the worker count; and the h2 arms run at matched in-flight concurrency (`-m 1`
  beside `-m 8`) alongside the high-concurrency rows.
- B1 owns `packages/http-server-leanin/` as well as `bench/` so the inline h2 arm may be an
  explicit dispatch selection on `serveH2` (mirroring `serveDispatched`) or a bench-local route;
  the planner chooses, and the product question — whether a trivial h2 handler pays a mailbox hop —
  is recorded with the measurement.
- B2 decomposes the h2 serving cost per request on the owner lane, mirroring the h1 decomposition
  rider (#96): frame decode, HPACK decode, stream state + mailbox offer, drain/await/handler/
  outcome return, response encode, socket write/flow-control update, and per-request allocations
  where the toolchain exposes them. It includes the idle-connection/single-request cycle alongside
  the throughput reading, and names any unattributed remainder.
- Both items run on the same leased reference instance, use the same alternating discipline, and
  update `docs/PERFORMANCE.md` with the new canonical arms and decomposition. Numeric values are
  recorded as measurements, never asserted by contracts; contracts pin output shape and arm
  discipline only.

## Not in this roadmap

- The h2 serving variants of `serve`, `serveShared`, and `serveDispatched` (#103) — awaiting a
  use case.
- The defunctionalization pass — rides LeanIn 0.20's async-def surface.
- RFC 8441 WebSocket over extended CONNECT (#58), and `transport-std`'s cancellation and close
  (#15, #14) — blocked upstream or awaiting a consumer.

```json
{
  "version": 2,
  "collector": "dag/bench-attribution",
  "base": "323a096312fbaa00438e69f0da78c792055aa273",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run \"$f\"; done && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [
    {
      "id": "BENCH-ARMS",
      "name": "serving matrix arms and driver",
      "owner": "B1",
      "surface": [
        "bench/"
      ]
    }
  ],
  "settlements": [],
  "items": [
    {
      "id": "B1",
      "title": "Close the h1/h2 serving comparison gaps",
      "outcome": "The serving matrix compares like with like: an h1-dispatched mailbox arm isolates the mailbox offer/await cost; an inline (no-mailbox) h2 arm isolates the per-stream mailbox/spawn cost; h2-serve takes the worker count; and the h2 arms run at matched in-flight concurrency (-m 1 beside -m 8). The reference-instance run records the new arm set and updates docs/PERFORMANCE.md with canonical rows and their construction.",
      "dependsOn": [],
      "consumes": [],
      "ownedPaths": [
        "bench/",
        "docs/PERFORMANCE.md",
        "AGENTS.md",
        "packages/http-server-leanin/"
      ],
      "overlap": "serialize",
      "order": 0,
      "overlapNote": "bench/, docs/PERFORMANCE.md and AGENTS.md are shared with B2 (B1 lands first); packages/http-server-leanin/ is B1-exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/bench-comparison-gaps",
      "evidence": [
        "bench contracts updated and passing for the added arms and modes (h1-dispatched-mailbox, h2-inline, h2-serve-4, h2-serve-m1); output shape and arm order only, figure values never asserted",
        "if the inline h2 arm is a serveH2 dispatch selection: a contract pinning that inline and mailbox arms serve the same fixed body and that the inline arm runs without a per-stream mailbox; otherwise the bench-local route and the product question recorded on #107",
        "reference-instance run on the leased worker records the new arm set; docs/PERFORMANCE.md canonical rows updated with matched concurrency and worker count stated",
        "both review passes"
      ],
      "commit": "bench: close the h1/h2 serving comparison gaps"
    },
    {
      "id": "B2",
      "title": "Per-stream owner-lane decomposition of the h2 serving cost",
      "outcome": "A decomposition bench attributes the h2 serving cost per request into named components on the owner lane (frame decode, HPACK decode, stream state + mailbox offer, drain/await/handler/outcome return, response encode, socket write/flow-control update, allocations where available), including the idle-connection/single-request cycle alongside the throughput reading; the reference-instance run records the split in docs/PERFORMANCE.md and names the unattributed remainder.",
      "dependsOn": [
        "B1"
      ],
      "consumes": [
        "BENCH-ARMS"
      ],
      "ownedPaths": [
        "bench/",
        "docs/PERFORMANCE.md",
        "AGENTS.md"
      ],
      "overlap": "serialize",
      "order": 1,
      "overlapNote": "bench/, docs/PERFORMANCE.md and AGENTS.md are shared with B1 (lands after B1)",
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/bench-h2-decomposition",
      "evidence": [
        "decomposition executable and bench contract pin the instrument set and output shape; numeric values never asserted",
        "reference-instance run records per-component cost and the per-request total on the same worker, with the unattributed share stated",
        "idle-connection single-request cycle included alongside the throughput reading",
        "both review passes"
      ],
      "commit": "bench: decompose the h2 serving cost on the owner lane"
    }
  ]
}
```

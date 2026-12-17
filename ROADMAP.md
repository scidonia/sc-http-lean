# ROADMAP — the v0.22.0 line

The staged follow-up work after v0.21.0: the five `planned` issues, dispatched as five items.
Delivered issues: #92 (C5 socket leak), #97 (connect ownership), #88 (DNS-inclusive budget and
resolver order, deterministically verified), #99 (h2 redirects and early responses), #96
(benchmarks). #87 and #89 close opportunistically behind #97 and LeanIn #197.

## Decisions

- The outbound h2 client keeps the dispatched variant (v0.21.0 ruling). #97 widens it: a
  connection may be opened from any driven lane, homed on the issuing step's owner, with the
  wake push keyed to the owner index `connectPinnedChecked` returns — not the literal worker 0.
- #88's two halves both verify through seams that already exist in the pin (0.20.0):
  `PinnedClient.connectHostWithClock` (clock, already wired at `H2/Carrier.lean:472`) and the
  `resolver : Resolver` parameter (to be plumbed through `Config`). Per-address budget accounting
  is explicitly out of scope — LeanIn's PHC scenario owns it (co-owned with #88 as requirement
  source); our contracts pin order and the DNS-inclusive budget.
- #99 ports `Http.Policy.Redirect` (pure, shared) onto the stream-handle seam: same-authority
  redirects as new streams on the session, cross-authority redirects as new sessions per the
  origin rules, early responses surfaced through `await` with the body gate finished.
- #96's anchor toolchains (`node`, `rust`) are pinned in the flake so the bench reproduces from a
  clean environment. Node and hyper are anchors for absolute scale, not targets.

## Not in this roadmap

- The defunctionalization pass — rides LeanIn 0.20's async-def surface (#194 naming, #183
  completion, #189 cancellation, the drain primitive).
- RFC 8441 WebSocket over extended CONNECT (#58) — awaiting a consumer; feature-wave sized.
- transport-std's Std.Async cancellation and close (#15, #14) — blocked on Lean core, unfiled
  upstream; the README's accept-and-close strategy remains the in-our-control path.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#proposal",
      "reason": "advise: BD imports Http/Policy/Reuse.lean; the pure policy module is consumed, not changed, so it stays unowned and RD claims it if early-response needs an edit",
      "changes": [
        {
          "item": "RD",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "Http/Policy",
            "packages/transport-leanin/check/contracts/ConnectRedirectContract.lean"
          ],
          "to": [
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/check/contracts/ConnectRedirectContract.lean"
          ],
          "basis": "boundary"
        }
      ]
    }
  ],
  "collector": "dag/v022.0",
  "base": "a919b6d6dd104f8e0186328f3e658e2202e6caa5",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run \"$f\"; done && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [
    {
      "id": "OUTBOUND-STREAMS",
      "name": "outbound h2 stream-handle surface",
      "owner": "PL",
      "surface": [
        "packages/transport-leanin/TransportLeanin/H2/Outbound.lean"
      ]
    }
  ],
  "items": [
    {
      "id": "C5",
      "title": "Close the C5 exchange helper's native client on every path",
      "outcome": "The C5 same-loop-pool check's exchange helper closes its native client on EOF and on every error path; the check's assertions are byte-identical and the check passes.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/http-server-leanin/check/C5SameLoopPoolContract.lean"
      ],
      "profile": "Focused",
      "workflow": "build-first",
      "evidence": [
        "C5 target builds and passes with assertions unchanged",
        "new check-file hash recorded in #92"
      ],
      "commit": "http-server-leanin: close the C5 exchange helper's native client on every path"
    },
    {
      "id": "PL",
      "title": "Open the outbound h2 connection from any driven lane",
      "outcome": "A task on any driven lane of the executor can open an outbound h2 connection homed on its own lane: the preflight accepts a caller on a driven lane (not only the withCarrierLoop owning thread), the wake push keys to the owner index connectPinnedChecked returns instead of the literal worker 0, and sibling workers open streams over that connection.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
        "packages/transport-leanin/check/contracts/ConnectPlacementContract.lean"
      ],
      "consumes": [],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "red-first contract: a placeOn-routed task on worker k connects today only through the preflight refusal; green after, with owner == k and the push keyed to k",
        "sibling-worker stream contract",
        "both review passes"
      ],
      "commit": "transport-leanin: open the outbound h2 connection from any driven lane"
    },
    {
      "id": "BD",
      "title": "Pin the DNS-inclusive connect budget and resolver order deterministically",
      "outcome": "transport-leanin exposes a resolver option on its connect configuration (defaulting to Resolver.default) and threads it to both host-connect call sites; contracts pin, through injected clock and controlled resolver, that the failure fires at the absolute DNS-inclusive budget and that addresses are tried in resolver order with failover to a serving second address.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/Config.lean",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
        "packages/transport-leanin/check/contracts/ConnectBudgetContract.lean"
      ],
      "consumes": [],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "red-first contracts against the current default-resolver bytes",
        "injected-clock budget contract: hanging first address, failure at the absolute budget",
        "controlled-resolver order contract: A refuses instantly, B serves",
        "both review passes"
      ],
      "commit": "transport-leanin: pin the DNS-inclusive connect budget and resolver order deterministically"
    },
    {
      "id": "RD",
      "title": "Redirects and early responses on h2 stream handles",
      "outcome": "The outbound h2 session follows redirects with the h/1.1 semantics (Http.Policy.Redirect's hop cap, cross-origin credential stripping, trace order): same-authority hops open new streams on the session, cross-authority hops open new sessions per the origin rules, and an early response surfaces through StreamHandle.await with the request's body gate finished.",
      "dependsOn": [
        "PL"
      ],
      "consumes": [
        "OUTBOUND-STREAMS"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
        "packages/transport-leanin/check/contracts/ConnectRedirectContract.lean"
      ],
      "overlap": "serialize",
      "order": 1,
      "overlapNote": "TransportLeanin/H2/Outbound.lean is shared with PL (the placement change lands first)",
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "red-first contracts: same-authority redirect opens a new stream on the session; cross-authority opens a new session; credentials stripped cross-origin; early response surfaces through await",
        "both review passes"
      ],
      "commit": "transport-leanin: redirects and early responses on h2 stream handles"
    },
    {
      "id": "BM",
      "title": "Benchmarks: serving routes, outbound dispatcher, and the pure core",
      "outcome": "The repository has performance evidence: pure-core microbenchmarks (h1 head parse, h2 frame decode, HPACK) as native executables, a serving-route matrix driven by h2load ({h1,h2} x {serve, serveShared, serveDispatched}; the arm set was widened by the bench-attribution wave — the current matrix is documented in docs/PERFORMANCE.md), the outbound dispatcher benchmarked (streams/sec, per-stream latency, worker-0 contention arm), Node and Rust/hyper anchor arms alternating in-run, and docs/PERFORMANCE.md recording figures with their construction and re-measurement cadence.",
      "dependsOn": [],
      "ownedPaths": [
        "bench/",
        "flake.nix",
        "docs/PERFORMANCE.md",
        "AGENTS.md"
      ],
      "overlap": "advisory",
      "overlapNote": "AGENTS.md is advisory-shared with every item (check inventory updates); flake.nix is BM-exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "native bench executables build and run",
        "h2load matrix over loopback with anchor arms alternating in one run",
        "PERFORMANCE.md records figures with stated construction",
        "flake declares node and rust so anchors reproduce from a clean environment"
      ],
      "commit": "bench: serving routes, outbound dispatcher, and pure-core microbenchmarks"
    }
  ]
}
```

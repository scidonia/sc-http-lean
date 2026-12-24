# Outbound HTTP/2 wave — conductor's roadmap draft

This file is the conductor's working draft of `docs/ROADMAP.outbound-h2.md`, authored for the user's
review before it lands on the collector as the wave's committed roadmap. The scope decision is
ruled: **(D) the dispatched variant**, user decision 2026-12-15 — one long-lived pinned connection
per server, the connection lane runs the h2 protocol work, per-stream application work dispatches
to workers through the service model. Plain request/response and one-shot exchange stay on the
existing h/1.1 routes (`Transport`/exchange, pooled pool, `openStream`); this wave builds the
*multiplexed* client, not a replacement for the exchange seam.

## The prose record

- **Scope ruling**: (D), `#user` 2026-12-15. The reasoning stands in the scope brief
  (`~/.omp/run/dag-leanin-014/next-wave/outbound-h2-scope-brief.md`): h2's advantage over h/1.1 is
  multiplexing; both named consumers need the dispatched shape; the one-shot and
  low-concurrency cases are h/1.1 use cases the existing routes already serve.
- **Consumers**: gRPC (per-RPC multiplexing, handler work off the lane, deadlines as stream
  deadlines); GraphQL-over-WebSocket `graphql-transport-ws` (lane pumps frames, routes by
  operation id, per-subscription fan-out to workers).
- **Upstream primitives (LeanIn 0.18.0, all landed)**: `Runtime.connectPinned` (PB1–PB4 —
  born-pinned producer; PB3 refuses cross-executor invocation, so the connect happens on the lane
  that owns the connection), `Pinned.race2` (AA3 — exactly-once loser settlement, the dispatcher's
  {read completion, stream wake} core loop), `recvUntil` (likely still unadopted — h2 framing is
  length-prefixed, not delimiter-framed).
- **The skeleton to mirror**: the server side's dispatched route (`serveDispatched`) and its
  contracts already pin the properties the client dispatcher must re-derive across the wire: the
  lane never blocks on application work, per-stream failure scoping (one stream's failure never
  fails a sibling), credit-bounded outbound queues, GOAWAY handling. The seam-contract pattern is
  the template for the client↔server pairing evidence.
- **Defunctionalization sequencing**: the pass rides the patch train *after* this wave — the
  dispatcher's new code is written once, in `async def` over the 0.18.0 typed-raise surface
  (#183: `VMOf ε`, `async def ... raises E`, compiled `try`/`catch`).

## Items (draft — the v2 JSON below is what gets committed)

### O1 — the dispatcher core

A client-side dispatcher over one `connectPinned` connection: the lane runs framing/HPACK/stream
lifecycle inside `withCarrierLoop`; streams are opened by callers on any thread through a public
`openStream`-shaped surface that hands work to the lane; `race2` drives the {read, wake} loop;
per-stream outbound backpressure mirrors the server route's credit-bounded queue invariant;
connection-lost surfaces as a typed outcome per the PB2 distinction (body-ended vs connection-lost).

### O2 — the stream-handle surface for gRPC

The application-facing handle: per-stream typed failure scoping (a reset on one stream fails its
handle, siblings complete — the client five's C4 property, now over the dispatched connection),
per-stream deadlines mapped to stream-level cancellation, and the request/response pair shape
gRPC needs (full-duplex body sources).

### O3 — the GraphQL profile seam

Operation-id routing: the lane routes by id, per-subscription workers own the application work;
server-push fan-out through the dispatch queue; the `graphql-transport-ws` profile's close
semantics over the dispatcher's stream lifecycle.

### O4 — the seam contract

The client-stack↔server pairing: the dispatched client driving `serveH2` over one loopback
connection — the same template as `H2SeamContract`, now with per-stream dispatch on the client
side. This is the wave's keystone evidence: the property "a parked handler's await releases the
connection lane" pinned client-side (H2C2's mirror).

## Evidence discipline

Every item: red-first contracts where behavior changes; base-controlled `new surface`
observations where the boundary is genuinely new (the dispatcher is new surface — its base
observation is the absence of any outbound multiplexed route); both review passes; planner
sign-off; journals closed; usage measured per the F6/B0/F8 protocol (and honestly attested if the
projection failure recurs).

```json
{
  "version": 2,
  "collector": "dag/outbound-h2",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run \"$f\"; done && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [
    {"id": "OUT-DISPATCH", "name": "outbound h2 dispatcher surface", "owner": "O1", "surface": ["packages/transport-leanin/TransportLeanin/H2/"]},
    {"id": "OUT-STREAM", "name": "outbound stream handle (gRPC-facing)", "owner": "O2", "surface": ["packages/transport-leanin/TransportLeanin/H2/"]}
  ],
  "settlements": [],
  "items": [
    {
      "id": "O1",
      "title": "Outbound h2 dispatcher over one pinned connection",
      "outcome": "A session opens streams over one long-lived pinned connection driven by a client-side dispatcher: the connection lane runs the h2 protocol work inside withCarrierLoop, callers open streams from any thread, race2 drives the {read, wake} loop, per-stream outbound is credit-bounded, and connection loss surfaces as a typed per-stream outcome.",
      "dependsOn": [],
      "consumes": [],
      "ownedPaths": ["packages/transport-leanin/TransportLeanin/H2/Outbound.lean", "packages/transport-leanin/TransportLeanin/H2/", "packages/transport-leanin/check/"],
      "overlap": "serialize",
      "order": 0,
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/o1-outbound-dispatcher",
      "evidence": [
        "base observation: no outbound multiplexed route exists at base (new surface, base-specific probe)",
        "contract: streams opened from a non-owner thread complete with their own responses",
        "contract: the lane never blocks on application work (a parked stream's await releases the lane — H2C2's client mirror)",
        "contract: connection loss fails every open stream typed while the lane stays sane for close",
        "contract: outbound backpressure is credit-bounded (the server route's invariant mirrored)"
      ],
      "commit": "transport-leanin: dispatch outbound h2 over one pinned connection"
    },
    {
      "id": "O2",
      "title": "Outbound stream-handle surface for gRPC",
      "outcome": "The application-facing handle over the dispatched connection: per-stream typed failure scoping (one stream's reset fails its handle, siblings complete), per-stream deadlines mapped to stream-level cancellation, and full-duplex body sources for the gRPC request/response pair.",
      "dependsOn": ["O1"],
      "consumes": ["OUT-DISPATCH"],
      "ownedPaths": ["packages/transport-leanin/TransportLeanin/H2/Outbound.lean", "packages/transport-leanin/TransportLeanin/H2/", "packages/transport-leanin/check/"],
      "overlap": "serialize",
      "order": 1,
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/o2-stream-handles",
      "evidence": [
        "contract: mid-connection reset fails its own handle typed while the sibling completes",
        "contract: a per-stream deadline cancels its stream without touching siblings",
        "contract: full-duplex bodies flow concurrently on one stream",
        "base observation where any outcome is genuinely new surface"
      ],
      "commit": "transport-leanin: pin the outbound stream-handle surface"
    },
    {
      "id": "O3",
      "title": "GraphQL profile seam over the dispatcher",
      "outcome": "Operation-id routing over the dispatched connection: the lane routes by operation id, per-subscription application work dispatches to workers, server-push fan-out flows through the dispatch queue, and the profile's close semantics ride the dispatcher's stream lifecycle.",
      "dependsOn": ["O2"],
      "consumes": ["OUT-STREAM"],
      "ownedPaths": ["packages/transport-leanin/TransportLeanin/H2/", "packages/transport-leanin/check/"],
      "overlap": "serialize",
      "order": 2,
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/o3-graphql-seam",
      "evidence": [
        "contract: operation-id routing delivers each subscription's messages to its own worker",
        "contract: fan-out does not serialize at the connection lane",
        "contract: profile close semantics (complete/invalid) ride the stream lifecycle typed"
      ],
      "commit": "transport-leanin: pin the graphql profile seam over the dispatcher"
    },
    {
      "id": "O4",
      "title": "Outbound seam contract: dispatched client vs serveH2",
      "outcome": "The dispatched client drives serveH2 over one real loopback connection: the client-stack↔server pairing with per-stream dispatch on the client side, pinning the property that a parked client-side handler's await releases the connection lane while the server completes a sibling — H2C2's mirror, client-side.",
      "dependsOn": ["O3"],
      "consumes": ["OUT-DISPATCH", "OUT-STREAM"],
      "ownedPaths": ["packages/transport-leanin/check/", "packages/http-server-leanin/README.md"],
      "overlap": "serialize",
      "order": 3,
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/o4-seam-contract",
      "evidence": [
        "red-first: the seam property fails at base (the dispatched client does not exist)",
        "contract: parked client handler + sibling server completion, pinned together",
        "route inventory: the outbound route documented in the package README"
      ],
      "commit": "transport-leanin: pin the outbound seam against serveH2"
    }
  ]
}
```

## Open questions for the wave's planner (not blocking dispatch)

1. Does O2's full-duplex body surface belong in O1's module or its own? (Ownership says O2; the
   file layout may want it separate.)
2. Does the GraphQL profile belong in `transport-leanin` at all, or is it a layer above (a future
   `graphql-leanin` package consuming the O2 surface)? The roadmap places the *seam* in
   transport-leanin; the profile itself may be upstream of it.
3. Should O4's route-inventory documentation be its own item or ride O1? (The h2 wave made the
   inventory its own late item after both wikis flagged the gap; the lesson says ride it early.)

# Follow-up wave: the HTTP/2 work

This roadmap continues `dag/leanin-014` (released as `v0.19.0`, merged to `main` as `02261a3`).
The release deliberately excluded the HTTP/2 client and server; both are in flight on their
branches and land into this wave. Recorded 2026-12-15, at the release cut.

## Decisions

- **The leanin shape is the HTTP/2 client's home.** A long-lived pinned connection multiplexing
  response streams that different clients open through the session is the shape H2 rewards. The
  std.async multiplexed client is off the table by the same reasoning that took nats-lean off
  std transports (2026-12-15: heavy carrier-vs-users split, long-lived connections wanting pinned
  ownership and the service model).
- **The std one-shot `Http.H2.exchange` over TLS stays**: it gates the pure engine over a
  non-leanin carrier seam, and the H2 interop suite depends on it.
- The pure HTTP/2 core (`Http/H2`) is released; this wave adds only adapter surfaces over it.
- The next-wave candidates recorded at the release — the LeanIn `v0.16.0` re-bump, the `async def`
  handler migration, the `BufReader`/pinned-stream read path (leanin#156 gap 2) — are noted below
  as non-h2 riders; each is the user's call to include or defer.

## Items

```json
{
  "version": 2,
  "collector": "dag/leanin-014",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run \"$f\"; done && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [
    {
      "id": "H2-CLIENT-ROUTE",
      "name": "the session's pinned h2 stream route",
      "owner": "F6",
      "surface": ["packages/transport-leanin/TransportLeanin/H2/", "Http/Session/Transport.lean"]
    },
    {
      "id": "H2-SERVER-ROUTE",
      "name": "the serveH2 pinned serving route",
      "owner": "F8",
      "surface": ["packages/http-server-leanin/HttpServerLeanin/Server.lean"]
    },
    {
      "id": "H2-STREAM-HANDLE",
      "name": "the pure multiplexer's stream handle and open API (released core, F6 owns follow-up changes)",
      "owner": "F6",
      "surface": ["Http/H2/Multiplexer.lean", "Http/H2/StreamHandle.lean"]
    },
    {
      "id": "SESSION-STREAM",
      "name": "the session's m-typed stream capability",
      "owner": "F6",
      "surface": ["Http/Session/Transport.lean"]
    },
    {
      "id": "DISPATCH",
      "name": "the service layer's inline dispatch seam (landed, settled)",
      "owner": "F8",
      "surface": ["packages/http-server-leanin/HttpServerLeanin/Dispatch.lean"]
    }
  ],
  "settlements": [
    {
      "interface": "DISPATCH",
      "commit": "46d5224",
      "reason": "the dispatch seam landed on the collector with L8's first merge; F8 continues its own settled surface"
    }
  ],
  "items": [
    {
      "id": "C0",
      "title": "Adopt LeanIn 0.18.0",
      "outcome": "All three leanin adapters, the nested contracts package, and the conformance suite resolve LeanIn v0.18.0 with manifest revisions verified against the tag commit; the full check gate is green on the bumped tree including c5; a smoke proves the socket view's BufReader composition still elaborates and reads correctly over the rewritten reader; and the h2 route contracts re-run green.",
      "dependsOn": [],
      "consumes": [],
      "ownedPaths": [
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/contracts/lakefile.lean",
        "packages/transport-leanin/lakefile.lean",
        "packages/websocket-leanin/lakefile.lean",
        "tests/suite/lake-manifest.json",
        "AGENTS.md"
      ],
      "overlap": "serialize",
      "order": 2,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "manifest rev == git rev-parse v0.18.0 at every surface",
        "full check gate green on the bumped tree",
        "c5 dispatched-call contract green",
        "socket-view BufReader smoke green over the rewritten reader",
        "h2 route contracts (server, client, seam) green on the bumped tree"
      ],
      "commit": "leanin: adopt 0.18.0 (typed error channel and recvUntil landed upstream)"
    },
    {
      "id": "B0",
      "title": "Adopt LeanIn 0.17.0",
      "outcome": "All three leanin adapters and the conformance suite resolve LeanIn v0.17.0 with manifest revisions verified against the tag commit, the full check gate is green on the bumped tree, and the L1 tryPushPinnedRaw adaptation's stale forcing rationale is rewritten against upstream #175's landed wake (source-compatible: pushPinnedRaw remains as the try-form with the outcome discarded).",
      "dependsOn": [],
      "consumes": [],
      "ownedPaths": [
        "packages/http-server-leanin/lakefile.lean",
        "packages/transport-leanin/lakefile.lean",
        "packages/websocket-leanin/lakefile.lean",
        "tests/suite/lake-manifest.json"
      ],
      "overlap": "serialize",
      "order": 1,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "manifest rev == git rev-parse v0.17.0 at every surface",
        "full check gate green (root build, tests/*/Check.lean, conformance suite)",
        "c5 dispatched-call contract green — the wake change touches its delivery path",
        "AGENTS.md adaptation note rewritten (no behavior change claimed)"
      ],
      "commit": "leanin: adopt 0.17.0 (maker-keyed wake landed upstream)"
    },
    {
      "id": "F6",
      "title": "Finish the h2 client over a pinned connection",
      "outcome": "A session opens response streams over one long-lived pinned LeanIn connection, two concurrent streams return their own responses with peer stream identifiers asserted, and body octets arrive in stream order by offset contiguity.",
      "dependsOn": [],
      "consumes": ["H2-STREAM-HANDLE", "SESSION-STREAM"],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/H2/",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/transport-leanin/check/",
        "packages/transport-leanin/lakefile.lean",
        "tests/suite/LeaninCases.lean",
        "AGENTS.md"
      ],
      "overlap": "serialize",
      "order": 0,
      "overlapNote": "AGENTS.md is also edited by F8; each appends its own section. The branch wi/l6-h2-client-leanin carries in-flight work (tip 238dfc5) that this item continues, not restarts.",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/l6-h2-client-leanin",
      "evidence": [
        "a session opening a response stream over a loopback peer and receiving the body",
        "two concurrent streams on one connection returning their own responses, peer identifiers asserted",
        "body octets in stream order by offset contiguity"
      ],
      "commit": "transport-leanin: drive http/2 over a pinned connection"
    },
    {
      "id": "F8",
      "title": "Finish the h2 server over the service layer",
      "outcome": "The pinned serving route drives HTTP/2 through the service layer: serveH2 reuses the route's pool and group setup, its contracts pin admission, handover refusal, and per-stream completion, and the route inventory documents it.",
      "dependsOn": ["F6"],
      "consumes": ["H2-STREAM-HANDLE", "DISPATCH"],
      "ownedPaths": [
        "Http/H2/",
        "packages/http-server-leanin/HttpServerLeanin/",
        "packages/http-server-leanin/check/",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/README.md",
        "tests/suite/H2Cases.lean",
        "AGENTS.md"
      ],
      "overlap": "serialize",
      "order": 3,
      "overlapNote": "AGENTS.md is also edited by F6; each appends its own section. The branch wi/l8-h2-server carries in-flight work (tip 0009f1e, split final review pass 1) that this item completes, not restarts.",
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/l8-h2-server",
      "evidence": [
        "the serveH2 route contracts over the loopback peer",
        "the pinned pure-core contract and the server route's failure contract green on the final bytes",
        "README route inventory updated with the h2 serving route"
      ],
      "commit": "http-server-leanin: serve http/2 over the service layer"
    }
  ]
}
```

## Continuation, not restart

Both items carry substantial in-flight work on branches cut from released bases. The wave's
leads continue those branches from their current tips — rebase onto the collector tip (which is
`origin/main` post-release), reconcile their packaging files with the landed release, and finish
the remaining slices and reviews. A fresh dispatch does not discard the in-flight work; the
brief carries the resume tip and the existing journal.

## Non-h2 riders (recorded, not dispatched)

- **LeanIn `v0.16.0` re-bump** — additive over 0.15.1 (`LeanIn/` core byte-identical, verified
  against the tag); carries `select!`, `withDeadline`, the registry arm. Cheap after F6/F8 land.
- **`async def` handler migration** — the awaitability surface landed upstream; adopt wherever it
  beats the CPS seams in practice. User decision on scope.
- **`BufReader`/pinned-stream read path** (leanin#156 gap 2) — the server read path over the
  pinned stream record; interacts with F8's serving route, so sequencing with F8 matters.

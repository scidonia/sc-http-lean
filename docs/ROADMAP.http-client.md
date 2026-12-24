# HTTP client: a session, connection reuse, and the last transport gap

> **Historical.** This file records the delivered HTTP client roadmap and its item ids are not
> current. The plan of record for open work is `docs/ROADMAP.md`; an id here does not name an item
> there.

## What this is

The library at `v0.4.0` speaks HTTP/1.1 through a pure exchange engine and three transports.
A session applies the retry, redirect and reuse decisions over an exchange stream with the
caller's budget, deadline and cancellation signals, and a pool keeps connections alive for
reuse across exchanges. The roadmap below records how that was built and what remains.

Delivered: RFC 3986 authorities and request targets, opt-in response content coding, and
incremental request bodies that stream from a replayable source. Deliberately out of scope:
curl response streaming, native HTTP/2, multipart encoding, and any session-level facade
beyond the exchange. Those stay as the open issues they are.

## Decisions

- **The session driver belongs in the library.** Redirect and retry semantics are
  correctness- and security-sensitive — cross-origin credential stripping, `Host`
  re-derivation, hop caps, idempotence, `Retry-After` — and a consumer that reimplements
  them gets one wrong. The driver is also the natural place for the trace hook a proxy or
  client needs per attempt.
- **The driver is written against a seam.** `Http/Session/Transport.lean` defines how a
  session sends one exchange; the per-exchange APIs of the transports satisfy it, and a
  pooled implementation later satisfies the same seam without touching the driver.
- **Reuse splits at the seam.** Whether a connection can carry a second exchange, and
  whether the renderer may leave it open, is transport and wire work that needs nothing
  from the session; deciding when to reuse one, and holding idle ones, is the pool's
  business. One item each, so the transport work starts before the session lands and the
  pool is not built against a moving driver.
- **Connection reuse is the pool's decision, not the transport's.** The pool decides by
  origin, the reuse decision, the response framing and the peer's `Connection`. One
  exchange at a time per connection.
- **The connection mode is the renderer's parameter.** `Http.Engine.start` gains an
  explicit connection mode defaulting to closing, so a keep-alive render is requested, never
  patched into bytes afterwards, and every existing caller keeps its behaviour.
- **Evidence lives with the package that produces it.** A transport item owns its
  package-local peer and check, so the keep-alive cases are written where the connection is.
- **The suite is the acceptance surface.** Its `gap-session-decisions` row becomes real
  cases, and connection reuse gets the same treatment: an accept count at the peer is the
  observable, not an internal counter.

## Interfaces

| id | name | owner | surface |
| --- | --- | --- | --- |
| SESSION-TRANSPORT | how a session sends one exchange | S1 | `Http/Session/Transport.lean` |

## Items

| id | outcome | depends on | profile |
| --- | --- | --- | --- |
| S1 | A session applies the retry and redirect decisions over a transport seam, with a trace hook | — | Assurance |
| S2a | The renderer can leave a connection open, and both native transports carry a second exchange on one connection | — | Assurance |
| S2b | A pool reuses connections by origin and the session drives them under the reuse decision | S1, S2a | Assurance |
| B1 | The URL model parses and renders the authorities and request targets RFC 3986 allows | — | Assurance |
| B2 | Response bodies decode their content coding, or refuse an unsupported one | — | Standard |
| B3 | Request bodies stream from a source of pieces instead of one array | — | Standard |
| B4 | The curl transport exposes response pieces and trailers | — | Focused |

## Sequencing

S1 and S2a run together. S2b follows both. The suite is edited by S1 and again by S2b,
in that order. Every item is a build-first workflow; all three are Assurance, where a wrong
redirect, a mis-rendered connection header or a mixed-up connection is a security defect.

The TLS write-EOF coverage item that this roadmap once carried is closed as unattainable:
the pinned session never asks for input during a write, so no peer can reach the branch.
Its limitation is documented at the branch and the issue carries the evidence.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#steering",
      "reason": "The peer-checked evidence lives in the package-local peers and checks, so the item owns them.",
      "changes": [
        {
          "item": "S2a",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "Http/Wire/Head.lean",
            "packages/transport-std/TransportStd",
            "packages/transport-leanin/TransportLeanin"
          ],
          "to": [
            "Http/Wire/Head.lean",
            "packages/transport-std/TransportStd",
            "packages/transport-leanin/TransportLeanin",
            "packages/transport-std/peer",
            "packages/transport-std/check",
            "packages/transport-leanin/peer",
            "packages/transport-leanin/check"
          ]
        }
      ]
    },
    {
      "revision": 3,
      "source": "#steering",
      "reason": "The engine renders the request head, so its connection mode is a parameter of Engine.start with a closing default; the transports only choose it.",
      "changes": [
        {
          "item": "S2a",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "Http/Wire/Head.lean",
            "packages/transport-std/TransportStd",
            "packages/transport-leanin/TransportLeanin",
            "packages/transport-std/peer",
            "packages/transport-std/check",
            "packages/transport-leanin/peer",
            "packages/transport-leanin/check"
          ],
          "to": [
            "Http/Wire/Head.lean",
            "Http/Engine.lean",
            "packages/transport-std/TransportStd",
            "packages/transport-leanin/TransportLeanin",
            "packages/transport-std/peer",
            "packages/transport-std/check",
            "packages/transport-leanin/peer",
            "packages/transport-leanin/check"
          ]
        }
      ]
    },
    {
      "revision": 4,
      "source": "#steering",
      "reason": "The pool drives the connection each transport exposes; its real instances live in the transport packages.",
      "changes": [
        {
          "item": "S2b",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Http/Session/Pool.lean",
            "tests/suite"
          ],
          "to": [
            "Http/Session/Pool.lean",
            "packages/transport-std/TransportStd",
            "packages/transport-leanin/TransportLeanin",
            "tests/suite"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 5,
      "source": "#steering",
      "reason": "An upload streams only when the adapters consume pulled request pieces, so the item owns both adapter write paths.",
      "changes": [
        {
          "item": "B3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Http/Engine.lean",
            "Http/Value.lean",
            "tests/engine/Check.lean"
          ],
          "to": [
            "Http/Engine.lean",
            "Http/Value.lean",
            "tests/engine/Check.lean",
            "packages/transport-std/TransportStd/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean"
          ],
          "basis": "boundary"
        }
      ]
    }
  ],
  "collector": "dag/session-pool",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "gate": "nix develop path:$PWD -c bash -c \"set -e; lake build; for f in tests/*/Check.lean; do lake env lean --run \\\"$f\\\"; done; cd tests/suite && lake build && lake exe http-suite\"",
  "interfaces": [
    {
      "id": "SESSION-TRANSPORT",
      "name": "how a session sends one exchange",
      "owner": "S1",
      "surface": [
        "Http/Session/Transport.lean"
      ]
    }
  ],
  "settlements": [],
  "items": [
    {
      "id": "S1",
      "title": "Session: apply the retry and redirect decisions",
      "outcome": "A session sends a request through a transport seam, follows a redirect chain and retries per Http.Policy, reports each attempt and redirect to a trace hook, and returns the final response or a typed failure.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Session.lean",
        "Http/Session/",
        "tests/suite/"
      ],
      "overlap": "serialize",
      "order": 1,
      "overlapNote": "tests/suite/ is edited again by S2b after this item lands",
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/s1-session",
      "evidence": [
        "contracts for a redirect chain, cross-origin credential stripping, the hop cap, idempotent retry and non-idempotent refusal, each with an observed red where a pre-fix outcome exists",
        "suite cases replacing gap-session-decisions, one line per case",
        "the trace hook observed with attempt and redirect events"
      ],
      "commit": "session: apply the retry and redirect decisions"
    },
    {
      "id": "S2a",
      "title": "Transport: carry a second exchange on one connection",
      "outcome": "The request renderer can leave a connection reusable, and both native transports expose a connection that runs another exchange on the same carrier, with the wire and the peer agreeing on keep-alive.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Wire/Head.lean",
        "Http/Engine.lean",
        "packages/transport-std/TransportStd",
        "packages/transport-leanin/TransportLeanin",
        "packages/transport-std/peer",
        "packages/transport-std/check",
        "packages/transport-leanin/peer",
        "packages/transport-leanin/check"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/s2a-keepalive",
      "evidence": [
        "two exchanges on one connection: one accept and two requests at the peer",
        "a peer that sends Connection: close yields two accepts",
        "a response whose framing ends the connection is not reused",
        "contracts with an observed red where a pre-fix outcome exists"
      ],
      "commit": "transport: carry a second exchange on one connection"
    },
    {
      "id": "S2b",
      "title": "Pool: reuse connections across exchanges",
      "outcome": "A pool acquires and releases connections by origin, and a session reuses a connection only when the reuse decision, the framing and the peer agree; idle connections expire and are closed.",
      "dependsOn": [
        "S1",
        "S2a"
      ],
      "consumes": [
        "SESSION-TRANSPORT"
      ],
      "ownedPaths": [
        "Http/Session/Pool.lean",
        "packages/transport-std/TransportStd",
        "packages/transport-leanin/TransportLeanin",
        "tests/suite"
      ],
      "overlap": "serialize",
      "order": 2,
      "overlapNote": "tests/suite/ was edited by S1; this item lands after it",
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/s2b-pool",
      "evidence": [
        "two session runs share one connection: one accept, two requests at the peer",
        "a peer that sends Connection: close yields two accepts",
        "cross-origin reuse is refused",
        "an idle connection expires and is closed",
        "contracts with an observed red where a pre-fix outcome exists"
      ],
      "commit": "transport: reuse connections across exchanges"
    },
    {
      "id": "B1",
      "title": "URL: represent the authorities and targets RFC 3986 allows",
      "outcome": "The URL model parses and renders bracketed IPv6 authorities, noncanonical ports and a path or query containing a literal ://, so such a Location resolves and its request target is rendered correctly.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Value.lean",
        "Http/Wire/Head.lean",
        "tests/wire/Check.lean"
      ],
      "overlap": "serialize",
      "order": 1,
      "overlapNote": "tests/wire/Check.lean and Http/Value.lean are edited again by B2 and B3 after this item lands",
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/b1-url",
      "evidence": [
        "an IPv6 Location resolves and renders a bracketed Host and request target",
        "a noncanonical port renders canonically, and a literal :// in a path is not read as a scheme",
        "the existing wire cases are unchanged",
        "contracts with an observed red where a pre-fix outcome exists"
      ],
      "commit": "url: represent the authorities and targets RFC 3986 allows"
    },
    {
      "id": "B2",
      "title": "Wire: decode response content codings",
      "outcome": "A response body with a supported Content-Encoding decodes to its plain bytes within a bound, an unsupported coding is a typed refusal, and an Accept-Encoding policy is available to callers.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Wire/Body.lean",
        "Http/Wire/Coding.lean",
        "Http/Wire.lean",
        "tests/wire/Check.lean"
      ],
      "overlap": "serialize",
      "order": 4,
      "overlapNote": "tests/wire/Check.lean was edited by B1; this item lands after it",
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/b2-coding",
      "evidence": [
        "a gzip response decodes to its plain bytes",
        "an unsupported coding is a typed refusal, not raw bytes",
        "a decoding bound refuses an expanding body",
        "contracts with an observed red where a pre-fix outcome exists"
      ],
      "commit": "wire: decode response content codings"
    },
    {
      "id": "B3",
      "title": "Engine: stream request bodies",
      "outcome": "A request body can be a source of pieces that the engine's write actions pull, so an upload streams without materialising the whole body, and the existing whole-body request keeps its behaviour.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Engine.lean",
        "Http/Value.lean",
        "tests/engine/Check.lean",
        "packages/transport-std/TransportStd/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/Exchange.lean"
      ],
      "overlap": "serialize",
      "order": 3,
      "overlapNote": "Http/Value.lean was edited by B1; this item lands after it",
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/b3-request-stream",
      "evidence": [
        "a body source larger than a bound streams, asserted at the peer by piece boundaries",
        "a whole-body request renders the same bytes as before",
        "contracts with an observed red where a pre-fix outcome exists"
      ],
      "commit": "engine: stream request bodies"
    },
    {
      "id": "B4",
      "title": "transport-curl: stream response pieces and trailers",
      "outcome": "The curl transport exposes response pieces and trailers in the same event shape as the native transports, or records why curl's whole-response surface cannot.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-curl/"
      ],
      "profile": "Focused",
      "workflow": "build-first",
      "branch": "wi/b4-curl-stream",
      "evidence": [
        "the suite's curl streaming row moves from GAP to PASS, or the attempt is recorded with the curl limitation and the row stays a GAP",
        "the existing curl cases are unchanged"
      ],
      "commit": "transport-curl: stream response pieces and trailers"
    }
  ]
}
```

## Deprecated and later

- `transport-curl` is deprecated and frozen. Its streaming/trailer item (B4) is dropped with it:
  the adapter's whole-response lifecycle is not worth extending when the package is scheduled for
  removal. It was later removed (`5b762bf`) once the native HTTP/2 client landed.
- Later: a native HTTP/2 client — framing, HPACK and multiplexing over the shared values and engine
  shape — replaces the curl fallback and is the base for gRPC.

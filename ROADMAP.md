# HTTP client: the remaining surface

## What this is

The delivered library covers the HTTP/1.1 client, its engine, session, pool and three
transports; a WebSocket client over both runtimes; and a pure RFC 6455 message layer. This
roadmap closes the remaining API, safety and transport gaps that consumers (signers, S3,
cloud clients, nats-lean) have reported, and records what stays out.

Each item is independently deliverable and runs as one isolated feature lead. Items land on
the collector branch by local merge; nothing is pushed and no pull request is opened until
the user asks. The final pull request to `main` is not authorized by this roadmap.

## Decisions

- **HTTP/2 stays a separate, later DAG.** The native HTTP/2 client is needed as a gRPC
  underpinning, but it is an epic (frame and HPACK codecs, a multiplexing stream engine, an
  adapter and conformance), not an item here. The deprecated `curl` transport remains the
  only HTTP/2 path until that DAG lands; it is frozen and is not updated by these items.
- **gRPC itself is out of scope.** This library provides the transport, streaming and
  trailer underpinnings; a gRPC library builds on them.
- **Signing is a first-class consumer.** The pure canonical pieces a signer needs (authority
  and origin-form target, ordered header values, encoded query pairs, UTF-8 header text and
  a usable checked-construction pattern) are exposed in one item with exact-relation checks.
- **A whole buffered response needs a bound.** The identity body of a whole-body response is
  unbounded today; a default with a per-request override is the first safety slice, before
  any streaming shape lands on the session.
- **Streaming and the driver are ordered, not parallel.** `Http.Session.lean` is the shared
  surface: the body bound, the streaming exchange shape, the pooled streaming body and the
  caller-monad driver land serially in that order, with the last two consuming the streaming
  shape.
- **Transport abandonment is a recorded decision.** Where `Std.Async` cannot close a live
  socket or interrupt DNS/TLS writes, the item either closes the gap or records it with a
  check that demonstrates it; it does not silently stay a README note.

## Items

| Id | Title | Size | Profile | Workflow |
| --- | --- | --- | --- | --- |
| P1 | Canonical signing surface | S | Focused | build-first |
| B1 | Bound a whole buffered response body | M | Standard | build-first |
| C1 | WebSocket client follow-ups | S | Standard | build-first |
| T1 | Transport abandonment and interruptibility | M | Standard | plan-first |
| S1 | Observe a final response while the request body is written | L | Standard | plan-first |
| S2 | Stream a response body over a pooled carrier | L | Standard | plan-first |
| D1 | Run the session driver in the caller's monad | L | Standard | plan-first |
| O1 | Opaque client and carrier handles | M | Standard | plan-first |

## Sequencing

P1, B1, C1 and T1 are independent and start together. On `Http.Session.lean`, B1 →
S1 → S2 → D1 land serially; S2 and D1 consume the streaming shape S1 settles. C1 and O1
share `WebSocketStd/Client.lean`; T1 and O1 share the transport package, so O1 lands last in
both. Suite case files are edited by several items; each edit is merged by the conductor and
the full suite is re-gated at every wave boundary.

```json
{
  "version": 2,
  "collector": "dag/client-completion",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [
    {
      "id": "STREAM",
      "name": "streaming exchange shape",
      "owner": "S1",
      "surface": ["Http/Session.lean"]
    }
  ],
  "items": [
    {
      "id": "P1",
      "title": "Canonical signing surface",
      "outcome": "A signer builds its canonical request from public API only: the request authority and origin-form target, every header value in wire order with the RFC 9110 combination rule, the encoded query pairs exactly as received, and a checked UTF-8 header text conversion, with the supported checked-construction pattern documented.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Value.lean",
        "Http/Wire/Head.lean",
        "Http/Wire/Body.lean",
        "tests/wire/Check.lean",
        "README.md"
      ],
      "profile": "Focused",
      "workflow": "build-first",
      "evidence": [
        "authority and origin-form target match the request renderer for IPv6 host, explicit default port, empty path, empty query and a raw query containing '?'",
        "headerValues is case-insensitive, in wire order and empty when absent; the combined form follows RFC 9110 order",
        "Query.encodedPairs reproduces received pairs byte-exact for raw and constructed queries",
        "UTF-8 header text round-trips through the octet carrier and invalid names or values still refuse",
        "the checked-construction pattern is documented and compiles in an example"
      ],
      "commit": "http: expose the canonical signing surface"
    },
    {
      "id": "B1",
      "title": "Bound a whole buffered response body",
      "outcome": "A whole-body response is bounded by default and a caller can raise or lower the bound per request; exceeding it is a typed failure that does not allocate the full body.",
      "dependsOn": [],
      "order": 1,
      "ownedPaths": [
        "Http/Session.lean",
        "Http/Wire/Limits.lean",
        "tests/session/Check.lean"
      ],
      "overlap": "serialize",
      "overlapNote": "Http/Session.lean is shared with S1, S2 and D1",
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a compressed and an identity response over the default bound each fail with the typed bound error before the body is retained",
        "a per-request override admits a body below it and refuses one above it",
        "the existing session checks are unchanged"
      ],
      "commit": "session: bound a whole buffered response body"
    },
    {
      "id": "C1",
      "title": "WebSocket client follow-ups",
      "outcome": "The LeanIn client's receive? accepts a caller stop token and per-read deadline with their typed outcomes, and the std client refuses a send after close before converting its payload.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/websocket-leanin/WebSocketLeanin/Client.lean",
        "packages/websocket-std/WebSocketStd/Client.lean",
        "tests/suite/WebSocketCases.lean"
      ],
      "overlap": "serialize",
      "overlapNote": "WebSocketStd/Client.lean is shared with O1",
      "order": 1,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a parked LeanIn read stopped by the caller consumes no message and a later receive proceeds",
        "an expired per-read bound is a typed deadline with the read admission released",
        "an answered ping does not reset the caller's next budget",
        "a send against a busy client performs no UTF-8 conversion",
        "the existing package cases and the suite WebSocket lane are unchanged"
      ],
      "commit": "websocket: add per-read controls and defer send conversion"
    },
    {
      "id": "T1",
      "title": "Transport abandonment and interruptibility",
      "outcome": "An abandoned std exchange releases its socket deterministically, or the limit is recorded with a check that demonstrates the leak and names the upstream capability it needs; an in-flight DNS, connect or TLS write either honours the deadline or is recorded the same way.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-std/TransportStd/Exchange.lean",
        "packages/transport-std/TransportStd/Config.lean",
        "packages/transport-std/README.md"
      ],
      "overlap": "serialize",
      "overlapNote": "the exchange and config files are shared with O1",
      "order": 2,
      "profile": "Standard",
      "workflow": "plan-first",
      "evidence": [
        "a bounded loopback check shows the peer observes EOF after an abandoned exchange, or the same check deterministically demonstrates retention",
        "a blackholed connect returns the typed deadline, or a bounded check demonstrates the uninterruptible phase",
        "the README limit is updated to the observed behaviour"
      ],
      "commit": "transport-std: bound exchange abandonment"
    },
    {
      "id": "S1",
      "title": "Observe a final response while the request body is written",
      "outcome": "A caller receives the final response head while its request body is still being written, and the body write's failure is reported without discarding an already-received response.",
      "dependsOn": [],
      "consumes": ["STREAM"],
      "ownedPaths": [
        "Http/Session.lean",
        "Http/Engine.lean",
        "tests/suite/StdCases.lean",
        "tests/suite/LeaninCases.lean"
      ],
      "overlap": "serialize",
      "overlapNote": "Http/Session.lean is shared with B1, S2 and D1",
      "order": 2,
      "profile": "Standard",
      "workflow": "plan-first",
      "evidence": [
        "a loopback peer answers early while the request body is still being written; the response head is observed before the write completes",
        "a write failure after the response is observed is reported without losing the response",
        "the existing suite rows for both adapters are unchanged"
      ],
      "commit": "session: observe a final response during a request body write"
    },
    {
      "id": "S2",
      "title": "Stream a response body over a pooled carrier",
      "outcome": "A pooled exchange delivers response pieces and the trailer section in the same event shape as a direct exchange, and an abandoned stream drains and releases the connection.",
      "dependsOn": ["S1"],
      "consumes": ["STREAM"],
      "ownedPaths": [
        "Http/Session.lean",
        "packages/transport-std/TransportStd/Pool.lean",
        "tests/suite/PoolCases.lean"
      ],
      "overlap": "serialize",
      "overlapNote": "Http/Session.lean is shared with B1, S1 and D1",
      "order": 3,
      "profile": "Standard",
      "workflow": "plan-first",
      "evidence": [
        "a chunked pooled response yields the same piece sequence as the direct transport",
        "a trailer section arrives after the last piece",
        "an abandoned pooled stream drains and the connection is reused exactly once"
      ],
      "commit": "pool: stream a response body over a pooled carrier"
    },
    {
      "id": "D1",
      "title": "Run the session driver in the caller's monad",
      "outcome": "The session driver runs in a caller-selected monad over the existing transport seam, so a runtime's effect can drive a session without a second implementation.",
      "dependsOn": ["S1"],
      "consumes": ["STREAM"],
      "ownedPaths": [
        "Http/Session.lean",
        "tests/suite/SessionCheck.lean"
      ],
      "overlap": "serialize",
      "overlapNote": "Http/Session.lean is shared with B1, S1 and S2",
      "order": 4,
      "profile": "Standard",
      "workflow": "plan-first",
      "evidence": [
        "an identity monad and an async monad drive the same session trace",
        "the existing session check keeps its decisions and trace order",
        "the library import closure stays runtime-free"
      ],
      "commit": "session: let the driver run in the caller's monad"
    },
    {
      "id": "O1",
      "title": "Opaque client and carrier handles",
      "outcome": "Client, Takeover and Connection are opaque over private implementations: an external caller cannot extract the underlying carrier or socket, and the write admission and close guarantees hold for any caller of the public API.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/websocket-std/",
        "packages/transport-std/TransportStd/Exchange.lean"
      ],
      "overlap": "serialize",
      "overlapNote": "WebSocketStd/Client.lean is shared with C1; the exchange file is shared with T1",
      "order": 3,
      "profile": "Standard",
      "workflow": "plan-first",
      "evidence": [
        "an external module cannot compile a structure eliminator that returns the socket or the takeover",
        "the intended operations and observations still reach the carrier",
        "the websocket and transport package cases and focused suite rows are unchanged"
      ],
      "commit": "websocket-std: make the client and carrier handles opaque"
    }
  ]
}
```

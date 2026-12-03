# WebSocket client: frames, the upgrade, and a LeanIn transport

## What this is

A WebSocket client for this library. RFC 6455 starts as an HTTP/1.1 upgrade: the client
renders an upgrade request, a peer answers `101 Switching Protocols` with a
`Sec-WebSocket-Accept` derived from the client's key, and every byte after the response
head is an RFC 6455 frame stream. The handshake and the frames are protocol codecs and
belong in `Http`, which stays runtime-free; the client that moves bytes belongs in a
package beside the transports.

The delivered HTTP client roadmap stays in `ROADMAP.http-client.md`; this file is the plan
of record for the WebSocket work.

## Decisions

- **Pure codecs in `Http`.** Frame encoding and decoding, the accept computation, and the
  close-code and control-frame rules are pure values with typed refusals. They carry no
  `IO`, no `LeanIn`, and no `Std.Async`, matching the library's import rule.
- **An upgrade request carries a rendering mode.** The HTTP renderer strips every
  caller `Connection` field, so an upgrade request needs an explicit mode that writes
  `Connection: Upgrade` beside the request's `Upgrade` field; the engine accepts that
  mode and the transports select it for an upgrade request. The caller-supplied field
  stays managed.
- **The upgrade is an engine outcome, not a body.** `101` ends an exchange at the head and
  hands back the carrier with the bytes already read; that connection is never pooled. The
  response body reader keeps refusing `101` as a body-bearing response.
- **One client runtime first.** The client lives in `packages/websocket-leanin/` over the
  LeanIn carrier: reads are the carrier's own `recv?`, so a stop or deadline cancels only
  a parked read, which is the property LeanIn's own client documents. A std-backed package
  can follow the same seam; curl cannot upgrade.
- **SHA-1 is written here.** The accept value needs SHA-1, which the tree does not have;
  it is a small pure function checked against the NIST vectors.
- **`nats-lean` is the consumer, not this repository's work.** Its `transport-ws` can move
  from `theoriclabs/leanws` to this client once it lands; that integration is a change in
  its repository.
- **Out of scope**: permessage-deflate, server side, extensions, subprotocol negotiation
  beyond echoing the caller's choice, and `wss` policy beyond the transport's existing TLS
  verification.

## Items

- **W1** frame codec (pure): masked client frames, length forms, fragmentation, control
  frames, close codes, typed violations.
- **W2** handshake (pure): upgrade request, accept computation, `101` validation and
  refusals, SHA-1 vectors.
- **W3** upgrade outcome in the engine and session: `101` yields the carrier with leftover
  bytes, never pooled; other statuses unchanged.
- **W4** the LeanIn client: connect, upgrade, send and receive under a message bound,
  deadline and stop, with a loopback peer check.

W1–W3 own disjoint paths and run together; W4 consumes all three. Three follow-up items
carry filed issues: the header surface, the std connect timeout, and the LeanIn absolute
exchange deadline; T1, C1 and S1 add date formatting, canonical accessors, and the session's
effect parameter, and the transport-streaming issues follow them. U1 exposes the request
authority and target alongside the client's renderer work, additively. P1 streams
a pooled response body; the transport observability and body-bound issues follow it.
W5 mirrors the WebSocket client over the Std.Async transport, which owns TCP and
the shared TLS session; W6 adds the per-read controls the LeanIn carrier needs;
nats-lean waits for both. the last two land after the client because they share its transport
paths. W2 and W3 are
Assurance: the accept check is a security boundary and the switch decides whether a
connection may be reused. W4 is Standard, under the boundary-inventory rule, with a
pinned contract for each public outcome.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#proposal",
      "reason": "the switching-protocols outcome reaches the two native adapters' action handling and the pool's reuse decision; the transport interface itself does not change",
      "changes": [
        {
          "item": "W3",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "Http/Engine.lean",
            "Http/Value.lean",
            "Http/Wire/Body.lean",
            "Http/Session.lean",
            "tests/engine/Check.lean",
            "tests/suite/EngineCases.lean"
          ],
          "to": [
            "Http/Engine.lean",
            "Http/Value.lean",
            "Http/Wire/Body.lean",
            "Http/Session.lean",
            "Http/Session/Pool.lean",
            "packages/transport-std/TransportStd/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "tests/engine/Check.lean",
            "tests/suite/EngineCases.lean",
            "tests/suite/PoolCases.lean"
          ]
        }
      ]
    },
    {
      "revision": 3,
      "source": "#proposal",
      "reason": "the renderer strips Connection, so an upgrade request cannot reach the wire; the client needs a Connection: Upgrade rendering mode and the engine and adapters to select it",
      "changes": [
        {
          "item": "W4",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/websocket-leanin",
            "tests/suite/WebSocketCases.lean",
            "tests/suite/Main.lean",
            "tests/suite/lakefile.lean"
          ],
          "to": [
            "packages/websocket-leanin",
            "tests/suite/WebSocketCases.lean",
            "tests/suite/Main.lean",
            "tests/suite/lakefile.lean",
            "Http/Wire/Head.lean",
            "Http/Engine.lean",
            "tests/engine/Check.lean",
            "packages/transport-std/TransportStd/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean"
          ],
          "basis": "boundary"
        }
      ]
    }
  ],
  "collector": "feat/websocket",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c lake build",
  "interfaces": [
    {
      "id": "WS-FRAME",
      "name": "RFC 6455 frame codec",
      "owner": "W1",
      "surface": [
        "Http/WebSocket/Frame.lean"
      ]
    },
    {
      "id": "WS-HANDSHAKE",
      "name": "upgrade handshake and accept check",
      "owner": "W2",
      "surface": [
        "Http/WebSocket/Handshake.lean"
      ]
    },
    {
      "id": "WS-UPGRADE",
      "name": "switching-protocols outcome that hands back the carrier",
      "owner": "W3",
      "surface": [
        "Http/Engine.lean"
      ]
    }
  ],
  "settlements": [
    {
      "interface": "WS-FRAME",
      "commit": "c20ea7c",
      "reason": "frame codec landed"
    },
    {
      "interface": "WS-HANDSHAKE",
      "commit": "7ba70c4",
      "reason": "handshake landed"
    },
    {
      "interface": "WS-UPGRADE",
      "commit": "08690ed",
      "reason": "switch outcome landed"
    }
  ],
  "items": [
    {
      "id": "W1",
      "title": "WebSocket frame codec",
      "outcome": "Client-side RFC 6455 frames encode and decode as pure values: masked client frames in all length forms, fragmentation, control frames, close codes, and every protocol violation as a typed refusal.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/WebSocket/Frame.lean",
        "tests/websocket/FrameCheck.lean"
      ],
      "overlap": "advisory",
      "order": 1,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "wire vectors, round trips, and invalid-frame refusals beside valid controls in tests/websocket/FrameCheck.lean"
      ],
      "commit": "websocket: encode and decode RFC 6455 frames"
    },
    {
      "id": "W2",
      "title": "Upgrade handshake and accept check",
      "outcome": "A caller-supplied key renders the upgrade request, and a 101 response is accepted only when Sec-WebSocket-Accept equals base64(SHA-1(key ++ GUID)); a mismatch, missing or duplicated fields, a wrong status, and a chosen subprotocol that the peer did not echo are typed refusals. SHA-1 matches the NIST vectors.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/WebSocket/Sha1.lean",
        "Http/WebSocket/Handshake.lean",
        "tests/websocket/HandshakeCheck.lean"
      ],
      "overlap": "advisory",
      "order": 2,
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "NIST SHA-1 vectors",
        "accepted control beside each refusal, with an assertion-level red on the pre-item base"
      ],
      "commit": "websocket: verify the upgrade handshake"
    },
    {
      "id": "W3",
      "title": "A 101 upgrade leaves an open carrier",
      "outcome": "An exchange answered with 101 ends at the response head and hands the caller the connection with the bytes already read as the first payload input; that connection is never pooled or reused, and every other status keeps its current framing.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Engine.lean",
        "Http/Value.lean",
        "Http/Wire/Body.lean",
        "Http/Session.lean",
        "Http/Session/Pool.lean",
        "packages/transport-std/TransportStd/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "tests/engine/Check.lean",
        "tests/suite/EngineCases.lean",
        "tests/suite/PoolCases.lean"
      ],
      "overlap": "advisory",
      "order": 3,
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "an engine case where a 101 yields the carrier and leftover bytes",
        "a session case asserting the upgraded connection is not pooled",
        "existing cases unchanged"
      ],
      "commit": "session: surface a switching-protocols upgrade"
    },
    {
      "id": "W4",
      "title": "LeanIn-backed WebSocket client",
      "outcome": "A caller connects to ws:// or wss:// over the LeanIn carrier, completes the upgrade, and exchanges text and binary messages with fragmentation and control frames answered, under a message bound, a deadline, and a stop; each failure is typed and the carrier closes on failure.",
      "dependsOn": [
        "W1",
        "W2",
        "W3"
      ],
      "consumes": [
        "WS-FRAME",
        "WS-HANDSHAKE",
        "WS-UPGRADE"
      ],
      "ownedPaths": [
        "packages/websocket-leanin",
        "tests/suite/WebSocketCases.lean",
        "tests/suite/Main.lean",
        "tests/suite/lakefile.lean",
        "Http/Wire/Head.lean",
        "Http/Engine.lean",
        "tests/engine/Check.lean",
        "packages/transport-std/TransportStd/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/Exchange.lean"
      ],
      "overlap": "advisory",
      "order": 4,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a loopback RFC 6455 peer check: echo, fragmentation, ping/pong, close, accept mismatch, message bound, deadline and stop"
      ],
      "commit": "websocket-leanin: a client over the LeanIn carrier"
    },
    {
      "id": "H1",
      "title": "Header construction and UTF-8 text conversion",
      "outcome": "A downstream module composes known-valid headers without threading `Except` through every builder, and converts UTF-8 text header values to and from the octet carrier losslessly; invalid names and values still refuse.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Value.lean",
        "tests/wire/Check.lean"
      ],
      "overlap": "advisory",
      "order": 5,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "known-valid construction and composition through the public API",
        "UTF-8 round trip through the carrier with the wire bytes preserved",
        "invalid name and value refusals beside the accepted controls"
      ],
      "commit": "header: compose validated headers and convert UTF-8 text"
    },
    {
      "id": "H2",
      "title": "transport-std: connect timeout",
      "outcome": "A caller sets a connect timeout independent of the exchange deadline; name resolution and connect are bounded by it, and a connect that exceeds it fails with the typed deadline failure while the exchange deadline still bounds the whole exchange.",
      "dependsOn": [
        "W4"
      ],
      "ownedPaths": [
        "packages/transport-std/",
        "tests/suite/StdCases.lean"
      ],
      "overlap": "advisory",
      "order": 6,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the timeout bounds a connect that does not complete",
        "a refused connect still fails promptly with its own typed failure",
        "the exchange deadline still applies across the whole exchange"
      ],
      "commit": "transport-std: bound connection establishment"
    },
    {
      "id": "H3",
      "title": "transport-leanin: exchange-wide absolute deadline",
      "outcome": "An exchange deadline bounds connection establishment and every response read in absolute time; a peer that trickles bytes within each per-read bound still fails at the absolute instant, while a per-read bound remains available.",
      "dependsOn": [
        "W4"
      ],
      "ownedPaths": [
        "packages/transport-leanin/",
        "tests/suite/LeaninCases.lean"
      ],
      "overlap": "advisory",
      "order": 7,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a trickling loopback peer and an absolute deadline; the exchange reports the total deadline at the instant and stops",
        "the per-read bound still behaves as before"
      ],
      "commit": "transport-leanin: hold an absolute exchange deadline"
    },
    {
      "id": "T1",
      "title": "Pure UTC date and time formatting",
      "outcome": "A caller formats an epoch instant as RFC 1123 and as the basic ISO form that signing schemes need, in UTC, without reading a clock; out-of-range instants are rejected or documented.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Time.lean",
        "tests/time/Check.lean"
      ],
      "overlap": "advisory",
      "order": 8,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "vector instants for both forms at epoch 0, a leap day, 2038 and 2100",
        "the module imports no clock and reads no wall time"
      ],
      "commit": "time: format UTC instants for signing"
    },
    {
      "id": "C1",
      "title": "Canonical header and query accessors",
      "outcome": "A signer reads every value of a header in wire order, combines repeated fields canonically, and obtains a query's encoded pairs exactly as received or rendered, without changing the wire bytes.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Value.lean",
        "tests/wire/Check.lean"
      ],
      "overlap": "advisory",
      "order": 9,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "every value in wire order and the absent case",
        "the combined canonical form for repeated fields",
        "raw-query pairs preserving bytes, and params encoded as the renderer writes them"
      ],
      "commit": "header: expose canonical values and query pairs"
    },
    {
      "id": "S1",
      "title": "Session driver in the caller's monad",
      "outcome": "A caller whose runtime is not IO drives the session and the pool through the same logic without capturing the executor, while the existing IO surface stays source-compatible; the pure retry and redirect policy is unchanged.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Session.lean",
        "Http/Session/Pool.lean",
        "tests/session/Check.lean"
      ],
      "overlap": "advisory",
      "order": 10,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the same session and pool scenarios over a non-IO carrier",
        "the IO cases unchanged and source-compatible",
        "the policy modules unchanged"
      ],
      "commit": "session: parameterize the driver over its effect"
    },
    {
      "id": "U1",
      "title": "Expose the request authority and origin-form target",
      "outcome": "A signer obtains the exact `Host` authority and origin-form request target that the renderer writes, for every URL shape the renderer accepts, without changing the wire bytes.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Wire/Head.lean",
        "tests/engine/Check.lean"
      ],
      "overlap": "advisory",
      "overlapNote": "Http/Wire/Head.lean and tests/engine/Check.lean are also edited concurrently by W4",
      "order": 11,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the exposed authority and target equal the bytes the renderer writes for bracketed hosts, default ports, an empty path and a raw empty query",
        "existing renderer cases unchanged"
      ],
      "commit": "url: expose the authority and origin-form target"
    },
    {
      "id": "P1",
      "title": "Pool: stream a response body over a pooled carrier",
      "outcome": "A large response read through the pool streams its body by pieces over a reused connection instead of buffering the whole body, while the existing buffered exchange keeps working for callers that want a whole response.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Session/Pool.lean",
        "tests/suite/PoolCases.lean"
      ],
      "overlap": "advisory",
      "order": 12,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a pool-reused carrier delivers a body by pieces in order to the caller",
        "the buffered exchange path is unchanged",
        "the pool's reuse decision still holds after a streamed response"
      ],
      "commit": "pool: stream a response body over a reused carrier"
    },
    {
      "id": "W5",
      "title": "WebSocket client over Std.Async",
      "outcome": "A caller upgrades ws:// or wss:// over the Std.Async transport, which owns TCP and the shared TLS session and hands back the open carrier with its already-read bytes; the client then exchanges messages with the same protocol behaviour as the LeanIn one: masking, fragment ordering, text UTF-8 and binary, ping answered, a bounded close, message and fragment bounds judged from each header, and typed errors that keep a carrier failure, a protocol failure, a clean peer close, an empty read, a cancellation and an expired deadline apart. One outstanding read; a peer close frame surfaced as an observation; an upgraded connection never pooled.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/WebSocket/Message.lean",
        "packages/websocket-std/",
        "packages/websocket-leanin/WebSocketLeanin/Client.lean",
        "packages/transport-std/TransportStd/Exchange.lean",
        "tests/suite/WebSocketCases.lean",
        "tests/suite/Main.lean",
        "tests/suite/lakefile.lean"
      ],
      "overlap": "advisory",
      "order": 13,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a loopback std upgrade exercises masking, fragmentation, ping, close, bounds and the tls-vs-upgrade failure split",
        "the shared message layer used by both clients",
        "a stop or deadline cancels only a parked read",
        "the README states the connection the client owns, its TLS configuration and the Std deferred-close limit"
      ],
      "commit": "websocket-std: a client over the std transport"
    },
    {
      "id": "W6",
      "title": "Per-read controls for the LeanIn client",
      "outcome": "A caller receives over the LeanIn WebSocket client with its own stop token and per-read relative deadline: a stop or expiry ends that read as a typed cancellation or deadline without consuming a message and releases the read admission, an answered ping does not reset the caller's budget, and clean EOF, a peer close and a delivered message keep their current shapes.",
      "dependsOn": [
        "W5"
      ],
      "ownedPaths": [
        "packages/websocket-leanin/WebSocketLeanin/Client.lean",
        "tests/suite/WebSocketCases.lean"
      ],
      "overlap": "advisory",
      "order": 14,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a parked read stopped by the caller consumes no message and a later receive proceeds",
        "an expired per-read bound is a typed deadline with the admission released",
        "a ping answered inside the call leaves the caller's next budget unchanged",
        "clean EOF, a peer close and a message keep their shapes"
      ],
      "commit": "websocket-leanin: receive with the caller's controls"
    }
  ]
}
```

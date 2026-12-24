# v0.28 next wave: client H2 TLS and streaming, H2 duplex/request-body gaps, and server cleanup

This wave picks up the six open `next` issues after v0.27.0:
- `#211` HTTP/2 client duplex receive-cancellation frame loss;
- `#213` reusable WebSocket server component over H1.1 `serveUpgrade`;
- `#233` adopt LeanIn #316 cancel/withdraw/drain in the streaming response driver;
- `#235` H2 downstream request-body streaming/duplex proxy primitive composition gap;
- `#236` TLS client-side HTTP/2 for the pooled/multiplexed `TransportLeanin` routes;
- `#237` non-retaining large-body streaming mode for `TransportLeanin.Client` (H1 first).

## Decisions

- **Baseline is v0.27.0 / LeanIn v0.34.0.** The repository already pins LeanIn `v0.34.0`
  (`49e73fd50da0d53ab2f9dbf07b659b24ef84397d`), which carries #315/#316 teardown fixes and the
  #322/#323 `File`/`BlockingPool` primitives. No new LeanIn wait item is needed before this wave.
  If an item finds a concrete missing LeanIn primitive, it is raised upstream for scoping rather
  than worked around in an application package.
- **H2 receive correctness comes first.** `N211` fixes the client receive-cancellation race before
  `N237` (whose Client stream/facade imports the H2 connection module), `N236` (TLS H2
  multiplexing), and `N235` (H2 duplex/request-body composition) consume it. `N211`, `N213`, and
  `N233` start independently; `N237` follows `N211`, and `N235`/`N236` follow both. The
  dependency level with width one at `N237` is intentional: it is the shared Client stream/facade
  integration point, while `N213` and `N233` run alongside `N211`.
- **Source ownership is split by file where possible.** `N233` owns the H1 streaming driver in
  `HttpServerLeanin/Server.lean`; `N235` owns `HttpServerLeanin/H2.lean` and the proxy fixture;
  `N213` owns the WebSocket server module and `Http/WebSocket/`. Shared package manifests, check
  directories, benchmark scripts, and reader documentation are advisory-overlap: edits are
  independent, merged as textual glue, and re-gated. `N236` and `N237` split TLS/protocol work from
  H1 stream-retention work but both may touch `Client` configuration/facade and package checks;
  these are advisory-overlap and re-gated after merge. N236 additionally owns
  `Client/Backend.lean` and `Client/H2Connection.lean` to pass endpoint TLS/ALPN settings into the
  H2 backend and wrap the pinned socket handshake/send/recv with `sc_tls`; N211 and N237 are merged,
  so no active item shares those two paths. N236 also updates existing checks whose expectations
  encode the old HTTPS `.http2` refusal: `ClientVerificationContract.lean`,
  `ClientFacadeContract.lean`, and transport-std's `ProtocolNegotiationContract.lean`.
- **H1 remains the production HTTPS blob route.** `N237` delivers non-retaining H1 streaming for
  multi-worker `Client`/`OriginPool`; `N236` adds TLS H2 multiplexing as an independently
  benchmarked route. `N236` follows `N237` because the shared client configuration/facade and
  session transport options land there first; `N235` stays h2c/cleartext in the proxy fixture.
- **No product proxy route or server-side TLS is in scope.** `N235` adds only minimal public
  primitive composition and fixture coverage; `N213` adds the reusable WebSocket server component
  without changing existing routes, and TLS termination remains external.
- **Profiles and workflow.** `N236` is Assurance because it introduces verified TLS and
  multiplexed client routing; all other items are Standard. Every item uses `build-first`.
- **Delivery and collector.** Items merge locally into `dag/v028-next`; one collector draft pull
  request against `main` carries the wave and its checklist. No item opens its own pull request.
- **Scope changes stay explicit.** Ownership, evidence, and outcomes can be amended through the
  roadmap log as each slice is understood; item/edge structure and the gate are fixed at kickoff.
  Small downstream reports may be admitted as additional items when they can run alongside
  in-flight work or resolve a serious blocker; anything larger is a scope decision before dispatch.

## Not in this wave

- #128 destination `Subclient`/default headers/protocol-independent H2 duplex policy (later).
- #234 remaining `awaitLeaf` teardown bookkeeping documentation/removal (later cleanup).
- #238 server-side TLS for H1/H2/WebSocket (later; external TLS termination remains the deployment
  answer).
- H2 non-retaining large-body streaming sink (separate follow-up after `N237` H1 first).
- H2 WebSocket extended CONNECT (RFC 8441) and Autobahn conformance (#58/#70).

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#steering",
      "reason": "N236 must edit Client/Backend.lean and Client/H2Connection.lean to pass endpoint TLS/ALPN settings into the H2 backend and wrap the pinned socket send/recv/handshake with sc_tls; N211 and N237 are merged, so no active item owns those paths",
      "changes": [
        {
          "item": "N236",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
            "packages/transport-leanin/TransportLeanin/H2/Pool.lean",
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/TransportLeanin/Config.lean",
            "packages/transport-leanin/TransportLeanin/Negotiation.lean",
            "packages/transport-leanin/TransportLeanin/Client/Config.lean",
            "packages/transport-leanin/TransportLeanin/Client/Facade.lean",
            "packages/transport-leanin/check/TlsH2ClientContract.lean",
            "packages/transport-leanin/check/TlsH2Peer.c",
            "packages/transport-leanin/lakefile.lean",
            "bench/scripts",
            "bench/contracts/performance-doc-shape.sh",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "docs/PERFORMANCE.md"
          ],
          "to": [
            "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
            "packages/transport-leanin/TransportLeanin/H2/Pool.lean",
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/TransportLeanin/Config.lean",
            "packages/transport-leanin/TransportLeanin/Negotiation.lean",
            "packages/transport-leanin/TransportLeanin/Client/Config.lean",
            "packages/transport-leanin/TransportLeanin/Client/Facade.lean",
            "packages/transport-leanin/TransportLeanin/Client/Backend.lean",
            "packages/transport-leanin/TransportLeanin/Client/H2Connection.lean",
            "packages/transport-leanin/check/TlsH2ClientContract.lean",
            "packages/transport-leanin/check/TlsH2Peer.c",
            "packages/transport-leanin/lakefile.lean",
            "bench/scripts",
            "bench/contracts/performance-doc-shape.sh",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "docs/PERFORMANCE.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 3,
      "source": "#steering",
      "reason": "N236 must update existing client/negotiation contracts that assert the old unsupported .http2 over https refusal; these previously unowned check files are added to N236 scope",
      "changes": [
        {
          "item": "N236",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
            "packages/transport-leanin/TransportLeanin/H2/Pool.lean",
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/TransportLeanin/Config.lean",
            "packages/transport-leanin/TransportLeanin/Negotiation.lean",
            "packages/transport-leanin/TransportLeanin/Client/Config.lean",
            "packages/transport-leanin/TransportLeanin/Client/Facade.lean",
            "packages/transport-leanin/TransportLeanin/Client/Backend.lean",
            "packages/transport-leanin/TransportLeanin/Client/H2Connection.lean",
            "packages/transport-leanin/check/TlsH2ClientContract.lean",
            "packages/transport-leanin/check/TlsH2Peer.c",
            "packages/transport-leanin/lakefile.lean",
            "bench/scripts",
            "bench/contracts/performance-doc-shape.sh",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "docs/PERFORMANCE.md"
          ],
          "to": [
            "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
            "packages/transport-leanin/TransportLeanin/H2/Pool.lean",
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/TransportLeanin/Config.lean",
            "packages/transport-leanin/TransportLeanin/Negotiation.lean",
            "packages/transport-leanin/TransportLeanin/Client/Config.lean",
            "packages/transport-leanin/TransportLeanin/Client/Facade.lean",
            "packages/transport-leanin/TransportLeanin/Client/Backend.lean",
            "packages/transport-leanin/TransportLeanin/Client/H2Connection.lean",
            "packages/transport-leanin/check/TlsH2ClientContract.lean",
            "packages/transport-leanin/check/TlsH2Peer.c",
            "packages/transport-leanin/lakefile.lean",
            "bench/scripts",
            "bench/contracts/performance-doc-shape.sh",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "docs/PERFORMANCE.md",
            "packages/transport-leanin/check/ClientVerificationContract.lean",
            "packages/transport-leanin/check/ClientFacadeContract.lean",
            "packages/transport-std/check/ProtocolNegotiationContract.lean"
          ]
        }
      ]
    }
  ],
  "collector": "dag/v028-next",
  "base": "554ac34037c550d48f80c7bdd0ed18c1717562ed",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run \"$f\"; done && cd tests/suite && lake build && lake exe http-suite'",
  "items": [
    {
      "id": "N211",
      "title": "H2 client duplex receive cancellation retains in-flight frames",
      "outcome": "Concurrent multiplexed HTTP/2 duplex/subscription receives no longer lose in-flight HEADERS/DATA when a receive stop is withdrawn or re-armed. H2Connection keeps one reader/demultiplexing path or stops only where losing an accepted native read is safe, preserving deadlines, cancellation, flow control, owner-lane access, and typed failures; a deterministic loopback reproduction fails at base and passes after the fix while existing client and H2 contracts stay green.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/Client/H2Connection.lean",
        "packages/transport-leanin/check/ClientH2DuplexReceiveContract.lean",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/README.md",
        "AGENTS.md"
      ],
      "overlap": "advisory",
      "overlapNote": "Shares packages/transport-leanin/check/, lakefile.lean, README and AGENTS with N236/N237; each adds distinct contract files/targets and doc sections, and N236 depends on this item, so concurrent edits are textual glue merged and re-gated.",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/n211-h2-duplex-cancel",
      "evidence": [
        "deterministic loopback H2 duplex receive-cancellation contract/stress red at base and green after fix with a same-run control; existing transport-leanin-h2-outbound-duplex-contract, transport-leanin-client-facade-contract, transport-leanin-client-verification-contract, and suite H2 cases green",
        "standard full gate green on final bytes"
      ],
      "commit": "transport-leanin: preserve H2 duplex receive completion across cancellation"
    },
    {
      "id": "N213",
      "title": "Reusable WebSocket server over H1.1 serveUpgrade",
      "outcome": "A public typed WebSocket server component/route over the H1.1 serveUpgrade handover exists in http-server-leanin, using the shared Http.WebSocket handshake/frame/reassembly codecs with subprotocol selection, client masking, fragmentation and UTF-8 validation, ping/pong, close handshake validation, configurable bounds, ordered writes/backpressure, stop/cancel/deadline handling, typed outcomes, and clean carrier teardown. Loopback contracts cover positive, refusal, limit, failure, and HTTP/SSE interleaving cases; existing serve, serveUpgrade, client, and H2 routes are unchanged.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/WebSocket/",
        "packages/http-server-leanin/HttpServerLeanin/WebSocket.lean",
        "packages/http-server-leanin/HttpServerLeanin.lean",
        "packages/http-server-leanin/check/WebSocketServerContract.lean",
        "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
        "packages/http-server-leanin/lakefile.lean",
        "tests/interop/ws/",
        "packages/http-server-leanin/README.md",
        "README.md",
        "AGENTS.md",
        "bench/contracts/route-matrix-shape.sh",
        "bench/contracts/agents-inventory.sh"
      ],
      "overlap": "advisory",
      "overlapNote": "Shares http-server-leanin check/, lakefile.lean, README and root documentation with N233/N235; adds a new websocket module and distinct check files/targets, so concurrent edits are textual glue merged and re-gated.",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/n213-ws-server",
      "evidence": [
        "loopback WebSocket server contracts cover accepted 101 and subprotocol selection, malformed/non-upgrade/refused handshakes with same-run controls, masked fragments, empty/binary/text messages, ping/pong, server/peer close, invalid UTF-8/control/close frames, configured bounds, backpressure, stop/cancel/deadline, connection failure containment, and interleaving with ordinary HTTP and SSE; existing SseWebSocketInterleavingContract and client contracts remain green",
        "optional independent loopback interop against the existing Python websockets peer; standard full gate and doc/inventory shape checks green on final bytes"
      ],
      "commit": "http-server-leanin: add reusable WebSocket server over serveUpgrade"
    },
    {
      "id": "N233",
      "title": "Adopt LeanIn #316 cancel/withdraw/drain in streaming driver teardown",
      "outcome": "The P2 streaming response driver uses LeanIn v0.34.0's public Submitted cancel/withdraw/drain primitive in place of the D4b workaround, preserving pinnedClosedMessage, sink/job/producer/registration cleanup, and deterministic stop-drain with no late owner-route push or hang; streaming sink stop-drain/closed-cause and H1/H2 route contracts remain green.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/check/ProxyStreamingSinkContract.lean",
        "packages/http-server-leanin/lakefile.lean",
        "AGENTS.md",
        "docs/PERFORMANCE.md",
        "bench/contracts/performance-doc-shape.sh"
      ],
      "overlap": "advisory",
      "overlapNote": "Shares http-server-leanin lakefile.lean and documentation/shape paths with N213/N235/N236/N237; source ownership is Server.lean while N235 owns H2.lean, so concurrent edits are independent and merge as textual glue before re-gating.",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/n233-leanin-316",
      "evidence": [
        "LeanIn v0.34.0 #316 Submitted cancel/withdraw/drain adopted in Server.lean D4b streaming driver; ProxyStreamingSinkContract PS3/R8 stop-drain and closed-cause rows plus H1/H2 streaming sink route contracts and route-matrix green",
        "standard full gate and performance-doc shape checks green on final bytes"
      ],
      "commit": "http-server-leanin: adopt LeanIn #316 cancel/drain in streaming driver"
    },
    {
      "id": "N235",
      "title": "H2 downstream request-body streaming and duplex proxy primitive composition",
      "outcome": "The minimal public HttpServerLeanin/TransportLeanin primitive composition exists to forward a live H2 downstream request body incrementally without whole-body buffering and to support bidirectional duplex pass-through in the test-only proxy fixture, preserving flow control, cancellation/reset/GOAWAY scoping, bounded backpressure, and the no-library-product-proxy boundary; fixture coverage exercises H2 downstream request-body streaming/duplex against H1/H2 upstream cells with controls, and existing P2/P3 and proxy contracts remain green.",
      "dependsOn": [
        "N211",
        "N237"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/check/H2RequestDuplexContract.lean",
        "packages/http-server-leanin/lakefile.lean",
        "tests/proxy/",
        "bench/scripts/run-proxy-streaming.sh",
        "bench/contracts/proxy-streaming-shape.sh",
        "packages/http-server-leanin/README.md",
        "README.md",
        "AGENTS.md"
      ],
      "overlap": "advisory",
      "overlapNote": "Shares http-server-leanin check/, lakefile.lean and root docs with N213/N233; source ownership is H2.lean and the proxy fixture while N233 owns Server.lean and N213 owns the websocket module, so concurrent edits merge as textual glue and are re-gated.",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/n235-h2-request-duplex",
      "evidence": [
        "public H2 downstream request-body streaming/duplex composition exercised by tests/proxy ProxyFixture and ProxyStreamingFixtureCheck for H2-to-H1/H2 upstream cells, with bodyful streaming/duplex rows and controls; existing P2/P3 contracts, flow control, reset/GOAWAY, proxy shape check, and standard full gate green",
        "no product proxy route, policy, or configuration added"
      ],
      "commit": "http-server-leanin: compose H2 request-body streaming and duplex proxy primitives"
    },
    {
      "id": "N236",
      "title": "TLS client-side HTTP/2 for pooled and multiplexed TransportLeanin routes",
      "outcome": "Verified TLS client HTTP/2 over ALPN h2 works on the pooled/multiplexed TransportLeanin routes: TLS session establishment through sc_tls, typed ALPN refusal with no silent fallback for explicit .http2, multiple concurrent streams over one reused connection through the pooled/multiplexed Client and OriginPool, and preserved flow control, reset/GOAWAY/failure scoping, cancellation/deadline, and h2c/H1 TLS behavior. Loopback verified-TLS contracts cover ALPN selection/refusal, multiplexing, reset/GOAWAY scoping and reuse; HTTPS/TLS H2 vs H1 benchmark rows and docs record the supported routes and limits.",
      "dependsOn": [
        "N211",
        "N237"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
        "packages/transport-leanin/TransportLeanin/H2/Pool.lean",
        "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
        "packages/transport-leanin/TransportLeanin/Config.lean",
        "packages/transport-leanin/TransportLeanin/Negotiation.lean",
        "packages/transport-leanin/TransportLeanin/Client/Config.lean",
        "packages/transport-leanin/TransportLeanin/Client/Facade.lean",
        "packages/transport-leanin/TransportLeanin/Client/Backend.lean",
        "packages/transport-leanin/TransportLeanin/Client/H2Connection.lean",
        "packages/transport-leanin/check/TlsH2ClientContract.lean",
        "packages/transport-leanin/check/TlsH2Peer.c",
        "packages/transport-leanin/lakefile.lean",
        "bench/scripts",
        "bench/contracts/performance-doc-shape.sh",
        "packages/transport-leanin/README.md",
        "README.md",
        "AGENTS.md",
        "docs/PERFORMANCE.md",
        "packages/transport-leanin/check/ClientVerificationContract.lean",
        "packages/transport-leanin/check/ClientFacadeContract.lean",
        "packages/transport-std/check/ProtocolNegotiationContract.lean"
      ],
      "overlap": "advisory",
      "overlapNote": "Shares packages/transport-leanin check/, lakefile.lean, Client Config/Facade, bench/docs paths with N237 (and check/lakefile with N211); N236 depends on N211 and its TLS/protocol changes are independent of N237 stream-retention changes, so concurrent edits merge as textual glue and are re-gated.",
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/n236-tls-h2",
      "evidence": [
        "verified-TLS loopback H2 contracts cover ALPN h2 selection and refusal, multiple concurrent streams over one reused connection through pooled Client/OriginPool, reset/GOAWAY/failure scoping, H1 TLS fallback, and unchanged h2c/H1 TLS/TransportStd one-shot TLS H2 behavior",
        "HTTPS/TLS H2 vs H1 benchmark rows recorded; docs and shape contracts cover supported routes and limits; standard full gate green on final bytes"
      ],
      "commit": "transport-leanin: add TLS HTTP/2 to pooled and multiplexed client routes"
    },
    {
      "id": "N237",
      "title": "Non-retaining large-body streaming mode for TransportLeanin.Client (H1 first)",
      "outcome": "TransportLeanin.Client has an additive opt-in non-retaining streaming mode for H1 responses: next? delivers head, non-empty data pieces, non-empty trailers, and end in order while tracking delivered bytes for maxBodyBytes; the body is never retained or repeatedly appended, await semantics are explicit (terminal metadata/trailers with empty body or typed refusal), and cancellation/deadline/typed failures, H1 carrier reuse, close-on-abandon, and multi-worker Client/OriginPool behavior are preserved. Existing streaming/await behavior remains the default and existing contracts stay green.",
      "dependsOn": [
        "N211"
      ],
      "ownedPaths": [
        "Http/Session/Transport.lean",
        "packages/transport-leanin/TransportLeanin/Client/Stream.lean",
        "packages/transport-leanin/TransportLeanin/Client/Facade.lean",
        "packages/transport-leanin/TransportLeanin/Client/Standalone.lean",
        "packages/transport-leanin/TransportLeanin/Client/Config.lean",
        "packages/transport-leanin/check/ClientNonRetainingStreamContract.lean",
        "packages/transport-leanin/lakefile.lean",
        "bench/scripts/",
        "bench/contracts/performance-doc-shape.sh",
        "packages/transport-leanin/README.md",
        "README.md",
        "AGENTS.md",
        "docs/PERFORMANCE.md"
      ],
      "overlap": "advisory",
      "overlapNote": "Shares Http/Session/Pool and transport-leanin Client Config/Facade, check/, lakefile.lean, bench/docs paths with N236 (and check/lakefile with N211); stream-retention work is independent of TLS/protocol work, so concurrent edits merge as textual glue and are re-gated.",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/n237-client-no-retain",
      "evidence": [
        "loopback large multi-chunk H1 streaming contracts cover no body retention or quadratic append, maxBodyBytes tracking/refusal, explicit await semantics, event order, cancellation/deadline, carrier reuse/close-on-abandon, and multi-worker Client/OriginPool reuse; existing streaming and await contracts remain green",
        "large-body/blob range benchmark rows record throughput, RSS and copy/CPU behavior; docs and shape contracts record the new mode and default compatibility; standard full gate green on final bytes"
      ],
      "commit": "transport-leanin: add non-retaining H1 client streaming mode"
    }
  ]
}
```

# ROADMAP — Unix-domain socket support for sc-http-lean

Follow-up to v0.36.0 for the sc-omp-proxy upstream asks:

- **PIN** adopts the next LeanIn minor release carrying Unix peer credentials and long-lived
  pinned Unix listener serving (LeanIn issues #337/#338), without changing existing HTTP/1.1
  behavior.
- **U1 (#263)** adds the Unix-domain H1 single-loop streaming-sink server entry and the
  pre-parse per-connection context factory with peer-credential admission facts.
- **U2 (#264)** adds the path-pinned Unix-domain client carrier for `Http.Session`.
- **DOC** records the new routes, admission context, carrier, limits and check inventory.

## Decisions

- **External prerequisite.** PIN cannot start until LeanIn tags the release carrying #337
  (`PeerCredentials`/owner-lane accessor) and #338 (long-lived listener-generic pinned serve and
  the Unix connection abstraction). The pin bump is the merge boundary; U1 and U2 consume that
  release only through PIN.
- **No pure `Http` changes.** Unix domain sockets are a transport concern. HTTP/1.1 framing,
  header rules and the mandatory `Host` rule stay unchanged; no protocol codec learns about
  paths or peer credentials.
- **Separate Unix server entry.** U1 adds a sibling
  `HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix` rather than overloading the IP entry:
  `Std.Net.SocketAddress` cannot represent a Unix path and LeanIn's Unix listener reports a
  `ByteArray` path with no ephemeral port. The Unix entry has a Unix-specific announce callback
  and shares the existing accepted-connection driver, parser, limits, lifecycle, cancellation
  and blocking pool; it owns no second accept loop. IP and Unix entries both use LeanIn's
  long-lived listener-generic pinned serve.
- **Admission facts before parsing.** `HttpServerLeanin.Admission.ConnectionFacts` is
  `{ path : ByteArray; peerCredentials : LeanIn.Net.Unix.PeerCredentials }`. The Unix route
  reads the owner-lane LeanIn peer-credential accessor once at connection-body entry, before
  any request head read, before the context factory and before `onAccepted?`. The additive
  `connectionContext? : Option (ConnectionFacts → Context → IO Context) := none` derives the
  immutable per-connection context from the static `handlerContext`; `none` keeps the static
  context unchanged. A typed credential error or factory failure fails closed: no response
  bytes, no handler, no `onAccepted?` and no `onBodyFailure`; the error is reported through the
  required additive `onConnectionFailure : IO.Error → IO Unit`, and a throw from that callback
  propagates as the route error. Request parsing and limits remain independent.
- **No fabricated IP metadata.** The Unix route calls no IP-specific peer/port observation and
  reports no synthetic address; applications using `HttpOtel.ServerOptions` omit address/port
  for Unix connections. `ServerTelemetry` itself carries no address/port fields.
- **Unix client carrier layers.** U2 adds a byte carrier over `Runtime.PinnedConn` from
  `LeanIn.Net.Unix.connectPinned` and a public `TransportLeanin.Unix.sessionTransport` over the
  existing `Http.Session.Transport` seam. The first slice provides `send` and `sendBounded?`
  only: no `openStream?`/`openStreamPolicy?`/`sendSource?`, no pooling, and no `Client` or
  `Standalone` facade changes.
- **Fixed authority and Host refusal.** `TransportLeanin.Unix.FixedAuthority` has a private
  constructor and validating `FixedAuthority.of? host port`: canonical lowercase host,
  `Http.Url` spelling, IPv6 unbracketed, port 1..65535. Scheme is always `http`; the URL
  authority check and the single canonical `Host` header check both run before connecting or
  writing any byte. An absent, multiple or mismatching `Host` is refused typed and the request
  is never rewritten. Same-authority redirects follow existing policy; a cross-authority
  redirect fails the check before any connect or write; retry and credential-stripping
  behavior are preserved.
- **Pin assertion surface.** PIN also owns the LeanIn pin assertion in
  `packages/http-otel/check/NoTelemetryClosureContract.lean`, the only pin literal outside its
  initial owned paths.
- **Docs after implementation.** U1 and U2 own code, contracts and build targets; DOC owns
  reader-facing documentation, the performance route-count prose and check inventory after
  both land. PIN owns the pin facts and pin shape scripts; DOC reconciles documentation
  additions on the final tree.

## Not in this roadmap

- Abstract-namespace Unix sockets, descriptor passing, non-Linux peer-credential semantics,
  TLS over Unix sockets, and HTTP/2 or WebSocket over Unix sockets.
- `openStream`/`sendSource`/pooled Unix client routes, `Client`/`Standalone` Unix facades, or
  generic Unix carrier pooling.
- Moving peer credentials or paths into the pure `Http` request/response model.
- sc-omp-proxy application policy, `SO_PEERCRED` authorization rules, or application admission
  decisions beyond passing the immutable connection facts to the context factory.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#proposal",
      "reason": "PIN needs the http-otel no-telemetry closure pin assertion path",
      "changes": [
        {
          "item": "PIN",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "lakefile.lean",
            "lake-manifest.json",
            "AGENTS.md",
            "README.md",
            "docs/PERFORMANCE.md",
            "docs/TELEMETRY.md",
            "docs/THIRD_PARTY.md",
            "bench/lakefile.lean",
            "bench/lake-manifest.json",
            "bench/contracts/h1-verification-shape.sh",
            "bench/contracts/h3-client-contract.md",
            "bench/contracts/h3-client-shape.sh",
            "bench/contracts/leanin-0360-shape.sh",
            "bench/contracts/leanin-0370-shape.sh",
            "bench/contracts/performance-doc-shape.sh",
            "bench/scripts/H1-VERIFICATION.md",
            "bench/scripts/run-h3-client-bench.sh",
            "packages/http-otel/lakefile.lean",
            "packages/http-otel/lake-manifest.json",
            "packages/http-otel/README.md",
            "packages/http-otel/check/contracts/lakefile.lean",
            "packages/http-otel/check/contracts/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/http-server-leanin/README.md",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/transport-leanin/README.md",
            "packages/transport-leanin/check/ClientRuntimeOverheadEvidence.md",
            "packages/transport-quic/lakefile.lean",
            "packages/transport-quic/lake-manifest.json",
            "packages/transport-quic/README.md",
            "packages/transport-quic/tests/contract-package.sh",
            "packages/transport-quic/tests/package-contract.md",
            "packages/transport-quic/tests/fixtures/leanin-v0.36.0.bundle",
            "packages/transport-quic/tests/fixtures/leanin-v0.37.0.bundle",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "packages/websocket-leanin/README.md",
            "tests/proxy/lakefile.lean",
            "tests/proxy/lake-manifest.json",
            "tests/suite/lakefile.lean",
            "tests/suite/lake-manifest.json"
          ],
          "to": [
            "lakefile.lean",
            "lake-manifest.json",
            "AGENTS.md",
            "README.md",
            "docs/PERFORMANCE.md",
            "docs/TELEMETRY.md",
            "docs/THIRD_PARTY.md",
            "bench/lakefile.lean",
            "bench/lake-manifest.json",
            "bench/contracts/h1-verification-shape.sh",
            "bench/contracts/h3-client-contract.md",
            "bench/contracts/h3-client-shape.sh",
            "bench/contracts/leanin-0360-shape.sh",
            "bench/contracts/leanin-0370-shape.sh",
            "bench/contracts/performance-doc-shape.sh",
            "bench/scripts/H1-VERIFICATION.md",
            "bench/scripts/run-h3-client-bench.sh",
            "packages/http-otel/lakefile.lean",
            "packages/http-otel/lake-manifest.json",
            "packages/http-otel/README.md",
            "packages/http-otel/check/contracts/lakefile.lean",
            "packages/http-otel/check/contracts/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/http-server-leanin/README.md",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/transport-leanin/README.md",
            "packages/transport-leanin/check/ClientRuntimeOverheadEvidence.md",
            "packages/transport-quic/lakefile.lean",
            "packages/transport-quic/lake-manifest.json",
            "packages/transport-quic/README.md",
            "packages/transport-quic/tests/contract-package.sh",
            "packages/transport-quic/tests/package-contract.md",
            "packages/transport-quic/tests/fixtures/leanin-v0.36.0.bundle",
            "packages/transport-quic/tests/fixtures/leanin-v0.37.0.bundle",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "packages/websocket-leanin/README.md",
            "tests/proxy/lakefile.lean",
            "tests/proxy/lake-manifest.json",
            "tests/suite/lakefile.lean",
            "tests/suite/lake-manifest.json",
            "packages/http-otel/check/NoTelemetryClosureContract.lean"
          ]
        }
      ]
    },
    {
      "revision": 3,
      "source": "#proposal",
      "reason": "DOC must reconcile docs/PERFORMANCE.md route-count prose with the Unix sink route",
      "changes": [
        {
          "item": "DOC",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "AGENTS.md",
            "README.md",
            "docs/TELEMETRY.md",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/README.md",
            "bench/contracts/agents-inventory.sh",
            "bench/contracts/route-matrix-shape.sh"
          ],
          "to": [
            "AGENTS.md",
            "README.md",
            "docs/TELEMETRY.md",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/README.md",
            "bench/contracts/agents-inventory.sh",
            "bench/contracts/route-matrix-shape.sh",
            "docs/PERFORMANCE.md"
          ],
          "basis": "boundary"
        }
      ]
    }
  ],
  "collector": "dag/http-unix-sockets",
  "base": "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && cd packages/transport-leanin && lake build && cd ../http-server-leanin && lake build && cd ../http-otel && lake build'",
  "interfaces": [],
  "settlements": [],
  "items": [
    {
      "id": "PIN",
      "title": "Adopt LeanIn v0.37.0 Unix socket support pin",
      "outcome": "Every LeanIn-bearing lakefile and manifest in the repository pins LeanIn v0.37.0 (the release carrying Unix peer credentials, long-lived listener-generic pinned serve and the Unix connection abstraction), with sc_tls v0.9.0 preserved. The pin shape scripts, pin facts, transport-quic LeanIn bundle and all manifests reflect the new tag and commit, and all pin checks and package builds pass.",
      "dependsOn": [],
      "ownedPaths": [
        "lakefile.lean",
        "lake-manifest.json",
        "AGENTS.md",
        "README.md",
        "docs/PERFORMANCE.md",
        "docs/TELEMETRY.md",
        "docs/THIRD_PARTY.md",
        "bench/lakefile.lean",
        "bench/lake-manifest.json",
        "bench/contracts/h1-verification-shape.sh",
        "bench/contracts/h3-client-contract.md",
        "bench/contracts/h3-client-shape.sh",
        "bench/contracts/leanin-0360-shape.sh",
        "bench/contracts/leanin-0370-shape.sh",
        "bench/contracts/performance-doc-shape.sh",
        "bench/scripts/H1-VERIFICATION.md",
        "bench/scripts/run-h3-client-bench.sh",
        "packages/http-otel/lakefile.lean",
        "packages/http-otel/lake-manifest.json",
        "packages/http-otel/README.md",
        "packages/http-otel/check/contracts/lakefile.lean",
        "packages/http-otel/check/contracts/lake-manifest.json",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/lake-manifest.json",
        "packages/http-server-leanin/README.md",
        "packages/http-server-leanin/check/contracts/lakefile.lean",
        "packages/http-server-leanin/check/contracts/lake-manifest.json",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/transport-leanin/README.md",
        "packages/transport-leanin/check/ClientRuntimeOverheadEvidence.md",
        "packages/transport-quic/lakefile.lean",
        "packages/transport-quic/lake-manifest.json",
        "packages/transport-quic/README.md",
        "packages/transport-quic/tests/contract-package.sh",
        "packages/transport-quic/tests/package-contract.md",
        "packages/transport-quic/tests/fixtures/leanin-v0.36.0.bundle",
        "packages/transport-quic/tests/fixtures/leanin-v0.37.0.bundle",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/lake-manifest.json",
        "packages/websocket-leanin/README.md",
        "tests/proxy/lakefile.lean",
        "tests/proxy/lake-manifest.json",
        "tests/suite/lakefile.lean",
        "tests/suite/lake-manifest.json",
        "packages/http-otel/check/NoTelemetryClosureContract.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "all active LeanIn lakefiles and manifests name the LeanIn v0.37.0 tag and verified commit and preserve sc_tls v0.9.0",
        "bench/contracts/leanin-0370-shape.sh passes against the tree with its synthetic controls, and the pin-related documentation shape scripts pass",
        "root, transport-leanin, http-server-leanin, http-otel and transport-quic builds pass with the new pin",
        "both review passes"
      ],
      "commit": "Adopt LeanIn v0.37.0"
    },
    {
      "id": "U1",
      "title": "Unix-domain H1 streaming-sink server entry and pre-parse connection context",
      "outcome": "HttpServerLeanin serves the single-loop H1 pinned streaming-sink route over a filesystem Unix-domain socket through a separate Unix sibling entry with a Unix-specific announce callback, sharing the existing connection driver, parser, limits, lifecycle, cancellation and blocking pool on LeanIn's long-lived listener-generic pinned serve. The route exposes HttpServerLeanin.Admission.ConnectionFacts with the bound path and owner-lane peer credentials, reads credentials once at connection-body entry before any head read, context factory or onAccepted?, and accepts connectionContext? and required onConnectionFailure parameters. Credential or factory failure fails closed with zero response bytes, no handler, no onAccepted? and no onBodyFailure, reports the exact error through onConnectionFailure and consumes no request or limit lifecycle; request parsing and limits stay independent. No IP metadata or IP peer/port observation is fabricated for Unix connections.",
      "dependsOn": [
        "PIN"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Admission.lean",
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/HttpServerLeanin.lean",
        "packages/http-server-leanin/check/UnixStreamingSinkContract.lean",
        "packages/http-server-leanin/check/contracts/RouteMatrixApiContract.lean",
        "packages/http-server-leanin/lakefile.lean"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "Linux-only loopback Unix-socket contract in the http-server-leanin check idiom covers fixed-length and chunked requests, keep-alive, Host/origin handling, backpressure, half-close, abort before first byte and midstream, bounded cleanup, listener close-once and stop drain",
        "same contract drives peer-credential success and typed failure, factory success, and fail-closed credential/factory failure asserting zero response bytes, exact onConnectionFailure error, skipped handler/onAccepted?/onBodyFailure and unchanged request/limit lifecycle",
        "existing H1 sink, IP route, route-matrix and telemetry contracts remain green; Unix route reports no fabricated address/port",
        "approved behavior contract and both review passes"
      ],
      "commit": "http-server-leanin: add Unix H1 streaming-sink route and admission context"
    },
    {
      "id": "U2",
      "title": "Path-pinned Unix-domain client carrier for Http.Session",
      "outcome": "TransportLeanin.Unix provides a byte carrier record over Runtime.PinnedConn from LeanIn.Net.Unix.connectPinned and a public sessionTransport entry over Http.Session.Transport that opens one pinned Unix carrier per send/sendBounded? exchange and closes it. FixedAuthority is private-constructed and validated through FixedAuthority.of?; scheme is http and the canonical Host rendering is required unchanged. URL-authority and single Host-header checks run before connect/write, refusing absent, multiple or mismatched Host without rewriting the request. Same-authority redirects, retry policy and credential stripping are preserved; cross-authority redirects are refused before any connect or write. First slice provides send and sendBounded? only, with no streaming, source, pooling or Client/Standalone facade changes.",
      "dependsOn": [
        "PIN"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/Unix.lean",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/Error.lean",
        "packages/transport-leanin/TransportLeanin.lean",
        "packages/transport-leanin/check/UnixCarrierContract.lean",
        "packages/transport-leanin/lakefile.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "Linux-only Unix-carrier contract in the transport-leanin check idiom covers connect/request/response fixed-length and chunked, fixed authority and Host refusal/acceptance, same-authority redirect follow vs cross-authority refusal before connect/write, retry and credential stripping, owner-lane connectPinned and bounded close/cancellation",
        "FixedAuthority.of? rejects invalid host/port and canonicalizes accepted values, and the carrier revalidates the request URL and Host against the stored authority",
        "existing transport-leanin carrier, facade, non-retaining, H2 and session contracts remain green with no facade changes",
        "both review passes"
      ],
      "commit": "transport-leanin: add Unix-domain client carrier"
    },
    {
      "id": "DOC",
      "title": "Document Unix H1 server admission, Unix client carrier and check inventory",
      "outcome": "Reader-facing documentation and check inventories accurately describe the Unix H1 streaming-sink entry, the pre-parse ConnectionFacts/connectionContext?/onConnectionFailure contract and fail-closed rules, the Unix client carrier's FixedAuthority and Host rules, first-slice limits, and exact Linux-only check commands, while keeping existing HTTP/IP behavior and pin facts consistent.",
      "dependsOn": [
        "PIN",
        "U1",
        "U2"
      ],
      "ownedPaths": [
        "AGENTS.md",
        "README.md",
        "docs/TELEMETRY.md",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/route-matrix-shape.sh",
        "docs/PERFORMANCE.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "package READMEs and AGENTS.md document the Unix server admission contract, Unix client carrier, limits and Linux-only check commands with no fabricated IP or TLS claims",
        "documentation shape checks and the check inventory pass with the new command rows",
        "both review passes"
      ],
      "commit": "docs: document Unix socket server admission and client carrier"
    }
  ]
}
```

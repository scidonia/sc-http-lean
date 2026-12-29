# ROADMAP — HTTP telemetry follow-ups (#260, #261 and #262)

Follow-up to the v0.35.0 telemetry release:

- **CORE** extends the pure `Http.Telemetry` seam with the additive client context/token types shared
  by H2S and CP.
- **H2S (#260)** adds an additive HTTP/2 server start/complete telemetry seam (with stream identity,
  decoded regular headers, route template, parse-refusal handling and per-stream local context)
  and teaches `HttpOtel.ServerH2` to produce H2 server spans, active-request metrics and
  span-derived logs while keeping the completion-only legacy path.
- **CP (#261)** adds ambient and explicit per-call parent propagation for outbound client spans,
  a stable client lifecycle token across worker threads and streaming handles, and bounded
  destination role/redaction support in `HttpOtel.Client`.
- **U (#262)** adds an additive unified H1/h2c streaming-sink route (TLS ALPN selection and
  cleartext preface buffering/sniffing) taking both sink-plan handlers, per-protocol limits and
  telemetry configs; existing H1/H2 sink routes remain unchanged.
- **DOC** records all seams and their limits in the reader-facing documentation and check
  inventory.

## Decisions

- Telemetry remains opt-in and inert by default. Core `Http` stays free of `LeanIn`, `Std.Async`
  and `Otel.*`; `packages/http-otel` remains the only package depending on `leanin-otel-api`.
- H2 additions mirror the H1 `ServerTelemetry` pattern: additive H2 server telemetry configuration
  on `H2Options`/`H2InlineOptions`, with `H2ServerStart`/`H2ServerComplete` callbacks and a
  `localContext` factory that sees decoded headers. Legacy `H2Options.telemetry`, `routeTemplate`
  and `streamLocal` remain source-compatible; when the new configuration is supplied it is
  authoritative and legacy completion/local callbacks are not double-invoked. The existing
  route-template resolver remains the single resolver.
- H2 parse refusals with a known nonzero stream id get a start with `parseRefusal := true`, no
  method/template/headers and no local, followed immediately by completion; connection-level
  failures without an identifiable stream emit no lifecycle. Every started stream gets exactly one
  completion across reset, GOAWAY/failAll, connection failure and teardown.
- Client additions are additive: context-carried ambient `Task.Local` captured in the `Task.Async`
  computation at request start, explicit per-call parent (`explicit > ambient > none`) on Client and
  Standalone request/open entries, and a stable client lifecycle token carried from start through
  hop/attempt/lifecycle and stream handles. `HttpOtel.Client` keys active entries by token (with a
  safe fallback for token 0) and uses the token/parent for W3C injection and completion across
  worker threads.
- Client destination redaction is first-class: a bounded per-call logical destination role/name
  carried through the runtime-neutral seam, with `HttpOtel.Client` mapping it to bounded context
  fields instead of exposing real hosts/ports/signed URLs; W3C traceparent injection remains based
  on the started client span context. Existing real-destination mapping remains the default when
  no role is supplied.
- The unified streaming-sink route (#262) reuses the existing H1/H2 sink drivers and carries the
  new H2 server telemetry config; cleartext selection sniffs the h2c preface vs HTTP/1.1 with a
  buffered prefix fed into the chosen driver and per-connection refusal of unknown prefaces; TLS
  selection reuses the `serveTlsCarrierGroupPinned` ALPN semantics. Existing routes are unchanged.
- Reader-facing docs for all items are owned by DOC after H2S, CP and U land; H2S/CP/U may include
  doc comments in their own files but do not edit README/AGENTS/docs outside their owned paths.

## Not in this roadmap

- Legacy direct `TransportLeanin.openExchange`/`openStream` telemetry (sc-blob routes telemetry
  users through `TransportLeanin.Client`; noted as future/nice-to-have).
- WebSocket/HTTP3 transport telemetry, gRPC/GraphQL domain spans and application attributes beyond
  the HTTP seam.
- OpenTelemetry SDK, exporters, OTLP transport, or leanin-otel API changes; `leanin-otel-api` v0.4.0
  is sufficient.

```json
{
  "version": 2,
  "collector": "dag/http-telemetry-followup",
  "base": "fcffcb02609cb470dba8a7bb8d276c55c7fc54d3",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && cd packages/transport-leanin && lake build && cd ../http-server-leanin && lake build && cd ../http-otel && lake build'",
  "interfaces": [
    {
      "id": "TELEMETRY-SEAM",
      "name": "observer-agnostic HTTP telemetry seam",
      "owner": "CORE",
      "surface": [
        "Http/Telemetry.lean"
      ]
    }
  ],
  "items": [
    {
      "id": "CORE",
      "title": "Core client telemetry context, token and destination role seam types",
      "outcome": "The pure `Http.Telemetry` seam carries an additive W3C TraceContext value, a stable client lifecycle token (`requestId`), an optional explicit/ambient parent context and an optional bounded destination role on client start/hop/attempt/lifecycle observations, all defaulted so existing observers, sessions and clients remain source-compatible and inert by default. The core library stays free of LeanIn, Std.Async and Otel.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Telemetry.lean",
        "tests/telemetry/Check.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "tests/telemetry/Check.lean covers additive defaulted fields, TraceContext parsing/formatting round-trip and unchanged inert observer/session behavior",
        "root build and import-closure checks keep Http free of LeanIn/Std.Async and Otel",
        "both review passes"
      ],
      "commit": "http: add client telemetry trace context, token and destination role types"
    },
    {
      "id": "H2S",
      "title": "HTTP/2 server start/complete telemetry seam and ServerH2 start-based adapter",
      "outcome": "H2Options/H2InlineOptions accept an additive inert-by-default H2 server telemetry configuration (H2ServerStart/H2ServerComplete with streamId, parseRefusal, method?, routeTemplate?, decoded regular headers, onStart/onComplete/localContext). All H2 serving routes (group, inline, single and sink/trailer variants) pair one start/complete per stream including parse refusals with known streamId, with explicit precedence over legacy telemetry/streamLocal and no double callbacks. HttpOtel.ServerH2 maps recording starts to server spans with W3C parents, activeRequests +1/-1, bodySize histograms, duration/status/error/logs, and parse-refusal start/end, while keeping completion-only legacy behavior and unsampled no-work guarantees.",
      "dependsOn": [
        "CORE"
      ],
      "consumes": [
        "TELEMETRY-SEAM"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/HttpServerLeanin.lean",
        "packages/http-server-leanin/check/H2TelemetryContract.lean",
        "packages/http-server-leanin/check/contracts/RouteMatrixApiContract.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-otel/HttpOtel/ServerH2.lean",
        "packages/http-otel/check/ServerH2StartContract.lean",
        "packages/http-otel/lakefile.lean"
      ],
      "overlap": "advisory",
      "overlapNote": "packages/http-otel/lakefile.lean is shared with CP only for separate check-target entries; adapter modules are disjoint (ServerH2 vs Client/Mapping)",
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "H2 telemetry contract drives group and inline H2 routes over loopback and asserts start/complete pairing by streamId, decoded headers, route templates, parse-refusal pairing, reset/GOAWAY/teardown single completion, hook failure semantics and legacy/new precedence",
        "http-otel ServerH2 contract asserts start span parent extraction, active gauge balance, bodySize/duration/status/error/log mapping, parse-refusal start/end, unsampled no-work and completion-only legacy path",
        "existing H2 route, route-matrix and HTTP/2 contracts remain green with inert defaults",
        "both review passes"
      ],
      "commit": "http-server-leanin: add H2 server start/complete telemetry seam"
    },
    {
      "id": "CP",
      "title": "Ambient and explicit client span parenting, stable lifecycle token and destination redaction",
      "outcome": "TransportLeanin.Client and Standalone capture the ambient LeanIn Task.Local parent inside the request's Task.Async entry, accept an additive explicit per-call parent (explicit > ambient > none) that survives runOn/openStreamOn placement, and carry a unique client lifecycle token from start through hop/attempt/lifecycle and stream handles. HttpOtel.Client keys active entries by token, starts client spans as children of the resolved parent, injects W3C from the started client span, and supports a bounded per-call logical destination role/redaction so real hosts/ports/signed URLs are not exposed. Existing retry/redirect/bytes/status/error/streaming/adaptive/H2/pooling behavior remains unchanged and inert defaults preserve existing behavior.",
      "dependsOn": [
        "CORE"
      ],
      "consumes": [
        "TELEMETRY-SEAM"
      ],
      "ownedPaths": [
        "Http/Session.lean",
        "packages/transport-leanin/",
        "packages/http-otel/HttpOtel/Client.lean",
        "packages/http-otel/HttpOtel/Mapping.lean",
        "packages/http-otel/HttpOtel/Propagation.lean",
        "packages/http-otel/check/FocusedContract.lean",
        "packages/http-otel/check/ClientParentingContract.lean",
        "packages/http-otel/check/contracts/HttpOtelIntegrationContract.lean",
        "packages/http-otel/check/contracts/lakefile.lean",
        "packages/http-otel/lakefile.lean"
      ],
      "overlap": "advisory",
      "overlapNote": "packages/http-otel/lakefile.lean is shared with H2S only for separate check-target entries; Client/Mapping/Propagation and transport-leanin files are disjoint from H2S",
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "client telemetry contract covers ambient Task.Local capture (including Async.withLocal-wrapped submitted actions), explicit per-call parent precedence across runOn/openStreamOn, concurrent same-method/same-URL streams and cross-thread stream completion by token, retainBody := false bytes/end/cancel, and root fallback",
        "http-otel client parenting contract covers parent mapping, W3C injection from the child client span, destination role redaction output (no real host/port/signed query) and unsampled/inert behavior",
        "existing transport-leanin, non-retaining, H2, facade, pooling and telemetry contracts remain green with inert defaults",
        "both review passes"
      ],
      "commit": "transport-leanin: parent client spans and key telemetry by lifecycle token"
    },
    {
      "id": "U",
      "title": "Unified H1/h2c streaming-sink serving route for TLS ALPN and cleartext preface selection",
      "outcome": "An additive unified group streaming-sink route serves both an H1 PinnedResponsePlanHandler and an H2 H2ResponsePlanHandler on one listener, with per-protocol RequestLimits and H2Options/H2InlineOptions (including the new H2 server telemetry config) and H1 ServerTelemetry. TLS selects h2 or http/1.1 by ALPN with the same selection/refusal semantics as serveTlsCarrierGroupPinned; cleartext selects h2c prior knowledge vs HTTP/1.1 from a buffered connection prefix with per-connection refusal of unknown prefaces without stopping accept. Existing H1/H2 sink routes and semantics remain unchanged.",
      "dependsOn": [
        "H2S"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/HttpServerLeanin/Unified.lean",
        "packages/http-server-leanin/HttpServerLeanin.lean",
        "packages/http-server-leanin/check/UnifiedSinkContract.lean",
        "packages/http-server-leanin/check/contracts/RouteMatrixApiContract.lean",
        "packages/http-server-leanin/lakefile.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "loopback unified-sink contract serves H1 streaming-sink and h2c streaming-sink requests concurrently on one cleartext listener with pull-on-write backpressure, buffered preface handling and unknown-preface connection-local refusal, plus TLS ALPN h2/http1.1 selection and refusal controls",
        "telemetry on both branches reports route template/headers/local/status/bytes/duration (H1 ServerTelemetry and H2ServerTelemetry) with inert defaults preserving behavior",
        "existing H1/H2 sink, TLS, route-matrix and HTTP/2 contracts remain green",
        "both review passes"
      ],
      "commit": "http-server-leanin: add unified H1/h2c streaming-sink route"
    },
    {
      "id": "DOC",
      "title": "Document H2 server telemetry, client parenting, destination redaction and unified sink route",
      "outcome": "Reader-facing docs and check inventories accurately describe the H2 start/complete seam and ServerH2 start-based adapter, legacy completion-only precedence, ambient/explicit client parenting and token pairing, destination role redaction, the unified H1/h2c streaming-sink route and its ALPN/preface semantics, limits and check commands.",
      "dependsOn": [
        "H2S",
        "CP",
        "U"
      ],
      "ownedPaths": [
        "docs/TELEMETRY.md",
        "README.md",
        "AGENTS.md",
        "packages/http-otel/README.md",
        "packages/transport-leanin/README.md",
        "packages/http-server-leanin/README.md",
        "bench/contracts/"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "docs/TELEMETRY.md and package READMEs document the new APIs, precedence, parse-refusal/hook semantics, client parenting/token/redaction, unified sink route semantics and limits with exact check commands",
        "AGENTS.md check inventory and documentation shape checks pass",
        "both review passes"
      ],
      "commit": "docs: document H2 server telemetry and client span parenting"
    }
  ],
  "settlements": [
    {
      "interface": "TELEMETRY-SEAM",
      "commit": "affd633e7d51bf5b8ce26cbf3b0d25f215123d15",
      "reason": "CORE landed and merged on collector (merge commit 59125692)."
    }
  ]
}
```

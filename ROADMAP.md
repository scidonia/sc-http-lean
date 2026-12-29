# ROADMAP — HTTP OpenTelemetry instrumentation

The generic HTTP telemetry component: an observer-agnostic seam in the runtime-free HTTP
library, client and server adapter wiring, and an optional `leanin-otel-api` adapter package.
Application-specific spans, metrics and logs stay in application code using the same
`Otel` API and the current LeanIn `Task.Local`/`Pinned.local` context.

## Decisions

- The core seam lives in `Http.Telemetry` and is observer-agnostic: it carries request
  lifecycle events, application-supplied route templates, retry/redirect observations,
  request-preparation hooks and payload-byte counts, and names no `Otel.*` identifiers.
  Core `Http` remains free of `LeanIn`, `Std.Async` and `Otel` imports.
- `Http.Telemetry` is a public, user-supplied, composable value, not a closed adapter callback.
  Applications may implement it or compose it with `http-otel` to record custom OTel counters,
  gauges, histograms and logs from the seam's client/server observations, including client
  request/response payload-byte increments during streaming and terminal totals plus status/error.
  Core exposes observations only; the application chooses instrument type. No separate
  client hook API is added, and generic logs are limited to failure/slow/abnormal outcomes.
- `Http.Session.Config` accepts the seam with an inert default and invokes its per-attempt and
  per-hop hooks in the existing retry/redirect order; existing session behavior is unchanged
  when the seam is inert. The optional adapter maps the seam to `Otel.Observer`; it does not
  turn `Http.Session.Config.trace` into the client instrumentation.
- The server routes accept the seam as an inert-by-default option and emit one logical server
  request lifecycle per inbound request, including parse refusals, response bytes and terminal
  outcomes. Route templates are supplied by the application; raw request paths are never sent
  to telemetry. Handler code receives the current request span through LeanIn
  `Pinned.withLocal`/`Task.Async.withLocal` and `Task.Local.traceContext`.
- Client instrumentation covers the public `TransportLeanin.Client` and `Standalone` request
  entries and stream handles: one logical client span per request, per-attempt/per-hop trace
  header injection through the seam, retry/redirect counts on that span, observed body bytes,
  and terminal completion/cancel/failure. No per-read/write spans.
- The optional package `packages/http-otel` depends only on `leanin-otel-api` v0.4.0
  (`ab218332e098a0f46114dfd5bcd783a08ae2922d`) and LeanIn v0.36.0. It owns W3C
  extraction/injection, route-template validation, and typed observer span/metric/log mapping:
  `Observer.HttpContext` on start/end, `SpanEnd.errorType?`, client `resendCount?`,
  `parseRefusalStart`/`parseRefusalEnd`, `MetricUpdate.bodySize` histograms in bytes,
  `requestDuration` in seconds, and `activeRequests` with unit `{request}`. It has a separate
  `no-telemetry` target with zero `Otel` imports in its source closure; no provisional
  body-size Meter path is retained.
- Reader-facing documentation for the core seam (`Http.Telemetry`, `Http.Session.Config.telemetry`,
  the client/server telemetry options and lifecycle/parse-refusal/local-installation semantics,
  and the `tests/telemetry/Check.lean` and telemetry contract check commands in `README.md`,
  `AGENTS.md` and the package READMEs) is owned by TO after the seam and adapters land; earlier
  items record the doc gap but do not edit outside their owned paths.
- Generic HTTP spans stay semconv-clean; domain attributes, child spans, metrics and logs belong
  to application code, not to sc-http-lean's http route or client config. Long-lived WebSocket
  and SSE sessions are not mapped to one default HTTP request span; 101/handover ends the HTTP
  request span.
- Delivery is local branch merges into the collector; no final pull request is opened unless the
  user asks for one.

## Not in this roadmap

- OpenTelemetry SDK, aggregation, exporters, OTLP, journald and collector configuration; those
  belong to leanin-otel and application composition.
- Per-frame, per-read/write or connection-maintenance spans, and ad-hoc application attributes
  on generic HTTP spans.
- Assertions of specific performance numbers without a separately recorded measurement.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#user",
      "reason": "Include the application-supplied seam composition path and custom client byte metric/log example in the optional adapter item, per user direction.",
      "changes": [
        {
          "item": "TO",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "http-otel package build and focused contract cover W3C propagation, route-template validation, observer metric/span mapping, provisional body-size path and no-telemetry import closure",
            "loopback integration contract exercises http-otel through the public client and server telemetry configurations",
            "docs and AGENTS check inventory updated; both review passes"
          ],
          "to": [
            "http-otel package build and focused contract cover W3C propagation, route-template validation, observer metric/span mapping, provisional body-size path and no-telemetry import closure",
            "loopback integration contract exercises http-otel through the public client and server telemetry configurations",
            "focused contract or composition example covers an application-supplied Http.Telemetry composed with the adapter, recording a custom client byte metric and an application log",
            "docs and AGENTS check inventory updated; both review passes"
          ]
        },
        {
          "item": "TO",
          "field": "outcome",
          "kind": "criterion",
          "from": "A new optional `packages/http-otel` package depends only on `leanin-otel-api` v0.3.0 and LeanIn v0.36.0, provides an `Otel.Observer`-backed `Http.Telemetry` implementation with W3C `traceparent`/`tracestate` extraction/injection, validated route templates, span/metric/log mapping and isolated provisional body-size measurement, and integrates with the client and server telemetry configurations. A separate `no-telemetry` target builds with zero `Otel` modules/imports in its source closure; package documentation and the `AGENTS.md` check inventory record usage and limits.",
          "to": "A new optional `packages/http-otel` package depends only on `leanin-otel-api` v0.3.0 and LeanIn v0.36.0, provides an `Otel.Observer`-backed `Http.Telemetry` implementation with W3C `traceparent`/`tracestate` extraction/injection, validated route templates, span/metric/log mapping and isolated provisional body-size measurement, integrates with the client and server telemetry configurations, and provides a documented/tested composition path for an application-supplied `Http.Telemetry` that records custom OTel counters/gauges/histograms and logs from the seam's client/server observations (including client request/response byte increments and terminal totals plus status/error). Generic logs remain limited to failure/slow/abnormal outcomes; application logs/metrics are emitted by application code or its seam implementation. A separate `no-telemetry` target builds with zero `Otel` modules/imports in its source closure; package documentation and the `AGENTS.md` check inventory record usage and limits."
        }
      ]
    },
    {
      "revision": 3,
      "source": "#user",
      "reason": "Integrate the released leanin-otel v0.4.0 typed API into the optional adapter item and remove the provisional body-size Meter path.",
      "changes": [
        {
          "item": "TO",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "http-otel package build and focused contract cover W3C propagation, route-template validation, observer metric/span mapping, provisional body-size path and no-telemetry import closure",
            "loopback integration contract exercises http-otel through the public client and server telemetry configurations",
            "focused contract or composition example covers an application-supplied Http.Telemetry composed with the adapter, recording a custom client byte metric and an application log",
            "docs and AGENTS check inventory updated; both review passes"
          ],
          "to": [
            "http-otel package build and focused contract cover W3C propagation, route-template validation, typed v0.4.0 observer metric/span/log mapping (HttpContext, errorType, resendCount, parse-refusal, bodySize/requestDuration/activeRequests), and no-telemetry import closure",
            "loopback integration contract exercises http-otel through the public client and server telemetry configurations",
            "focused contract or composition example covers an application-supplied Http.Telemetry composed with the adapter, recording a custom client byte metric and an application log",
            "docs and AGENTS check inventory updated; both review passes"
          ]
        },
        {
          "item": "TO",
          "field": "outcome",
          "kind": "criterion",
          "from": "A new optional `packages/http-otel` package depends only on `leanin-otel-api` v0.3.0 and LeanIn v0.36.0, provides an `Otel.Observer`-backed `Http.Telemetry` implementation with W3C `traceparent`/`tracestate` extraction/injection, validated route templates, span/metric/log mapping and isolated provisional body-size measurement, integrates with the client and server telemetry configurations, and provides a documented/tested composition path for an application-supplied `Http.Telemetry` that records custom OTel counters/gauges/histograms and logs from the seam's client/server observations (including client request/response byte increments and terminal totals plus status/error). Generic logs remain limited to failure/slow/abnormal outcomes; application logs/metrics are emitted by application code or its seam implementation. A separate `no-telemetry` target builds with zero `Otel` modules/imports in its source closure; package documentation and the `AGENTS.md` check inventory record usage and limits.",
          "to": "A new optional `packages/http-otel` package depends only on `leanin-otel-api` v0.4.0 (`ab218332e098a0f46114dfd5bcd783a08ae2922d`) and LeanIn v0.36.0, provides an `Otel.Observer`-backed `Http.Telemetry` implementation with W3C `traceparent`/`tracestate` extraction/injection, validated route templates, and typed observer span/metric/log mapping: `Observer.HttpContext` fields (scheme, server address/port, network protocol name/version, validated urlTemplate), `SpanEnd.errorType?`, client `SpanEnd.resendCount?`, `Observer.parseRefusalStart`/`parseRefusalEnd` (method `_OTHER`, status 400, `http.parse_error`, no route/raw path), the four `MetricUpdate.bodySize` histograms in bytes, `requestDuration` in seconds, and `activeRequests` with unit `{request}` and no non-semconv request-count counter. It integrates with the client and server telemetry configurations and provides a documented/tested composition path for an application-supplied `Http.Telemetry` that records custom OTel counters/gauges/histograms and logs from the seam's client/server observations (including client request/response byte increments and terminal totals plus status/error). Generic logs remain limited to failure/slow/abnormal outcomes; application logs/metrics are emitted by application code or its seam implementation. A separate `no-telemetry` target builds with zero `Otel` modules/imports in its source closure; package documentation and the `AGENTS.md` check inventory record usage and limits."
        }
      ]
    },
    {
      "revision": 4,
      "source": "#steering",
      "reason": "Record the core telemetry seam documentation and tests/telemetry/Check.lean check-inventory obligation under TO-owned README.md and AGENTS.md after the TS wiki doc-gap note.",
      "changes": [
        {
          "item": "TO",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "http-otel package build and focused contract cover W3C propagation, route-template validation, typed v0.4.0 observer metric/span/log mapping (HttpContext, errorType, resendCount, parse-refusal, bodySize/requestDuration/activeRequests), and no-telemetry import closure",
            "loopback integration contract exercises http-otel through the public client and server telemetry configurations",
            "focused contract or composition example covers an application-supplied Http.Telemetry composed with the adapter, recording a custom client byte metric and an application log",
            "docs and AGENTS check inventory updated; both review passes"
          ],
          "to": [
            "http-otel package build and focused contract cover W3C propagation, route-template validation, typed v0.4.0 observer metric/span/log mapping (HttpContext, errorType, resendCount, parse-refusal, bodySize/requestDuration/activeRequests), and no-telemetry import closure",
            "loopback integration contract exercises http-otel through the public client and server telemetry configurations",
            "focused contract or composition example covers an application-supplied Http.Telemetry composed with the adapter, recording a custom client byte metric and an application log",
            "README.md and AGENTS.md document Http.Telemetry, Http.Session.Config.telemetry, the tests/telemetry/Check.lean command and check-inventory entry, and the optional adapter usage; both review passes"
          ]
        },
        {
          "item": "TO",
          "field": "outcome",
          "kind": "criterion",
          "from": "A new optional `packages/http-otel` package depends only on `leanin-otel-api` v0.4.0 (`ab218332e098a0f46114dfd5bcd783a08ae2922d`) and LeanIn v0.36.0, provides an `Otel.Observer`-backed `Http.Telemetry` implementation with W3C `traceparent`/`tracestate` extraction/injection, validated route templates, and typed observer span/metric/log mapping: `Observer.HttpContext` fields (scheme, server address/port, network protocol name/version, validated urlTemplate), `SpanEnd.errorType?`, client `SpanEnd.resendCount?`, `Observer.parseRefusalStart`/`parseRefusalEnd` (method `_OTHER`, status 400, `http.parse_error`, no route/raw path), the four `MetricUpdate.bodySize` histograms in bytes, `requestDuration` in seconds, and `activeRequests` with unit `{request}` and no non-semconv request-count counter. It integrates with the client and server telemetry configurations and provides a documented/tested composition path for an application-supplied `Http.Telemetry` that records custom OTel counters/gauges/histograms and logs from the seam's client/server observations (including client request/response byte increments and terminal totals plus status/error). Generic logs remain limited to failure/slow/abnormal outcomes; application logs/metrics are emitted by application code or its seam implementation. A separate `no-telemetry` target builds with zero `Otel` modules/imports in its source closure; package documentation and the `AGENTS.md` check inventory record usage and limits.",
          "to": "A new optional `packages/http-otel` package depends only on `leanin-otel-api` v0.4.0 (`ab218332e098a0f46114dfd5bcd783a08ae2922d`) and LeanIn v0.36.0, provides an `Otel.Observer`-backed `Http.Telemetry` implementation with W3C `traceparent`/`tracestate` extraction/injection, validated route templates, and typed observer span/metric/log mapping: `Observer.HttpContext` fields (scheme, server address/port, network protocol name/version, validated urlTemplate), `SpanEnd.errorType?`, client `SpanEnd.resendCount?`, `Observer.parseRefusalStart`/`parseRefusalEnd` (method `_OTHER`, status 400, `http.parse_error`, no route/raw path), the four `MetricUpdate.bodySize` histograms in bytes, `requestDuration` in seconds, and `activeRequests` with unit `{request}` and no non-semconv request-count counter. It integrates with the client and server telemetry configurations and provides a documented/tested composition path for an application-supplied `Http.Telemetry` that records custom OTel counters/gauges/histograms and logs from the seam's client/server observations (including client request/response byte increments and terminal totals plus status/error). Generic logs remain limited to failure/slow/abnormal outcomes; application logs/metrics are emitted by application code or its seam implementation. A separate `no-telemetry` target builds with zero `Otel` modules/imports in its source closure; README.md and AGENTS.md document the core `Http.Telemetry` module, `Http.Session.Config.telemetry`, the `tests/telemetry/Check.lean` check command, package usage and limits."
        }
      ]
    },
    {
      "revision": 5,
      "source": "#steering",
      "reason": "Extend TO documentation ownership to the package READMEs and record the client/server telemetry options and check-inventory documentation obligation from the S2 wiki doc-gap.",
      "changes": [
        {
          "item": "TO",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/http-otel",
            "docs/TELEMETRY.md",
            "README.md",
            "AGENTS.md"
          ],
          "to": [
            "packages/http-otel",
            "docs/TELEMETRY.md",
            "README.md",
            "AGENTS.md",
            "packages/transport-leanin/README.md",
            "packages/http-server-leanin/README.md"
          ],
          "basis": "boundary"
        },
        {
          "item": "TO",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "http-otel package build and focused contract cover W3C propagation, route-template validation, typed v0.4.0 observer metric/span/log mapping (HttpContext, errorType, resendCount, parse-refusal, bodySize/requestDuration/activeRequests), and no-telemetry import closure",
            "loopback integration contract exercises http-otel through the public client and server telemetry configurations",
            "focused contract or composition example covers an application-supplied Http.Telemetry composed with the adapter, recording a custom client byte metric and an application log",
            "README.md and AGENTS.md document Http.Telemetry, Http.Session.Config.telemetry, the tests/telemetry/Check.lean command and check-inventory entry, and the optional adapter usage; both review passes"
          ],
          "to": [
            "http-otel package build and focused contract cover W3C propagation, route-template validation, typed v0.4.0 observer metric/span/log mapping (HttpContext, errorType, resendCount, parse-refusal, bodySize/requestDuration/activeRequests), and no-telemetry import closure",
            "loopback integration contract exercises http-otel through the public client and server telemetry configurations",
            "focused contract or composition example covers an application-supplied Http.Telemetry composed with the adapter, recording a custom client byte metric and an application log",
            "README.md, AGENTS.md and the package READMEs document Http.Telemetry, Http.Session.Config.telemetry, client/server telemetry options and lifecycle/byte/duration/parse-refusal/local-installation semantics, the tests/telemetry/Check.lean and telemetry contract commands in the check inventory, and optional adapter usage; both review passes"
          ]
        },
        {
          "item": "TO",
          "field": "outcome",
          "kind": "criterion",
          "from": "A new optional `packages/http-otel` package depends only on `leanin-otel-api` v0.4.0 (`ab218332e098a0f46114dfd5bcd783a08ae2922d`) and LeanIn v0.36.0, provides an `Otel.Observer`-backed `Http.Telemetry` implementation with W3C `traceparent`/`tracestate` extraction/injection, validated route templates, and typed observer span/metric/log mapping: `Observer.HttpContext` fields (scheme, server address/port, network protocol name/version, validated urlTemplate), `SpanEnd.errorType?`, client `SpanEnd.resendCount?`, `Observer.parseRefusalStart`/`parseRefusalEnd` (method `_OTHER`, status 400, `http.parse_error`, no route/raw path), the four `MetricUpdate.bodySize` histograms in bytes, `requestDuration` in seconds, and `activeRequests` with unit `{request}` and no non-semconv request-count counter. It integrates with the client and server telemetry configurations and provides a documented/tested composition path for an application-supplied `Http.Telemetry` that records custom OTel counters/gauges/histograms and logs from the seam's client/server observations (including client request/response byte increments and terminal totals plus status/error). Generic logs remain limited to failure/slow/abnormal outcomes; application logs/metrics are emitted by application code or its seam implementation. A separate `no-telemetry` target builds with zero `Otel` modules/imports in its source closure; README.md and AGENTS.md document the core `Http.Telemetry` module, `Http.Session.Config.telemetry`, the `tests/telemetry/Check.lean` check command, package usage and limits.",
          "to": "A new optional `packages/http-otel` package depends only on `leanin-otel-api` v0.4.0 (`ab218332e098a0f46114dfd5bcd783a08ae2922d`) and LeanIn v0.36.0, provides an `Otel.Observer`-backed `Http.Telemetry` implementation with W3C `traceparent`/`tracestate` extraction/injection, validated route templates, and typed observer span/metric/log mapping: `Observer.HttpContext` fields (scheme, server address/port, network protocol name/version, validated urlTemplate), `SpanEnd.errorType?`, client `SpanEnd.resendCount?`, `Observer.parseRefusalStart`/`parseRefusalEnd` (method `_OTHER`, status 400, `http.parse_error`, no route/raw path), the four `MetricUpdate.bodySize` histograms in bytes, `requestDuration` in seconds, and `activeRequests` with unit `{request}` and no non-semconv request-count counter. It integrates with the client and server telemetry configurations and provides a documented/tested composition path for an application-supplied `Http.Telemetry` that records custom OTel counters/gauges/histograms and logs from the seam's client/server observations (including client request/response byte increments and terminal totals plus status/error). Generic logs remain limited to failure/slow/abnormal outcomes; application logs/metrics are emitted by application code or its seam implementation. A separate `no-telemetry` target builds with zero `Otel` modules/imports in its source closure; README.md, AGENTS.md and the package READMEs document the core `Http.Telemetry` module, `Http.Session.Config.telemetry`, client and server telemetry options/seams (`H2Options`/`H2InlineOptions` and H1 options, client config), lifecycle/byte/duration/parse-refusal/local-installation semantics, the `tests/telemetry/Check.lean` and telemetry contract check commands/inventory entries, package usage and limits."
        }
      ]
    }
  ],
  "collector": "dag/http-telemetry",
  "base": "e51a749c06958cfa45f1b640d670bad9dcec1b6e",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && cd packages/transport-leanin && lake build && cd ../http-server-leanin && lake build && if [ -d ../http-otel ]; then cd ../http-otel && lake build; fi'",
  "interfaces": [
    {
      "id": "TELEMETRY-SEAM",
      "name": "observer-agnostic HTTP telemetry seam",
      "owner": "TS",
      "surface": [
        "Http/Telemetry.lean",
        "Http/Session.lean"
      ]
    }
  ],
  "settlements": [
    {
      "interface": "TELEMETRY-SEAM",
      "commit": "8e88f366d9c1e47159bdbb44f30753d318bae6d5",
      "reason": "TS landed on collector after focused gate: build, telemetry, session and import-closure checks green."
    }
  ],
  "items": [
    {
      "id": "TS",
      "title": "Core observer-agnostic HTTP telemetry seam",
      "outcome": "The runtime-free HTTP library defines `Http.Telemetry` with observer-agnostic server and client request lifecycle records: application-supplied route templates, request-preparation/header hooks, retry/redirect observations, status/error outcomes and payload-byte counts, with no `LeanIn`, `Std.Async` or `Otel.*` dependency. `Http.Session.Config` accepts the seam, defaults it inert, and invokes its per-attempt and per-hop hooks in the existing retry/redirect order; existing session behavior is unchanged when inert.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Telemetry.lean",
        "Http/Session.lean",
        "tests/telemetry/Check.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "tests/telemetry/Check.lean covers inert default, attempt/hop preparation order, retry/redirect observations and response/body byte accounting",
        "root build and import-closure checks keep Http free of LeanIn/Std.Async and Otel",
        "both review passes"
      ],
      "commit": "http: add observer-agnostic telemetry seam and session hooks"
    },
    {
      "id": "TC",
      "title": "Client telemetry seam wiring",
      "outcome": "`TransportLeanin.Client` and `Standalone` configurations accept the inert-by-default telemetry seam. The public request and stream entries (`run`, `openStream`, `*On`, stream handles) start one logical client span per request, prepare/inject trace headers through the seam on every attempt and redirected hop, record retry/redirect counts, observed request/response body bytes and terminal status/failure, and end the span at completion, cancel or failure. Inert configuration preserves existing behavior and contracts.",
      "dependsOn": [
        "TS"
      ],
      "consumes": [
        "TELEMETRY-SEAM"
      ],
      "ownedPaths": [
        "packages/transport-leanin/"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "loopback client telemetry contract covers pooled HTTP/1.1 and HTTP/2 run/openStream, retries/redirects, streaming cancel/deadline and byte/status observations",
        "existing transport-leanin client contracts remain green with inert defaults",
        "both review passes"
      ],
      "commit": "transport-leanin: wire client telemetry seam"
    },
    {
      "id": "SH",
      "title": "HTTP/1 server telemetry seam wiring",
      "outcome": "The public HTTP/1 serving routes accept an inert-by-default telemetry seam and report one server request lifecycle per inbound request, including parse refusals, application-supplied route template, status/error, active/duration observations and payload bytes. Handler computations receive the current server span context through LeanIn `Pinned.withLocal`/`Task.Async.withLocal`; inert configuration preserves all existing route behavior.",
      "dependsOn": [
        "TS"
      ],
      "consumes": [
        "TELEMETRY-SEAM"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
        "packages/http-server-leanin/HttpServerLeanin/Compat.lean",
        "packages/http-server-leanin/HttpServerLeanin/StdHandler.lean",
        "packages/http-server-leanin/check/ServerTelemetryContract.lean",
        "packages/http-server-leanin/lakefile.lean"
      ],
      "overlap": "advisory",
      "overlapNote": "packages/http-server-leanin/lakefile.lean is shared with S2 only for separate check-target entries; route files are disjoint",
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "server telemetry contract drives pinned HTTP/1 routes over loopback, covering normal, refused, streamed and cancelled requests plus handler local context",
        "existing HTTP/1 route contracts remain green with inert defaults",
        "both review passes"
      ],
      "commit": "http-server-leanin: wire HTTP/1 server telemetry seam"
    },
    {
      "id": "S2",
      "title": "HTTP/2 server telemetry seam wiring",
      "outcome": "The public HTTP/2 serving routes accept an inert-by-default telemetry seam and report one server request lifecycle per stream, including request parse/stream errors, application-supplied route template, status/error, active/duration observations, reset/GOAWAY outcomes and payload bytes. HTTP/2 handler computations receive the current stream span context through LeanIn `Pinned.withLocal`/`Task.Async.withLocal`; inert configuration preserves all existing route behavior.",
      "dependsOn": [
        "TS"
      ],
      "consumes": [
        "TELEMETRY-SEAM"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/check/H2TelemetryContract.lean",
        "packages/http-server-leanin/lakefile.lean"
      ],
      "overlap": "advisory",
      "overlapNote": "packages/http-server-leanin/lakefile.lean is shared with SH only for separate check-target entries; route files are disjoint",
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "server HTTP/2 telemetry contract drives group, inline and single streams over loopback, covering normal, reset, bodyful, streamed and refused requests plus handler local context",
        "existing HTTP/2 route contracts remain green with inert defaults",
        "both review passes"
      ],
      "commit": "http-server-leanin: wire HTTP/2 server telemetry seam"
    },
    {
      "id": "TO",
      "title": "Optional OpenTelemetry adapter package",
      "outcome": "A new optional `packages/http-otel` package depends only on `leanin-otel-api` v0.4.0 (`ab218332e098a0f46114dfd5bcd783a08ae2922d`) and LeanIn v0.36.0, provides an `Otel.Observer`-backed `Http.Telemetry` implementation with W3C `traceparent`/`tracestate` extraction/injection, validated route templates, and typed observer span/metric/log mapping: `Observer.HttpContext` fields (scheme, server address/port, network protocol name/version, validated urlTemplate), `SpanEnd.errorType?`, client `SpanEnd.resendCount?`, `Observer.parseRefusalStart`/`parseRefusalEnd` (method `_OTHER`, status 400, `http.parse_error`, no route/raw path), the four `MetricUpdate.bodySize` histograms in bytes, `requestDuration` in seconds, and `activeRequests` with unit `{request}` and no non-semconv request-count counter. It integrates with the client and server telemetry configurations and provides a documented/tested composition path for an application-supplied `Http.Telemetry` that records custom OTel counters/gauges/histograms and logs from the seam's client/server observations (including client request/response byte increments and terminal totals plus status/error). Generic logs remain limited to failure/slow/abnormal outcomes; application logs/metrics are emitted by application code or its seam implementation. A separate `no-telemetry` target builds with zero `Otel` modules/imports in its source closure; README.md, AGENTS.md and the package READMEs document the core `Http.Telemetry` module, `Http.Session.Config.telemetry`, client and server telemetry options/seams (`H2Options`/`H2InlineOptions` and H1 options, client config), lifecycle/byte/duration/parse-refusal/local-installation semantics, the `tests/telemetry/Check.lean` and telemetry contract check commands/inventory entries, package usage and limits.",
      "dependsOn": [
        "TS",
        "TC",
        "SH",
        "S2"
      ],
      "consumes": [
        "TELEMETRY-SEAM"
      ],
      "ownedPaths": [
        "packages/http-otel",
        "docs/TELEMETRY.md",
        "README.md",
        "AGENTS.md",
        "packages/transport-leanin/README.md",
        "packages/http-server-leanin/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "http-otel package build and focused contract cover W3C propagation, route-template validation, typed v0.4.0 observer metric/span/log mapping (HttpContext, errorType, resendCount, parse-refusal, bodySize/requestDuration/activeRequests), and no-telemetry import closure",
        "loopback integration contract exercises http-otel through the public client and server telemetry configurations",
        "focused contract or composition example covers an application-supplied Http.Telemetry composed with the adapter, recording a custom client byte metric and an application log",
        "README.md, AGENTS.md and the package READMEs document Http.Telemetry, Http.Session.Config.telemetry, client/server telemetry options and lifecycle/byte/duration/parse-refusal/local-installation semantics, the tests/telemetry/Check.lean and telemetry contract commands in the check inventory, and optional adapter usage; both review passes"
      ],
      "commit": "http-otel: add optional OpenTelemetry adapter package"
    }
  ]
}
```

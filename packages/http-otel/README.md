# http-otel

An optional adapter from the core `Http.Telemetry` seam to the LeanIn OpenTelemetry observer API
(`leanin-otel-api` v0.4.0). It provides W3C `traceparent`/`tracestate` extraction and injection,
validated route templates, typed observer span/metric/log mapping, client and H1/H2 server
adapters, observer composition, a `no-telemetry` executable target, and focused and loopback
checks.

The core `http` package remains dependency-free and inert by default; this package is not required
to build or use the library. No OpenTelemetry SDK, exporter or OTLP transport is included.

## Requirements and pins

The package is its own Lake workspace at `packages/http-otel` and pins:

- `http` from `../..` (the shared core package: `Http.Telemetry`, `Http.Session`, `Http.Value`,
  `Http.Header`, `Http.H1`/`Http.H2` values);
- `leanin-otel-api` from git `https://github.com/scidonia/leanin-otel.git` at tag `v0.4.0`,
  subdirectory `packages/api`, resolved commit `ab218332e098a0f46114dfd5bcd783a08ae2922d`;
- `leanin` from git `https://github.com/scidonia/leanin` at tag `v0.37.0`, resolved commit
  `2e26b6a4ba14334a3b6ccef70828019dda986a52` (plus the inherited `leanin-core` path entry).

The main `lake-manifest.json` contains no `transport-leanin`, `http-server-leanin`, `sc_tls`,
root `leanin-otel` SDK, OTLP or journald requirement. Loopback integration and application
composition live in the nested package `packages/http-otel/check/contracts`, which requires
`http-otel`, `transport-leanin`, `http-server-leanin`, `http`, LeanIn, `sc_tls` and
`leanin-otel-api` directly and links `-luv -lssl -lcrypto`.

## Modules and API

| Module | Exports |
| --- | --- |
| `HttpOtel.Route` | `parseRouteTemplate? : String → Option Otel.Observer.RouteTemplate`, `validateRoute? : Option Http.Telemetry.RouteTemplate → Option Otel.Observer.RouteTemplate`. Delegates to `Otel.Observer.RouteTemplate.parse?`. Valid placeholders, wildcards and literals pass; raw paths, queries, fragments, identifiers, UUIDs, percent signs, `@`, `:`, `=`, double slashes, missing leading slashes, empty and overlong text yield `none` and are never forwarded. |
| `HttpOtel.Propagation` | `lookupHeader?`, `extractSpanContext`, `extractFromRequest`, `injectHeaders`. Header names match ASCII case-insensitively; the first occurrence wins on duplicate names. Values delegate to the v0.4.0 W3C helpers (strict lowercase version-`00` `traceparent`, valid `tracestate`; invalid or zero identifiers refused). Injection returns `Array Http.Header` with `traceparent` and optional nonempty `tracestate`; an invalid context returns `#[]`. |
| `HttpOtel.Mapping` | `ServerOptions` (`scheme := "http"`, `serverAddress? : Option String := none`, `serverPort? : Option Nat := none`, `protocolName := "http"`, `protocolVersion := "1.1"`), `effectivePort`, `protocolFields`, `clientContext`, `serverContext`, `failureErrorType`, `outcomeStatus?`, `errorType?`, `failureMessage`, `outcomeMessage?`, `secondsFromMs`. Builds bounded `Otel.Observer.HttpContext` values and bounded status/`error.type`/message attributes; no raw path, URL, header or adapter detail text is forwarded. With `destinationRole = some role`, `clientContext` emits only bounded `serverAddress := some role.text` with no `urlScheme`, `serverPort` or `urlTemplate`, and reads no URL host/port/path/query; without a role it maps the real scheme, host and effective port. |
| `HttpOtel.Client` | `ClientAdapter.new (observer := Otel.Observer.inert) : IO ClientAdapter`, `ClientAdapter.observer : ClientAdapter → Http.Telemetry.Observer`, `clientObserver`. Stateful client adapter with a mutex-protected active table keyed strictly by nonzero `requestId` (token-0 legacy fallback), `ClientStart.parent` mapping and `destinationRole` redaction. |
| `HttpOtel.Server` | `ServerStart` (`requestId`, `parseRefusal := false`, `method?`, `routeTemplate?`, `headers`), `ServerComplete` (`start`, `lifecycle`), `ServerAdapter.new (observer := inert) (options := {})`, `ServerAdapter.onStart`, `ServerAdapter.localContext`, `ServerAdapter.onComplete`. Framework-independent H1 glue. |
| `HttpOtel.ServerH2` | `ServerH2Start` (`streamId`, `parseRefusal := false`, `method?`, `routeTemplate?`, `headers`), `ServerH2Complete` (`start`, `lifecycle`), `ServerH2StartAdapter.new (observer := inert) (options := {}) : IO ServerH2StartAdapter`, `ServerH2StartAdapter.onStart`, `ServerH2StartAdapter.localContext`, `ServerH2StartAdapter.onComplete`; plus the preserved legacy completion-only `ServerH2Adapter.new (observer := inert) (options := {})` (returns a structure, not `IO`), `ServerH2Adapter.onComplete`, `ServerH2Adapter.observer`, `serverH2Observer (observer := inert) (options := {})`. |
| `HttpOtel.Compose` | `compose (first second : Http.Telemetry.Observer) : Http.Telemetry.Observer`. Runs both observers in order; header preparation concatenates the two arrays; an exception from the first propagates unchanged and the second is not called for that callback. |
| `HttpOtel` | Root library module that imports all modules above. |

The seam types (`Http.Telemetry.Observer`, `ClientStart`, `ClientLifecycle`, `ServerLifecycle`,
`RouteTemplate`, `PayloadBytes`, `Outcome`, `FailureKind`, ...) are defined by the core package in
`Http/Telemetry.lean`; see the repository `docs/TELEMETRY.md` for the full seam reference.

## Client usage

Create an enabled `Otel.Observer` from an `Otel.Telemetry` bundle and pass the client adapter's
seam observer as `TransportLeanin.Client.Config.telemetry` or
`TransportLeanin.Client.Standalone.Config.telemetry`:

```lean
import HttpOtel
import TransportLeanin.Client

-- Build the observer from the application's Otel.Telemetry installation.
let otel ← Otel.Observer.withTelemetry telemetry
let adapter ← HttpOtel.ClientAdapter.new otel
let config : TransportLeanin.Client.Standalone.Config :=
  { destination := destination
    telemetry := adapter.observer }
```

Semantics:

- **One span per logical request.** `onClientStart` starts one client span with the method and a
  parent taken from `ClientStart.parent` (an absent parent starts a root span) and a client
  `HttpContext`. Without a destination role the context carries `url.scheme`, `server.address`,
  `server.port` or the scheme default 80/443, `network.protocol.name`/`version` when
  `ClientStart.protocol` is `some .http1/.http2/.http3`, and `url.template := none`. With
  `destinationRole = some role` the context is bounded to `serverAddress := some role.text` with no
  `urlScheme`, `serverPort` or `urlTemplate`, and the mapping reads no URL host, port, path or
  query; the protocol fields remain.
- **Recording-only work.** Every adapter operation beyond enabled/recording checks (table entry,
  active-request and body-size metrics, header injection, span completion) happens only when the
  observer is enabled and the started span is recording. An unsampled parent gates to a
  non-recording span whose end, metric and log work is a no-op. There is no adapter-owned clock and
  no non-recording duration fallback.
- **W3C propagation.** When `requestId != 0`, `prepareHop` and `prepareAttempt` correlate strictly
  by `requestId` with no thread/method/URL fallback and inject `traceparent`/`tracestate` from the
  started child span; a repeated or unknown token injects nothing. Token-0 callers use the legacy
  fallback: first correlate a valid request `traceparent` with an active entry's trace/span ids
  (case-insensitive header lookup), then fall back to the current thread id plus method and
  destination URL, so redirect hops and retries after an `await` remain bound when the carrier
  thread changes.
- **Metrics and completion.** `onPayload`, `onAttempt`, `onRetry` and `onRedirect` are no-ops for
  the adapter: byte totals come from `ClientLifecycle.bytes` and the resend count from
  `ClientLifecycle.retries`. A nonzero token removes strictly the entry keyed by that `requestId`;
  a repeated or unknown token is a no-op. A token-0 lifecycle attributes the stored entry
  deterministically (thread id plus method/URL first, then thread id, then method/URL). Completion
  records `activeRequests` -1, the request and response `bodySize` histograms in bytes (both always
  when recording, including zero) and then ends the span; `ObserverSpan.endSpan` emits
  `requestDuration` in seconds plus failure/slow logs. The span end receives status (none for a
  failure), bounded `errorType?`/`error?`, and `resendCount? := some lifecycle.retries`.
- **Outcome mapping.** `.response status` records the status code, `errorType? = some (toString status.code)` only for status >= 400 (decimal text such as `"404"` or `"503"`), and no error
  message. `.failure kind` records no status, a bounded `errorType?` and a fixed bounded message
  (for example `.parse` -> `"http.parse_error"`, `.adapterFailure detail` -> `"adapter_failure"`
  without the detail).
- **Inert behavior.** With a disabled observer or `Otel.Observer.inert`, every callback returns
  before header lookup, formatting, clock reads, table mutation or metric calls.

### Client correlation limit

With a nonzero lifecycle token (`requestId != 0`), active entries are keyed strictly by token and
correlate exactly, including concurrent same-method/same-URL requests on one executing thread;
repeated or unknown tokens are no-ops. Token-0 callers use the legacy fallback keyed by executing
thread id plus method and destination URL with valid request `traceparent` correlation; two
logical requests that overlap concurrently with the same method and URL on the same executing
thread and token 0 cannot be disambiguated, and completion attributes the stored entry
deterministically (thread id plus method/URL first, then thread id, then method/URL).

## H1 server usage

`HttpOtel.Server` takes plain start/completion records and options so it does not import a server
framework. Glue the three callbacks into `HttpServerLeanin.ServerTelemetry`:

```lean
import HttpOtel
import HttpServerLeanin

private def toOtelStart (s : HttpServerLeanin.ServerStart) : HttpOtel.ServerStart :=
  { requestId := s.requestId
    parseRefusal := s.parseRefusal
    method? := s.method
    routeTemplate? := s.routeTemplate
    headers := s.headers }

def serverTelemetry (adapter : HttpOtel.ServerAdapter)
    (observer : Http.Telemetry.Observer)
    (routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate) :
    HttpServerLeanin.ServerTelemetry :=
  { observer := observer
    routeTemplate := routeTemplate
    onStart := fun s => adapter.onStart (toOtelStart s)
    onComplete := fun c =>
      adapter.onComplete
        { start := toOtelStart c.start, lifecycle := c.lifecycle }
    localContext := fun s => adapter.localContext (toOtelStart s) }
```

Pass the record as the trailing `telemetry?` option of an H1 route (for example
`serveH1CarrierGroupPinnedStreaming`, `serveH1SinglePinnedBuffered`, the streaming-sink and upgrade
routes, and the TLS H1 routes) or as `DispatchOptions.telemetry?`, `StdHandler.Config.telemetry?`
or `Compat.Config.telemetry?`. The `observer` field remains the application seam for
`onServerComplete`; the adapter records its own spans and metrics.

Lifecycle and semantics:

- `onStart` early-returns for a disabled observer. It extracts a W3C parent from `headers` unless
  `parseRefusal` is true, validates `routeTemplate?` (invalid/raw templates are omitted), builds the
  server `HttpContext` from `ServerOptions`, and starts a server span: parse refusals use
  `Otel.Observer.parseRefusalStart` (method `_OTHER`, status `400`, `http.parse_error`, no route or
  raw path); normal requests use `Otel.Observer.startServerSpan`. Only a recording span stores an
  entry keyed by `requestId` and records `activeRequests` +1; a non-recording or unsampled start
  stores nothing and performs no metric, clock or formatting work.
- `localContext` returns `some (Otel.LeanIn.localWithSpanContext span.context {})` only when a
  valid span context was stored for a non-parse-refusal request; otherwise it returns `none`.
  `none` or a disabled observer installs no local, so the handler keeps the default
  `Task.Local.traceContext`.
- `onComplete` early-returns for a disabled observer or no recording entry. It removes the entry
  and, for a parse refusal, records `activeRequests` -1, both `bodySize` histograms (method
  `_OTHER`, status `400`, `http.parse_error`, no route) and ends the span through
  `Otel.Observer.parseRefusalEnd` regardless of the lifecycle outcome. For a normal request it
  records `activeRequests` -1, request and response `bodySize` histograms in bytes (both always
  when recording, including zero), then ends the span with status, bounded
  `errorType?`/`error?` and `resendCount? := none`. Duration in seconds comes only from
  `ObserverSpan.endSpan`; the adapter reads no clock and has no non-recording duration fallback.
- Ordering is pinned: active decrement, request body size, response body size, then `endSpan`.
- `ServerOptions` supplies `url.scheme`, optional `server.address`/`server.port`, and
  `network.protocol.name`/`version` (empty protocol strings omit the field). A disabled or
  non-recording start performs no table, metric, clock, header formatting or local work.

## H2 server usage

`HttpOtel.ServerH2` provides the start-based adapter over the HTTP/2 start/complete seam and keeps
the legacy completion-only adapter. Map `HttpServerLeanin.H2ServerStart` to
`HttpOtel.ServerH2Start` and wire the adapter's three callbacks into
`HttpServerLeanin.H2ServerTelemetry`, then install it through `serverTelemetry` on `H2Options` or
`H2InlineOptions`:

```lean
import HttpOtel
import HttpServerLeanin

private def toOtelH2Start (s : HttpServerLeanin.H2ServerStart) : HttpOtel.ServerH2Start :=
  { streamId := s.streamId
    parseRefusal := s.parseRefusal
    method? := s.method?
    routeTemplate? := s.routeTemplate?
    headers := s.headers }

def h2ServerTelemetry (adapter : HttpOtel.ServerH2StartAdapter) :
    HttpServerLeanin.H2ServerTelemetry :=
  { onStart := fun s => adapter.onStart (toOtelH2Start s)
    localContext := fun s => adapter.localContext (toOtelH2Start s)
    onComplete := fun c =>
      adapter.onComplete
        { start := toOtelH2Start c.start, lifecycle := c.lifecycle } }

let adapter ← HttpOtel.ServerH2StartAdapter.new otel
    { scheme := "http", serverAddress? := some "127.0.0.1", serverPort? := some port }
let options : HttpServerLeanin.H2Options :=
  { serverTelemetry := some (h2ServerTelemetry adapter)
    routeTemplate := fun head => ... }
-- or H2InlineOptions with the same `serverTelemetry` field
```

`ServerH2StartAdapter.new` returns `IO ServerH2StartAdapter`. When `serverTelemetry = some config`
is supplied, it is authoritative over the route's legacy `telemetry.onServerComplete` and
`streamLocal`, which are never called; `serverTelemetry := none` preserves the legacy path.
Semantics:

- `onStart` extracts the W3C parent from the supplied decoded regular headers case-insensitively
  with the first occurrence winning, unless `parseRefusal` is true. It validates `routeTemplate?`
  (invalid/raw templates are omitted), builds the server `HttpContext` from `ServerOptions`, and
  starts the server span (`Otel.Observer.parseRefusalStart` for a parse refusal, otherwise
  `Otel.Observer.startServerSpan`). Only an enabled observer whose started span is recording
  stores an entry keyed by `streamId` and records `activeRequests` +1; disabled, unsampled and
  non-recording starts store nothing and perform no table, metric, clock or formatting work.
- `localContext` returns `some (Otel.LeanIn.localWithSpanContext span.context {})` only for a
  recording span of a non-refusal stream whose context is valid; disabled, unknown, parse-refusal
  and non-recording cases return `none`.
- `onComplete` early-returns for a disabled observer or no recording entry. It removes the entry
  first-wins so a repeated completion is a no-op. A parse-refusal completion records
  `activeRequests` -1 and both `bodySize` histograms (method `_OTHER`, status `400`,
  `http.parse_error`) and ends the span through `Otel.Observer.parseRefusalEnd`. A normal
  completion records `activeRequests` -1, both `bodySize` histograms in bytes (always when
  recording, including zero), and ends the span with status, bounded `errorType?`/`error?` and
  `resendCount? := none`. Duration in seconds and failure/slow logs come only from
  `ObserverSpan.endSpan`; the adapter reads no clock and has no non-recording duration fallback.

### Legacy completion-only adapter

`ServerH2Adapter` is the preserved legacy adapter over the route's `telemetry.onServerComplete`
seam:

```lean
let h2Adapter := HttpOtel.ServerH2Adapter.new otel
    { scheme := "http", serverAddress? := some "127.0.0.1", serverPort? := some port }
let options : HttpServerLeanin.H2Options :=
  { telemetry := h2Adapter.observer
    routeTemplate := fun head => ... }
-- or H2InlineOptions / serverH2Observer
```

`ServerH2Adapter.new` returns a structure (not `IO`), and `ServerH2Adapter.onComplete` (also the
`onServerComplete` of `ServerH2Adapter.observer` and `serverH2Observer`) records only completion
metrics:

- a normal lifecycle: `requestDuration` in seconds from `lifecycle.durationMs` (zero when absent)
  as a direct `MetricUpdate.requestDuration`, both `bodySize` histograms in bytes, and bounded
  method/route/status/error attributes;
- a parse-refusal lifecycle (`method` `none`, `routeTemplate` `none`, `.failure .parse`): method
  `_OTHER`, status `400`, `http.parse_error`, no route template and zero request/response bytes;
- with a disabled observer: no route validation, mapping or metric work.

Limits: the legacy completion-only adapter starts no HTTP/2 span, records no active-request gauge
and emits no failure/slow logs (those come from `ObserverSpan.endSpan`, which requires a span), and
it never pairs concurrent completions by order or route to fabricate spans. Use
`ServerH2StartAdapter` through `serverTelemetry` for HTTP/2 spans, active gauge and logs, or
`H2Options.streamLocal`/`H2InlineOptions.streamLocal` for legacy per-stream locals.

## Composition and application instruments

`HttpOtel.compose first second` runs both observers in order for every seam callback. Header
preparation concatenates the two injected arrays (first then second); an exception from the first
propagates unchanged and the second is not called for that callback. Composition does not consult
either observer's enabled state, so an application observer still receives every callback when an
adapter observer is disabled.

Create application instruments and logs from the seam callbacks:

```lean
import HttpOtel
import Otel.Observer

let otel ← Otel.Observer.withTelemetry telemetry
let adapter ← HttpOtel.ClientAdapter.new otel

let counter ← telemetry.meter.counter "app.payload.bytes"
  { description := "application observed payload bytes", unit := "By" }
let histogram ← telemetry.meter.histogram "app.client.response.size"
  { description := "application terminal response bytes", unit := "By" }
let gauge ← telemetry.meter.gauge "app.client.total.size"
  { description := "application terminal total bytes", unit := "By" }

let appObserver : Http.Telemetry.Observer :=
  { onPayload := fun observation =>
      counter.addInt (Int.ofNat observation.bytes)
        [("app.direction", .string (match observation.direction with
          | .request => "request"
          | .response => "response"))]
    onClientComplete := fun lifecycle =>
      histogram.record (Float.ofNat lifecycle.bytes.responseBytes) []
      gauge.record (.int (Int.ofNat
        (lifecycle.bytes.requestBytes + lifecycle.bytes.responseBytes))) []
      Otel.Logger.log telemetry.logger .info (.string "app.client.complete")
        [("app.request_bytes", .int (Int.ofNat lifecycle.bytes.requestBytes)),
         ("app.response_bytes", .int (Int.ofNat lifecycle.bytes.responseBytes))] }

let composed := HttpOtel.compose adapter.observer appObserver
-- pass `composed` as Client.Config.telemetry / Standalone.Config.telemetry
```

`Otel.Observer.withTelemetry` creates eight HTTP instruments with exact names and units:
`http.server.request.duration` (`s`), `http.client.request.duration` (`s`),
`http.server.active_requests` (`{request}`), `http.client.active_requests` (`{request}`), and the
four `http.{server,client}.{request,response}.body.size` histograms (`By`). There is no
non-semconv `http.*.request.count` counter. Adapter logs remain limited to failure/slow/abnormal
outcomes; application logs and custom instruments are owned by the application observer.

## `no-telemetry` target

`no-telemetry/NoTelemetry.lean` is the root module `NoTelemetry` of the `no-telemetry` executable.
It imports only `Http.Session`, `Http.Telemetry` and `Http.Value`, exercises the inert
`Http.Telemetry.Observer` seam in its `main`, and never imports `HttpOtel` or `Otel`. Build it with:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/http-otel && lake build no-telemetry'
```

`http-otel-no-telemetry-closure-contract` asserts with `Lean.importModules` and source audits that
the `NoTelemetry` compiler closure contains zero `Otel`/`Otel.*` modules and zero `Otel`/`Otel.Observer`
constant references; that a positive detector control on the `HttpOtel` closure fires; that a
negative control on `Http.Telemetry` has no `Otel`; that package-local source files in the target
closure contain no `import Otel`/`Otel.Observer`; that equivalent-exposure searches find no
other-named observer import; and that the main manifest package names are exactly `http`,
`leanin-otel-api`, `leanin` and inherited `leanin-core` with no transport/server/TLS/SDK/OTLP/journald
entry.

## Building and checks

Build the library from the package directory:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/http-otel && lake build HttpOtel'
```

The focused contract drives propagation, route validation, typed v0.4.0 observer mapping,
client/Session (including the `CP-S2` Session rows), H1 generic server adapter, H2 completion
adapter and composition over in-memory values and recording OTel handles. It prints one
`PASS`/`FAIL` line per assertion and exits nonzero on failure across the `F1`-`F3` and `F5`-`F7`
row families:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/http-otel &&
  lake build http-otel-focused-contract &&
  lake exe http-otel-focused-contract'
```

The client parenting contract (`http-otel-client-parenting-contract`, `CP-S2-*`, 4 rows) covers
`ClientStart.parent` parent mapping with absent root, token-keyed W3C injection and completion with
repeated/unknown-token no-ops and token-0 legacy fallback, destination-role redaction with default
mapping controls, and disabled/unsampled/non-recording no-work:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/http-otel &&
  lake build http-otel-client-parenting-contract &&
  lake exe http-otel-client-parenting-contract'
```

The HTTP/2 start adapter contract (`http-otel-server-h2-start-contract`, `SH2S1`-`SH2S8`) covers
recording start span and first-wins case-insensitive W3C parent extraction, active gauge and local
context, completion histograms/duration/status/logs, parse-refusal start/end pairing,
disabled/unsampled/non-recording no-work, concurrent out-of-order `streamId` pairing and first-wins
completion, route-template validation without raw-path fallback, `localContext` semantics and the
unchanged completion-only legacy H2 path; it runs under an outer timeout:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/http-otel &&
  lake build http-otel-server-h2-start-contract &&
  timeout --kill-after=1s 60s lake exe http-otel-server-h2-start-contract'
```

The no-telemetry target and closure contract print 20 assertions across `N1`:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/http-otel &&
  lake build no-telemetry &&
  lake build http-otel-no-telemetry-closure-contract &&
  lake exe http-otel-no-telemetry-closure-contract'
```

The nested loopback integration contract exercises public client/server telemetry configurations,
H1 `ServerTelemetry` glue, `H2Options`/`H2InlineOptions` telemetry, client ambient/explicit
parenting and destination-role redaction, and application composition over loopback HTTP/1.1 and
h2c peers. It prints one `PASS`/`FAIL` line per assertion across `I1`-`I5` (including
`I5.A`-`I5.C`) and exits nonzero on failure:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/http-otel/check/contracts &&
  lake build http-otel-integration-contract &&
  lake exe http-otel-integration-contract'
```

The repository `AGENTS.md` and `docs/TELEMETRY.md` list the core seam check
(`tests/telemetry/Check.lean`), the client/server telemetry contracts and the full check inventory.

## Limits

- With a nonzero lifecycle token (`requestId != 0`), client correlation is exact by token,
  including concurrent same-method/same-URL requests on one thread; repeated or unknown tokens are
  no-ops. Token-0 callers keep the legacy fallback and cannot disambiguate two overlapping logical
  requests with the same method and URL on the same executing thread.
- The start-based HTTP/2 adapter through `serverTelemetry` produces spans, the active-request
  gauge, body histograms and span-derived duration/logs, with parse-refusal start/end pairing. The
  legacy completion-only `ServerH2Adapter` over `telemetry.onServerComplete` remains metrics and
  parse-refusal only (its `requestDuration` comes directly from `lifecycle.durationMs`): no spans,
  no active-request gauge, no generic logs.
- Disabled, inert, non-recording and unsampled spans perform zero adapter work; there is no
  non-recording duration fallback and the adapters read no clock.
- No OpenTelemetry SDK, exporter, OTLP transport, per-frame/per-read span, or WebSocket/SSE
  session span is included. Building or checking requires the pinned `leanin-otel-api` and LeanIn
  git dependencies (network or a populated Lake cache).
- Raw paths, URLs, headers, adapter detail text and real destination host/port/path/query
  suppressed by a `destinationRole` never enter attributes or logs; a role maps only bounded
  `serverAddress := some role.text` with no scheme, port or template; status codes >= 400 use
  decimal status text as `errorType?`; invalid or raw route templates are omitted.

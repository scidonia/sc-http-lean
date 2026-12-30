# Telemetry

The repository exposes an observer-agnostic telemetry seam in the core `http` package, wires it
through the client and server adapters, and ships an optional OpenTelemetry adapter in the
separate `packages/http-otel` package. The seam is pure with respect to I/O policy: every callback
is inert by default, and the core session and server routes only call the callbacks they are given.
No telemetry dependency, OpenTelemetry import, or observer is required to build or use the library.

## Core seam: `Http.Telemetry`

`Http/Telemetry.lean` defines the seam types and the `Http.Telemetry.Observer` record. The module
imports only `Http.Value` and `Http.Protocol`; it opens no socket and reads no clock.

| Type | Fields | Meaning |
| --- | --- | --- |
| `RouteTemplate` | `text : String` | Application-chosen route template (for example `/users/{id}`), never a raw request path. Validation and matching belong to the application and its adapter. |
| `TraceContext` | `traceId : String`, `spanId : String`, `traceFlags : Nat := 1`, `traceState : Option String := none` | Canonical W3C trace context with strict lowercase version-`00` `traceparent` parse/format helpers (`parse?`, `ofParts?`, `format`, `validTraceState`): 32 lowercase hex trace digits (nonzero), 16 lowercase hex span digits (nonzero), an 8-bit flags value and an optional canonical `tracestate`. The constructor is private; values come only from the validating helpers. |
| `DestinationRole` | `text : String` | Bounded logical destination role: nonempty ASCII text of at most 64 bytes over `A-Za-z0-9._-`, with a private constructor and `of?`/`valid` helpers. Empty or overlong text and characters outside `A-Za-z0-9._-` (such as `:`, `/`, `?`, `&`, `=`, `%`, whitespace, control and non-ASCII) are refused; the application supplies a logical role rather than a real destination. |
| `PayloadBytes` | `requestBytes : Nat := 0`, `responseBytes : Nat := 0` | Observed payload octets per direction; no content coding is decoded. |
| `FailureKind` | `transport`, `timeout`, `deadline`, `cancelled`, `signer`, `unsupportedLocation`, `invalidRetryBudget`, `bodyTooLarge`, `unsupported`, `parse`, `reset`, `protocol`, `handler`, `refused`, `adapterFailure (detail : String)`, `other` | Bounded lifecycle failure vocabulary. |
| `Outcome` | `.response (status : Status)`, `.failure (kind : FailureKind)` | Terminal outcome of a request or attempt. |
| `HopContext` | `hop : Nat`, `requestId : Nat := 0`, `parent : Option TraceContext := none`, `destinationRole : Option DestinationRole := none` | Zero-based hop; hop 0 is the initial request. `requestId` is the client lifecycle token and `0` means unallocated; `parent` is the resolved trace parent and `destinationRole` an optional bounded logical destination role. |
| `AttemptContext` | `hop : Nat`, `attempt : Nat`, `requestId : Nat := 0`, `parent : Option TraceContext := none`, `destinationRole : Option DestinationRole := none` | One-based attempt within a zero-based hop, carrying the defaulted lifecycle token, parent and destination role. |
| `AttemptObservation` | `hop`, `attempt`, `outcome`, `bytes : PayloadBytes`, `requestId : Nat := 0`, `parent : Option TraceContext := none`, `destinationRole : Option DestinationRole := none` | One transport attempt, with its request/response payload bytes and the defaulted lifecycle token, parent and destination role. |
| `RetryObservation` | `hop`, `attempt`, `delayMs`, `outcome` | A replay decision: one-based `attempt` is followed by a retry after `delayMs`. |
| `RedirectKind` | `followed`, `notFollowed`, `hopLimit`, `blocked`, `unsupportedLocation` | What the redirect policy or route did with a followable response. |
| `RedirectObservation` | `hop`, `status`, `kind` | A redirect decision; carries no raw `Location`. |
| `ClientStart` | `method : Method`, `url : Url`, `protocol : Option Http.Protocol.Selected := none`, `requestId : Nat := 0`, `parent : Option TraceContext := none`, `destinationRole : Option DestinationRole := none` | Destination and method when a logical client request starts. The core session performs no negotiation and leaves `protocol` `none`; `requestId` is the lifecycle token (`0` means unallocated), `parent` the resolved trace parent and `destinationRole` an optional bounded logical destination role. |
| `PayloadDirection` | `request`, `response` | Direction of one payload-byte increment. |
| `PayloadObservation` | `hop`, `attempt`, `direction`, `bytes` | One nonzero payload increment (bytes is positive). |
| `ClientLifecycle` | `method`, `url`, `outcome`, `retries`, `redirects`, `bytes`, `durationMs : Option Nat := none`, `requestId : Nat := 0`, `parent : Option TraceContext := none`, `destinationRole : Option DestinationRole := none` | One logical client request lifecycle. `retries` is the total replayed attempts across hops, `redirects` the followed redirect hops, and `bytes` the sum over attempts of the observed per-attempt payload bytes (equal to the sum of `PayloadObservation` increments). The core session leaves `durationMs` `none`; the defaulted lifecycle token (`0` means unallocated), parent and destination role stay with the request from start to completion. |
| `ServerLifecycle` | `method : Option Method`, `routeTemplate : Option RouteTemplate`, `outcome`, `bytes : PayloadBytes`, `durationMs : Option Nat := none` | One logical server request lifecycle. `method` is `none` when parsing refused before a method was known; there is no raw-path field. |

### `Observer` callbacks

`Http.Telemetry.Observer` is a record of defaulted callbacks, with `Observer.inert` equal to `{}`:

| Callback | Default | When it runs |
| --- | --- | --- |
| `prepareHop : HopContext → Request → IO (Array Header)` | `pure #[]` | Once at the start of each hop (initial request and every followed redirect), on the hop's base request before per-attempt signing. Returns headers to inject for that hop. |
| `prepareAttempt : AttemptContext → Request → IO (Array Header)` | `pure #[]` | Once before every transport send, after profile/signer attempt preparation. Returns headers to inject for that attempt only. |
| `onClientStart : ClientStart → IO Unit` | `pure ()` | Once per logical client request, after the route's validation, budget, capability and base-preparation checks and before the first `prepareHop`. No other callback runs before it, and every `onClientComplete` follows an `onClientStart`. |
| `onAttempt : AttemptObservation → IO Unit` | `pure ()` | The attempt's terminal outcome and accumulated request/response bytes, after its payload increments and after the matching `Config.trace` event. |
| `onPayload : PayloadObservation → IO Unit` | `pure ()` | Each observed nonzero payload-byte increment with hop, attempt and direction: a whole-body request increment when an attempt is about to send, request increments as a source-backed body is pulled, a whole-response increment when an attempt returns a response, and response increments for incremental stream payload delivered. |
| `onRetry : RetryObservation → IO Unit` | `pure ()` | Before the sleep for a replay, with the policy delay and outcome. |
| `onRedirect : RedirectObservation → IO Unit` | `pure ()` | Follows the matching redirect trace event, with the decision kind. |
| `onClientComplete : ClientLifecycle → IO Unit` | `pure ()` | Last: the terminal lifecycle, including cancellation and deadline outcomes. |
| `onServerComplete : ServerLifecycle → IO Unit` | `pure ()` | Once per server request lifecycle. |

The defaulted client fields (`requestId : Nat := 0`, `parent : Option TraceContext := none`,
`destinationRole : Option DestinationRole := none`) on `ClientStart`, `HopContext`,
`AttemptContext`, `AttemptObservation` and `ClientLifecycle` are additive: omitting them leaves
existing callers and observers unchanged, and `requestId = 0` means unallocated.

`prepareHop` and `prepareAttempt` returned headers are merged over the request with same-name
injection overriding existing fields, deterministically; an empty array leaves the request
unchanged. In the core `Http.Session`, an exception raised by a hook or callback propagates
unchanged from the entry point; it is not swallowed. Server-route hook or callback exceptions are
likewise not swallowed: they fail that request or connection through the route's existing failure
path (see the server-adapter semantics below). `TransportLeanin` client hooks are not caught or
typed: a throwing hook can stall the carrier run rather than return a typed error, so client
hooks are expected not to throw and carry no typed-error return guarantee.
Observation callbacks are called in the order the steps
occur, immediately after the existing `Config.trace` event for the same step where one exists
(payload increments for a whole response are reported after that trace event and before
`onAttempt`).

### `Http.Session.Config.telemetry`

The core session carries `Http.Session.Config.telemetry : Http.Telemetry.Observer := {}`. The
default is inert: no headers are injected, no callback is invoked with an effect, and every
existing session behavior is unchanged. With a supplied observer, the session drives the callbacks
for every accepted entry point (`Session.run`, `runWithBodyLimit`, `runWithBodySource`,
`openStream`, `openStreamWith`, `openDuplex` and `openSubscription`): `onClientStart` reports the
caller's method, destination URL, `protocol := none` and the resolved lifecycle token, parent and
destination role; hop and attempt headers are prepared before signing and before each transport
send; byte increments report whole bodies, pulled source pieces, whole responses and incremental
stream payloads (with an unread retained-body remainder reported at `await`); attempts, retries,
redirects and the terminal lifecycle follow the corresponding trace events; the terminal lifecycle
sums the reported increments across attempts with the retry and followed-redirect counts and
distinguishes a completed response from cancel, deadline and typed failures; and `durationMs`
remains `none` because the core session reads no clock. The session imposes no logging policy.

`Http.Session.CallOptions` carries additive per-call telemetry fields
`requestId? : Option Nat := none`, `parent : Option Http.Telemetry.TraceContext := none` and
`destinationRole : Option Http.Telemetry.DestinationRole := none`. `Http.Session.nextRequestId`
allocates a process-wide, monotone, nonzero client lifecycle token. For `requestId?`, `none` and
`some 0` allocate a fresh nonzero token, while a caller-supplied nonzero token is honored. The
pure core session does not capture an ambient `Task.Local` and reports only
`CallOptions.parent`; ambient capture belongs to the transport adapter. `Session.run`,
`runWithBodyLimit`, `runWithBodySource`, `openStream`, `openStreamWith`, `openDuplex` and
`openSubscription` accept a trailing defaulted `CallOptions := {}`, and the resolved token,
parent and destination role are carried on every client start, hop, attempt, attempt observation
and terminal lifecycle record.

The existing `Session.runIO` and `Session.runIOWithBodyLimit` bridge signatures are unchanged and
forward `{}`; the options-aware bridges are `Session.runIOWithCallOptions` and
`Session.runIOWithBodyLimitAndCallOptions`, each forwarding `Session.run` or
`Session.runWithBodyLimit` with the supplied `CallOptions` through the caller's `lift` once.

## Client adapters

`TransportLeanin.Client.Config.telemetry` and `TransportLeanin.Client.Standalone.Config.telemetry`
each expose the same `Http.Telemetry.Observer` seam with the inert default `{}`. `TransportStd` has
no telemetry configuration field. `TransportLeanin.Client.CallOptions` carries additive per-call
`parent : Option Http.Telemetry.TraceContext := none` and
`destinationRole : Option Http.Telemetry.DestinationRole := none`. It is accepted as a trailing
defaulted `CallOptions := {}` by `Client.run`, `Client.runOn`, `Client.openStream`,
`Client.openStreamOn`, `Standalone.run`, `Standalone.runOn`, `Standalone.openStream` and
`Standalone.openStreamOn`.

- The default is inert: no header is prepared or injected, no callback has an effect, no clock is
  read for telemetry, and no socket, negotiation or I/O is added. Requests, failures, connection
  sharing and pool keys are unchanged. The observer is not part of `PoolKey` or `EndpointConfig`,
  so configurations differing only in `telemetry` share pool entries and connections.
- With a supplied observer, each accepted request through `Client.run`/`runOn`/`openStream`/
  `openStreamOn` and `Standalone.run`/`runOn`/`openStream`/`openStreamOn` reports one logical
  client lifecycle. Pre-start refusals (owner, closed, destination, placement, unsupported stream
  kind or options, `maxAttempts := 0`, base preparation failure) emit no callbacks.
- Each call resolves its trace parent inside the request's `Task.Async` entry: `captureParent`
  reads the ambient `LeanIn.Task.Local` through `parentOfLocal`, preferring the typed
  `Task.Local.traceContext` and falling back to a legacy `trace` string only when the typed value
  is absent; precedence is explicit `CallOptions.parent`, then ambient local, then `none`.
  `Http.Session.nextRequestId` allocates one nonzero lifecycle token per call before placement, so
  `requestId`, the resolved parent and `destinationRole` stay stable on every record (client
  start, hop and attempt preparation contexts, attempt observations and terminal lifecycle),
  including `retainBody := false` streams and cross-worker handle `*On` operations.
- `destinationRole` is carried on the seam records only. `prepareHop` and `prepareAttempt` still
  prepare headers from the request span; the client adapter has no destination-role header
  behavior (only the optional `http-otel` adapter maps the role into its context).
- `onClientStart` reports the caller's method and URL and a protocol hint that is the fixed
  selected protocol (explicit `.http1`/`.http2` or cleartext h2c) or the cached adaptive HTTPS
  selection, and `none` before the first adaptive HTTPS `.negotiate` handshake has selected a
  protocol.
- `prepareHop` runs at the start of every hop (hop 0 and each followed redirect) before signing;
  `prepareAttempt` runs before every attempt after signing. Non-empty returned headers are merged
  over the request (same-name injection overrides existing fields; an empty array leaves it
  unchanged). Both contexts carry the call's `requestId`, `parent` and `destinationRole`.
- `onPayload` reports each nonempty request/response increment (whole bodies, pulled
  `bodySource` pieces, whole responses, and streaming response payloads delivered through `next?`
  plus the `await` remainder) with hop and attempt. Zero-length increments are not reported.
- `onAttempt` reports each attempt's outcome and accumulated request/response bytes; `onRetry`
  precedes a replay with the policy delay and outcome; `onRedirect` reports a redirect decision
  with `.followed`, `.notFollowed`, `.hopLimit`, `.blocked` or `.unsupportedLocation`.
- `onClientComplete` runs once per request or handle as the last callback, including on
  `cancel`/`deadline` (with `.failure .cancelled` or `.failure .deadline`), carrying `retries`,
  `redirects`, byte totals equal to the sum of `onPayload` increments and the call's stable
  `requestId`, `parent` and `destinationRole`, with `durationMs` left `none`. Handle operations
  `streamId?`, `unprocessed?`, `complete` and the `*On` placement helpers add no duplicate
  callbacks.
- Hook exceptions are not caught or typed: a throwing hook can stall the carrier run rather than
  return a typed error, so hooks are expected not to throw (no typed-error return guarantee).

## Server adapters

### HTTP/1.1: `ServerTelemetry` and trailing `telemetry?`

`HttpServerLeanin.ServerTelemetry` is the H1 server telemetry configuration. It is inert by
default and is passed as a trailing option to the H1 serving routes or as the `telemetry?` field
of `DispatchOptions`, `StdHandler.Config` and `Compat.Config`:

| Field | Default | Meaning |
| --- | --- | --- |
| `observer : Http.Telemetry.Observer` | `{}` | Observer-agnostic seam completion callback (`onServerComplete`). |
| `routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate` | `fun _ => none` | Application template lookup, called once after a head parses (before framing/limit refusals and before the handler); its result is the only route identifier reported. |
| `onStart : ServerStart → IO Unit` | `pure ()` | Start observation, called once per request lifecycle including parse refusals, before any handler runs. |
| `onComplete : ServerComplete → IO Unit` | `pure ()` | Paired completion observation (active gauge/span pairing). |
| `localContext : ServerStart → IO (Option LeanIn.Task.Local)` | `pure none` | Builds the per-request ambient context; `some local` is installed on the handler computation and `none` leaves the ambient context untouched. |
| `nowMs : IO Nat` | `IO.monoMsNow` | Millisecond timestamp source used only for `ServerLifecycle.durationMs` when telemetry is active; read once at start and once at completion. |

`ServerStart` carries `requestId : Nat` (a per-route monotonic token correlating `onStart` and
`onComplete`, not sent to `ServerLifecycle`), `parseRefusal : Bool`, `method : Option Http.Method := none`, `routeTemplate : Option Http.Telemetry.RouteTemplate := none` and
`headers : Array (String × String) := #[]` (decoded request header pairs for
`traceparent`/`tracestate` extraction). The raw request target/path is not included. `ServerComplete`
pairs a `ServerStart` with the terminal `Http.Telemetry.ServerLifecycle`. `ServerRouteTemplate` is
the alias for the route-template lookup `Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate`.

Routes accepting a trailing `telemetry? : Option ServerTelemetry := none` are
`serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingSink`,
`serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1SinglePinnedBuffered`,
`serveH1CarrierGroupQueuedBuffered`, `serveH1SingleQueuedBuffered`, `serveH1SinglePinnedStreaming`,
`serveH1SinglePinnedStreamingSink`, `serveH1SinglePinnedStreamingSinkUnix`,
`serveH1CarrierGroupPinnedBuffered`, and the TLS H1 routes
(`serveTlsH1CarrierGroupPinnedStreaming`, `serveTlsH1CarrierGroupPinnedStreamingUpgrade`).
`serveH1CarrierGroupPinnedDispatch` and
`serveH1CarrierGroupPinnedDispatchWithReport` take it through `DispatchOptions.telemetry?`.
`StdHandler.Config.telemetry?` and `Compat.Config.telemetry?` are `Option ServerTelemetry := none`.

`ServerTelemetry` carries no address or port fields: its fields are `observer`, `routeTemplate`,
`onStart`, `onComplete`, `localContext` and `nowMs`, and neither `ServerStart` nor `ServerComplete`
carries an address or port. The Unix-domain H1 route `serveH1SinglePinnedStreamingSinkUnix` calls no
IP-specific peer or port observation and reports no synthetic address or port; its `announce`
callback receives the exact bound filesystem path `ByteArray` and `ListenerRoute` outside the
telemetry records. Applications wiring `HttpOtel.ServerOptions` into `HttpOtel.Server` omit
`serverAddress?` and `serverPort?` for Unix connections instead of supplying the socket path or a
synthetic address/port.

Semantics:

- `Option.none` is the inert state: every telemetry branch executes the existing code path, reads
  no clock, calls no application hook, performs no body-byte bookkeeping beyond the existing path,
  and never calls `withLocal`. Omitted and explicit `telemetry? := none` produce identical wire
  bytes and handler observations.
- When `some config` is present, each request runs one start/completion bracket keyed by
  `requestId`. Start allocates the id, builds `ServerStart`, reads `nowMs` once, calls `onStart`,
  then calls `localContext`; completion computes the byte totals and `durationMs := some (endMs - startMs)` with a saturating non-negative difference, calls `onComplete`, then
  `config.observer.onServerComplete lifecycle`. Completion is first-wins so handler, transport and
  cancellation paths cannot double-report; a hook exception is not swallowed and fails that
  request/connection through the route's existing failure containment without a second completion.
- For a parse refusal with no parsed head, `ServerStart` has `parseRefusal := true`, `method := none`, `routeTemplate := none` and `headers := #[]`; it starts when a head read fails before a
  head parses (malformed or limit refusal, incomplete head, read timeout, stop, or closed
  connection), before the refusal response or connection close. For a
  parsed head, `parseRefusal := false`, `method := some head.method`, `routeTemplate := config.routeTemplate head` and decoded header pairs are recorded. Route-template lookup happens
  exactly once per parsed head and is used for both refusal and dispatch lifecycles.
- `localContext` returns the per-request local; a `some local` is installed through
  `LeanIn.Runtime.Pinned.withLocal` on pinned handler computation (including upgrade handover
  continuations and sink producers) and `LeanIn.Task.Async.withLocal` on buffered/mailbox handler
  dispatch. Handler code reads it through `LeanIn.Task.Local.traceContext`. The `StdHandler` and
  `Compat` stock handlers run in `LeanIn.Runtime.VM`, which has no `Task.Local` channel in LeanIn
  v0.37.0, so no local is installed for those VM handlers.
- Payload bytes count only decoded/entity request pieces actually read through the request cursor
  and response body payload octets actually sent, including the streaming sink's successful
  `write` pieces. Head bytes, chunk-size lines, CRLF, trailers, `100 Continue` and
  telemetry-synthesized bytes are excluded; HEAD/no-body responses count zero; request-body cap
  overflow counts the admitted prefix only; refused responses have empty bodies and count zero.
- Terminal outcomes map to `Http.Telemetry.Outcome` as follows: a written response (including
  `101` handover) is `.response status`; malformed-head parse refusal answered `400` and head-limit
  answered `431` are `.response {code := 400/431}` with no method/template; a parse refusal without
  a response is `.failure .parse`; framing refusals (`400`/`501`), fixed-body `413`, `Expect`
  `417` and trailer-limit `431` are `.response status`; request body parse/framing failure is
  `.failure .parse`; body/trailer cap suppression is `.failure .bodyTooLarge` or `.failure .refused`; handler throws or response-preparation failure is `.failure .handler`; transport,
  send, peer close or truncation is `.failure .transport`; read deadline/timeout is `.failure .deadline`; route stop/cancel is `.failure .cancelled`; route/dispatch refusal or refused
  handover is `.failure .refused`; admitted handover is `.response {code := 101}`. A clean
  connection end with no request bytes reports no lifecycle.
- `onStart`/`onComplete` pair through `requestId`; `observer.onServerComplete` is called once per
  lifecycle after `onComplete`. Active observations are the start/completion pairs; `durationMs`
  is `some (endMs - startMs)` using the injected `nowMs`.

### HTTP/2: `H2Options`/`H2InlineOptions`

`H2Options` (group routes) and `H2InlineOptions` (inline and single-pinned routes) carry the
observer seam, route-template resolver, legacy per-stream local factory and additive
start/complete telemetry seam:

| Field | Default | Meaning |
| --- | --- | --- |
| `telemetry : Http.Telemetry.Observer` | `Http.Telemetry.Observer.inert` | Legacy observer seam called once per request stream through `onServerComplete` when `serverTelemetry` is `none`. |
| `routeTemplate : Option (Http.H2.Server.RequestHead → Option Http.Telemetry.RouteTemplate)` | `none` | Resolves the application route template once per parsed head; only its `RouteTemplate` result is retained. Also supplies the start seam's template. |
| `streamLocal : Option (H2StreamTelemetry → IO (Option LeanIn.Task.Local))` | `none` | Legacy per-stream local factory called once when a stream starts, after route-template resolution and before the handler computes, only when `serverTelemetry` is `none`. |
| `serverTelemetry : Option H2ServerTelemetry` | `none` | Additive start/complete seam; when `some config` it is authoritative over legacy `telemetry.onServerComplete` and `streamLocal`, which are never called. |

`H2StreamTelemetry` carries `streamId : UInt32`, `method : Http.Method` and
`routeTemplate : Option Http.Telemetry.RouteTemplate`; it has no raw request path field. A returned
`some local` is installed through `LeanIn.Runtime.Pinned.withLocal` on inline owner-lane handler
execution and `LeanIn.Task.Async.withLocal` on mailbox worker dispatch and on the route-spawned
off-owner streaming-response producer; handler code reads it through
`LeanIn.Task.Local.traceContext`.

With `serverTelemetry := none`, the legacy completion-only path is unchanged: for every request
stream the route calls `Http.Telemetry.Observer.onServerComplete` exactly once with the parsed
method (or `none` for a parse refusal before a method is known), the application-supplied route
template (never a raw request path), the terminal outcome, application request/response DATA
payload bytes (excluding padding and framing) and a route-measured monotonic `durationMs`. A
parse-refused lifecycle has `method := none`, `routeTemplate := none`, `.failure .parse`, zero
bytes and a present duration. With inert defaults no resolver, factory or `withLocal` runs, and
all existing HTTP/2 route behavior is preserved. The legacy completion record has no start
callback, incoming headers or stream identifier, so adapters on the legacy seam report completion
metrics and parse refusals only.

When `serverTelemetry = some config`, the route uses the additive start/complete seam.
`H2ServerTelemetry` has defaulted inert hooks `onStart : H2ServerStart → IO Unit`,
`onComplete : H2ServerComplete → IO Unit` and
`localContext : H2ServerStart → IO (Option LeanIn.Task.Local)`. `H2ServerStart` carries
`streamId : UInt32`, `parseRefusal : Bool`, `method? : Option Http.Method := none`,
`routeTemplate? : Option Http.Telemetry.RouteTemplate := none` and
`headers : Array (String × String) := #[]`; `headers` holds decoded regular request header fields
in received name/value form and carries no pseudo-headers, raw request path or query.
`H2ServerComplete` pairs the original `start : H2ServerStart` with the terminal
`lifecycle : Http.Telemetry.ServerLifecycle`.

Semantics when `serverTelemetry = some config`:

- Precedence is authoritative: the legacy `telemetry.onServerComplete` and `streamLocal` are
  never called, so no stream receives double callbacks or two locals. When `serverTelemetry` is
  `none`, the legacy behavior above is unchanged.
- The route-template resolver runs once per parsed head before `onStart` (a single resolver, not
  one resolver per seam), and only its returned template is reported in `routeTemplate?` and the
  lifecycle. No raw request path or query enters the start record or lifecycle.
- `onStart` runs once per stream before handler dispatch and before local installation; the route
  inserts the stream's completion claim after a successful start and before calling
  `localContext`. `localContext` runs once per non-refusal stream after `onStart`; a returned
  `some local` is installed through `LeanIn.Runtime.Pinned.withLocal` on inline owner-lane handler
  execution and `LeanIn.Task.Async.withLocal` on mailbox worker dispatch and on off-owner
  streaming/sink response producers, and handler code reads it through
  `LeanIn.Task.Local.traceContext`.
- Exactly one `onComplete` runs per started stream, first-wins across normal completion, peer
  reset, GOAWAY/fail-all, connection failure and teardown; a repeated or late completion is a
  no-op. A stream-free connection failure emits no lifecycle.
- A parse refusal naming a known nonzero inactive stream emits exactly one start with
  `parseRefusal := true`, `method? := none`, `routeTemplate? := none` and `headers := #[]`, skips
  `localContext`, and completes immediately with method/template `none`, `.failure .parse`, zero
  bytes and a present duration. A refusal frame with no identifiable nonzero stream emits no
  lifecycle.
- Hook failures are not swallowed: an `onStart` exception propagates through the existing
  connection failure path with no stored entry and no completion; after a successful start, a
  pre-handler, `localContext` or handler failure completes once with a failure outcome (balancing
  the active gauge); an `onComplete` exception propagates after the completion claim is removed,
  so it cannot produce a second completion.

The additive unified cleartext and TLS streaming-sink routes carry both an H1
`ServerTelemetry` (`telemetry?`) and an H2 `H2Options`/`H2InlineOptions` (including
`serverTelemetry`) on their branches, so each selected protocol's telemetry seam runs on its
branch over the shared listener.

## Optional OpenTelemetry adapter: `packages/http-otel`

`packages/http-otel` is a separate optional Lake package. It provides an `Otel.Observer`-backed
`Http.Telemetry` implementation with W3C propagation, validated route templates, typed observer
mapping, client/H1/H2 adapters and observer composition, plus a `no-telemetry` target. The main
package manifest requires only:

- `http` by path (`../..`);
- `leanin-otel-api` from git `https://github.com/scidonia/leanin-otel.git` at tag `v0.4.0`,
  subdirectory `packages/api`, resolved commit `ab218332e098a0f46114dfd5bcd783a08ae2922d`;
- `leanin` from git `https://github.com/scidonia/leanin` at tag `v0.37.0`, resolved commit
  `2e26b6a4ba14334a3b6ccef70828019dda986a52` (plus the inherited `leanin-core` path entry).

The main package has no `transport-leanin`, `http-server-leanin`, `sc_tls`, root `leanin-otel` SDK,
OTLP exporter or journald requirement. Loopback integration and application composition live in
the nested Lake package `packages/http-otel/check/contracts`, which requires `http-otel` by path,
`transport-leanin`, `http-server-leanin`, `http`, LeanIn, `sc_tls` and `leanin-otel-api`.

### Modules

| Module | API |
| --- | --- |
| `HttpOtel.Route` | `parseRouteTemplate? (text) : Option Otel.Observer.RouteTemplate`, `validateRoute? (route?) : Option Otel.Observer.RouteTemplate`. Delegates to `Otel.Observer.RouteTemplate.parse?`; invalid, raw, query, identifier, UUID, double-slash, percent, fragment, colon, equals, missing-leading-slash, empty or overlong text becomes `none` and is never forwarded. |
| `HttpOtel.Propagation` | `lookupHeader?`, `extractSpanContext`, `extractFromRequest`, `injectHeaders`. Header names match ASCII case-insensitively with first occurrence winning on duplicates. Value validation and formatting delegate to the v0.4.0 helpers: lowercase version-`00` `traceparent` values and valid `tracestate`; invalid or zero identifiers are refused. Injection yields `Http.Header` values (`traceparent` plus optional nonempty `tracestate`); an invalid context injects no headers. |
| `HttpOtel.Mapping` | `ServerOptions` (`scheme := "http"`, `serverAddress?`, `serverPort?`, `protocolName := "http"`, `protocolVersion := "1.1"`), `effectivePort`, `protocolFields`, `clientContext`, `serverContext`, `failureErrorType`, `outcomeStatus?`, `errorType?`, `failureMessage`, `outcomeMessage?`, `secondsFromMs`. Maps to bounded `HttpContext`, status, `error.type` and error message values with no raw path, URL, header or adapter detail text. With `destinationRole = some role`, `clientContext` maps only bounded `serverAddress := some role.text` and omits `urlScheme`, `serverPort` and `urlTemplate`, reading no URL host/port/path/query; without a role it maps the real scheme, host and effective port. |
| `HttpOtel.Client` | `ClientAdapter.new`, `ClientAdapter.observer`, `clientObserver`. Stateful client observer over `Otel.Observer` with a mutex-protected active table keyed strictly by nonzero `requestId` (token-0 legacy fallback), `ClientStart.parent` span mapping and `destinationRole` redaction. |
| `HttpOtel.Server` | `ServerStart`, `ServerComplete`, `ServerAdapter.new`, `ServerAdapter.onStart`, `ServerAdapter.localContext`, `ServerAdapter.onComplete`. Generic H1 server adapter independent of any server framework. |
| `HttpOtel.ServerH2` | `ServerH2Start` (`streamId`, `parseRefusal := false`, `method?`, `routeTemplate?`, `headers`), `ServerH2Complete` (`start`, `lifecycle`), `ServerH2StartAdapter.new` (returns `IO`), `ServerH2StartAdapter.onStart`, `ServerH2StartAdapter.localContext`, `ServerH2StartAdapter.onComplete`; plus the preserved legacy completion-only `ServerH2Adapter.new`, `ServerH2Adapter.onComplete`, `ServerH2Adapter.observer`, `serverH2Observer`. |
| `HttpOtel.Compose` | `compose (first second) : Http.Telemetry.Observer`. Runs both observers in order; header preparation concatenates arrays; exceptions propagate unchanged. |
| `NoTelemetry` | Root module of `no-telemetry/NoTelemetry.lean`; imports only `Http.Session`, `Http.Telemetry` and `Http.Value`, exercises the inert observer seam and never imports `HttpOtel` or `Otel`. |

### Client adapter

```lean
import HttpOtel
import Otel.Observer
import TransportLeanin.Client

-- Create an enabled observer over an Otel.Telemetry bundle (Inert by default when disabled).
let otel ← Otel.Observer.withTelemetry telemetry
let adapter ← HttpOtel.ClientAdapter.new otel
let config : TransportLeanin.Client.Standalone.Config :=
  { destination := destination
    telemetry := adapter.observer }
```

Semantics:

- One client span per logical request, started at `onClientStart` as a child of
  `ClientStart.parent` (an absent parent starts a root span), with method and client
  `HttpContext`. Without a destination role the context carries `url.scheme`, `server.address`
  and `server.port` or the scheme default 80/443, `network.protocol.name`/`version` from the
  selected protocol hint when present, and `url.template := none`. With
  `destinationRole = some role` the context is bounded to `serverAddress := some role.text` with
  no `urlScheme`, `serverPort` or `urlTemplate`, and the mapping reads no URL host/port/path/query;
  the protocol hint fields remain.
- All adapter work beyond the enabled and recording checks (table entry, active-request and body
  metrics, header injection, span completion) happens only when the observer is enabled and the
  started span is recording. An unsampled parent gates to a non-recording span whose end, metric
  and log work is a no-op; the adapter emits no active, body-size, duration or log work for it.
- `prepareHop`/`prepareAttempt` inject W3C headers for the active request span. When
  `requestId != 0`, correlation is strict by token: the entry is looked up only by `requestId`
  with no thread/method/URL fallback, W3C headers are injected from the started child span, and
  a repeated or unknown token is a no-op. When `requestId = 0`, the legacy fallback correlates a
  valid request `traceparent` with an active entry's span trace/span ids (case-insensitive header
  lookup), then falls back to the current thread id plus method and destination URL, keeping
  redirect hops and retries bound after an `await` even when the carrier thread changed.
  `destinationRole` is carried on records only and does not change header preparation.
- `onPayload`, `onAttempt`, `onRetry` and `onRedirect` perform no adapter mapping: payload byte
  totals come from `ClientLifecycle.bytes` and the resend count from `ClientLifecycle.retries`.
  When composed with an application observer, every seam callback is still forwarded so
  application payload increments and attempt observations remain available.
- `onClientComplete` removes the stored entry and records `activeRequests` -1, the request and
  response `bodySize` histograms in bytes (both always when recording, including zero) and then
  ends the span. A nonzero token removes strictly the entry with that `requestId` and a repeated
  or unknown token completes nothing. A token-0 lifecycle uses the legacy deterministic
  attribution: thread id plus method/URL first, then thread id, then method/URL. The span end
  receives status (none for a failure), bounded `errorType?`/`error?`, and
  `resendCount? := some lifecycle.retries`. `requestDuration` in seconds and failure/slow logs
  come only from `Otel.Observer.endSpan` on a recording span; the adapter reads no clock and has
  no non-recording duration fallback.
- Outcome mapping: `.response status` carries the status code, with `errorType? = some (toString status.code)` only for status >= 400 (decimal text such as `"404"` or `"503"`) and no error
  message; `.failure kind` carries no status, a bounded `errorType?` and a bounded error message
  (for example `.parse` maps to `"http.parse_error"`, and `.adapterFailure detail` maps to
  `"adapter_failure"` without forwarding the detail).
- With a disabled or inert observer, every callback returns before header lookup, formatting,
  clock reads, table mutation or metric calls.

### H1 server adapter glue

`HttpOtel.Server` is framework-independent: the application converts its public
`HttpServerLeanin.ServerStart`/`ServerComplete` records to `HttpOtel.ServerStart`/`ServerComplete`
and wires the adapter's three callbacks into `HttpServerLeanin.ServerTelemetry`:

```lean
import HttpOtel
import Http.H1
import Http.Telemetry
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

Pass that record as the trailing `telemetry?` option on an H1 route (for example
`serveH1CarrierGroupPinnedStreaming`) or as `DispatchOptions.telemetry?`,
`StdHandler.Config.telemetry?` or `Compat.Config.telemetry?`. The `observer` field remains the
application seam for `onServerComplete`; the adapter records its own spans and metrics from
`onStart`/`onComplete`.

For Unix-domain connections served through `serveH1SinglePinnedStreamingSinkUnix`, omit
`serverAddress?` and `serverPort?` from `HttpOtel.ServerOptions` rather than supplying the socket
path or a synthetic address/port: `ServerTelemetry` carries no address or port fields, the Unix
route reports no synthetic address or port, and raw paths never enter adapter attributes.

Semantics:

- `onStart` early-returns when the observer is disabled. It extracts a W3C parent from
  `headers` unless `parseRefusal` is true, validates `routeTemplate?` (invalid/raw templates are
  omitted), builds the server `HttpContext` from `ServerOptions`, and starts a server span:
  parse refusals use `Otel.Observer.parseRefusalStart` (method `_OTHER`, status `400`,
  `http.parse_error`, no route or raw path); normal requests use
  `Otel.Observer.startServerSpan`. Only a recording span stores an entry keyed by `requestId` and
  records `activeRequests` +1; a non-recording or unsampled start stores nothing and performs no
  metric, clock or formatting work.
- `localContext` returns `some (Otel.LeanIn.localWithSpanContext span.context {})` only when a
  valid span context was stored for a non-parse-refusal request; otherwise it returns `none`.
  `none` or a disabled observer installs no local, so the handler keeps the default
  `Task.Local.traceContext`.
- `onComplete` early-returns when the observer is disabled or no recording entry exists. It
  removes the entry and, for a parse refusal, records `activeRequests` -1, both `bodySize`
  histograms (method `_OTHER`, status `400`, `http.parse_error`, no route) and ends the span
  through `Otel.Observer.parseRefusalEnd` regardless of the lifecycle outcome. For a normal
  request it records `activeRequests` -1, the request and response `bodySize` histograms in bytes
  (both always when recording, including zero), then ends the span with status, bounded
  `errorType?`/`error?` and `resendCount? := none`. Duration in seconds comes only from
  `ObserverSpan.endSpan`; the adapter reads no clock and has no non-recording duration fallback.
- Ordering is pinned: active decrement, request body size, response body size, then
  `endSpan`.

### H2 start-based adapter

`HttpOtel.ServerH2` provides the start-based adapter over the HTTP/2 start/complete seam and
preserves the legacy completion-only adapter. Wire the start adapter's three callbacks into
`H2Options.serverTelemetry` or `H2InlineOptions.serverTelemetry` through the public record
mapping:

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

Semantics:

- `ServerH2StartAdapter.new (observer := Otel.Observer.inert) (options := {}) : IO ServerH2StartAdapter`
  creates one shared active-stream table, observer handle and server options.
  With the inert observer every hook performs no work.
- `onStart` extracts the W3C parent from the supplied decoded headers case-insensitively with the
  first occurrence winning, unless `parseRefusal` is true. It validates `routeTemplate?`
  (invalid/raw templates are omitted), builds the server `HttpContext` from `ServerOptions`, and
  starts the server span (`Otel.Observer.parseRefusalStart` for a parse refusal with no parent,
  otherwise `Otel.Observer.startServerSpan`). Only an enabled observer whose started span is
  recording stores an entry keyed by `streamId` and records `activeRequests` +1; disabled,
  unsampled and non-recording starts store nothing and perform no table, metric, clock or
  formatting work.
- `localContext` returns `some (Otel.LeanIn.localWithSpanContext span.context {})` only for a
  recording span of a non-refusal stream whose context is valid; disabled, unknown, parse-refusal
  and non-recording cases return `none`.
- `onComplete` early-returns for a disabled observer or no recording entry. It removes the entry
  first-wins so a repeated completion is a no-op. A parse-refusal completion records
  `activeRequests` -1 and both `bodySize` histograms (method `_OTHER`, status `400`,
  `http.parse_error`) and ends the span through `Otel.Observer.parseRefusalEnd`. A normal
  completion records `activeRequests` -1, both `bodySize` histograms in bytes (always when
  recording, including zero), and ends the span with status, bounded `errorType?`/`error?` and
  `resendCount? := none`. Ordering is active decrement, request body size, response body size,
  then `endSpan`. Duration in seconds and failure/slow logs come only from `endSpan`; the adapter
  reads no clock and has no non-recording duration fallback.

#### Legacy completion-only adapter

`ServerH2Adapter` is preserved as the legacy adapter over `telemetry.onServerComplete`. Its
constructor returns a structure (not `IO`), and `ServerH2Adapter.onComplete` (also
`ServerH2Adapter.observer` / `serverH2Observer`) records only completion metrics:

- a normal lifecycle records `requestDuration` in seconds from `lifecycle.durationMs` (zero when
  absent) as a direct `MetricUpdate.requestDuration`, both `bodySize` histograms in bytes, and the
  bounded method/route/status/error attributes;
- a parse-refusal lifecycle (method `none`, route `none`, `.failure .parse`) maps to method
  `_OTHER`, status `400`, `http.parse_error`, no route template and zero request/response bytes;
- with a disabled observer it returns before route validation, mapping or metric work.

Limits: the legacy completion-only adapter starts no HTTP/2 span, records no active-request gauge
and emits no failure/slow logs (those come from `ObserverSpan.endSpan`), and it never pairs
concurrent completions by order or route to fabricate spans. Use the start-based adapter and
`H2Options.serverTelemetry`/`H2InlineOptions.serverTelemetry` for per-stream HTTP/2 spans,
gauges and logs, or `streamLocal` for legacy per-stream locals.

### Composition and application instruments

`HttpOtel.compose first second` runs both observers in order for every callback. Header
preparation concatenates the arrays (first then second); an exception from the first propagates
unchanged and the second is not called for that callback. Composition does not consult either
observer's enabled state, so an application observer still receives every callback when an adapter
observer is disabled.

Applications can create their own instruments and logs from the seam callbacks and compose with
an adapter observer:

```lean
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

`Otel.Observer.withTelemetry` creates the eight HTTP instruments with exact names and units:
`http.server.request.duration` (`s`), `http.client.request.duration` (`s`),
`http.server.active_requests` (`{request}`), `http.client.active_requests` (`{request}`), and the
four `http.{server,client}.{request,response}.body.size` histograms (`By`). There is no
non-semconv `http.*.request.count` counter. The adapter records generic failure/slow/abnormal logs
through the observer API; application logs and custom instruments are owned by the application
observer.

### `no-telemetry` target and closure audit

`lake build no-telemetry` builds the `no-telemetry` executable (root module `NoTelemetry` at
`no-telemetry/NoTelemetry.lean`). It is the no-observer-wiring HTTP stack build: it imports only
`Http.Session`, `Http.Telemetry` and `Http.Value`, exercises the inert `Http.Telemetry.Observer`
seam, performs no external I/O, and never imports `HttpOtel` or `Otel`.

The `http-otel-no-telemetry-closure-contract` check uses `Lean.importModules` and package source
audits to assert: the `NoTelemetry` compiler closure contains zero `Otel`/`Otel.*` modules and zero
`Otel`/`Otel.Observer` constant references; a positive detector control on the `HttpOtel` closure
fires; a negative control on the `Http.Telemetry` closure has no `Otel`; package-local source
files of the target closure contain no `import Otel`/`Otel.Observer`; an equivalent-exposure
search finds no other-named observer import in that closure; and the main `lake-manifest.json`
package set is exactly `http`, `leanin-otel-api`, `leanin` and inherited `leanin-core`, with no
`transport-leanin`, `http-server-leanin`, `sc_tls`, OTLP or journald package.

### Limits

- **Client correlation:** with a nonzero lifecycle token (`requestId != 0`) the client
  adapter keys active entries strictly by `requestId` with no thread/method/URL fallback, so
  concurrent and sequential requests, including same-method/same-URL requests on one thread,
  correlate exactly; a repeated or unknown token is a no-op. Token-0 callers use the legacy
  fallback: entries are keyed by executing thread id plus method/URL and first correlate a valid
  request `traceparent` to an active span, with deterministic completion attribution (thread and
  method/URL first, then thread id, then method/URL). Two overlapping token-0 requests with the
  same method and URL on the same executing thread cannot be disambiguated by the legacy fallback.
- **HTTP/2 server boundary:** the start-based adapter wired into
  `H2Options.serverTelemetry`/`H2InlineOptions.serverTelemetry` starts HTTP/2 spans, records the
  active-request gauge and body-size histograms, and gets duration and failure/slow logs from
  `ObserverSpan.endSpan`, with parse-refusal start/end pairing. The preserved legacy
  completion-only `ServerH2Adapter` remains metrics/parse-refusal only: no HTTP/2 spans, no
  active-request gauge and no generic failure/slow logs. `H2StreamTelemetry` and `streamLocal`
  remain the legacy per-stream local/hook surface when `serverTelemetry` is `none`.
- **Recording-only metrics:** client and H1/H2 start-based server adapters perform no metric,
  clock, header formatting or log work for a disabled/non-recording/unsampled span. Only the
  legacy completion-only H2 adapter records `requestDuration` directly from
  `lifecycle.durationMs` seconds.
- **No SDK/exporter:** the package depends on the observer API only and ships no OTel SDK, OTLP
  exporter, per-frame/per-read spans, or WebSocket/SSE session spans. Building or checking the
  package requires the pinned `leanin-otel-api` and LeanIn git dependencies (network or a populated
  Lake cache).
- **Attributes:** raw paths, URLs, headers, adapter detail strings and real destination
  host/port/path/query suppressed by a `destinationRole` never enter attributes or logs; a role
  maps only bounded `serverAddress := some role.text` with no scheme, port or template; status
  codes >= 400 carry decimal status text as `errorType?`; invalid or raw route templates are
  omitted rather than forwarded.

## Checks and inventory

Run commands from the repository root through the flake.

### Core seam and client/server seam contracts

The core seam check drives the public session entries (`Session.run`, `Session.runWithBodyLimit`,
`Session.runWithBodySource`, `Session.openStreamWith`), the public `Http.Telemetry` values and the
compiler closure of `Http` over deterministic in-memory transports and stream handles. No socket
is opened, no clock is read and no randomness is drawn. It prints one `PASS`/`FAIL` line per
assertion and exits nonzero on failure. Build the library first, then run:

```bash
nix develop "path:$PWD" -c lake build
nix develop "path:$PWD" -c lake env lean --run tests/telemetry/Check.lean
```

The LeanIn client telemetry contract (`CT1`-`CT8` plus 10 `CP-S1` rows, 18 rows) drives public
`Standalone` and `Client` configurations against check-owned in-process loopback HTTP/1.1 and h2c
peers. `CT1`-`CT8` cover the inert default and pre-start refusals, buffered and streaming start,
hop/attempt preparation, payload/attempt/lifecycle records, retries and redirects, cancellation
and deadlines, pooled `Client.openStream` and `*On` delegation, and each logical request's
consistent nonzero token with default parent and destination role. The ten `CP-S1` rows are
`CP-S1-ambient-typed` (typed `Task.Local` marker installed directly and through
`Async.withLocal`, with typed `traceContext` taking precedence over a conflicting legacy `trace`),
`CP-S1-ambient-legacy-trace` (legacy `trace` parsed when typed is absent; empty legacy trace yields
`parent := none`), `CP-S1-root-fallback` (no typed or legacy marker yields `parent := none`,
`destinationRole := none` and one nonzero token across buffered and streaming entries),
`CP-S1-ambient-placement` (ambient parent captured on worker 0 reaches direct and worker-1 placed
`runOn`/`openStreamOn` calls; placement refusal emits no callbacks), `CP-S1-explicit-parent`
(additive `CallOptions.parent` overrides a different ambient local on all four entries including
worker-1 placement, and applies without an ambient local), `CP-S1-token-carry` (retries, redirects,
buffered/streaming entries and separate logical requests keep one consistent nonzero token with
distinct tokens across requests), `CP-S1-concurrent-streams` (two concurrent same-method/same-URL
streams on one client carry distinct tokens and parents, and cross-worker
`awaitOn`/`cancelOn`/`deadlineOn` emit exactly one lifecycle per handle attributed to its own token
and parent), `CP-S1-role-carry` (`CallOptions.destinationRole` is carried on every record for
buffered and streaming entries across retry/redirect with control semantics unchanged; omitted
reports `none`), `CP-S1-nonretain-token` (`retainBody := false` normal end, cancel and deadline
streams keep one nonzero token and non-retaining byte/end/cancel semantics with a single
lifecycle), and `CP-S1-nonretain-role` (`retainBody := false` with explicit/ambient parent and
`CallOptions.destinationRole` carries token, parent and role across end, cancel and deadline paths
with control bytes and semantics unchanged):

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build transport-leanin-client-telemetry-contract &&
  lake exe transport-leanin-client-telemetry-contract'
```

The H1 server telemetry contract (`SH1-NORMAL`, `SH1-PARSE`, `SH1-LIMITS`, `SH1-FRAMING`,
`SH1-STREAM`, `SH1-LOCAL`, `SH1-INERT`) drives the public pinned H1 routes with the telemetry seam
active and inert over loopback:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/http-server-leanin &&
  lake build http-server-leanin-telemetry-contract &&
  lake exe http-server-leanin-telemetry-contract'
```

The HTTP/2 server telemetry contract (`H2T1`-`H2T9` legacy completion rows plus `H2S1`-`H2S10`
start-seam rows) drives the public group, inline and single-pinned routes with check-owned
observers, route-template resolvers, stream-local factories, handlers, body sources and a raw
loopback h2c peer; it runs under an outer timeout:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/http-server-leanin &&
  lake build http-server-leanin-h2-telemetry-contract &&
  timeout --kill-after=1s 60s lake exe http-server-leanin-h2-telemetry-contract'
```

The unified streaming-sink route contract (`http-server-leanin-unified-sink-contract`, `U1`-`U12`
including `U11-E`) drives the cleartext and TLS unified H1/h2c streaming-sink routes through their
public options, callbacks and wire bytes. It prints one `PASS`/`FAIL` line per assertion and exits
nonzero on failure. It compiles the tracked `check/contracts/server-tls-h2-peer.c` peer into a
temporary directory with `cc -O2 -Wall -Wextra`, passes the peer with `--peer <path>`, removes the
temporary directory and runs under an outer timeout:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-unified-sink-contract && tmp=$(mktemp -d "${TMPDIR:-/tmp}/unified-sink-peer.XXXXXX") && cc -O2 -Wall -Wextra -o "$tmp/server-tls-h2-peer" check/contracts/server-tls-h2-peer.c -lssl -lcrypto && timeout --kill-after=1s 150s lake exe http-server-leanin-unified-sink-contract --peer "$tmp/server-tls-h2-peer"; status=$?; if [ -n "${tmp:-}" ]; then rm -rf "$tmp"; fi; exit $status'
```

### `http-otel` package checks

The focused contract exercises pure propagation, route validation, typed v0.4.0 observer mapping,
client/Session (including the `CP-S2` Session rows), H1 generic server adapter, H2 completion
adapter and composition over in-memory values and recording OTel handles. It prints one
`PASS`/`FAIL` line per assertion and exits nonzero on failure; its row families are `F1`-`F3` and
`F5`-`F7`, with `F5` carrying the `CP-S2` Session seam rows:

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
context, completion body histograms/duration/status/logs, parse-refusal start/end pairing,
disabled/unsampled/non-recording no-work, concurrent out-of-order `streamId` pairing and first-wins
completion, route-template validation without raw-path fallback, `localContext` semantics and the
unchanged completion-only legacy H2 path; it runs under an outer timeout:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/http-otel &&
  lake build http-otel-server-h2-start-contract &&
  timeout --kill-after=1s 60s lake exe http-otel-server-h2-start-contract'
```

The `no-telemetry` build and closure audit build the no-observer executable and assert the
compiler closure, source audit and main manifest dependency set. The closure contract prints 20
assertions across `N1` and exits nonzero on failure:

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

### Inventory summary

| Target / check | Rows | Boundary |
| --- | --- | --- |
| `tests/telemetry/Check.lean` | `TS1`-`TS8` assertion groups | Core session entry points and `Http.Telemetry` values over in-memory transports and observers; compiler import closure of `Http` (no `Otel`). |
| `transport-leanin-client-telemetry-contract` | `CT1`-`CT8` plus `CP-S1-ambient-typed`, `CP-S1-ambient-legacy-trace`, `CP-S1-root-fallback`, `CP-S1-ambient-placement`, `CP-S1-explicit-parent`, `CP-S1-token-carry`, `CP-S1-concurrent-streams`, `CP-S1-role-carry`, `CP-S1-nonretain-token`, `CP-S1-nonretain-role` (18 rows) | Public `TransportLeanin.Client` `Standalone`/`Client` configs against check-owned loopback H1/h2c peers, covering ambient/explicit parenting, lifecycle tokens, destination roles and non-retaining streams. |
| `http-server-leanin-telemetry-contract` | `SH1-NORMAL` to `SH1-INERT` | Public H1 routes with `ServerTelemetry` active and inert over loopback. |
| `http-server-leanin-h2-telemetry-contract` | `H2T1`-`H2T9` legacy plus `H2S1`-`H2S10` start-seam rows | Public H2 group/inline/single routes with legacy observers, start/complete `serverTelemetry` seam, route templates, stream locals, decoded headers, hook failures and raw h2c loopback peer. |
| `http-server-leanin-unified-sink-contract` | `U1`-`U12` including `U11-E` | Public cleartext and TLS unified H1/h2c streaming-sink routes, protocol selection/refusals, backpressure, callbacks and telemetry; compiles `check/contracts/server-tls-h2-peer.c` for `--peer`. |
| `http-server-leanin-unix-streaming-sink-contract` | `R1`-`R11` (324 assertions) | Public `HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix` route over check-owned temporary filesystem AF_UNIX socket paths with real AF_UNIX clients, real kernel peer credentials and one optional injected `credentialReader?` seam for fail-closed rows; covers shared sink wire/telemetry parity with `ServerTelemetry` carrying no address/port, peer-credential admission, `ConnectionFacts`, `connectionContext?`, `onConnectionFailure` and pre-start refusals. Linux-only, non-default target, not built or run by a plain default `lake build` and not part of the repository default gate. |
| `http-otel-focused-contract` | `F1`-`F3`, `F5`-`F7` (including the `CP-S2` Session rows) | Public `HttpOtel` values and adapters over in-memory seam values and recording `Otel.Observer` handles. |
| `http-otel-client-parenting-contract` | `CP-S2-*` (4 rows) | Public `HttpOtel.ClientAdapter` callbacks and `Mapping.clientContext` parent mapping, token keying/fallback, role redaction and unsampled no-work. |
| `http-otel-server-h2-start-contract` | `SH2S1`-`SH2S8` | Public `HttpOtel.ServerH2StartAdapter` start/complete/local semantics and preserved legacy completion-only `ServerH2Adapter`. |
| `http-otel-no-telemetry-closure-contract` | 20 (`N1`) | Compiler-resolved `NoTelemetry` closure, source audit, detector controls and main manifest pins. |
| nested `http-otel-integration-contract` | `I1`-`I5` (including `I5.A`-`I5.C`) | Public client/server telemetry configs, H1 glue, H2 options/server telemetry, client parenting/role redaction and composition over loopback. |

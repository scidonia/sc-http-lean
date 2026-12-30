# sc-http-lean

An HTTP/1.1 and HTTP/2 library with a client-side HTTP/3 core for Lean 4: a pure, runtime-agnostic
protocol core with separate client and server packages over `Std.Async` and LeanIn.

The core owns the values, wire codecs, exchange state machine, retry/redirect policy, session and
pool logic, RFC 6455 WebSocket codecs, and protocol negotiation. It opens no socket, reads no
clock, and imports no runtime. The packages add the effects: `transport-std` runs client exchanges
over `Std.Async`, `transport-leanin` runs them over LeanIn's UTF-8 TCP carrier (with verified TLS
and HTTP/2) and over a filesystem-path Unix-domain HTTP/1.1 carrier, and `http-server-leanin`
serves HTTP/1.1 (including a separate Unix-domain streaming-sink sibling), h2c HTTP/2, streaming
responses, and WebSockets on LeanIn.

Because both sides share the same codecs and policy, switching backend changes who owns the
socket, clock, cancellation and TLS session, not what goes on the wire. `scidonia-cloud-lean`
consumes this package for its HTTP client model.

## Quick start

The toolchain is pinned by `lean-toolchain` to Lean 4.35.0. The flake provides that release plus a
C compiler, OpenSSL and libuv:

```bash
nix develop "path:$PWD" -c lake build
```

`lake build` builds the root `Http` library. The adapter and server packages build from their own
directories; `AGENTS.md` lists every package and check command.

## Packages

| Package | Runtime | What it is |
| --- | --- | --- |
| root `http` | none | HTTP values, wire codecs, client exchange engine, H1/H2 server cores, policy, pure client core, `Http.Session` driver and pool, UTC formatting, WebSocket codecs and session core, send queue, signing hooks, protocol negotiation |
| `packages/transport-std` | `Std.Async` | HTTP/1.1 client adapter with verified TLS; standalone `TransportStd.Client` and shared pool |
| `packages/transport-leanin` | LeanIn | HTTP/1.1 and verified TLS HTTP/2 client; fixed-authority filesystem-path Unix-domain HTTP/1.1 carrier; pooled/multiplexed `TransportLeanin.Client`, `Standalone`, `OriginPool`, outbound HTTP/2 dispatcher with duplex and subscription streams, redirect-following route |
| `packages/http-server-leanin` | LeanIn | HTTP/1.1 routes, h2c HTTP/2 routes, streaming-response sinks, additive unified cleartext/TLS H1/h2c streaming-sink routes, WebSocket server component, non-canonical server-side TLS H1/H2/WSS routes, `Std.Http` compatibility routes |
| `packages/http-otel` | `leanin-otel-api` / LeanIn (optional adapter) | Optional `Http.Telemetry` adapter to the LeanIn OpenTelemetry observer API: W3C propagation, validated route templates, typed mapping, client parenting/token/redaction and H1/start-based H2 adapters, observer composition and a `no-telemetry` target |
| `packages/websocket-std` | `Std.Async` via `transport-std` | RFC 6455 WebSocket client |
| `packages/websocket-leanin` | LeanIn via `transport-leanin` | RFC 6455 WebSocket client with mailboxes, batching, views and a background pump |
| `packages/transport-quic` | LeanIn via leanin-quic `QuicDriver` | Explicit opt-in client-side HTTP/3 over the pure `Http.H3` core: standalone `TransportQuic` `Client`/`RequestHandle` adapter; not integrated with `Http.Client` or `Http.Protocol`, no server HTTP/3 |

The root package has no dependencies, and its import closure contains neither `LeanIn` nor
`Std.Async`. The client adapters and the server package pin the shared TLS session `sc_tls` at
`v0.9.0` (`d6496a88f9a08288b9fb418a40144095175deb86`); `transport-leanin`,
`websocket-leanin`, `http-server-leanin`, `packages/transport-quic`, the nested
`http-server-leanin/check/contracts` and `http-otel/check/contracts` packages, `bench`,
`tests/suite` and `tests/proxy` pin LeanIn at `v0.37.0`
(`2e26b6a4ba14334a3b6ccef70828019dda986a52`). `packages/http-otel` is a separate optional adapter
package that pins `leanin-otel-api` `v0.4.0`
(`ab218332e098a0f46114dfd5bcd783a08ae2922d`) and LeanIn `v0.37.0`; its main manifest excludes the
transport, server, TLS and SDK packages.

The client-side HTTP/3 work is separate: the pure `Http.H3` core (RFC 9114 frames and SETTINGS,
RFC 9204 QPACK with dynamic-insert decoding, request/response validation, and the pure connection
engine) stays dependency-free in root `http`, while the standalone `packages/transport-quic`
package exposes `TransportQuic` over leanin-quic's `QuicDriver` pinned at
`1dedd4dd56bb7dcdd9072ad612bf157817d77ae8` (release tag `v0.2.0`, with its inherited `leanin`
`v0.34.1` at `8fd028ee28d00368e40c2fcfad1c31258f4ef099`, `sc_tls` `v0.9.0` at
`d6496a88f9a08288b9fb418a40144095175deb86`, and `sc-crypto-ffi` `v0.2.0` at
`8541e02454cc9202f4bc681607d2ef726efc6662`). The package declares a direct top-level `leanin`
`v0.37.0` requirement (`2e26b6a4ba14334a3b6ccef70828019dda986a52`) because the inherited
`leanin-core` path entry in the upstream driver manifest resolves inside the materialized `leanin`
checkout without editing leanin-quic. Its four
fixture bundles under `packages/transport-quic/tests/fixtures/` provide offline provisioning.

The end-to-end HTTP/3 client benchmark is loopback-only and runs through
`bench/scripts/run-h3-client-bench.sh` against a benchmark-owned loopback peer (not an
independent HTTP/3 peer; no public network). It covers handshake, small request, concurrent
streams, large bodies, paused backpressure, upload flow control, cancel/deadline/reset, and
reuse/idle. Provisional rows (leanin-quic `c0e1c747`) and the honest limits (upstream
`leanin-quic#22` quadratic stream receive, QPACK static-table/literal-only encoder, peer write
pacing/retry, and the sc-http-lean `#254` adapter congestion-refusal retry) are recorded in
`docs/PERFORMANCE.md` under **Recorded workstation development-loop HTTP/3 end-to-end client
benchmark (leanin-quic c0e1c747, provisional)**, and the final rows at leanin-quic `1dedd4dd`
(`v0.2.0`) are recorded under **Recorded workstation development-loop HTTP/3 end-to-end client
benchmark (leanin-quic 1dedd4dd, final)**; measured values are recorded and never asserted.
The shape commands are `bench/contracts/h3-client-shape.sh` and
`bench/contracts/h3-client-bench-shape.sh`.

## The core

The pure part of the library is small to read and has no I/O:

| Module | What it does |
| --- | --- |
| `Http.Value` | `Method`, `Status`, `Version`, `Header`, `Url`, `Query`, `Request`, `Response`, `BodySource`, `BodyReader` |
| `Http.Wire` | Request-head renderer, response-head parser, fixed/chunked/close-delimited/no-body framing, trailers, smuggling and injection refusals; opt-in gzip decode in `Http.Wire.Coding` |
| `Http.Engine` | Pure client exchange state machine: write actions, response head, body chunks, trailers, completion, protocol switch, typed wire/deadline/cancellation failures |
| `Http.Policy` | Retry, redirect (method/body rewrite, cross-origin credential stripping, hop limit), and connection reuse decisions |
| `Http.Client` | Pure client core: canonical `Origin`, destination config, request builder, header merge, defaults/profile view, request-signer hook |
| `Http.Session` | Session driver over an injected transport: trace, retry, redirect, bounded whole-response route, unified stream policy (await-only, duplex, subscription, streaming) |
| `Http.Session.Pool` | Connection pool keyed by owner and origin (or shared), idle bounds, multiplexed stream admission, carrier-stream route |
| `Http.Telemetry` | Observer-agnostic telemetry seam: route templates, payload bytes, failure kinds, outcomes, client/server lifecycle records and inert-by-default `Observer` callbacks |
| `Http.Protocol` | Protocol preference and decision: HTTP/1.1, h2c, HTTP/2 over TLS with ALPN, typed `.http3` refusal |
| `Http.Time` | Pure UTC formatting (RFC 1123, ISO 8601 basic date/date-time) |
| `Http.WebSocket` | RFC 6455 handshake, frames, message reassembly, server-direction codecs, send queue, byte views, shared session core |
| `Http.H3` | Pure HTTP/3 core: RFC 9114 variable-length integers, frames, SETTINGS, error codes and field/message validation; RFC 9204 QPACK static table, static/literal field-section encoder, dynamic-insert decoder, dynamic table and blocked streams; request/response values and the deterministic pure client connection engine |

The session and pool are not pure: `Http.Session` performs effects only through the injected
transport and `Config` hooks (carrier I/O, clock, sleep, jitter, trace), and `Http.Session.Pool`
synchronizes with `Std.Sync.Mutex` while delegating carrier I/O to `Http.Session.Pool.Carrier`.
Neither imports `LeanIn` or `Std.Async`.

## Client usage

Import the core modules you need. The sources are ordinary Lean files, so an importing file must
also be ordinary (no `module` header):

```lean
import Http.Value
import Http.Wire.Head

open Http

def request : Request :=
  { method := .get
    url := { scheme := "https", host := "example.com", path := "/status" } }

def renderedHead : Except Http.Wire.WireError ByteArray :=
  Http.Wire.renderRequestHead request
```

To send a request, pick a client package:

- `TransportStd`: `TransportStd.exchange` / `openExchange` over `Std.Async`, plus
  `TransportStd.Client` (`Client.new`/`run`/`close`) and `TransportStd.Pool`.

- `TransportLeanin`: `TransportLeanin.openStream` / `openExchange` over LeanIn, plus
  `TransportLeanin.Pool` and the direct-import `TransportLeanin.Client` facade
  (`Client`, worker-bound `Standalone`, refcounted `OriginPool`, owner-bound `StreamHandle`).
  HTTP/2 has three routes: the pinned `h2Pool` session route, the outbound dispatcher
  `TransportLeanin.H2.Outbound` (streams, duplex, subscriptions, redirect following), and
  verified TLS HTTP/2 on `Client`/`Standalone`/`OriginPool` under explicit `.http2`; HTTPS
  `.negotiate` on those pooled/multiplexed routes performs one verified TLS ALPN `["h2", "http/1.1"]`
  handshake and adopts the same connection as the H2 connection actor or the bounded H1 TLS pool.
  `TransportLeanin.Unix` is the separate filesystem-path Unix-domain HTTP/1.1 carrier.
  The additive async shared-Executor embedding helpers (`Client.runOn`/`openStreamOn`/`closeAsync`,
  `Standalone.newOn`/`runOn`/`openStreamOn`/`closeOn`, and the owner-binding
  `StreamHandle.streamIdOn?`/`nextOn?`/`awaitOn`/`completeOn`/`cancelOn`/`deadlineOn`) place
  operations on a chosen or handle-owner worker through `Runtime.Spawn.spawnOn` +
  `Task.Async.await` with no blocking bridge and no `Runtime.runOn` on the async path; placement
  refusals map onto typed `Error` classes and handles never migrate.

- `TransportLeanin.Unix`: the separate filesystem-path Unix-domain HTTP/1.1 client carrier.
  `FixedAuthority` has a private constructor and public canonical read-only `host`/`port`;
  `FixedAuthority.of?` validates and canonicalizes a host and port (`1..65535`, default 80), and
  `FixedAuthority.hostHeader` renders the canonical `Host` value (port omitted at 80). `carrier`
  adapts an owner-lane pinned Unix connection; `sessionTransport` exposes only `send` and
  `sendBounded?` over `Http.Session.Transport`, opening one fresh pinned carrier per attempt and
  closing it exactly once; `TransportLeanin.exchangeOverTransport` carries one closing
  whole-response exchange over a supplied byte carrier. The scheme is always `http`; the request
  URL authority (lowercased host and effective port) must match the fixed authority and exactly
  one `Host` header must equal the canonical rendering exactly, otherwise it is refused before
  connect or write as `.unsupportedScheme`/`.invalidUrl`/`.invalidHost` without rewriting the
  request or injecting, replacing, trimming, or canonicalizing `Host`. Same-authority redirects
  follow existing policy with retry and credential stripping preserved, while cross-authority
  redirects fail before any connect or write; the calling OS thread must be the carrier loop's
  exact owner with a registered carrier loop and a non-stopping executor before any connect or
  write. First-slice limits: Linux-only, filesystem path only (no abstract namespace), `send` and
  `sendBounded?` only (`sendSource?`/`openStream?`/`openStreamPolicy?` and pooling absent), no
  `Client`/`Standalone` facade changes, no TLS, HTTP/2, or WebSocket over Unix, and no fabricated
  IP metadata; its Linux-only contract is `transport-leanin-unix-carrier-contract` (rows
  UNIX1–UNIX10).

- HTTP/2 receive-window scaling and credit batching (release `v0.34.0`):
  `ConnectionConfig.h2ReceiveWindow` and `Standalone.Config.h2ReceiveWindow` carry the additive
  `Http.H2.ReceiveWindowSettings := {}` fields `initialStreamWindowSize` (accepted
  `1..2147483647`, default 65535), `connectionReceiveWindow` (accepted `65535..2147483647`,
  default 65535) and `windowUpdateThreshold` (accepted `0..2147483647`, default 0). Invalid
  settings on any H2-capable plan (explicit `.http2`, cleartext h2c `.negotiate`, https adaptive
  `.negotiate`) are refused before any socket as typed `Error.invalidH2ReceiveWindow detail`;
  explicit `.http1` ignores the field, and `h2ReceiveWindow` is part of `PoolKey`. Defaults keep
  the prior wire bytes and behavior: SETTINGS carries only `ENABLE_PUSH: 0`, no stream-0
  `WINDOW_UPDATE` is sent and credit returns immediately per frame/acknowledgement. A non-default
  stream window advertises `SETTINGS_INITIAL_WINDOW_SIZE`, a larger connection window sends one
  stream-0 `WINDOW_UPDATE` after SETTINGS before reading the server SETTINGS, and a non-zero
  threshold batches returned credit until the pending amount reaches the threshold or the
  remaining window is at most the threshold (non-retaining stream credit is still never restored
  before consumption). For tv-fuse, use `.negotiate` per endpoint (Cosmos H2, Blob HTTP/1.1
  fallback), shared Executor workers 1/2/4/8, Blob H1 `maxConnections` 1/2/4/8 (baseline 4
  workers x 4 = 16 connections, `pendingLimit 64`), non-retaining `.streaming` for large
  transfers and `coalesceChunkSize := some 65536` only for H2 piece coalescing; recommended
  profiles to measure (not claimed defaults) are `{ initialStreamWindowSize := 262144, connectionReceiveWindow := 1048576, windowUpdateThreshold := 65536 }` and
  `{ initialStreamWindowSize := 1048576, connectionReceiveWindow := 8388608, windowUpdateThreshold := 262144 }`. Larger windows trade memory for flow-control headroom; see
  the [transport-leanin README](packages/transport-leanin/README.md) for details and limits. The
  loopback mixed HTTP/2 and HTTP/1.1 benchmark harness is
  `bench/scripts/run-client-h2-mixed-bench.sh` (advisory shape contract
  `bench/contracts/h2-client-flow-shape.sh`), and its rows are recorded in
  `docs/PERFORMANCE.md` under **Recorded workstation development-loop mixed HTTP/2 and HTTP/1.1
  client benchmark**.

- Client TLS server-name override: `Http.Client.TlsConfig.serverName : Option String := none` is
  exposed as `TransportLeanin.Config.tlsServerName : Option String := none` and
  `TransportStd.Config.tlsServerName : Option String := none` (with
  `Config.tlsVerificationHost`), and the WebSocket clients pass it through
  `Config.transport.tlsServerName`. When `some name`, TLS SNI and peer-certificate verification
  use that DNS name while the URL authority still names the connection address, the resolver
  input, the canonical origin, redirect/credential policy, and the HTTP/WebSocket `Host` header;
  `none` verifies the URL host as before. The override is never DNS-resolved. A valid name is a
  non-empty ASCII DNS hostname of dot-separated labels of 1 to 63 letters, digits, or hyphens,
  each starting and ending with a letter or digit, at most 253 bytes total, with no leading or
  trailing dot or empty label; IPv4 dotted-decimal matches, while an IPv6 literal, whitespace,
  control or NUL characters, non-ASCII text, `_`, `:`, `/`, an edge hyphen, an empty string, and
  overlong labels or names are invalid. An invalid `https` override is refused before any
  resolver lookup or socket as the typed setup refusal (`Error.tlsFailed .setup`,
  `Error.tls .setup`, the client facade's `.transport (.tlsFailed .setup)`, or WebSocketStd
  phase `.setup` with cause `.transport (.tls .setup)`); a wrong override, or no override against
  a certificate that does not name the URL host, fails as the existing `hostnameMismatch`, an
  untrusted or unreadable CA as `untrustedCa` or `caFile`,
  and mTLS client identity is unaffected. On the pooled/multiplexed client, the override is part
  of `PoolKey` through `TlsConfig`, so different overrides never share a pool entry while the
  resolver stays excluded. The resolver/hosts workaround that mapped a certificate DNS name to
  loopback is superseded; `resolver` resolves only the URL authority, and `sc_tls` is unchanged
  at `v0.9.0`.

- `TransportQuic`: standalone client-side HTTP/3 over leanin-quic's `QuicDriver`, exported by
  `packages/transport-quic` (`Client.start`/`connect`, `openRequest`/`openHttpRequest`,
  `RequestHandle.sendBody`/`finishBody`/`next?`/`cancel`/`setDeadline`, `close`/`drain`/`shutdown`,
  and `observation`). It uses ALPN `h3`, typed configuration/TLS/ALPN/certificate refusals,
  concurrent bidirectional request streams and client control/QPACK unidirectional streams,
  incremental response events and bounded receive/send buffering. It is the only explicit opt-in
  HTTP/3 client: the default `.negotiate` preference never offers, selects, or probes HTTP/3, an
  offer that omits `h3` is refused locally as `Error.alpnRefused`, and there is no silent fallback
  from HTTP/3 to HTTP/2 or upgrade from HTTP/2 to HTTP/3. It is not wired into `Http.Client` or
  `Http.Protocol`: `Http.Protocol.decide .http3` keeps its typed `.http3` refusal, and no
  server-side HTTP/3 route is shipped.

- Client protocol policy. `Http.Protocol.Preference` is the single protocol preference carried
  by `Http.Client.DestinationConfig.protocol`, `TransportStd.Config.protocol`, and
  `TransportLeanin.Config.protocol` (including
  `TransportLeanin.Client.ConnectionConfig.protocol`/`PoolKey.protocol`). Default `.negotiate`
  excludes HTTP/3 and, where HTTP/2 over TLS is carried, offers `["h2", "http/1.1"]` (HTTP/2 with
  HTTP/1.1 fallback in one ALPN handshake); a route or capability set carrying only HTTP/1.1
  offers `["http/1.1"]`, and cleartext keeps the existing h2c prior-knowledge/HTTP/1.1 choice. It
  never offers, selects, or upgrades to HTTP/3 and opens no Alt-Svc discovery or UDP/QUIC probe or
  connection while HTTP/3 is disabled. `Http.Protocol.decide .http3` and its
  `TransportLeanin`/`TransportStd` wrappers keep the typed `.reserved .http3` refusal before any
  socket, pool, or carrier work; explicit `.http2`/`.http1` pin their transport; there is no
  silent fallback from HTTP/3 to HTTP/2 after choosing HTTP/3 and no silent upgrade from HTTP/2
  to HTTP/3. Pure policy helpers expose these classifications:
  `Http.Protocol.Preference.isAutomatic`, `Http.Protocol.Preference.requestsHttp3`,
  `Http.Protocol.automaticAlpn`, and `Http.Client.DestinationConfig.requestsHttp3`; no new stored
  configuration field or capability knob exists. Until unified integration,
  `TransportLeanin.Client`/`Standalone`/`OriginPool` and `TransportStd` are the TCP/TLS HTTP/1.1
  and HTTP/2 routes, `TransportLeanin.Unix` is the separate filesystem-path Unix-domain HTTP/1.1
  carrier, while `TransportQuic` (`packages/transport-quic`) is the standalone
  explicit opt-in client-side HTTP/3 client over UDP/QUIC with ALPN `h3`. It is not wired into
  `Http.Client` or `Http.Protocol` until unified integration, and the decision functions remain
  `TransportStd.Negotiation` and `TransportLeanin.Negotiation`.

- Request signing is configured with `Http.Session.Config.profile` and/or `Config.signer`, with
  `Config.now` supplying the timestamp sample. The session reads no clock itself; each attempt and
  redirect hop re-signs from the unsigned hop base, and replay is gated on `allowRetry`.

- For streaming, construct an `Http.Session.Session` over a transport exposing
  `openStreamPolicy?` (for example `TransportLeanin.H2.Outbound.sessionTransport` or
  `Http.Session.Pool.toTransport`) and call `openStreamWith`, `openDuplex` or `openSubscription`.
  `.streaming` delivers `StreamEvent.head` before body pieces, non-empty `.data` in order,
  optional non-empty `.trailers`, then `.end`; `StreamOptions.retainBody := false` selects
  non-retaining `.streaming` on HTTP/1.1 and HTTP/2 without body accumulation in the client core.
  `TransportLeanin.Client` HTTP/2 default retaining `.streaming` enforces `maxBodyBytes`
  incrementally per DATA application payload at arrival (padding excluded, exact bound allowed)
  with sticky `.refusal (.bodyTooLarge limit)` on `next?`/`await` and one stream-scoped
  `RST_STREAM` CANCEL while the connection and siblings remain usable; non-retaining `.streaming`
  retains its existing drain behavior. HTTP/2 non-retaining stream credit is withheld until
  consumption and bounded by the stream receive window (65,535 octets by default, or the
  configured `h2ReceiveWindow` stream window).
  `TransportLeanin.Client` HTTP/2 `.streaming` additionally accepts
  `StreamOptions.coalesceChunkSize := some n` (`n > 0`) to merge already-queued consecutive
  same-stream `.data` pieces up to `n` payload octets at pop time; `none` and `some 0` keep
  per-piece delivery, and HTTP/1.1 and non-`.streaming` kinds ignore it.

WebSocket clients live in `websocket-std` and `websocket-leanin`; both accept `ws://` and `wss://`,
share the pure `Http.WebSocket.Session` state machine, and enforce message/fragment bounds. The
LeanIn client adds mailboxes, batch sends, retained-offset views, a background pump and keepalive.

## Server

`http-server-leanin` serves HTTP/1.1 and h2c HTTP/2 over LeanIn, including a separate Unix-domain HTTP/1.1 streaming-sink sibling entry over a filesystem socket path. It also provides non-canonical server-side TLS H1, H2 (ALPN `h2`), and WebSocket-upgrade (WSS) routes over `sc_tls` v0.9.0 (`ServerTlsConfig`, `ServerTlsContext`, `ServerTlsFailure`, `serveTls...`), leaving cleartext routes and external TLS termination unchanged. The package exposes fourteen canonical serving routes plus six streaming-response-sink sibling entry points and three trailer-aware H2 sibling entry points (23 named serving entry points), plus two additive unified H1/h2c streaming-sink routes (25 named serving entry points in total):

**HTTP/1.1**

- `serveH1CarrierGroupPinnedStreaming` and `serveH1CarrierGroupPinnedStreamingUpgrade` — carrier
  group, pinned placement, streaming handler, with handover for upgrades (WebSocket, SSE)
- `serveH1CarrierGroupQueuedBuffered` — carrier group, queued placement with `Conn.rehome`,
  buffered handler
- `serveH1CarrierGroupPinnedBuffered` — carrier group, pinned placement, buffered handler
- `serveH1SinglePinnedBuffered` — caller-owned loop, single worker, buffered handler
- `serveH1SingleQueuedBuffered` — caller-owned loop plus a pool of queued buffered workers
- `serveH1SinglePinnedStreaming` — caller-owned loop, single pinned streaming worker
- `serveH1CarrierGroupPinnedDispatch` and `serveH1CarrierGroupPinnedDispatchWithReport` — dispatch
  seam choosing inline owner-lane execution or a bounded mailbox, with teardown report
- `serveH1CarrierGroupPinnedStreamingSink` and `serveH1SinglePinnedStreamingSink` — streaming
  response sinks (`ResponseSink`, `PinnedResponsePlan`) with an additive trailing
  `autoContinue : Bool := true` option: default sends exactly
  `HttpServerLeanin.H1.continueBytes` for a valid bodyful `Expect: 100-continue` before dispatch,
  while `false` answers that request with the final `417` refusal (`Content-Length: 0`, one
  `Connection: close`, empty reason phrase) without reading the body or dispatching the handler;
  bodyless, unknown `Expect` and no `Expect` are unchanged, admission `400`/`501`/`431`/`413`
  refusals precede the continue decision with no `100`, and HTTP/2 routes never write an interim

**HTTP/2 (h2c)**

- `serveH2CarrierGroupPinnedStreaming` — carrier group, pinned placement, mailbox or inline dispatch
- `serveH2CarrierGroupPinnedStreamingInline` — inline serving shape, serialized per connection
- `serveH2SinglePinnedStreaming` — caller-owned loop, single pinned worker
- `serveH1CarrierGroupPinnedStreamingSink`, `serveH1SinglePinnedStreamingSink`,
  `serveH2CarrierGroupPinnedStreamingSink`, `serveH2CarrierGroupPinnedStreamingInlineSink`,
  `serveH2SinglePinnedStreamingSink` and the separate Unix-domain H1 sibling
  `serveH1SinglePinnedStreamingSinkUnix` are the six streaming-response-sink sibling entry points;
  they reuse the five corresponding route-matrix cells and add no canonical route-table rows,
  benchmark arms, or changes to the `20/26/17` arm counts.
- `serveH1SinglePinnedStreamingSinkUnix` is the separate Unix-domain H1 streaming-response-sink
  sibling entry: it takes `path : ByteArray`, binds a filesystem Unix-domain socket on the
  caller-owned carrier loop through `LeanIn.Net.Unix.servePinnedListener` (one acceptor, no second
  accept loop), announces the exact bound `ByteArray` path and `ListenerRoute` (the path is
  unlinked/rebindable on cleanup), serves with the shared H1 parser, limits, keep-alive,
  `autoContinue`, streaming sink, lifecycle, cancellation and width-4 blocking pool of
  `serveH1SinglePinnedStreamingSink`, and matches its `count?`/stop drain and pre-start
  `.nonOwner`/`.unregisteredThread`/`.stoppedLane` refusals (binding nothing). At each accepted
  connection's body entry on the owner lane, before any head read, context factory or
  `onAccepted?`, it reads peer credentials once (`credentialReader?` when supplied, otherwise the
  real kernel snapshot) and builds `HttpServerLeanin.Admission.ConnectionFacts` with the exact
  bound `path` and `peerCredentials`; typed credential errors map through
  `HttpServerLeanin.Admission.peerCredentialsError`. An optional `connectionContext?` derives an
  immutable per-connection context from the static `handlerContext` (`none` keeps it unchanged),
  and the required `onConnectionFailure` receives the exact credential or factory error once. A
  typed credential error or a factory throw fails closed: zero response bytes, no head or request
  parse, no factory/`onAccepted?`/handler/`onBodyFailure`/request-limit lifecycle, and siblings
  keep serving; a throw from `onConnectionFailure` fails the connection body and surfaces as the
  route's `.error (.failed callbackError)` after drain. The route serves HTTP/1.1 over a filesystem
  path only: no abstract namespace, no TLS, HTTP/2 or WebSocket over Unix, no IP address or port is
  queried or fabricated, and `ServerTelemetry` carries no address/port fields. It is pinned by the
  Linux-only `http-server-leanin-unix-streaming-sink-contract` (324 assertions across rows R1–R11,
  no measured values asserted).

- Trailer-aware siblings `serveH2CarrierGroupPinnedStreamingTrailers`,
  `serveH2CarrierGroupPinnedStreamingInlineTrailers` and
  `serveH2SinglePinnedStreamingTrailers` take an `H2TrailerStreamingHandler` over `H2Response`
  (`head` plus `trailers`). Trailing fields are framed by `encodeResponseTrailers`.
- Unified H1/h2c streaming-sink routes `serveUnifiedCarrierGroupPinnedStreamingSink` (cleartext)
  and `serveTlsUnifiedCarrierGroupPinnedStreamingSink` (TLS) are additive non-canonical entry points
  (no canonical route-table rows, benchmark arms or `20/26/17` changes, no HTTP/3, and no legacy
  `Upgrade: h2c`). Each serves H1 `PinnedResponsePlanHandler` and H2 `H2ResponsePlanHandler`
  streaming-sink plans on one listener: the cleartext route sniffs a buffered prefix byte-by-byte
  against the exact 24-octet HTTP/2 client preface to choose h2c prior knowledge or H1 with the
  buffered bytes as pending head, closes cleanly on empty EOF, answers unknown/garbage prefixes
  with the H1 `400` refusal, and contains partial/truncated/read timeout/error prefixes
  connection-locally through `onBodyFailure`; the TLS route performs `serveTlsCarrierGroupPinned`'s
  pre-bind checks (released or incompatible/empty ALPN returns `.refused .setup none` with zero
  bind), selects `h2` or `http/1.1` (or absent ALPN under `.allowNone`) by handshake ALPN, reports
  any other selection as `.unsupportedAlpn` through `onTlsFailure`, contains handshake/ALPN/read/
  write/transport failures connection-locally, and sends TLS shutdown/drains `close_notify` on
  normal close; telemetry flows through both branches (H1 `ServerTelemetry`, H2
  `H2Options`/`H2InlineOptions.serverTelemetry` and legacy options).

Trailers and flow control are shared by both dispatch selections. Every non-head-only
trailer-free response uses uniform framing: each non-empty source piece is emitted immediately as
non-final DATA, then one empty final DATA with `END_STREAM`. `Http.H2.Server.maxResponsePendingBytes`
(65536) bounds buffered unsent response body per stream; `responsePendingBytes` and `responseCredit`
expose pending octets and remaining credit, every response pump is credit-bounded, and a reset,
GOAWAY or connection failure discards pending trailers. An `.inline` H2 connection reads and writes
on the owner lane with no fixed reader child or event channel; a `.mailbox` connection spawns one
compiled reader child on the owner lane feeding the event channel. Non-attested response sources run
on the H2 blocking pool at width `serveH2SharedPoolWidth` (16). Attested eager fixed responses of at
most 4096 octets take a fast path with no reader open or pool hop; non-attested inline sources can
opt into the bounded prefetch fast path with `inlineResponsePrefetch`.

Request limits (`RequestLimits`), refusals (`431`, `400`, `413`, `501`), keep-alive policy, and
per-connection failure containment are shared with `serveH1SinglePinnedBuffered`: a connection
failure is contained, reported once to the required `onBodyFailure`, and the route keeps serving.
On the two IP H1 streaming-response-sink sibling routes, per-connection failures are contained with the
route keeping `.ok ()`: a malformed request head is answered with a fixed bounded `400` response
(no reflected bytes, no body, `Connection: close`) and closes only that connection; truncated,
timed-out or closed head reads and pre-head handler/plan failures write zero response bytes; and
post-head streaming producer failures leave the committed head and already-written pieces without
a terminal chunk while siblings continue. The single sink route reports each contained error once
to its required `onBodyFailure` (an answered malformed-head `400` is a request refusal and is not
reported); the group sink route takes an additive trailing optional
`onBodyFailure : IO.Error → IO Unit := fun _ => pure ()` invoked once on the owner lane for each
contained per-connection failure (the default no-op is documented silent containment; an answered
malformed-head `400` invokes neither callback; a callback throw remains group-fatal). Listener,
bind, startup, accept and executor-stop failures remain group-fatal. The H2 streaming-sink routes
were assessed against the same matrix and need no source change: pre-head handler/plan failures
are stream-local `RST_STREAM`, post-head response-source failures are connection-level
`GOAWAY`/`failAll` reported through `onFailure`, malformed/read/EOF/stop failures are handled
inside the connection runtime, and listener/accept/executor failures remain group-fatal.
A `ServerContext` built with `Runtime.withCarrierLoop` carries a client pool tied to exactly that
loop; the pinned routes take the caller's own handler context. The package also provides the
reusable WebSocket server component `HttpServerLeanin.WebSocket` and `Std.Http`-shaped
`StdHandler` and `Compat` routes.

See the [http-server-leanin README](packages/http-server-leanin/README.md) for the canonical route
matrix, axes, count conventions, handler and contract types, and the
[Route-matrix glossary](packages/http-server-leanin/README.md#route-matrix-glossary).

The streaming response sink and its test-only consumer fixture are pinned by
`http-server-leanin-proxy-streaming-sink-contract`, which records 1316 assertions across PS1–PS10
for head flush, no lookahead, pieces, trailers, cancel, finite parity, N=20 concurrency and
bounded backpressure, credit and reset.

The H1 sink per-connection containment, bounded malformed-head `400`, post-head producer abort and
group optional failure callback are pinned by
`http-server-leanin-h1-sink-head-containment-contract` (80 assertions across HC1–HC4),
`http-server-leanin-h1-sink-producer-containment-contract` (76 assertions across PC1–PC4) and
`http-server-leanin-h1-sink-failure-notification-contract` (115 assertions across NF1–NF7); the
revised `http-server-leanin-proxy-streaming-sink-contract` keeps 1316 assertions across PS1–PS10
with its group-route pre-head refusal rows now asserting contained per-connection refusal and
route `.ok ()`.

The H1 streaming-sink `Expect: 100-continue` policy on
`serveH1CarrierGroupPinnedStreamingSink` and `serveH1SinglePinnedStreamingSink` is pinned by
`http-server-leanin-h1-sink-expect-continue-contract` (397 assertions across EC1–EC10): default
`autoContinue := true` sends the exact `HttpServerLeanin.H1.continueBytes` interim before the
handler or body reader waits, `autoContinue := false` answers a bodyful `Expect: 100-continue`
request with the final `417` refusal (`Content-Length: 0`, one `Connection: close`, empty reason
phrase, no body read or handler dispatch and no `onBodyFailure` report), admission refusals
(`400`/`501`/`431`/`413`) precede the continue decision and an over-limit fixed body keeps its
existing `413`, bodyless/unknown/no-`Expect` requests are unchanged, no interim is written after a
final response head, and HTTP/2 routes emit no interim. The Unix-domain H1 sibling shares this
`autoContinue` default (`true`) and `417` policy through the shared driver.

The H1P owner-lane adoption on LeanIn `v0.30.0` satisfies the approved revision-11 acceptance
criterion: the owner-lane eager/ready fast path is lock-free (no per-request route/runtime mutex,
condvar, global registry, stop-table lock or wake-all) for attested eager/fixed response sources,
already-buffered or parse-pending bodyless requests, and ready owner-lane send/receive, with
bounded targeted handoff only for gated or off-owner sources. The connection loop runs directly in
`Pinned` on the owner lane (not a compiled `recvWith?`/`sendAsync` machine) for the pinned buffered
group, and an exact attested eager fixed response is sent in one coalesced
`PinnedConn.sendAllOnDeliverRoute` batch. Dispatch inline uses fused owner-lane bookkeeping, while
the dispatch mailbox selection remains the merged base implementation deferred on
`#298`/`#302`/`#316`, not claimed lock-free or faster. Sequential empty-buffer keep-alive fallback
remains documented residual `#319`. The focused contract records 412 assertions
(`412 PASS / 0 FAIL`) with base `c8f963d` red on its own `pinnedTaken` assertions. Evidence,
adverse rows and paired ratios are in `docs/PERFORMANCE.md` under
**Recorded H1P owner-lane adoption (LeanIn v0.30.0)**.

## Telemetry

The observer-agnostic seam is `Http.Telemetry` in the core package: `Http.Telemetry.Observer`
carries defaulted, inert `prepareHop`/`prepareAttempt`, `onClientStart`/`onPayload`/`onAttempt`/
`onRetry`/`onRedirect`/`onClientComplete` and `onServerComplete` callbacks over lifecycle values
whose only route identifier is an application-supplied `RouteTemplate`. `Http.Session.Config.telemetry`
defaults to the inert observer, and the LeanIn client and server packages expose the same seam
through `TransportLeanin.Client.Config.telemetry`, `TransportLeanin.Client.Standalone.Config.telemetry`,
`HttpServerLeanin.ServerTelemetry` (trailing `telemetry?` on H1 routes including the Unix-domain
H1 sink sibling, `DispatchOptions.telemetry?` and `StdHandler`/`Compat` `Config.telemetry?`), and `H2Options`/`H2InlineOptions`
`telemetry`/`routeTemplate`/`streamLocal` plus the additive `serverTelemetry : Option H2ServerTelemetry := none`
seam (`H2ServerStart`, `H2ServerComplete`, `H2ServerTelemetry`). `serverTelemetry = some config`
is authoritative over legacy `telemetry`/`streamLocal` (no double callbacks or locals), while
`none` preserves the legacy completion-only behavior. `Http.Session.CallOptions` and
`TransportLeanin.Client.CallOptions` carry per-call `parent` and `destinationRole`; each client
entry resolves the parent with precedence explicit `CallOptions.parent`, then the ambient
`LeanIn.Task.Local` captured inside the request's `Task.Async` entry, then `none`, allocates one
stable nonzero lifecycle `requestId` through `Http.Session.nextRequestId`, and carries the role on
every record for bounded redaction by the optional adapter. The unified cleartext/TLS streaming-sink
routes pass H1 `ServerTelemetry` and H2 `H2Options`/`H2InlineOptions.serverTelemetry` (with legacy
options) through unchanged on both protocol branches. `ServerTelemetry` carries no address/port
fields; the Unix-domain H1 streaming-sink sibling reports no synthetic address or port, and a
caller using `HttpOtel.ServerOptions` omits address/port for Unix connections. With inert defaults
no callback runs, no clock is read and existing wire behavior is unchanged.

The optional `packages/http-otel` adapter maps this seam to `leanin-otel-api` v0.4.0 with W3C
`traceparent`/`tracestate` propagation, validated route templates, bounded observer attributes, a
token-keyed client adapter with ambient/explicit parent mapping and destination-role redaction
(token-0 legacy fallback), an H1 server adapter, the start-based HTTP/2 `ServerH2StartAdapter`
through `H2ServerTelemetry` plus the preserved legacy completion-only `ServerH2Adapter`, observer
composition and a `no-telemetry` target whose compiler closure contains no `Otel` module or
constant. See
[docs/TELEMETRY.md](docs/TELEMETRY.md) for the core seam, client/server options, lifecycle,
byte/duration/parse-refusal/local-installation semantics, adapter usage and limits, and
[packages/http-otel/README.md](packages/http-otel/README.md) for the package surface.

The core telemetry seam check runs from the repository root after building the library:

```bash
nix develop "path:$PWD" -c lake build
nix develop "path:$PWD" -c lake env lean --run tests/telemetry/Check.lean
```

## Benchmarks: Node vs this library

Current reference-instance numbers, measured on the same leased 8 vCPU host with the matched-worker
construction: bodyless `GET /` over loopback `127.0.0.1`, `h2load -n 10000 -c 4`, three rounds,
one fresh server process per arm per round, worker counts matched between Node cluster workers and
Lean carriers, and four h2load client connections per arm. Toolchain: Lean 4.35.0, LeanIn `v0.34.0`,
Node `v24.21.0`, hyper `1.13.1`, tokio `1.54.2`, h2load `nghttp2/1.70.0`, NixOS Linux `6.18.64`,
CPU `INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.30GHz`. Values are medians across three rounds and are
recorded, never asserted. Matched-thread rows are the only accepted Node comparison.

### Server throughput

![Server: Node vs sc-http-lean throughput by worker count](docs/node-vs-lean-server.svg)

| Protocol | Workers | Node cluster req/s (min-max) | Lean req/s (min-max) | Lean / Node | Lean route |
| --- | ---: | ---: | ---: | ---: | --- |
| HTTP/1.1 | 1 | 54,382 (51,333-54,850) | 71,217 (70,325-71,433) | 1.31x | `h1-carrier-group-queued-buffered-w1` |
| HTTP/1.1 | 2 | 83,227 (80,351-83,826) | 90,470 (89,414-115,112) | 1.09x | `h1-carrier-group-queued-buffered-w2` |
| HTTP/1.1 | 4 | 77,882 (76,629-79,642) | 90,458 (89,577-134,833) | 1.16x | `h1-carrier-group-queued-buffered-w4` |
| HTTP/1.1 | 8 | 77,346 (77,019-77,760) | 118,152 (114,339-131,344) | 1.53x | `h1-carrier-group-queued-buffered-w8` |
| HTTP/2 | 1 | 54,372 (52,794-56,801) | 56,948 (56,480-56,949) | 1.05x | `h2-carrier-group-pinned-streaming-inline-w1` |
| HTTP/2 | 2 | 80,971 (80,356-82,114) | 74,988 (67,068-75,177) | 0.93x | `h2-carrier-group-pinned-streaming-inline-w2` |
| HTTP/2 | 4 | 85,375 (85,059-85,631) | 99,879 (97,253-111,385) | 1.17x | `h2-carrier-group-pinned-streaming-inline-w4` |
| HTTP/2 | 8 | 84,883 (83,182-86,907) | 113,076 (105,179-159,129) | 1.33x | `h2-carrier-group-pinned-streaming-inline-w8` |

Latency medians for the same rows: HTTP/1.1 Node p50 30-43us / p99 188-254us, Lean p50 27-55us /
p99 46-66us; HTTP/2 Node p50 251-430us / p99 1.85-2.12ms, Lean p50 176-554us / p99 437-615us.
The default-profile supplement additionally records `h1-single-pinned-buffered` at 91,848 req/s
(one worker) and `h1-carrier-group-pinned-streaming` at 62,529 req/s (one worker); those are
single-instance diagnostic rows, not matched-worker comparisons. Full 26-arm and 20-arm tables are
in `docs/PERFORMANCE.md` under **Recorded v0.27.0 matched-thread reference instance (LeanIn
v0.34.0)** and **Recorded v0.27.0 default-profile and streaming-scaling supplement (LeanIn
v0.34.0)**.

### Client throughput

Matched client scaling over one shared loopback server peer: bodyless, concurrency 8, connections
equal workers, HTTP/1.1 at `m=1`, HTTP/2 at `m=8`, three rounds, 2 s warmup, 5 s measure.
`TransportLeanin.Client` per-worker arms (`lean-client-nN`) against single-process Node and Node
cluster workers.

![Client: Node vs sc-http-lean throughput by worker count](docs/node-vs-lean-client.svg)

| Protocol | Workers | Node req/s (min-max) | Lean `TransportLeanin.Client` req/s (min-max) | Lean / Node |
| --- | ---: | ---: | ---: | ---: |
| HTTP/1.1 | 1 | 23,980 (23,477-24,138) | 13,795 (13,290-13,957) | 0.58x |
| HTTP/1.1 | 2 | 47,115 (46,908-48,185) | 20,755 (20,628-20,831) | 0.44x |
| HTTP/1.1 | 4 | 75,742 (74,271-81,478) | 30,085 (29,613-30,235) | 0.40x |
| HTTP/1.1 | 8 | 80,824 (79,754-84,896) | 44,393 (44,108-44,729) | 0.55x |
| HTTP/2 | 1 | 57,892 (57,521-57,922) | 23,396 (23,302-23,725) | 0.40x |
| HTTP/2 | 2 | 85,586 (83,787-90,303) | 34,579 (32,112-34,880) | 0.40x |
| HTTP/2 | 4 | 104,490 (101,921-108,427) | 39,795 (39,591-40,034) | 0.38x |
| HTTP/2 | 8 | 76,529 (76,405-78,609) | 36,274 (36,258-36,288) | 0.47x |

The 28-row table also contains hyper, `Standalone`/`OriginPool` and ceiling-reference rows in
`docs/PERFORMANCE.md` under **Recorded workstation development-loop matched-client reference
matrix (2026-12-22)**. The `loadgen-anchor-h1` and `loadgen-anchor-h2` rows are ceiling references,
not serving comparisons; unmatched construction rows are diagnostic-only.

### Benchmark harness and history

`bench/scripts/run-serving-matrix.sh` has `--profile default` (the historical twenty-arm matrix)
and a `--profile matched` (26 matched-worker arms pairing Node cluster workers, hyper
single/explicit-multi runtimes, and Lean carrier-group workers at 1/2/4/8 for HTTP/1.1 and HTTP/2
under one fixed h2load construction). Anchor servers expose their worker/runtime controls (Node
`--execution cluster --workers N`, hyper `--runtime single|multi --tokio-workers N`) and
emit `serve-server` metadata that the driver validates. Construction, the matched-worker
definition, the recorded 26-arm table, and the diagnostic-only unmatched-thread rule are in
`docs/PERFORMANCE.md` under **Recorded workstation development-loop matched-worker serving matrix
(2026-12-21)**; raw outputs stay outside the tracked repository and measured values are never
asserted.

The focused scaling driver `bench/scripts/run-shared-scaling.sh` runs seventeen fixed arms
(`h1-carrier-group-queued-buffered-n`, `h1-carrier-group-pinned-buffered-n`,
`h1-single-queued-buffered-n`, `h1-single-pinned-streaming-1`,
`h2-carrier-group-pinned-streaming-inline-n`) in alternating rounds with raw per-arm files. The
recorded reference-instance baseline rows cover only the historical eight-arm run. The final
v0.26.0 workstation development-loop verification recorded partial round-1 rows for all four
`h1-carrier-group-queued-buffered-n`, all four `h1-carrier-group-pinned-buffered-n`, and
`h1-single-queued-buffered-1` arms; it is incomplete under issue #217, so no complete 17-arm
medians are claimed. Canonical reference-instance rows remain pending. Its shape contract is
`bench/contracts/shared-scaling-shape.sh`; rows and harness construction are in
`docs/PERFORMANCE.md`, with `shared-scaling incomplete under issue #217, H1 old-shape and callgrind rows, H2 callgrind and stage attribution, paired client fast-path and client scaling rows` under
**Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)** and
`under **Recorded v0.26.0 final verification (LeanIn v0.26.1)**` in
`bench/scripts/H1-VERIFICATION.md`.

The focused client performance harness `bench/scripts/run-client-perf.sh` is the focused client
measurement driver used for the pre-optimization baseline and the paired fast-path campaign. It
covers 13 arms (`TransportLeanin.Client` per-worker n=1/2/4/8, `Standalone`, `OriginPool`,
`TransportStd.Client` standalone, Node `node:http`/`node:http2`, hyper single/multi) over 8
workloads, with a 40-key `cperf-meta` block, per-job 40-key `cperf` rows (28 legacy core keys plus
the 12 standardized tail keys after `peer_port`, with the optional LeanIn H2 backpressure suffix
last for 42 keys), 41-key `cperf-headroom` rows, raw 30/32-key LeanIn and 21-key legacy
`std-standalone`/Node/hyper rows, standardized timing fields (`client_cpu_s` equal to
`window_cpu_s` measured-window process CPU, `pre_window_cpu_s` process start through warmup,
`total_cpu_s` at measure end, `total_wall_s` driver entry to row), `cpu_construction` values,
`server_cpu_s` peer process-tree with `server_cpu_construction=peer-proc-tree-invocation`, opt-in
`ANCHOR_METRICS_DIR` sidecars with the default 21-key anchor stdout row unchanged, bounded
514-bucket histogram sampling, and separate warmup and measure phases with strict `completed>0`
(the earlier `completed=0` observation under issue #225 is fixed by the separate phases). The
bounded canonical reference-instance baseline selection remains pending on the leased reference
instance and is not recorded by this verification. The final v0.26.0 workstation development-loop
paired client fast-path rows are recorded under **Final v0.26.0 workstation development-loop
verification (LeanIn v0.26.1)**; canonical reference-instance rows remain pending. Its shape
contract is `bench/contracts/client-perf-shape.sh`.

The matched-client reference matrix is the `--matrix matched` profile of the client scaling
harness `bench/scripts/run-client-scaling.sh`: 22 matched-reference arms plus two ceiling-reference
loadgen rows over one shared `anchor-hyper` server construction, workload bodyless, concurrency 8,
connections equal workers, `m=1` for HTTP/1.1 and `m=8` for HTTP/2, one round, 0.3 s warmup, 1.0 s
measure, no pinning. Rows carry fixed-order 56-key `cscale-meta` (with `cpu_quota_source`,
`matrix_profile`, and `matched_construction` before `caveat`), 57-key `cscale` rows (11 standardized
tail keys after `source_row`, optional LeanIn H2 delegated backpressure suffix last after
`diagnostic_reason`), and 24-key `cscale-child` rows. The recorded 28-row table, host metadata,
standardized metric definitions, 514-bucket histogram and profile parity, issue #225 status, and
limits/cadence are in `docs/PERFORMANCE.md` under **Recorded workstation development-loop
matched-client reference matrix (2026-12-22)**; its shape contract is
`bench/contracts/client-scaling-shape.sh`.

The paired client fast-path harness `bench/scripts/run-client-fastpath-ab.sh` provides `canonical`,
`timing`, and `profile` modes, extracts a nominated base revision with `git archive`, builds base
and optimized trees sequentially, and runs `run-client-perf.sh` and `run-client-investigation.sh`
in alternating order. It accepts both legacy 28/30-key `cperf` rows and standardized 40/42-key
rows (including mixed legacy-base/standardized-optimized runs) and both legacy 44-key and
standardized 50-key `cinv-timing` rows. Its shape contract
`bench/contracts/client-fastpath-shape.sh` covers real new-schema rows. Rows and limits are in
`docs/PERFORMANCE.md` under **Client fast-path implementation and paired measurements (LeanIn
v0.26.1)**.

## Scope and limitations

- `Http.Client` is a pure client core and carries no connection or lifecycle handle; connection
  state stays with the adapters.
- HTTP/3 is a client-side first cut. The pure `Http.H3` core and the standalone
  `packages/transport-quic` adapter (`TransportQuic`) are not wired into the HTTP protocol
  decision or connection facade: there is no `Http.Client` integration and no `Http.Protocol`
  integration, and `Http.Protocol.decide .http3` keeps its typed `.http3` refusal. No
  server-side HTTP/3 route is shipped. `TransportQuic` is the only explicit opt-in HTTP/3 client
  route, selected only by a caller configuring the standalone adapter over UDP/QUIC with ALPN `h3`;
  the default `.negotiate` preference never offers, selects, or probes HTTP/3, opens no Alt-Svc
  discovery, and opens no UDP/QUIC probe or connection while HTTP/3 is disabled. There is no
  silent fallback from HTTP/3 to HTTP/2 after choosing HTTP/3 and no silent upgrade from HTTP/2
  to HTTP/3. Until unified integration, `TransportLeanin.Client`/`Standalone`/`OriginPool` and
  `TransportStd` are the TCP/TLS HTTP/1.1 and HTTP/2 routes, `TransportLeanin.Unix` is the separate
  filesystem-path Unix-domain HTTP/1.1 carrier, and `TransportQuic` is the separate
  UDP/QUIC HTTP/3 client. There is no independent HTTP/3 peer in the dev shell for
  interop; the QPACK encoder is static-table/literal-only and emits no dynamic inserts (the
  decoder handles dynamic inserts and blocked streams). The loopback end-to-end benchmark rows
  and their non-apples-to-apples H1/H2 comparison are workstation development-loop diagnostics,
  not reference-instance figures; measured values are recorded and never asserted.
  `Request.ofHttp` refuses
  `Http.Request.bodySource` as `Error.unsupportedRequest`; whole bodies and explicit
  `RequestHandle.sendBody` are supported. 0-RTT, session resumption, server push, extended
  CONNECT, WebTransport/DATAGRAM, connection migration, h3-29 and Retry generation are out of
  scope. An ALPN mismatch hangs upstream under `QuicDriver`'s DRV8 handshake behavior; the
  adapter refuses an offer that omits `h3` locally as `Error.alpnRefused` and does not drive a
  mismatched peer to a hang.
- The client adapters speak HTTP/1.1 over their exchange routes. `transport-leanin` opens HTTP/2
  streams over one pinned connection (`h2Pool`, `H2.Outbound`) and verified TLS HTTP/2 on
  `TransportLeanin.Client`/`Standalone`/`OriginPool` under explicit `.http2` with ALPN `h2`, typed
  ALPN and certificate refusals, and no silent HTTP/1.1 fallback. HTTPS `.negotiate` on those
  pooled/multiplexed routes performs one verified TLS handshake offering ALPN `["h2", "http/1.1"]`
  and adopts the same connection as the H2 connection actor or the bounded H1 TLS pool, caching the
  choice per `(worker, origin, PoolKey)` with no post-selection fallback. One-shot exchange routes
  stay HTTP/1.1 TLS only, `H2.Carrier`/`H2.Pool`/`H2.Outbound` stay cleartext, `TransportStd` is
  HTTP/1.1 with the same `tlsServerName` override, HTTP/2 supports non-retaining `.streaming`
  with `StreamOptions.retainBody := false`, additive `StreamOptions.coalesceChunkSize`
  DATA-piece coalescing and opt-in `h2ReceiveWindow` receive-window scaling and credit batching
  (default 65535/65535/0 preserving prior behavior), and `postHandshakeAuth` is unmapped in
  `TransportLeanin.Config`. Client
  TLS verification is mandatory: the optional server-name override uses a DNS-name identity for
  SNI and certificate verification while the URL authority remains the connect address, resolver
  input, and `Host` header; `none` preserves URL-host verification; the override is never
  resolved; an IPv6-literal override is refused; and the resolver workaround is superseded. The
  default `.negotiate` preference never offers `h3`: on these TCP/TLS routes where HTTP/2 over
  TLS is carried it offers `["h2", "http/1.1"]` (HTTP/2 with HTTP/1.1 fallback in one ALPN
  handshake), while a route offering only HTTP/1.1 offers `["http/1.1"]`; explicit `.http3`
  keeps the typed `.reserved .http3` refusal before any socket, pool, or carrier work; no route
  silently upgrades HTTP/2 to HTTP/3 or falls back from HTTP/3 to HTTP/2; and no hidden Alt-Svc
  discovery or UDP/QUIC probe or connection exists while HTTP/3 is disabled. `TransportQuic`
  (`packages/transport-quic`) remains the standalone explicit opt-in HTTP/3 client over UDP/QUIC
  until unified integration. The separate `TransportLeanin.Unix` carrier is the filesystem-path
  Unix-domain HTTP/1.1 route: `FixedAuthority` fixes the canonical authority, the scheme is always
  `http`, the request URL authority must match and exactly one `Host` header must equal
  `FixedAuthority.hostHeader` exactly (absent, duplicate, or mismatched `Host` is refused
  `.invalidHost` before connect or write; the request stays untouched and `Host` is never injected,
  replaced, trimmed, or canonicalized), same-authority redirects follow policy with retry and
  credential stripping preserved, cross-authority redirects fail before connect or write, the
  calling thread must be the carrier loop's owner thread, and each attempt opens one fresh pinned
  carrier closed exactly once. Its first slice provides `send` and `sendBounded?` only: no
  `sendSource?`/`openStream?`/`openStreamPolicy?`, no pooling, no `Client`/`Standalone` facade
  change, no TLS, HTTP/2 or WebSocket over Unix, filesystem path only (no abstract namespace), and
  no fabricated IP metadata; its Linux-only contract is `transport-leanin-unix-carrier-contract`
  (rows UNIX1–UNIX10).
- `Http.Session` stream policy applies retry, redirect, trace and body bounds to await-only,
  duplex, subscription and streaming streams. `.streaming` delivers the head before body DATA,
  incremental non-empty pieces, optional trailers and `.end`. HTTP/1.1 writes the request head and
  body before reading the response head (write-first limit); interleaved duplex request-body
  streaming is HTTP/2-only, and HTTP/1.1 refuses `.duplex`/`.subscription` typed, as does
  `TransportLeanin.Client` for HTTP/2.
- The server routes speak HTTP/1.1 and h2c HTTP/2, with optional non-canonical server-side TLS
  H1/H2/WSS routes over `sc_tls` v0.9.0 (TLS 1.3-only first cut; typed ALPN, client-certificate and
  handshake failures contained per connection; cleartext routes and external TLS termination remain
  supported). The separate `serveH1SinglePinnedStreamingSinkUnix` route serves HTTP/1.1 over a
  filesystem Unix-domain socket path only (no abstract namespace, no TLS, HTTP/2 or WebSocket over
  Unix), shares the parser, limits, lifecycle and blocking pool without a second accept loop, and
  reports no fabricated IP address/port or telemetry address/port. Its streaming-sink
  `serveH2CarrierGroupPinnedStreamingSink` route accepts an opt-in trailing
  `(ownerLaneHandler : Bool := false)` parameter for owner-lane bodyful `.mailbox` handlers, and
  `H2BodyReader.toBodySource` exposes a fresh single-use off-owner pullable `Http.BodySource` over
  a live H2 request body (length absent, trailers mapped to `.end`, reset/GOAWAY/error mapped to
  `.error`). Composing it with upstream `.streaming` forwards a live request body incrementally
  with response head/status/headers pass-through; `.duplex` remains raw piece-level only. gRPC is
  not implemented.
- Proxy `CONNECT`, cookie jars and S3 request signing are out of scope.
- The library does not negotiate content coding: it sends no `Accept-Encoding` and selects no
  coding automatically. A caller that advertises gzip can decode a complete response body through
  `Http.Wire.Coding`.
- Legacy whole-response routes are unbounded. `Pool.sendBounded` and the session's bounded entry
  points enforce a finite assembled-body limit (1 MiB by default) and refuse rather than fall back
  when a carrier cannot enforce it.
- `Std.Async` has no full client-socket close, so the `transport-std` and `websocket-std` close
  paths are best effort on the carrier handle.
- `Http.Session.Config.ownerLane?` keys pooled connections by observed worker identity in the
  default `perOwner` mode; `.shared` opts into origin-only sharing. `.duplex`/`.subscription` over
  the HTTP/1.1 `h2Pool` route are refused typed as `StreamRefusal.unsupportedKind`.
- `serveH1CarrierGroupPinnedDispatch` mailbox selection keeps the merged base implementation; only
  the inline selection is claimed lock-free for the eager/ready path. Sequential empty-buffer
  keep-alive receive remains residual `#319`.
- `serveH2SinglePinnedStreaming` and the caller-owned H1 routes own their loops and listeners and
  do not start or stop executors; their blocking pools shut down with `shutdownAndWait` and are
  unbounded if a job never returns. HTTP/2 retaining and non-retaining `.streaming` enforce
  `maxBodyBytes` incrementally per DATA application payload (retaining at arrival with sticky
  refusal and stream-scoped CANCEL, keeping the connection and siblings usable), while
  non-`.streaming` HTTP/2 kinds (e.g. `.awaitOnly`) retain post-await/policy bound behavior; no
  HTTP/2 idle TTL, eviction or background reconnect exists by design.

## Build and checks

Run every toolchain command through the flake from the repository root; do not rely on an
activated shell. The package READMEs and `AGENTS.md` carry the full check inventory and exact
commands. The main gates:

```bash
nix develop "path:$PWD" -c lake build
nix develop "path:$PWD" -c bash -c 'cd tests/suite && lake build && lake exe http-suite'
```

Pure core contracts run directly through `lake env lean --run`, start no peer, and print one
`PASS` line per assertion:

```bash
nix develop "path:$PWD" -c lake env lean --run tests/client/ClientCoreContract.lean
nix develop "path:$PWD" -c lake env lean --run tests/client/SignerContract.lean
nix develop "path:$PWD" -c lake env lean --run tests/client/StreamContract.lean
```

The pure HTTP/3 core contracts and the standalone client package checks are:

```bash
nix develop "path:$PWD" -c lake env lean --run tests/h3/FrameContract.lean
nix develop "path:$PWD" -c lake env lean --run tests/h3/ImportClosureCheck.lean
nix develop "path:$PWD" -c lake env lean --run tests/h3/QpackContract.lean
nix develop "path:$PWD" -c lake env lean --run tests/h3/QpackDynamicContract.lean
nix develop "path:$PWD" -c lake env lean --run tests/h3/ConnectionContract.lean
nix develop "path:$PWD" -c bash packages/transport-quic/tests/contract-package.sh
nix develop "path:$PWD" -c bash packages/transport-quic/tests/check.sh
nix develop "path:$PWD" -c bash -c 'cd packages/transport-quic && lake exe transport-quic-check --group H3T1'
nix develop "path:$PWD" -c bash bench/scripts/run-h3-client-bench.sh --help
nix develop "path:$PWD" -c bash bench/contracts/h3-client-bench-shape.sh
```

The pure rows are `H3F1` (`tests/h3/FrameContract.lean`), `H3P1`
(`tests/h3/ImportClosureCheck.lean`), `H3Q1` (`tests/h3/QpackContract.lean`), `H3Q2`
(`tests/h3/QpackDynamicContract.lean`), and `H3N1`/`H3N2`
(`tests/h3/ConnectionContract.lean`); `H3PKG1` is the offline provisioning contract at
`packages/transport-quic/tests/contract-package.sh`, and the loopback client rows `H3T1`,
`H3R1`, and `H3S1`-`H3S5` run through `packages/transport-quic/tests/check.sh` or one group
at a time with `cd packages/transport-quic && lake exe transport-quic-check --group <id>`.
`H3S5` covers the congestion-refusal retry on an unpaced incremental upload and the typed
oversized-chunk and peer `STOP_SENDING` controls.

The LeanIn client facade, verification and streaming contracts run from the package directory:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build transport-leanin-client-facade-contract && lake exe transport-leanin-client-facade-contract'
nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build TransportLeanin && timeout --kill-after=1s 180s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/ClientVerificationContract.lean'
nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build TransportLeanin && timeout --kill-after=1s 120s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/ClientStreamingContract.lean'
```

The async shared-Executor embedding contract/benchmark
(`transport-leanin-async-embed-contract`, `check/AsyncEmbedContract.lean` with loopback TLS peer
`check/AsyncEmbedPeer.c`, rows `AE1`-`AE10`) needs `TRANSPORT_LEANIN_ASYNC_PEER` (absolute
compiled peer path) and `TRANSPORT_LEANIN_ASYNC_CERTS` (absolute writable cert directory); the
peer is compiled into a temporary directory outside the repository and certificates are generated
there for loopback `127.0.0.1` TLS only:

```bash
artifacts=$(mktemp -d /tmp/transport-leanin-async-embed.XXXXXX)
trap 'rm -rf "$artifacts"' EXIT
mkdir -p "$artifacts/certificates"
export ARTIFACTS="$artifacts"
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  cc -O2 -std=c11 -Wall -Wextra -pthread \
    -o "$ARTIFACTS/async-embed-peer" check/AsyncEmbedPeer.c -lssl -lcrypto &&
  lake build transport-leanin-async-embed-contract &&
  TRANSPORT_LEANIN_ASYNC_PEER="$ARTIFACTS/async-embed-peer" \
  TRANSPORT_LEANIN_ASYNC_CERTS="$ARTIFACTS/certificates" \
    lake exe transport-leanin-async-embed-contract'
```

The independent standalone suite for `TransportStd.Client` prints one `PASS` or `FAIL` line per row
for SV1-SV5:

```bash
nix develop "path:$PWD" -c bash -c 'lake build && cd packages/transport-std && lake build && lake env lean --run check/ClientStandaloneVerification.lean'
```

The telemetry seam, adapter and route-sink contract checks run from the repository root. The core
check drives the public session seam over in-memory transports and observers; the client contract
(`transport-leanin-client-telemetry-contract`, 18 rows `CT1`-`CT8` plus ten `CP-S1` rows) drives
the public telemetry configuration, ambient/explicit parenting, lifecycle token and
destination-role records over loopback; the H2 server telemetry contract
(`http-server-leanin-h2-telemetry-contract`, legacy `H2T1`-`H2T9` plus start-seam `H2S1`-`H2S10`)
drives the public start/complete seam, precedence, parse refusal, hook failures, decoded headers
and locals under an outer timeout; the unified streaming-sink contract
(`http-server-leanin-unified-sink-contract`, rows `U1`-`U12` including `U11-E`) drives the
cleartext and TLS unified H1/h2c routes, compiles the tracked `check/contracts/server-tls-h2-peer.c`
peer to a temporary directory, passes `--peer <path>`, removes the temporary directory and exits
nonzero on failure; the focused adapter contract (`http-otel-focused-contract`, row families
`F1`-`F3` and `F5`-`F7` including the `CP-S2` Session rows), the client parenting contract
(`http-otel-client-parenting-contract`, 4 `CP-S2-*` rows), the HTTP/2 start adapter contract
(`http-otel-server-h2-start-contract`, `SH2S1`-`SH2S8`, timeout 60s) and the nested integration
contract (`http-otel-integration-contract`, `I1`-`I5` including `I5.A`-`I5.C`) exercise the
optional adapter; and the closure contract audits the `no-telemetry` build:

```bash
nix develop "path:$PWD" -c lake env lean --run tests/telemetry/Check.lean
nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build transport-leanin-client-telemetry-contract && lake exe transport-leanin-client-telemetry-contract'
nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-telemetry-contract && lake exe http-server-leanin-telemetry-contract'
nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-telemetry-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-h2-telemetry-contract'
nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-unified-sink-contract && tmp=$(mktemp -d "${TMPDIR:-/tmp}/unified-sink-peer.XXXXXX") && cc -O2 -Wall -Wextra -o "$tmp/server-tls-h2-peer" check/contracts/server-tls-h2-peer.c -lssl -lcrypto && timeout --kill-after=1s 150s lake exe http-server-leanin-unified-sink-contract --peer "$tmp/server-tls-h2-peer"; status=$?; if [ -n "${tmp:-}" ]; then rm -rf "$tmp"; fi; exit $status'
nix develop "path:$PWD" -c bash -c 'cd packages/http-otel && lake build HttpOtel && lake build http-otel-focused-contract && lake exe http-otel-focused-contract'
nix develop "path:$PWD" -c bash -c 'cd packages/http-otel && lake build http-otel-client-parenting-contract && lake exe http-otel-client-parenting-contract'
nix develop "path:$PWD" -c bash -c 'cd packages/http-otel && lake build http-otel-server-h2-start-contract && timeout --kill-after=1s 60s lake exe http-otel-server-h2-start-contract'
nix develop "path:$PWD" -c bash -c 'cd packages/http-otel && lake build no-telemetry && lake build http-otel-no-telemetry-closure-contract && lake exe http-otel-no-telemetry-closure-contract'
nix develop "path:$PWD" -c bash -c 'cd packages/http-otel/check/contracts && lake build http-otel-integration-contract && lake exe http-otel-integration-contract'
```

The streaming proxy consumer fixture exercises the public streaming-sink and streaming-client
primitives over loopback H1/H2 cells. The test-only consumer fixture
`tests/proxy/ProxyStreamingFixtureCheck.lean` and the matched four-cell fixture benchmark under
`bench/proxy` with `bench/contracts/proxy-streaming-shape.sh` compose the public streaming-sink and
streaming-client primitives directly in application-shaped fixture code; they cover H1 request
streaming/limits and the H2 bodyful deterministic finite 502 refusal with a bodyless control, report
H2 request-body streaming/duplex as unsupported over the public primitives, ship no library proxy
route, policy, or configuration, and the shape contract covers fixture/bench output only with
measured values never asserted. The v0.27.0 recorded fixture reports H2 request-body
streaming/duplex as unsupported over the public primitives.

```bash
nix develop "path:$PWD" -c bash -c 'cd tests/proxy && lake build proxy-streaming-fixture-check && timeout --kill-after=1s 180s lake exe proxy-streaming-fixture-check'
```

The server package contracts, benchmark shape contracts and the H1 and H2 route contracts are
listed in `AGENTS.md` and `packages/http-server-leanin/README.md`. Advisory benchmark shape
contracts assert output structure and never measured values; see `docs/PERFORMANCE.md` for the
recorded rows, construction, limits and cadence.

The library is Apache-2.0; see `LICENSE` and `NOTICE`.

## Further reading

- [docs/TELEMETRY.md](docs/TELEMETRY.md) — core `Http.Telemetry` seam, client and server telemetry
  options, lifecycle and local-installation semantics, optional OpenTelemetry adapter, limits and
  checks
- [http-server-leanin](packages/http-server-leanin/README.md) — canonical route matrix, unified
  H1/h2c streaming-sink routes, count conventions, handler and contract types, configuration and
  checks
- [http-otel](packages/http-otel/README.md) — optional `leanin-otel-api` adapter, module/API
  reference, client parenting/role and start-based H2 adapter usage, `no-telemetry` target and
  checks
- [transport-leanin](packages/transport-leanin/README.md) — client facade, HTTP/2 dispatcher,
  streaming, TLS HTTP/2 and route contracts
- [transport-std](packages/transport-std/README.md) — `Std.Async` client adapter and standalone
  client
- [transport-quic](packages/transport-quic/README.md) — standalone HTTP/3 client over
  leanin-quic's `QuicDriver`, pure `Http.H3` core, pins and loopback checks
- [websocket-leanin](packages/websocket-leanin/README.md) — long-lived WebSocket client surface,
  mailboxes, batching, views and pump
- [websocket-std](packages/websocket-std/README.md) — `Std.Async` WebSocket client
- [docs/PERFORMANCE.md](docs/PERFORMANCE.md) — recorded benchmark rows, construction and limits
- [docs/THIRD_PARTY.md](docs/THIRD_PARTY.md) — third-party provenance, upstream blob hashes and changes
- [docs/ROADMAP.md](docs/ROADMAP.md) — historical roadmap records for the v0.22 line and later waves
- [AGENTS.md](AGENTS.md) — repository build and check decisions

# sc-http-lean

An HTTP/1.1 client and server library for Lean 4 with a runtime-agnostic core and separate
transport and server packages.

The core models both sides of HTTP/1.1, encodes and decodes its wire syntax, drives one client
exchange as a pure state machine, parses and frames server requests, and decides retry, redirect
and connection-reuse policy. It imports no runtime adapter, invokes no `IO` action in its pure
modules, reads no clock, and opens no socket. The effects belong to packages that ship separately:
`packages/transport-std` carries a client exchange over `Std.Async`, `packages/transport-leanin`
carries one over LeanIn's TCP carrier, and `packages/http-server-leanin` serves requests on
LeanIn's listener and connections. RFC 6455 WebSocket clients for both native backends ship in
`packages/websocket-std` and `packages/websocket-leanin`.

The core types, codecs and engine are shared, so the same client behaviour is available on either
runtime. Choosing a backend changes who owns the socket, the clock, cancellation and the TLS
session, not what the library sends or accepts.

The package is the home of `Http.Method`, `Http.Status`, `Http.Header`, `Http.Url`, `Http.Request`,
`Http.Response`, and the exchange stream types. `scidonia-cloud-lean` consumes this package for its
client rather than defining a second model.

## The core and its packages

The root `http` package is the runtime-agnostic core. Its dependency manifest is empty, and its
import closure contains neither `LeanIn` nor `Std.Async`.

| Package | Runtime | Role |
| --- | --- | --- |
| root `http` | none | HTTP values, wire codecs, client exchange engine, server H1 codec and handler interface, policy, pure client core, session driver, connection pool, UTC formatting, WebSocket codecs, session core, send queue and slice views, signing accessors and request signer hook |
| `packages/transport-std` | `Std.Async` | HTTP/1.1 client adapter over a `Std.Async.TCP.Socket.Client`, with verified HTTPS |
| `packages/transport-leanin` | LeanIn | HTTP/1.1 client adapter over a `LeanIn.Net.Tcp.PinnedClient`, with verified HTTPS and verified TLS HTTP/2 on the pooled/multiplexed client routes; pinned HTTP/2 session, outbound dispatcher and redirect-following route, and subscription streams over one long-lived connection |
| `packages/http-server-leanin` | LeanIn | HTTP/1.1 routes: pinned group-carrier `serveH1CarrierGroupPinnedStreaming`/`serveH1CarrierGroupPinnedStreamingUpgrade`, carrier-group queued-placement/buffered/h1 `serveH1CarrierGroupQueuedBuffered` (`p` workers = `p` carriers = `p` acceptors sharing one group-bound listener/port, generic `BufferedHandler Context`, required `onBodyFailure`, optional `onAccepted?`), carrier-group pinned-placement/buffered/h1 `serveH1CarrierGroupPinnedBuffered` (`p` workers = `p` carriers = `p` acceptors sharing one group-bound listener/port, generic `BufferedHandler Context`, required `onBodyFailure`, optional `onAccepted?`, no route-owned blocking pool), dispatched `serveH1CarrierGroupPinnedDispatch`/`serveH1CarrierGroupPinnedDispatchWithReport` with route-owned teardown and report, caller-owned `serveH1SinglePinnedBuffered` (single/pinned/buffered/h1, 1 acceptor and 1 worker with acceptor on worker 0) taking its address, `count?` bound, and `announce` callback, caller-owned `serveH1SingleQueuedBuffered` (single/queued/buffered/h1, 1 dedicated acceptor on the caller-owned loop + `n` queued pool workers, generic `BufferedHandler Context`, required `onBodyFailure`, optional `onAccepted?`, no `ServerContext`), caller-owned `serveH1SinglePinnedStreaming` (single/pinned/streaming/h1, 1 acceptor on the caller-owned loop and worker 0 on that loop over `Runtime.servePinned`, generic `PinnedStreamingHandler Context` with lazy `PinnedBodyReader` cursor (bodyless reports `.end` without allocation and bodyful is live) and optional response source that takes the exact attested eager fixed fast path or streams on a width-4 blocking pool, required `onBodyFailure`, optional `onAccepted?`, typed `PinnedServeFailure`, no `ServerContext`); listener-bound `Std.Http`-compatible `StdHandler`/`Compat`; h2c HTTP/2 routes `serveH2CarrierGroupPinnedStreaming`, the carrier-group pinned/streaming `serveH2CarrierGroupPinnedStreamingInline` (`H2InlineOptions`, fixed inline dispatch, p-carrier accept, optional `onAccepted?`), and the caller-owned `serveH2SinglePinnedStreaming` (single/pinned/streaming/h2, 1 acceptor on the caller loop and worker 0, not a scaling arm) on the caller's `CarrierLoop` via `Runtime.servePinned` (`H2InlineOptions`, fixed inline dispatch, typed `PinnedServeFailure`); `H2Options` and `H2InlineOptions` carry the additive `inlineResponsePrefetch : Bool := false` option (default `false` streams every non-attested inline response source; `true` opts non-attested inline sources into the bounded `h2InlineResponseBufferLimit` fast path for a known exact length at most 4096 with no `Trailer` header and is the caller's pre-read attestation; ignored under `.mailbox` for non-attested sources; `serveH2CarrierGroupPinnedStreamingInline` and `serveH2SinglePinnedStreaming` map it; public route signatures are unchanged otherwise); an eligible strict attested eager response (declared length equal to its `BodySource.eagerBytes?` size at most 4096, no `Trailer` header, non-head-only) is delivered from its attested bytes regardless of the option as an owner-lane action batch on inline routes or one response batch event on `.mailbox`, and a bodyless `.mailbox` request takes one direct worker task with a constant `.end` body reader and no per-stream mailbox channel, work item, pending queue or close drain; the H1 routes consume a response body source's exact attested `BodySource.eagerBytes?` bytes when they match its declared `length`, sending the head and body in one coalesced `PinnedConn.sendAllOnDeliverRoute` batch on the pinned owner lane without opening a reader or using the blocking pool on the pinned streaming/upgrade/dispatch routes and taking the exact-match shortcut on buffered routes while generic, mismatched, unknown-length and gated sources keep head-first sending and blocking-pool streaming and HEAD/no-body responses send the head alone without opening the source; bodyless requests use a lazy request-body cursor whose next observation is `.end` without cursor allocation or owner-lane bookkeeping; dispatch inline bookkeeping is fused using owner-lane state and atomics while the dispatch mailbox selection remains the merged base implementation deferred on `#298`/`#302`/`#316`, with admission, cancellation, teardown, report and FIFO semantics preserved; the package contract `http-server-leanin-h1-route-fastpath-contract` pins fast/generic parity, fallback controls and bodyful/error behavior; every H2 serving route has a trailer-aware sibling entry point (`...Trailers`) over `H2Response`/`H2TrailerStreamingHandler`, H2 response streaming is credit-bounded by `Http.H2.Server.maxResponsePendingBytes` (65536) with `State.responsePendingBytes`/`State.responseCredit`, uses uniform non-final DATA plus one empty final DATA `END_STREAM` framing, a compiled connection reader child/event channel under `.mailbox` while `.inline` uses a Pinned-native owner-lane connection loop (`PinnedConn.recvOnDeliverRoute` default, `PinnedConn.recvWithPinned` with caller controls, no fixed/eager reader child or event channel) with owner-lane streaming pumps via `BlockingPool.spawnBlockingDirect` continuations returning to the owner (no off-owner inline pump task), and a width-16 H2 response-source blocking pool (`serveH2SharedPoolWidth`), and `Event.responseTrailers`/`encodeResponseTrailers` frame trailing headers with `END_STREAM`; the streaming-response-sink sibling routes `serveH1CarrierGroupPinnedStreamingSink`/`serveH1SinglePinnedStreamingSink` and `serveH2CarrierGroupPinnedStreamingSink`/`serveH2CarrierGroupPinnedStreamingInlineSink`/`serveH2SinglePinnedStreamingSink` use the runtime-neutral `Http.Server.StreamingResponseHead` and `Http.Server.ResponseSinkStatus` types, opaque `HttpServerLeanin.ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status`) with `PinnedResponsePlan`, `ResponsePlan`, `PinnedResponsePlanHandler`, `PinnedStreamingRequest`, `PinnedBodyRead` and `PinnedStreamingBodyReader`, and opaque `HttpServerLeanin.H2ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status` EAsync operations) with `H2ResponsePlan`, `H2ResponsePlanResult` and `H2ResponsePlanHandler`; streaming plans commit and flush a response head before the producer, provide backpressured ready/write pieces, end/trailers and waitClosed/cancel observation, run H1 on the owner lane with chunked request trailers on the new sink routes and H2 off-owner through capacity-1 `StreamJob` paths with no blocking-pool worker pinned per idle/gated stream, and keep `.finite`/eager/attested fast paths and existing route contracts unchanged; the H1 single-pinned streaming contract pins 346 assertions across R1–R8, the H1 route fast-path contract pins 1135 assertions including R6 finite streaming-sink route parity, and `http-server-leanin-proxy-streaming-sink-contract` pins 1316 assertions across PS1–PS10 |
| `packages/websocket-std` | `Std.Async` via `transport-std` | RFC 6455 client |
| `packages/websocket-leanin` | LeanIn via `transport-leanin` | RFC 6455 client |

The server package's canonical route matrix, axes, count conventions, old-to-canonical mapping,
compatibility policy, benchmark vocabulary, and LeanIn upstream mapping live in the
[Route-matrix glossary](packages/http-server-leanin/README.md#route-matrix-glossary).

The pure core — request and response values, the exchange engine, the wire codecs, the policy
decisions, the pure client core `Http.Client`, `Http.Time`, and the WebSocket handshake, frame
codecs, send queue, slice views and session core — imports no runtime, invokes no `IO` action,
reads no clock, and opens no socket.
`Http.Engine` states the boundary directly: deadline and cancellation reach it as explicit input
values, and it emits the actions a transport must perform rather than performing them itself.

The session driver and connection pool also import no runtime adapter, but they are not pure. The
session performs its effects through the injected `Http.Session.Transport` and `Config` hooks, and
the pool synchronizes its state with `Std.Sync.Mutex` while performing carrier I/O through
`Http.Session.Pool.Carrier`. Opening a carrier, reading and writing bytes, sleeping between retries,
sampling jitter, reading a clock for idle expiry, and reporting trace events are configuration
operations the caller supplies or overrides.

### What the core contains

| Module | Contents |
| --- | --- |
| `Http.Value` | `Method`, `Status`, `Version`, `Header`, `Url`, `Query`, `Request`, `Response` (with a defaulted `trailers : Array Header := #[]` field), `StreamResponse`, `StreamPiece`, `BodySource`, `BodySource.EagerBytes` and `BodyReader`. `BodySource.ofBytes` builds a fixed-bytes source with a reader and `BodySource.eagerBytes?` reads its attested bytes. Paths and received queries keep their wire spelling; header construction goes through checked entry points. |
| `Http.Wire` | The request-head renderer, the response-head parser, fixed-length, chunked, close-delimited and no-body framing, trailers, and typed refusals for malformed, smuggling and injection cases. `Http.Wire.Coding` is an opt-in one-shot gzip decode over a body that has already ended. |
| `Http.Engine` | The pure exchange state machine: request write actions, response head, body chunks, trailers, completion, protocol switching, and typed wire, deadline and cancellation failures. |
| `Http.Policy` | Retry (attempt budget, idempotence, jitter), redirect (method and body rewriting, cross-origin credential stripping, hop limit) and connection reuse (version, `Connection` tokens, body state). |
| `Http.Client` | The pure client core facade: destination configuration, a request builder, deterministic header merging with cross-origin credential stripping, a lightweight defaults/profile view, and a pure request-signer view. `Http.Client.Config` defines `Origin` canonical by construction through `Origin.ofUrl?` (lowercased scheme and host with the effective port, ignoring path and query, refusing non-`http`/`https` schemes and empty hosts), `Verification` (optional additional CA file; verification is always enabled), `ClientIdentity`, `TlsConfig` (verification, client identity, opt-in post-handshake authentication), and `DestinationConfig` (`origin`, protocol `Preference`, TLS settings, `Retry.Policy`, `Redirect.Limits`, `maxBodyBytes` defaulting to `Http.Wire.defaultMaxBodyBytes`), with `DestinationConfig.ofUrl?` and `protocolPlan` through `Http.Protocol.decide`. `Http.Client.Request` defines `RequestBuilder` with readable `method`/`url`/`headers`, private body and body-source fields so the two body forms stay mutually exclusive, case-insensitive header replacement and append, `fromRequest` refusing a conflicting request with the `Request.bodyConflict?` detail, and `build`. `Http.Client.HeaderPolicy` defines `isCredentialField`, `stripCredentials`, deterministic `merge` (request headers override defaults case-insensitively, ascending by lowercased name, stable) and `headersForHop` (cross-origin stripping over the merged set through `Http.Policy.Redirect.sameOrigin`, retaining non-credential defaults). `Http.Client.Profile` defines `Auth` (bearer and basic), the pure destination-bound `Signer` hook with `Signer.apply` and its typed refusals, `Profile` defaults/auth/signer/overrides layers, `resolvedDefaults?`, and `prepareHop` (defaults and override merge, cross-origin strip before signing, then destination-bound signing). `Http.Client.Signer` defines `DigestOrigin`, `BodyDigest`, `StreamingDigest`, `SignerBody`, `BodyRequirement`, `SignerContext`, `SignerRequest`, `SignerDestination`, the typed `SignerFailure` vocabulary with `describe`, and `RequestSigner` (destination binding, body requirement, `allowRetry`, optional `precomputedDigest?` and `streamingDigest?` hooks, and pure `checkDestination`/`bodyView`/`applyBody`/`apply`), together with `prepareBaseRequest` (profile defaults merge) and `signHop` (profile signer first, then request signer); no signing or hash algorithm is implemented, and the pure `apply` never opens a source. The facade imports no runtime, reads no clock, and opens no socket. |
| `Http.Session` | The session driver over an injected transport, including RFC 3986 `Location` resolution (with public `resolveLocation?`), an ordered trace, retry and redirect application, a bounded whole-response route, and the unified stream policy: `Session.openStreamWith`, `openDuplex` and `openSubscription` over `Transport.openStreamPolicy?`/`RawStream` for `StreamKind.awaitOnly`, `.duplex`, `.subscription` and `.streaming`; `StreamEvent.head` delivers the final response head before any body piece, `.data` delivers non-empty body pieces in order, `.trailers` delivers non-empty trailing fields, and `.end` marks normal completion, while `.piece` and `.message` remain the `.duplex`/`.subscription` events; terminal `Response.trailers` carries trailing fields for `.streaming`; `StreamOptions` (redirect following, body bound, `OwnerGuard`); `PolicyStream` and `SubscriptionHandle`; typed `StreamRefusal` and `StreamPolicyFailure` (including `.deliveryFailed`); `Config.ownerLane?`; and pure `OwnerToken`/`OwnerGuard`/`OwnerLane` observation re-read at open and at every handle operation. The session also accepts an optional `Config.profile`, `Config.signer` (`Http.Client.RequestSigner`) and `Config.now` timestamp source: signing runs per attempt and redirect hop from the unsigned hop base after redirect resolution and cross-origin credential stripping, bound to the signer's destination unless `.any`, with streaming bodies exposing a precomputed or streaming-fold digest and unbufferable whole-body refusals; signer failures are typed `Failure.signer`/`SourceSendFailure.signer` before the attempt writes any request byte (with the `.wholeBytes` refusal before any source open) and stream routes map them through `StreamFailure.adapterFailure`/`StreamPolicyFailure.stream (.adapterFailure _)` with the `SignerFailure.describe` detail; replay after a failure additionally requires signer permission (`RequestSigner.allowRetry`, default `false`; a profile-only signer permits no replay). |
| `Http.Session.Pool` | A connection pool keyed by `(OwnerToken, Origin)` in its default `OwnershipMode.perOwner` mode or by origin alone with explicit `.shared`; per-key idle bounds, coalesced lazy multiplexed opens with one connection per key, owner-bound handles refusing `wrongWorker`/`unboundContext`, shared FIFO stream admission for multiplexed streams bounded by `maxConcurrentStreamsPerOrigin` and the peer's `MAX_CONCURRENT_STREAMS` across await, duplex and subscription streams, and a carrier-stream `.streaming` route over `Carrier.exchangeStream` emitting `.head` before non-empty `.data`, optional non-empty `.trailers` and `.end` with keep-alive reuse on completion and close-on-abandon, `ConnectionState` and adapter-hooked `ConnectionEnd` (`graceful`/`goAway`/`transportLost`) retirement with graceful close and `muxIdleTtlMs` idle retention, a stream route via `openStream`/`openStreamRaw`, `connectionState?`, a bounded whole-response route, and an adapter veto that can only refuse reuse. |
| `Http.Time` | Pure UTC formatting from epoch seconds as RFC 1123 IMF-fixdate, ISO 8601 basic date-time, or ISO 8601 basic date. It reads no clock. |
| `Http.WebSocket` | The pure RFC 6455 pieces: the upgrade request and `101` response check, the SHA-1 accept value, client frames, and message reassembly with byte and fragment bounds and UTF-8 validation across fragments; the server direction - `encodeServer`, `decodeClient`, `closeInfoFromClient`, and the `validateServerRequest`/`ServerHandshake` request-head preflight. `Frame.encodeBatch` validates and encodes caller-supplied `(maskKey × Frame)` pairs into one concatenated `ByteArray`; it does not generate fresh keys, and `encode`, `encodeServer`, and `decode` are unchanged. |
| `Http.WebSocket.SendQueue` | The pure outbound queue: `SendQueueConfig` (`maxQueuedMessages`, `maxQueuedBytes`, `maxBatchMessages`, `maxBatchBytes`, `coalesce`), `OutboundKind` (`.text` and `.binary` only), `QueueKind` (`.text`, `.binary`, `.ping`, `.pong`, `.close`, `.closeEcho`), `OutboundMessage`, `QueueEntry`, `QueueState`, `EnqueueOutcome` (`.accepted seq`, `.full`, `.closed`), `tryEnqueue`, `enqueueControl`, `commitClose`, `commitCloseAndEnqueue`, `takeBatch`, `markWritten`, and `fragmentOutbound`. It has no I/O, carrier, or runtime types. |
| `Http.WebSocket.ByteView` | The pure borrowing views: `ByteView` (immutable backing `ByteArray` plus offset and length; slices share bytes), `RetainedBuffer` (retained offset with `view`, `append`, `takeView?`, and `takeByteArray?`), `MessageView` (text, borrowed binary view, or close), `ByteView.binaryView?`, and `Message.payloadView?`. It has no I/O, carrier, or runtime types. |
| `Http.WebSocket.Session` | The pure WebSocket client session shared by the carrier adapters: the state machine and carrier seam over pending input, header validation, frame and reassembly steps, ping and deferred-pong ordering, read and write admission, close admission and commit, peer-close observation and echo-once bookkeeping, ended and closed flags, the neutral `Failure` mapping, and socket-view read splitting. `CarrierOp` and the outcome types name carrier read, write, release, and turn operations as pure data; `Policy.ordered` and `Policy.exclusive` select the documented carrier differences. It has no I/O, carrier, or runtime types, and leaves the `Http` import closure free of `LeanIn`, `TransportLeanin`, and `Std.Async`. |
| `Http.Protocol` | The pure protocol preference and decision: `Preference` (`.negotiate`, `.http1`, `.http2`, `.http3`), `Selected`, `Security`, `H2Cleartext`, `Refusal`, `Capabilities`, `Plan`, `securityOfUrl`, and `decide`. It selects HTTP/2 over TLS with an ALPN offer and HTTP/1.1 fallback, h2c upgrade or prior knowledge on cleartext where the adapter carries it, HTTP/1.1 fallback, and reserves `.http3` as a typed refusal; it opens no socket and reads no clock. |

The package also supplies the primitives a signing caller needs, without implementing a signing
scheme:

- `Http.Wire.requestAuthority` returns the exact `Host` value the renderer writes, and
  `Http.Wire.requestTarget` returns the exact origin-form request target.
- `Request.headerValues` and `Response.headerValues` return every value of a field in received
  order, matched case-insensitively.
- `Query.encodedPairs` returns each query pair with its wire spelling, distinguishing an absent
  value from an explicit empty one.
- `Header.of?`, `Header.ofText?`, `Header.ofValid` and `Header.textValue?` are the checked
  construction and decoding routes; a name or value that could inject a second field is a typed
  refusal.

## Transport backends

### `packages/transport-std`

The adapter over `Std.Async`. One exchange runs over one `Std.Async.TCP.Socket.Client`, while the
shared engine decides every wire outcome and the adapter owns the socket, deadline, cancellation and
TLS session.

- `exchange` resolves and connects, performs the verified TLS handshake for `https`, writes the
  request, and returns a live `Exchange`.
- `nextEvent` streams `Event.head`, `Event.body`, `Event.trailers` and `Event.complete` in engine
  order. The body is never assembled by the adapter.
- `openExchange` returns before a source-backed request body is first pulled, for peers that answer
  before the request body completes.
- `Config` carries the engine limits, read size, exchange deadline, connect timeout, cancellation
  handle, CA file, optional client certificate and key PEM paths, an opt-in TLS 1.3 post-handshake
  authentication flag (default `false`), the protocol preference
  `protocol : Http.Protocol.Preference := .negotiate`, and ALPN offer. Certificate verification
  cannot be disabled. The client identity is supplied as a pair: with neither path the TLS session keeps its
  server-only behaviour, and with only one it is refused as a typed TLS setup error. A peer that
  requests the identity decides whether to trust it. The post-handshake flag is forwarded to the
  shared session: it covers only a peer that requests the identity after it has received the
  application request data, and a before-data request is not promised. Acceptance there is a TLS
  result, not an HTTP response, parsed body, or verified client subject. The one-shot `exchange`
  route accepts `http/1.1` and, when `tlsAlpn` offers it, `h2`; its `h2` path carries one stream and
  does not multiplex. The `openExchange`, `connect`, and pooled HTTP/1.1 carrier APIs accept only
  `http/1.1` or no ALPN selection. `TransportStd.Negotiation` consults `protocol` to plan the
  protocol and derive `tlsAlpn` for the existing routes without changing their defaults; it
  returns a typed refusal before carrier work for unsupported preferences and schemes (`.http2` on
  cleartext, `.http3`, and non-`http`/`https` schemes).
- The module `TransportStd.Pool` exposes `pooledCarrier` and `pooledPool` for the shared pool.
- The standalone client module `TransportStd.Client` (imported directly; the root facade does not
  re-export it) exposes `Client.new`, `Client.run`, and `Client.close` over one lazy, serialized,
  reusable HTTP/1.1 connection per client to a canonical destination origin. It has no
  per-worker `Client`, no owner lane, and no `OriginPool`; `Client.newPerWorker` returns the typed
  `.perWorkerUnsupported` refusal. Its capabilities are HTTP/1.1 only, with explicit `.http2`/
  `.http3` refused typed before any socket; it enforces `DestinationConfig.maxBodyBytes`, follows
  same-origin redirects with per-attempt/hop signing, and refuses cross-origin redirect hops
  typed before any foreign connection or write. The package README documents its API, typed
  errors, and loopback contract, and the independent no-`lake_exe` verification suite
  `packages/transport-std/check/ClientStandaloneVerification.lean` (SV1-SV5, with its run command
  in `AGENTS.md`) covers the standalone surface through check-owned loopback listeners.

`Std.Async` has no eager close for a client socket, so the adapter's close is a best-effort TLS
`close_notify` and socket write-half shutdown; the handle itself remains for runtime finalization.

### `packages/transport-leanin`

The HTTP/1.1 adapter over LeanIn's owner-only TCP `PinnedClient`. One exchange runs on its owning
carrier loop, and an `https` exchange drives a `Tls.Session` over that same carrier.

- `openStream` resolves and connects, writes the request, and returns a `Stream` once the final
  response head has arrived. `Stream.read?` delivers body pieces and the trailer section.
- `openExchange` returns before a source-backed request body is first pulled, and `Exchange.nextEvent`
  streams the head followed by pieces.
- The caller supplies `Controls`: runtime hooks, a clock, a stop token, a relative per-read
  `readDeadline`, and an absolute `deadlineAt`. A stop and an expired bound reach the engine as its
  distinct cancellation and deadline inputs.
- `Config` carries the engine limits, read size, connect timeout, `clientKind`, `resolver`, `caFile`,
  optional client certificate/key paths, the protocol preference
  `protocol : Http.Protocol.Preference := .negotiate`, and ALPN offer.
  `TransportLeanin.Negotiation` consults `protocol` to plan the protocol and derive `tlsAlpn` for
  the existing routes; the existing routes read only their existing fields and `tlsAlpn`.
  `TransportLeanin.Negotiation.capabilities` reports `h2OverTls := true`: on `https`, `plan`
  selects `http2`/`tls` with ALPN `["h2"]` for explicit `.http2` and `http2`/`tls` with ALPN
  `["h2", "http/1.1"]` and `fallback := some .http1` for `.negotiate`, while `planHttp1` still
  refuses explicit `.http2` on `https`.
- TLS verification is always on. On the one-shot `TransportLeanin.openStream`/`openExchange`
  route the ALPN offer preserves the caller's order, and only no selection or `http/1.1` is
  accepted. The pooled/multiplexed `TransportLeanin.Client` routes (`Client`, `Standalone`,
  `OriginPool`) serve verified TLS HTTP/2 under explicit `.http2` (ALPN `["h2"]`, typed ALPN and
  certificate refusals, no silent HTTP/1.1 fallback), and HTTPS `.negotiate` performs one
  verified TLS handshake offering ALPN `["h2", "http/1.1"]` to select one HTTP/2 connection actor
  adopting that connection on `h2` or the bounded HTTP/1.1 TLS pool seeded with it on
  `http/1.1` or no ALPN (later pool connections offer ALPN `["http/1.1"]` only), caching the
  choice per `(worker, origin, PoolKey)` with single-flight first negotiation, a failed first
  negotiation not cached, and no post-selection protocol fallback (an H2 replacement offers ALPN
  `["h2"]` only); explicit `.http1` stays verified HTTP/1.1 TLS with ALPN `["http/1.1"]`;
  cleartext h2c is unchanged,
  `TransportLeanin.H2.Carrier`/`H2.Pool`/`H2.Outbound` stay cleartext, `TransportStd` is
  unchanged, verified TLS HTTP/2 serves the same non-retaining `.streaming` mode under explicit
  `.http2` and adaptive `.negotiate` (ALPN `h2`, no silent fallback) with its correctness
  contract rows and benchmark sections, and `postHandshakeAuth` remains unmapped in
  `TransportLeanin.Config`.
- `TransportLeanin.ReadSignal`, in `TransportLeanin/Refinement.lean`, is the refinement seam between
  carrier observations and engine inputs and imports only the pure HTTP package.
- The `TransportLeanin.Pool` module exposes `pooledCarrier`, owner-lane default `pooledPool`, and
  opt-in `sharedPooledPool` for the supplied-loop owner or a loopless non-carrier caller; a caller
  owning a different loop is refused. On the supplied-loop owner thread, `Runtime.runOn` drives
  worker 0 and the loop until completion. A loopless caller dispatches on worker 0 and must keep
  its owner loop actively driven; the wrapper starts no driver and has no nonzero-worker route.
  Pools/carriers cannot outlive the loop; finish calls and perform teardown on the owner lane before shutdown.
- A session can also open HTTP/2 response streams over one long-lived pinned connection
  (`h2Pool` → `Pool.toTransport` → `Session.openStream`), and two concurrent streams return their own
  responses with the peer's stream identifiers asserted. The route speaks the shared `Http.Session`
  stream capability and is pinned by the five contracts registered in `AGENTS.md`: the connection
  carrier, the end-to-end session stream, two concurrent streams, failure scoping (a mid-connection
  stream reset fails its own stream typed while the sibling completes; a peer GOAWAY fails both active
  handles), and credit rows. With the default `Config.ownerLane? := none`, `h2Pool` injects
  `ownerLane executor lp`, so the pool's default `perOwner` mode keys connections by observed worker
  identity and canonical origin; `currentOwnerLane?` and `ownerLane` are public, and unified
  `.duplex`/`.subscription` streams over this pool are refused typed as
  `StreamRefusal.unsupportedKind`.
- The `TransportLeanin.H2.Outbound` module also carries an outbound HTTP/2 dispatcher route and its
  subscription seam; a caller connects on the carrier loop's owning thread inside
  `Runtime.withCarrierLoop` and opens
  streams from any thread through `Session.openStream` or, for an incremental response body,
  `Session.openStreamDuplex`. Each `StreamHandle` reports its own assembled response or a typed
  `StreamFailure`: a peer `RST_STREAM` fails only its own stream typed `StreamFailure.transport`
  while siblings complete, and `StreamHandle.cancel`/`StreamHandle.deadline` deliver a per-stream
  signal that retires only that stream with one `RST_STREAM` carrying the CANCEL code (8); a signal
  on an already-settled handle is a no-op returning `.ok ()`. A `DuplexHandle`'s `read?` yields
  response DATA pieces as the lane observes them while the request body source keeps pulling under
  credit, and its `await` returns the assembled authoritative response at retirement; the pure
  core publishes the decoded response head only at retirement, so `read?` is DATA-level only and
  response trailers are not represented there. For subscriptions the dispatcher exposes
  `Session.openSubscription` from any thread, delivering each stream's response DATA application
  payloads in wire order to the caller's `onMessage` callback on a dedicated per-subscription
  worker; a `SubscriptionHandle`'s `await` reports its assembled response at retirement, `cancel`
  and `deadline` deliver the stream signals, and `complete` is the orderly close that ends a
  streamed-body subscription's request side through the core's END_STREAM lifecycle, is a benign
  no-op for a bodyless or buffered request, and is idempotent; a peer reset or protocol refusal
  retires the subscription typed `StreamFailure.transport` and connection loss typed
  `StreamFailure.connectionLost`. The seam is keyed on the dispatcher's stream binding and carries
  no GraphQL protocol semantics — no messages, no subscribe/next/complete protocol verbs, no
  operation types, and no wire-level operation id — so the GraphQL profile layer belongs upstream
  of this package as a future consumer of the seam. `Outbound.sessionTransport` exposes a connected
  dispatcher session through the pure `Http.Session.Transport` seam: its `openStreamPolicy?` serves
  await-only, duplex and subscription kinds over the dispatcher session, its whole-response `send`
  refuses with typed `Error.invalidUrl` detail, and `Http.Session.Session.openStreamWith`,
  `openDuplex` and `openSubscription` apply the session's retry, redirect, trace, body-bound and
  owner-guard policy to those streams with typed `StreamPolicyFailure`/`StreamRefusal` results.
  Under that unified stream policy a thrown subscription callback or thrown `next?` is reported as
  `StreamPolicyFailure.deliveryFailed` by `Http.Session.SubscriptionHandle.await` and `complete`.
  Beside the stream handles, the exchange-shaped
  `Outbound.connectRedirecting` route follows redirects over cleartext h2c with the h/1.1
  semantics: same-origin hops open new streams on the same session, cross-origin hops open new
  sessions per the origin rules with credentials stripped and a fresh resolution through
  `Config.resolver`, each hop's method and body follow the shared redirect policy (including the
  blocked rule for an already-started body source), a hop cap returns the last redirect as-is,
  unrepresentable `Location` values report typed `RedirectFailure.unsupportedLocation`, and the
  additive `onTrace` callback reports `RedirectTrace` events in h/1.1 order; early responses
  surface through `StreamHandle.await` with the body gate finished. The route's behavior is pinned
  by the eleven outbound route contracts plus the outbound mailbox, outbound lane-handoff wake,
  the eighteen-row `ClientStreamPolicyContract` and the client streaming
  `ClientStreamingContract`/`StreamContract` checks registered in `AGENTS.md`,
  and the
  [package README](packages/transport-leanin/README.md) documents the detailed route inventory.
- The direct-import `TransportLeanin.Client` facade exposes a multi-worker `Client`
  (`Client.new`/`run`/`openStream`/`close`), the opt-in refcounted `OriginPool`
  (`OriginPool.new`/`close`), the worker-bound `Standalone` (`Standalone.new`/`run`/`openStream`/
  `close`), the owner-bound `StreamHandle` and the `Error`/`Config`/`ConnectionConfig`/`PoolKey`
  vocabulary; the package root does not re-export it and no public `Subclient` exists. Per-worker
  HTTP/2 uses one connection per destination with a bounded pending queue, and HTTP/1.1 uses a
  bounded `maxConnections` pool (default 1) with lazy growth and typed `busy` overflow. `PoolKey`
  pairs canonical origin with connection security, protocol and transport configuration while
  excluding the function-valued resolver. Existing `Pool`/`H2` surfaces and the root `Http`
  import closure are unchanged. The loopback contract `transport-leanin-client-facade-contract`
  and the package README document the facade's API, preconditions and 36-row check; the
  independent no-`lake_exe` verification suite
  `packages/transport-leanin/check/ClientVerificationContract.lean` (CV1-CV12, with `GAP CV11`
  recording documented limitations, and its focused command in `AGENTS.md`) covers the facade
  through check-owned in-process loopback peers; the verified TLS HTTP/2 and adaptive ALPN
  contract `transport-leanin-tls-h2-client-contract` covers ALPN selection/refusal, certificate
  refusal, multiplexing, reset/GOAWAY scoping, reuse and adaptive HTTPS `.negotiate` H2-vs-H1
  single-handshake selection, caching and pool sizing on the pooled/multiplexed routes through a
  check-owned loopback TLS peer; the client-facade benchmark
  `bench/contracts/client-facade-bench.sh` and the HTTPS/TLS client H2 vs H1 benchmark
  `bench/scripts/run-tls-client-bench.sh` have their recorded rows in `docs/PERFORMANCE.md`.

### WebSocket clients

Both native backends have an RFC 6455 client. Each accepts `ws://` and `wss://` (`wss` uses the
carrier's verified TLS), writes the upgrade request, accepts only a validated `101` with the correct
`Upgrade`, `Connection` and `Sec-WebSocket-Accept` fields, and takes over the still-open carrier
together with any bytes already read after the response head.

Both clients send masked text and binary frames, answer ping with pong, reassemble fragmented
messages, validate UTF-8 over the joined text, enforce `maxMessageBytes` (1 MiB by default) and
`maxMessageFragments` (65536 by default) from each frame's header before awaiting its payload, and
perform a close handshake.

Both clients share one canonical pure session core, `Http.WebSocket.Session`, in the root `http`
package. It has no I/O, carrier, or runtime types, and the `Http` import closure stays free of
`LeanIn`, `TransportLeanin`, and `Std.Async`. It owns the client state and decisions: pending
input, header validation, frame and reassembly steps, ping and deferred-pong ordering, read and
write admission, close admission and commit, peer-close observation and echo-once bookkeeping,
ended and closed flags, the neutral `Failure` mapping, and the socket-view read splitting. Each
carrier keeps its own I/O, timing, synchronization, and error and handle representation behind the
session seam; `Policy.ordered` and `Policy.exclusive` select their documented differences.

The root `http` package also provides the additive pure outbound queue `Http.WebSocket.SendQueue`,
the borrowing `Http.WebSocket.ByteView` views and retained buffer, and the batch client-frame
encoder `Frame.encodeBatch`; `packages/websocket-leanin` re-exports the queue config and message
aliases and wires them into the additive surface below.

- `packages/websocket-std` exposes `WebSocketStd.connect`, `sendText`, `sendBinary`, `receive?` and
  `close`. `connect` reports the failed phase — `.setup`, `.tlsHandshake` or `.httpUpgrade` — and
  `Config.readDeadline` bounds each post-takeover read while `Config.closeTimeout` (5 seconds by
  default) bounds the close handshake. The upgraded connection is never pooled.
- `packages/websocket-leanin` exposes `WebSocketLeanin.connect`, which takes the carrier's
  `Controls`, plus `sendText`, `sendBinary`, `receive?`, `receiveWith?` and `close`. Concurrent
  `sendText`/`sendBinary` calls are serialized through one ordered write admission (all admitted
  sends complete, and control and close frames share the same serialization); `close` admission
  returns `.busy` without mutation while a receive or application write is active or close is
  already committed, with a documented stop-then-close contract (set `ReceiveControls.stop`, await
  the typed cancellation with no byte consumed, retry `close`) and a recorded deferred pong
  flushed before the local close frame. `receiveWith?` applies a per-receive stop token and
  relative deadline; the additive `Config.closeTimeout : Option Std.Time.Millisecond.Offset`
  (default `none`) bounds the total close wait measured once on the carrier's captured clock. The
  client holds no timer or clock of its own.

`packages/websocket-leanin` also exposes the additive long-lived and multiplexed surface. Four
defaulted `Config` fields extend it without changing existing fields or defaults: `writeQueue : SendQueueConfig := {}` (used by mailboxes, `sendBatch`, and mailbox flushes; existing
`sendText`/`sendBinary` are unaffected), `outboundFragmentBytes : Nat := 0` (zero keeps one frame;
a positive bound fragments application sends at that payload bound), `maxOutboundMessageBytes : Option Nat := none` (an oversized message is a nonterminal `.messageLimit` refusal before encoding
or writing), and `socketWriteChunkBytes : Nat := 1048576` (a carrier write chunk bound splitting
`Socket.write` into complete binary messages, not a WebSocket frame maximum; zero falls back to
`Socket.writeFrameBytes`). `openMailbox` opens multiple mailboxes per client keyed by id with
per-mailbox sequence and `writtenSeq`; `SendMailbox` `{client, id}` provides off-lane-safe
`tryEnqueue` returning `.accepted seq`, `.full`, or `.closed`, a parking `offer`, `pending`,
`queuedBytes`, `nextSeq`, and `flush`. `flushMailbox : Client → SendMailbox → EA FlushResult`
drains one bounded batch on the serialized write path and returns `FlushResult {framesWritten, bytesWritten, writtenSeq, closed}`: an ended or closed flush writes nothing and returns zero counts
with the current `writtenSeq` and `closed = true`, leaving entries untouched, while a locally
fenced open mailbox still drains admitted entries; an oversized public flush refusal is a
nonterminal `.messageLimit` that restores the queue, and an oversized entry during the close-time
mailbox drain is a terminal `.messageLimit` failure after carrier release. `sendBatch` sends an
ordered `Array OutboundMessage` as one coalesced carrier write and refuses a committed close with
the closed transport error; `sendPing` writes a control ping of at most 125 octets (a larger
payload is a nonterminal `.protocol` refusal) and takes priority over unflushed mailbox frames.
`receiveBatch?` and `receiveBatchWith?` drain up to a cap of complete messages under one read
admission; the first call blocks, buffered complete frames drain without an extra carrier read, a
cap leaves the remainder buffered, and `#[]` is returned only for an ended or closed client or a
zero cap; a first-wake stop or deadline is the same typed outcome with no byte consumed, and a
stop or deadline between buffered messages returns the collected prefix. `receiveView?` and
`receiveViewWith?` wrap `receive?` and `receiveWith?` through `MessageView.ofMessage`: a binary
payload borrows the message array without copying, while text and close messages are preserved.
`Socket` gains a defaulted `retained : Option (IO.Ref Http.WebSocket.RetainedBuffer) := none`
field initialized by `Socket.over`, with `readView?`/`readWithView?` returning borrowed `ByteView`
slices over retained-offset state; `read?`/`readWith?` keep their `ByteArray` results and mirror
updates, and after a view read the retained ref is authoritative while the public `unread` field
may be stale (a socket literal omitting `retained` falls back to `unread`). `startPump {cap} (client) (executor : LeanIn.Runtime.Executor cap) (worker) (config : PumpConfig := {}) : EA Pump`
starts one background pump on the client's owner worker, with `PumpConfig` fields `capacity := 64`, `pingInterval : Option Std.Time.Millisecond.Offset := none`, `pingPayload := "keepalive".toUTF8`, and `maxBatch := 16` (there is no pong-deadline field). `PumpTerminal` is
`.peerClose info`, `.eof`, `.stopped`, or `.failed error`; `Pump` exposes `maxBatch`,
`terminal? : BaseIO (Option PumpTerminal)`, `next?`, `nextBatch?` (omitted cap uses `maxBatch`, an
explicit zero returns `#[]`), `stop`, and `close`, and `pumpActive?` reports active ownership. A
non-owner lane, executor, or worker refuses `startPump` with `.busy` and nothing spawned; zero
capacity or a payload over 125 octets refuses with `.protocol`. While active the pump owns read
admission, so direct receives, `Socket` reads, and `Client.close` return `.busy`; its bounded
delivery mailbox pauses reads when full while still handling ping, peer close, and stop, a receive
deadline sends one keepalive ping, and `Pump.close` stops the pump before the ordinary client
close.

`bench/contracts/websocket-client-shape.sh` is the shape contract for the long-lived consumer
fixture: it runs `bench/scripts/run-websocket-client-bench.sh`, which compiles
`packages/websocket-leanin/check/fixtures/nats-shape-peer.c` and runs
`bench/scripts/websocket-client-fixture.lean` over loopback `127.0.0.1` in six fixed scenarios
(16-subscription, 128-message, 4-writer mailbox backpressure and coalescing; coalesced batch and
slice views; keepalive pump; peer close while the mailbox is full; stop-before-close; and bounded
close timeout), asserting output shape only and never measured values.

## Server

`packages/http-server-leanin` serves HTTP/1.1 and h2c HTTP/2 over LeanIn's runtime. The protocol
work stays in the core: `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1SinglePinnedBuffered`,
`serveH1CarrierGroupQueuedBuffered`, `serveH1CarrierGroupPinnedBuffered`, `serveH1SingleQueuedBuffered`,
`serveH1SinglePinnedStreaming`, `serveH1CarrierGroupPinnedDispatch`,
`serveH1CarrierGroupPinnedDispatchWithReport`, `serveH1CarrierGroupPinnedStreamingSink` and
`serveH1SinglePinnedStreamingSink` parse request heads and frame request bodies through the shared
`Http.H1` and `Http.Wire` code, dispatch a handler, and
reuse the `Http.Value` and `Http.Server.Response` types and the wire syntax the client uses;
`serveH2CarrierGroupPinnedStreaming`, its inline serving shape `serveH2CarrierGroupPinnedStreamingInline` (carrier-group/pinned/streaming/h2), and
the caller-owned `serveH2SinglePinnedStreaming` (single/pinned/streaming/h2) and their streaming-response-sink
siblings `serveH2CarrierGroupPinnedStreamingSink`, `serveH2CarrierGroupPinnedStreamingInlineSink` and
`serveH2SinglePinnedStreamingSink` serve h2c HTTP/2 through the pure
`Http.H2.Server` connection core. Each H2 route has a trailer-aware sibling entry point
(`serveH2CarrierGroupPinnedStreamingTrailers`,
`serveH2CarrierGroupPinnedStreamingInlineTrailers`,
`serveH2SinglePinnedStreamingTrailers`) taking an `H2TrailerStreamingHandler` over `H2Response`
(`head : Http.Server.Response`, `trailers : Array Http.Header := #[]`): nonempty trailers skip the
attested and prefetch fast paths and are handed through `Http.H2.Server.Event.responseTrailers` to
be framed by `encodeResponseTrailers` as a trailing HEADERS/CONTINUATION block carrying
`END_STREAM` after every buffered body DATA octet drains under flow control; pseudo-header or
connection-specific trailer fields, wrong-order or duplicate trailers blocks are typed
`.invalidEvent` refusals, a head-only response with nonempty trailers fails stream-local before
any response byte, and a reset, GOAWAY or connection failure discards pending trailers. Every
non-head-only trailer-free response uses uniform framing on both dispatch selections: each
non-empty source piece is emitted immediately as non-final DATA (zero-sized pieces skipped, no
lookahead), and completion emits one empty final DATA with `END_STREAM`; prefetch and attested
responses use the same wire framing while attested keeps zero source opens and one action batch.
`Http.H2.Server.maxResponsePendingBytes` (`65536`) bounds each stream's buffered unsent response
body, with `State.responsePendingBytes`/`State.responseCredit` exposing pending octets and
remaining credit; route response pumps slice each piece to the owner-granted credit through
`ServerEvent.responseCreditRequest` and a per-stream capacity-1 credit channel, stop pulling at
zero credit, and terminate on reset, GOAWAY or failure. A `.mailbox` route spawns one compiled
connection reader child on the owner lane feeding the connection event channel; an `.inline` route
uses a Pinned-native owner-lane connection loop reading through `PinnedConn.recvOnDeliverRoute`
or `PinnedConn.recvWithPinned` and writing through `PinnedConn.send`/`sendAll` with no fixed/eager
reader child or event channel (only off-owner completions lazily create the bounded targeted
`LaneHandoff.Mpsc` handoff ring and its reader child). Inline handlers still run one at a time on
the owner lane until return, while a non-fast inline streaming response's pump runs as an
owner-lane `BlockingPool.spawnBlockingDirect` continuation returning to the owner so independent
long-lived streams progress and the owner observes a peer reset during a live response.
Non-attested H2 response sources run on the route's H2
blocking pool at width `serveH2SharedPoolWidth = 16`; H1 routes keep their own width-4 pools.
`H2Options.inlineResponsePrefetch : Bool := false` and
`H2InlineOptions.inlineResponsePrefetch : Bool := false` opt non-attested inline response
delivery into the bounded inline HTTP/2 response fast path, whose public
`HttpServerLeanin.h2InlineResponseBufferLimit` (`4096`) bounds it. An eligible strict attested
eager response — `BodySource.eagerBytes?` present with declared `length` equal to its bytes' size,
at most `4096` octets, no `Trailer` header field (matched ASCII-case-insensitively), on a
non-head-only final response — is delivered from its attested bytes regardless of
`inlineResponsePrefetch`: on inline routes the owner lane steps its head and body as one action
batch with no reader open and no blocking-pool hop, and on `.mailbox` routes the stream worker
hands the attested body to the owner lane as one response batch event with no reader open or
blocking-pool hop. Otherwise, with the default `inlineResponsePrefetch := false`, every
non-attested inline response body source streams through the generic streaming machine:
`HEADERS` is written on the owner lane before the source is opened or pulled, an owner-lane pump
pulls the source to its terminal `.end` through `BlockingPool.spawnBlockingDirect` continuations
returning to the owner under the response pending credit bound and feeds each non-empty piece as
non-final DATA plus one empty final DATA with `END_STREAM` on the owner lane, including
known-small sources gated at `openReader` or first pull, and the owner observes a peer reset
during a live response. With `true`, a
non-attested response body source whose known exact `source.length` is at most `4096` and whose
response carries no `Trailer` header field is drained in one blocking-pool action and its
`HEADERS`/`CONTINUATION` and `DATA` events are stepped through the pure core as one action batch,
coalescing into one write batch where flow control permits; `true` is the caller's attestation
that response body sources on the route are safe to pre-read (do not block `openReader` or the
first `next`). Under peer flow-control backpressure, such as a zero or small initial stream send
window, an eligible response remains on its fast path: it handles only its declared body of at
most `4096` octets, buffers that bounded body in the pure core response body, writes `HEADERS`,
and withholds `DATA` until a peer `WINDOW_UPDATE` supplies send credit, preserving header and body
order with no loss; core flow control is never bypassed. Source-side gated or backpressured
sources stay on the streaming machine under the default `inlineResponsePrefetch := false` and in
ineligible-shape fallback, while `true` remains the caller's attestation that route sources are
safe to pre-read; no send window is bypassed. Head-only and bodyless responses send the head with
`END_STREAM` and never open their source. Unknown-length, over-limit, `Trailer`-header and
overrunning non-attested responses keep the existing streaming delivery machine under either
option value; an overrun first frames the head and pieces before the oversized piece in the
prefetch batch and then continues the streaming pump. On `.mailbox`, non-attested response sources
stream through the same credit-bounded uniform framing and ignore `inlineResponsePrefetch`, which
selects only the inline prefetch path for non-attested sources. A bodyless `.mailbox` request (head with `END_STREAM`) takes one direct
worker task with a constant `.end` body reader and no per-stream mailbox channel, work item,
pending queue or close drain, with its worker start deferred to the complete-frame-batch flush so
a same-batch reset retires the stream before the handler starts and concurrency across bodyless
streams is preserved; bodyful `.mailbox` requests keep the per-stream mailbox.
`serveH2CarrierGroupPinnedStreamingInline` and `serveH2SinglePinnedStreaming` map
`H2InlineOptions.inlineResponsePrefetch` into inline delivery; the public route signatures are
unchanged except for the two additive option fields. In `bench/ServeBench.lean`, the bench
handler's fixed 200-byte `BodySource.ofBytes` response is a strict attested eager response, so the
`h2-carrier-group-pinned-streaming-dispatch-inline`,
`h2-carrier-group-pinned-streaming-inline` and `h2-carrier-group-pinned-streaming` arms take the
attested fast path regardless of `inlineResponsePrefetch`; the inline arms set
`inlineResponsePrefetch := true` for non-attested sources, and default routes
(`inlineResponsePrefetch := false`) stream non-attested inline sources and ignore the option on
non-attested `.mailbox` sources. `serveH1CarrierGroupPinnedStreaming` and
`serveH1CarrierGroupPinnedStreamingUpgrade` run on LeanIn's
pinned group-carrier entrypoint: the caller supplies the executor, its own handler context, the
carrier count and the
address, and each accepted connection is a `PinnedConn` whose request pulls, handler work and
socket writes — and, on `serveH1CarrierGroupPinnedStreamingUpgrade`, a handover continuation — stay on that connection's owner
lane. A response body source's `openReader` and `next` run on the route-owned blocking pool, except
that an exact attested eager fixed response sends its head and body in one coalesced
`PinnedConn.sendAllOnDeliverRoute` batch on the owner lane without opening a reader or using the pool, an
eligible strict attested eager HTTP/2 response is delivered from its attested bytes without
opening a reader or using the pool (owner-lane action batch inline or one response batch event
under `.mailbox`), and an opted-in eligible non-attested inline HTTP/2 fast-path response drains
its source in one blocking-pool action while every other response keeps per-pull streaming; HTTP
framing and socket writes stay pinned. Pinned H1 connections read through `PinnedConn.recvWithPinned`
(direct receive) and write through `PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`
under the route's clock and per-call controls, while the HTTP/2 routes keep their compiled
connection reader child on `PinnedConn.recvWith?`: `serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1CarrierGroupPinnedBuffered`,
`serveH1SinglePinnedStreaming`, `serveH1CarrierGroupPinnedDispatchWithReport`
and `serveH1CarrierGroupPinnedDispatch` take an optional trailing `(readControls : ReadControls := {})`,
`serveH2CarrierGroupPinnedStreaming` takes
`H2Options.readControls` of the same type, and `serveH2CarrierGroupPinnedStreamingInline` and `serveH2SinglePinnedStreaming` take
`H2InlineOptions.readControls`. `ReadControls` carries optional `clock?`, `stop?`
and `readDeadline?` fields, and its empty default uses the route's own live clock with no per-call
deadline and no stop arm, preserving the existing read behavior. On the server routes they govern
the request-head read, the live request-body pull and `UpgradeChannel.recv` (including
`serveH1SinglePinnedStreaming`'s head and live body reads); on
`serveH1CarrierGroupPinnedBuffered` they govern the request-head and buffered body reads; `UpgradeChannel.recv`
uses the route's resolved clock and controls and throws named user errors for an expired, stopped
or closed receive, and the additive `UpgradeChannel.recvWith?` takes per-call
`LeanIn.Runtime.PinnedRecvControls` (default `{}`) on the channel's route clock and returns the
typed receive outcome unchanged. On `serveH2CarrierGroupPinnedStreaming`, `serveH2CarrierGroupPinnedStreamingInline` and `serveH2SinglePinnedStreaming` they govern the
connection reader, and
`DispatchOptions.stop?` remains route teardown only and is not a connection-read control.
The H1 and H2 streaming-response-sink sibling routes add an owner-lane response plan alongside the finite `BodySource` path: the runtime-neutral `Http.Server.StreamingResponseHead` and `Http.Server.ResponseSinkStatus` types; opaque `HttpServerLeanin.ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status`) with `PinnedResponsePlan`, `ResponsePlan`, `PinnedResponsePlanHandler`, `PinnedStreamingRequest`, `PinnedBodyRead` and `PinnedStreamingBodyReader`; and opaque `HttpServerLeanin.H2ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status` EAsync operations) with `H2ResponsePlan`, `H2ResponsePlanResult` and `H2ResponsePlanHandler`. A streaming plan commits and flushes its response head before the producer runs, provides backpressured ready/write pieces, end/trailers and waitClosed/cancel observation; H1 producers run on the owner lane and expose chunked request trailers through `PinnedStreamingRequest.body.next`, while H2 producers run off-owner through capacity-1 `StreamJob` paths on both dispatch selections, and no blocking-pool worker is pinned per idle or gated stream. `.finite` plans delegate to the existing eager, attested, prefetch, mailbox, credit and trailer-aware fast paths unchanged, and every existing route contract remains unchanged. The package contract `http-server-leanin-proxy-streaming-sink-contract` pins 1316 assertions across PS1–PS10 for head-flush/no-lookahead/pieces/trailers/cancel/finite parity, N=20 concurrency/no-pool, and bounded backpressure/credit/reset; the H1 single-pinned streaming contract pins 346 assertions across R1–R8 (R8 owner-lane/refusals/containment/stop-drain) and the H1 route fast-path contract pins 1135 assertions including R6 finite sink-route parity. The test-only consumer fixture `tests/proxy/ProxyStreamingFixtureCheck.lean` and the matched four-cell fixture benchmark under `bench/proxy` with `bench/contracts/proxy-streaming-shape.sh` compose the public streaming-sink and streaming-client primitives directly in application-shaped fixture code; they cover H1 request streaming/limits and the H2 bodyful deterministic finite 502 refusal with a bodyless control, report H2 request-body streaming/duplex as unsupported over the public primitives, ship no library proxy route, policy, or configuration, and the shape contract covers fixture/bench output only with measured values never asserted. The current opt-in H2 bodyful composition adds the trailing `(ownerLaneHandler : Bool := false)` parameter on `serveH2CarrierGroupPinnedStreamingSink` and the `H2BodyReader.toBodySource : H2BodyReader → IO Http.BodySource` off-owner pull adapter: a handler lifts the adapter, sets `Request.bodySource := some source`, and opens an upstream `.streaming` exchange to forward the live H2 request body incrementally, with response head/status/headers pass-through and concurrent request-body pumping (`.duplex` remains raw piece-level only). PX9 fixture rows cover H2-to-H1 and H2-to-H2 live forwarding, the head pass-through row, bodyless and default-gap controls, and downstream reset-mid-body scoping, using a dedicated test-only upstream-client executor lane separate from the single-worker server route executor; PX7 remains the default-dispatch gap/bodyless control.

`serveH1SinglePinnedBuffered` is the caller-owned route: it is called on the caller's `withCarrierLoop`
thread, binds and announces its own listener, places each admitted connection's body and completion
on that caller lane, reads the whole request body before dispatch, and drains the response body
before the head declares its size. It runs on LeanIn's single-owner direct route and schedules its
compiled connection body on worker 0's pinned lane, so a qualifying connection takes the direct
raw receive/send path; LeanIn's bare single-owner route stops accepting on the first body failure.
A refusal while serving one connection is contained to that connection: the required
`onBodyFailure` callback receives the error and the route keeps accepting (an error the callback
raises is the route's error). `serveH1SinglePinnedBuffered` is single/pinned/buffered/h1 on the five axes: one
caller-owned loop with 1 acceptor and 1 worker, the acceptor being worker 0 on that loop.

`serveH1CarrierGroupQueuedBuffered` serves HTTP/1.1 on the carrier-group/queued/buffered/h1 route. The caller
supplies the executor, its own generic handler context, `p` carriers, the address, a
`BufferedHandler Context` handler, optional `RequestLimits`, optional `count?`, `forceHandoff` and
`announce` startup controls, the required `onBodyFailure : IO.Error → IO Unit` callback, and
optional `onAccepted? : Option (Option Nat → IO Unit)`. Topology is `carrier-group` with `p`
workers = `p` carriers = `p` acceptors, one acceptor per carrier/worker sharing one group-bound
listener/port; placement is `queued` with rehome: for `p > 1`, each accepted fresh connection is
rehomed through public `Conn.rehome` to a target carrier's loop chosen round-robin from the other
carriers, and its buffered body and handler run inline on that target carrier's owner lane with a
per-connection delivery route installed (`Conn.setDelivery`, direct view when qualified and the
general fallback otherwise); `p = 1` runs the body on its own carrier's owner lane without rehome,
and on the v0.30.0 pinned group-listener path accepted connections are `pinned := true` so
`Io.directViewPlan` returns `none` and direct-slot counts record `hits=0` and `fallbacks=0`.
Handler contract is `buffered` over the `BufferedHandler` alias
(complete request body before dispatch, response body drained before the head declares its size);
protocol is `h1`. Request and response semantics match `serveH1SinglePinnedBuffered`: request-limits refusals,
keep-alive reuse, at most one final response per exchange, and a complete buffered response. A
per-connection failure is contained to that connection, reported once to `onBodyFailure`, and
the route keeps serving with result `.ok ()`; a callback error or a startup, accept, or close
failure surfaces in the route result. With `onAccepted? := some observe`, the accepting carrier
reads public `Conn.acceptedLoopId?` once before any rehome and passes that accepting-loop value to
`observe` on the target body lane; `none` performs no observation call. `p = 1` is one worker =
one carrier = one acceptor, the same route's single-carrier instance. Existing
`serveH1SinglePinnedBuffered` stays single/pinned/buffered/h1 for the historical matrix, and
`bench-serving --mode h1-carrier-group-queued-buffered` drives `serveH1CarrierGroupQueuedBuffered`;
the contract `http-server-leanin-h1-shared-group-contract` records 242 PASS assertions across
rows R1–R6 and G1, with G1 `queued-carrier-rehome-placement` pinning target-lane placement
(handler TID equals target-lane observer TID and differs from the accepting-loop ID).

`serveH1CarrierGroupPinnedBuffered` serves HTTP/1.1 on the carrier-group/pinned/buffered/h1 route. The
caller supplies the executor, its own generic handler context, `p` carriers, the address, a
`BufferedHandler Context` handler, optional `RequestLimits`, `count?`/`forceHandoff`/`announce`
startup controls, the required `onBodyFailure : IO.Error → IO Unit` callback, optional
`onAccepted? : Option (Option Nat → IO Unit)` and optional trailing
`(readControls : ReadControls := {})`. Topology is `carrier-group` with `p` workers = `p`
carriers = `p` acceptors, one acceptor per carrier/worker sharing one group-bound listener/port
(`p = 1` is its single-acceptor instance); placement is `pinned` on LeanIn's pinned group route
`Runtime.serveGroupCarriers` (`PinnedConn → Pinned Unit`), so each accepted connection's body,
request parsing, buffered request-body read, handler computation, buffered response
preparation/drain and response write stay on the accepting carrier's owner lane, with no queued
placement, no shared inject, no cross-carrier migration and no route-owned blocking pool; handler
contract is `buffered` over the `BufferedHandler` alias (complete request body before dispatch,
response body drained before the head declares its size); protocol is `h1`. The connection loop
runs directly in `Pinned` on the owner lane (not a compiled `recvWith?`/`sendAsync` machine):
it reads through `PinnedConn.recvWithPinned` under the resolved `ReadControls` and per-call
controls, writes response chunks through `PinnedConn.sendOnDeliverRoute` or one coalesced
`PinnedConn.sendAllOnDeliverRoute` batch, keeps per-connection state in one unpublished
`OwnerLaneCell` with `PinnedConn.liftIO` bookkeeping, and binds its handler owner context once
per connection so the handler's `EAsync` steps on that owner lane; unlike
`serveH1SinglePinnedBuffered`, it has no raw `Conn`/direct-view slot table. Buffered semantics match `serveH1SinglePinnedBuffered`, including `431`
head/trailer, `400` malformed or duplicate framing, `413` fixed body over cap and `501`
unsupported final coding refusals before the handler, keep-alive reuse, at most one final
response, informational `101` refused before any response byte, no handover, and
`204`/`205`/`HEAD`/no-body handling. A pending or connection-scoped failure is contained to its
connection: it closes with zero bytes when before a response, the exact `IO.Error` is reported
once to `onBodyFailure`, and the route keeps serving with result `.ok ()`; a callback error
propagates as the route's exact error, and startup, accept or close failures surface in the route
result. A synchronous or scheduled raw throw after handler outcome settlement becomes the route's
exact `.error` without calling `onBodyFailure`. Because there is no route-owned blocking pool,
buffered response-source drain and preparation run on the accepting owner lane, so a blocking
response-body producer occupies its accepting carrier. `onAccepted? := some observe` calls
`PinnedConn.acceptedLoopId?` once per accepted connection on its owner lane (`none` makes no
observation call and changes no serving semantics); `count?` bounds group accepts, `forceHandoff`
selects LeanIn's single-acceptor fallback, `announce` reports the bound address and listener route
once, and `readControls` governs the head and buffered body reads with an empty default using the
route's live clock, no per-read deadline and no stop arm. The focused scaling harness drives it as
`h1-carrier-group-pinned-buffered-n` (`bench-serving --mode h1-carrier-group-pinned-buffered --workers n`), and the contract
`http-server-leanin-h1-pinned-buffered-group-contract` pins 178 PASS assertions across rows R1–R7
with no measured values asserted.

`serveH1SingleQueuedBuffered` serves HTTP/1.1 on the single/queued/buffered/h1 route. The caller
supplies the `CarrierLoop`, an `Executor cap` with at least `n` workers, its own generic handler
context, `n`, the address, a `BufferedHandler Context` handler, optional `RequestLimits`, `count?`,
`announce` and `onAccepted?`, the required `onBodyFailure : IO.Error → IO Unit` callback, and
calls the route on the loop's owning thread inside `Runtime.withCarrierLoop`. Topology is `single`
with one dedicated acceptor on the caller-owned loop, and the count is `n` queued pool workers:
the acceptor is not one of the `n` pool workers because the caller-owned loop owner must keep
driving the loop (running handler callbacks on the acceptor thread or parking the loop would stall
it). Placement is `queued` with rehome: each accepted fresh connection is assigned round-robin
to a pool worker `w` in `0..n-1`, rehomed to that worker's carrier loop before any I/O through
`Conn.rehome`, and its body task is placed on that target worker's owner lane through
`Spawn.spawnOn`; the task publishes the target's home-lane delivery route on the connection,
installs a direct view when one qualifies, and drives the existing buffered connection machine
inline; body completion and refusal deliveries target the acceptor executor's worker-0 lane
through its installed home wake, falling back to its live owner-poll session. Handler contract
is `buffered` over the `BufferedHandler` alias, and protocol is `h1`. The route binds its
listener on the caller-owned loop with `Listener.bind`, announces once, runs one accept loop on a
route-owned single-worker acceptor executor through `Runtime.runOn`, and starts `n` pool carriers
at worker indices `0..n-1` on the caller's executor through `Runtime.startCarriersFrom`. Request
and response semantics reuse `serveH1SinglePinnedBuffered`'s
`serveSharedConnectionMachine`/`handleConnectionBuffered` machine (refusals `431`
head/trailer, `400` malformed/duplicate framing, `413` fixed body over cap, `501` unsupported
final coding, keep-alive reuse, at most one final response, informational `101` refused before
any response byte as a contained connection error reported once to `onBodyFailure` with zero
response bytes, no handover). A per-connection failure is contained: the connection closes, the
exact `IO.Error` is reported once to `onBodyFailure`, and the route keeps serving with result
`.ok ()`; a failure raised by `onBodyFailure` becomes the route's exact error and stops accepting,
and startup, accept or close failures surface in the route result. When `onAccepted?` is
`some observe`, the accepting carrier calls public `Conn.acceptedLoopId?` once on the acceptor
thread before any rehome and invokes `observe` with that cached value once on its pool body
worker; `none` performs no observation call and changes no serving semantics. `count?` bounds
admits, `announce` reports the bound address and listener route once, and `n = 0`, `n` greater
than the executor's worker count, an absent carrier loop, or a loop owned by another thread are
rejected with named `IO.userError`s before bind, announce or carrier start. The route stops and
joins its pool carriers, stops the acceptor executor, drains every admitted body, closes its
listener once, and returns the stopped `Carriers cap` capability with the serving outcome. No
`ServerContext` or client pool is exposed: the handler uses the caller's generic context and may
run on any pool worker, so a blocking handler occupies a pool worker rather than the acceptor
(`n = 1` serializes handlers; `n >= 2` can proceed on another pool worker). The focused scaling
harness drives it as `h1-single-queued-buffered-n` (`bench-serving --mode h1-single-queued-buffered --workers n`),
and the contract `http-server-leanin-h1-single-queued-contract` pins 215 PASS assertions across
rows R1–R7 with no measured values asserted.

`serveH1SinglePinnedStreaming` serves HTTP/1.1 on the single/pinned/streaming/h1 route. The caller
supplies its `CarrierLoop`, an `Executor cap`, its own generic handler context, the address, a
`PinnedStreamingHandler Context` handler, optional `RequestLimits`, `count?`, `announce` and `onAccepted?`,
the required `onBodyFailure : IO.Error → IO Unit` callback and optional trailing
`(readControls : ReadControls := {})`, and calls the route on the loop's owning thread
inside `Runtime.withCarrierLoop`; it returns
`IO (Except LeanIn.Runtime.PinnedServeFailure Unit)`. Topology is `single` with one acceptor on
the caller-owned loop and worker `0` on that same loop and thread (`n = 1`), placement is
`pinned`, handler contract is `streaming` over `PinnedStreamingHandler Context` with a live `PinnedRequest`
and incremental `PinnedBodyReader` cursor plus an optional streamed response body source, and
protocol is `h1`. The route adopts LeanIn's public `Runtime.servePinned`: the caller loop and
executor are checked before any bind, the listener is bound and announced on that loop, each
accepted connection launches non-blockingly as a `PinnedConn` body on worker `0`'s owner lane, and
the runtime owns typed pre-start refusals (`.nonOwner`, `.unregisteredThread`, `.stoppedLane`),
stop-safe drain and listener close-once. No carrier group, carriers, queued placement, `ServerContext`
or caller client pool is created or exposed; the route starts no loop and stops no executor.
Connection, request, body, handler, framing and send work stay on the owner lane: request reads
use `PinnedConn.recvWithPinned` and writes use
`PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`. A bodyless
request takes the lazy request-body cursor whose next observation is `.end` without allocating a
body cursor or owner-lane bookkeeping, and an exact attested eager fixed response sends its head
and body in one coalesced `PinnedConn.sendAllOnDeliverRoute` batch on the owner lane without
opening a reader or touching the width-4 blocking pool; a generic, mismatched, unknown-length,
chunked or close-delimited response source runs its `openReader` and `next` pulls on the
route-owned width-4 blocking pool.
Request limits, refusals (`431` head/field count, `400` malformed/duplicate framing, `413` fixed
body over cap before dispatch, `501` unsupported final coding, and streaming chunked body/trailer
caps), keep-alive reuse and response policy are `serveH1CarrierGroupPinnedStreaming`'s. A connection-scoped failure is
contained: it writes no response byte before commitment, closes the connection through
`PinnedConn.serve`'s close-on-exit lifetime, reports the exact `IO.Error` once to the required
`onBodyFailure` on the owner lane, and the route keeps serving with result `.ok ()`; a throw from
`onBodyFailure` stops accepting and returns `.error (.failed callbackError)`, and a throw from
`onAccepted?` returns `.error (.failed observeError)`. When an executor stop closes an awaited
operation in flight, that closed-settlement error is contained and reported once to `onBodyFailure`,
and the route still returns `.ok ()` after draining when no other error was recorded. Pool
shutdown runs once after the runtime result and its failure is never swallowed; with a successful
shutdown the runtime's result returns unchanged. `count?` bounds accepts, `announce` reports the
bound address and listener route once, `onAccepted? := some observe` calls
`PinnedConn.acceptedLoopId?` once per accepted connection on its owner lane (`none` makes no
observation call), and `readControls` governs the head and body reads with an empty default using
the route's own live clock, no per-read deadline and no stop arm. The focused scaling harness
drives it as `h1-single-pinned-streaming-1` (`bench-serving --mode h1-single-pinned-streaming --workers 1`), and the
contract `http-server-leanin-h1-single-pinned-streaming-contract` pins 346 PASS assertions across
rows R1–R8 (including R8 owner-lane/refusals/containment/stop-drain) with no measured values asserted.

The H1 routes also consume the attested eager fixed response capability. When a response body
source's `BodySource.eagerBytes?` bytes equal its declared `length` and the response is
fixed-length with a body, the pinned streaming, upgrade, dispatch inline/mailbox and buffered
routes serve those bytes without opening a reader; the pinned routes send the encoded head and
body in one coalesced `PinnedConn.sendAllOnDeliverRoute` batch on the owner lane, and the
buffered routes use the shared buffered exact-match shortcut while preserving drain-before-head,
declared-length validation, refusal policy and chunk assembly. Generic, mismatched,
unknown-length and gated sources keep head-first sending and blocking-pool streaming; HEAD and
no-body responses send the head alone and never open the source.
A bodyless request uses a lazy request-body cursor that reports `.end` without allocating a body
cursor or taking an owner-lane bookkeeping leaf, while a bodyful request keeps the live cursor.
Dispatch inline owner-lane bookkeeping uses fused owner-lane leaves and `OwnerLaneCell` state,
while the dispatch mailbox selection remains the merged base implementation (request state and
route counters under their base locks, `PinnedConn.awaitLeaf` result delivery, base mailbox job
code and drain loops) deferred on `#298`/`#302`/`#316`, preserving admission, cancellation,
teardown, report and FIFO semantics.
The package contract `http-server-leanin-h1-route-fastpath-contract` pins 1135 assertions including R6 finite streaming-response-sink route parity, fast/generic parity,
bodyless/bodyful cursor parity, fallback and error controls, and upgrade handover bytes.

The H1P owner-lane adoption on LeanIn `v0.30.0` satisfies the approved revision-11
acceptance criterion: the owner-lane eager/ready fast path is lock-free (no per-request
route/runtime mutex, condvar, global registry, stop-table lock or wake-all) for attested
eager/fixed response sources, already-buffered or parse-pending bodyless requests, and ready
owner-lane send/receive, with bounded targeted handoff only for gated or off-owner sources.
Sequential empty-buffer keep-alive fallback remains documented residual `#319`:
`std::mutex`/`lean_io_basemutex` lock `5.000/req` group streaming and `8.015/req` single streaming
(`5.000/req` dispatch inline), `Leaf.watchCancel` observer lock `8.000/req` wrapper-inclusive,
`pinnedTaken` `2/req`, and dispatch inline `Task.Cancel.new` allocating `2.000/req` `Std.Mutex`
cells downstream, with one stop-table registration/commit (`3.000/req`). Adverse rows disclosed:
pipelined group streaming Ir `+6.3%` and alloc `+11.5%`, pipelined single streaming Ir `+6.4%`
and alloc `+11.6%`, and dispatch inline pipelined throughput `-22.9%`. Sequential paired
throughput ratios are `1.042x` group streaming, `1.043x` single streaming, `1.366x` dispatch
inline, `1.230x` dispatch mailbox (deferred baseline) and `1.962x` pinned buffered, with
callgrind sequential Ir
`-26.9%`/`-27.5%`/`-49.1%`. The dispatch mailbox selection remains deferred on `#298`/`#302`/`#316`
and is not claimed lock-free or faster. `http-server-leanin-h1-fastpath-adoption-contract` records
412 assertions (`412 PASS / 0 FAIL`) with base `c8f963d` red on its own `pinnedTaken` assertions;
paired parameters are h2load `-n 2000 -c 4`, 3 rounds, warmup 500, workers=1, and the pipelined
external Node client `N=10000`. The evidence, units and limits are recorded in
`docs/PERFORMANCE.md` under **Recorded H1P owner-lane adoption (LeanIn v0.30.0)**. The H1Q queued
placement and rehome verification is recorded under **Recorded H1Q queued placement and rehome
(LeanIn v0.30.0)**; the v0.27.0 streaming proxy primitives and test-only fixture, WebSocket client
surface, and client work are recorded under **Recorded v0.27.0 streaming proxy primitives and
fixture (LeanIn v0.30.0)**, **Recorded v0.27.0 WebSocket client surface (LeanIn v0.30.0)**, and
**Recorded v0.27.0 client work (LeanIn v0.30.0)**. Current scope rulings and open follow-ups are
recorded under **Scope rulings and open follow-ups**: mailbox route adoption and speedups remain
deferred (`#298` option 2+1 / scope ruling, `#302`/`#316`) with existing merged mailbox rows
preserved and not claimed lock-free or faster; `#319` remains the sequential/non-eager residual;
the H2 downstream request-body streaming/duplex composition gap (`#235`) is now covered by the
opt-in `serveH2CarrierGroupPinnedStreamingSink` `ownerLaneHandler` parameter and
`H2BodyReader.toBodySource` adapter described above, while default `.mailbox` dispatch and `.inline`
whole-body buffering remain unchanged; unmatched-thread rows are diagnostic-only and matched-thread rows are the only accepted
Node/hyper comparison; LeanIn `v0.34.0` is the current pin and carries the `#315`/`#316`
teardown fixes and `#319`/`#298`/`#302` bounded fast paths under **Recorded LeanIn v0.34.0 pin
adoption and runtime verification**.

The final v0.27.0 matched-thread reference instance and its partial-coverage limits are recorded in
`docs/PERFORMANCE.md` under **Recorded v0.27.0 matched-thread reference instance (LeanIn
v0.34.0)**, with the H1 reference verification in `bench/scripts/H1-VERIFICATION.md` under
**Recorded v0.27.0 reference-instance H1 verification (LeanIn v0.34.0)**.

`serveH1CarrierGroupPinnedDispatch` serves HTTP/1.1 through a `DispatchSelection`: `.inline` gives the handler the
connection's owner lane and `serveH1CarrierGroupPinnedStreaming`'s pipeline, refusal, limits, framing, reuse and handler-error
behavior, while `.mailbox` buffers the request body on the owner lane and offers the handler
computation to a `RequestMailbox`'s bounded `Mailbox`, suspending the connection until the outcome
returns without parking its lane. A failed mailbox handler computation closes only its connection
without a response byte and calls the required `onHandlerFailure`, leaving the route serving.
`DispatchOptions.admission?` bounds connections currently being served at the accept boundary by
occupancy, and the request's `lane?` is the serving lane identity, constant across a keep-alive
session. `serveH1CarrierGroupPinnedDispatch` owns its teardown: one ticket per dispatched request covers handler
execution through its response write or no-response close decision, and teardown is claimed
first-wins by the optional `DispatchOptions.stop?` token (fired with `LeanIn.Task.Cancel.cancel`),
an actual inline handler failure, or natural group return. The route stops accepting handlers,
closes the handler drain under `DispatchOptions.teardown` (`.settle` is the lossless default that
waits every ticket without cancelling, `.abort` requests cancellation once, and `.cancelAfter`
cancels at the caller-supplied `Clock`'s deadline without reading a live clock), shuts a
`.mailbox` selection's mailbox down, shuts and waits for the blocking pool, and observes the
group's connection drain. `serveH1CarrierGroupPinnedDispatchWithReport` takes the same parameters and returns the
`DispatchReport` beside the same pair result: on a normal return, the terminal `CloseOutcome`,
one `StepRecord` per step in the fixed order `stopAccepting`, `drainHandlers`, `closeMailboxes`,
`closeBlockingPool`, `waitConnections`, the group and handler `Drain.Report` values, first-wins
`HandlerCounts`, `refusedConnections`, and `mailbox?` — the `MailboxCloseReport` for a clean
`.mailbox` close, `none` for inline or a failed `closeMailboxes` step. A startup failure throws
the outer `IO.Error` after best-effort cleanup and returns no report. `DispatchOptions.stop?`
stops route admission and handlers, not LeanIn's listener: a connection accepted after stop is
closed at the route boundary with zero request or response bytes and counted in
`refusedConnections`, a request read on an accepted connection after stop is refused with zero
response bytes and counted in `handlerOutcomes.refused`, and the listener ends only on `count?`
exhaustion, a first handler error or executor stop. `DispatchRequest.cancel?` and
`BufferedRequest.cancel?` carry a
per-request cooperative token minted per handler dispatch, observed with `Task.Cancel.isSet` or
`Task.Cancel.watch`; the route fires it with `Task.Cancel.cancel` and also cancels a running
mailbox handler's task with `Task.Task.cancel`. Inline handlers that ignore cancellation keep
their ticket unsettled and close waits for it; with the default `readControls`, an idle keep-alive
connection parked in a request read is not interrupted (a supplied `readControls.stop?` or
`readControls.readDeadline?` applies to those reads); and a blocking-pool response-body producer
that never returns keeps its response write, ticket and pool wait open.

`serveH2CarrierGroupPinnedStreaming` serves h2c HTTP/2 on LeanIn's pinned group-carrier entrypoint. One accepted `PinnedConn`
owns the protocol on its owner lane: it answers the client connection preface and initial SETTINGS
with the server's SETTINGS and a SETTINGS acknowledgement, reads its connection bytes through
`PinnedConn.recvWith?` under `H2Options.readControls` (default `{}`, the same `ReadControls`
fields) and routes frames in wire order through the pure `Http.H2.Server` core, and writes every frame the core emits. Under `.mailbox` a compiled reader
child spawned on the connection's owner lane awaits `PinnedConn.recvWith?` under the route's clock
and read controls and forwards octets through the connection's event channel; under `.inline` a
Pinned-native owner-lane connection loop reads directly through `PinnedConn.recvOnDeliverRoute`
(default) or `PinnedConn.recvWithPinned` (caller read controls) and writes through
`PinnedConn.send`/`sendAll`, with no fixed/eager reader child or event channel (only off-owner
completions lazily create the bounded targeted `LaneHandoff.Mpsc` handoff ring and its reader
child). Each stream's handler work is
dispatched per `H2Options.dispatch`: under the default
`.mailbox`, a bodyful request's handler work goes through its own bounded mailbox with one
receiving computation and `trySend`-only offers — a stalled worker withholds that stream's
receive credit while sibling streams complete — while a bodyless request (head with `END_STREAM`)
gets one direct worker task, a constant `.end` body reader and no per-stream mailbox channel,
work item, pending queue or close drain, with its start deferred to the complete-frame-batch flush
so a same-batch reset retires it before the handler starts and concurrency across bodyless streams
is preserved; under `.inline`, the handler computation runs on the connection's owner lane with no
mailbox channel or stream worker, and after a handler returns a non-fast streaming response its
body pump runs as an owner-lane `BlockingPool.spawnBlockingDirect` continuation returning to the
owner so the owner observes a peer reset or GOAWAY during a live response and stops the pump.
Body pieces carry cumulative
stream offsets asserted for contiguity, and non-attested response body sources' IO runs on the
route's H2 blocking pool at `serveH2SharedPoolWidth = 16`; every non-head-only trailer-free
response uses uniform non-final DATA plus one empty final DATA `END_STREAM` framing, and every
streaming response pump is credit-bounded by `Http.H2.Server.maxResponsePendingBytes` (65536)
through `State.responseCredit` and a per-stream capacity-1 credit channel. The trailer-aware
sibling `serveH2CarrierGroupPinnedStreamingTrailers` takes an `H2TrailerStreamingHandler` over
`H2Response` and sends nonempty trailers as a trailing HEADERS block with `END_STREAM` after the
body drains. An
eligible strict attested eager response — `BodySource.eagerBytes?` present with declared `length`
equal to its bytes' size, at most `HttpServerLeanin.h2InlineResponseBufferLimit` (`4096`), no
`Trailer` header field and non-head-only final response — is delivered from its attested bytes
regardless of `inlineResponsePrefetch`, as an owner-lane action batch on inline routes or one
response batch event from the stream worker on `.mailbox`, with no reader open or blocking-pool
hop. Inline response delivery is gated by `H2Options.inlineResponsePrefetch : Bool := false` for
non-attested sources: with the default `false`, every non-attested inline response body source
streams through the generic streaming machine (`HEADERS` written on the owner lane before opening
or pulling, owner-lane pump feeding non-final DATA per non-empty piece and one empty final DATA
`END_STREAM` through `BlockingPool.spawnBlockingDirect` continuations returning to the owner
under the response pending credit bound); with `true`, a non-attested response whose
known exact `source.length` is at most `4096` and whose response carries no `Trailer` header field
is drained in one blocking-pool action and stepped as one write batch where flow control permits. Under peer flow-control
backpressure, such as a zero or small initial stream send window, an eligible response remains on
its bounded fast path: it handles only its declared body of at most `4096` octets, buffers that
bounded body in the pure core response body, writes `HEADERS`, and withholds `DATA` until a peer
`WINDOW_UPDATE` supplies send credit, preserving header and body order with no loss; core flow
control is never bypassed. Source-side gated or backpressured sources stay on the streaming
machine under the default `inlineResponsePrefetch := false` and in ineligible-shape fallback,
while `true` remains the caller's attestation that route sources are safe to pre-read; no send
window is bypassed. `inlineResponsePrefetch` is ignored under `.mailbox` for non-attested response
sources, whose generic streaming response machine uses the same credit-bounded uniform framing
and off-owner mailbox body pump behavior, and `true` is the caller's attestation
that non-attested response body sources on the route are safe to pre-read. A stream-local handler or response-policy failure before any response byte
resets only that stream (`RST_STREAM` INTERNAL_ERROR); a failure after the response head has
started (including a response body-source failure), a malformed or oversized header block, or a
flow-control or frame refusal ends the connection with a GOAWAY carrying the mapped RFC 9113
error code before closing. The required `onFailure` callback receives every stream-scoped and
connection-scoped failure, and fires on every connection end — a transport-closed row plus one row
per active stream on a normal disconnect — so callers do not treat disconnect noise as faults.
On the five axes `serveH2CarrierGroupPinnedStreaming` is carrier-group/pinned/streaming/h2 with `n` workers = `n` carriers =
`n` acceptors, one per carrier/worker. Optional trailing `onAccepted? : Option (Option Nat → IO Unit) := none` observes accepted connections through public `PinnedConn.acceptedLoopId?` on each
connection's owner lane; `none` performs no observation call.

`serveH2CarrierGroupPinnedStreamingInline` is the inline serving shape: it takes the same executor, caller handler
context, carrier count `p`, address, `H2StreamingHandler Context`, required `onFailure` and
`count?`/`forceHandoff`/`announce` startup controls as `serveH2CarrierGroupPinnedStreaming`, with `H2InlineOptions` carrying
the advertised `serverSettings`, the connection reader's `readControls` (default `{}`), and
`inlineResponsePrefetch : Bool := false`.
The group accepts on `p` carriers and each accepted connection is a `PinnedConn` handled on its
accepting carrier's owner lane; dispatch is fixed `.inline`, so each stream's handler runs on its
connection's owner lane with no per-stream mailbox channel, worker computation or channel work
item, and handler execution is serialized per connection. The trailer-aware sibling
`serveH2CarrierGroupPinnedStreamingInlineTrailers` takes an `H2TrailerStreamingHandler` over
`H2Response`; the Pinned-native owner-lane connection loop, writer, body cursors, failure policy,
non-attested blocking-pool response sources (width `serveH2SharedPoolWidth = 16`), uniform
framing, credit-bounded pumps, stage instrument and startup controls are
`serveH2CarrierGroupPinnedStreaming`'s unchanged; non-fast streaming inline response pumps run as
owner-lane `BlockingPool.spawnBlockingDirect` continuations returning to the owner so the owner
observes a peer reset during a live response and independent long-lived streams progress, with no
fixed/eager reader child or event channel (only off-owner completions lazily create the bounded
targeted `LaneHandoff.Mpsc` handoff ring and its reader child). `serveH2CarrierGroupPinnedStreamingInline` maps
`H2InlineOptions.inlineResponsePrefetch` into inline delivery for non-attested sources: an
eligible strict attested eager response is delivered from its attested bytes on the owner lane
regardless of the option; otherwise, with the default `false`, every non-attested inline response
body source streams through the generic streaming machine (`HEADERS` on the owner lane before
opening or pulling, owner-lane pump feeding non-final DATA per non-empty piece and one empty final
DATA `END_STREAM` through `BlockingPool.spawnBlockingDirect` continuations returning to the owner
under the response pending credit bound); with `true`,
the shared inline response fast path drains a non-attested known-length body source of at most
`HttpServerLeanin.h2InlineResponseBufferLimit` (`4096`) octets whose response carries no `Trailer`
header field in one blocking-pool action and steps its `HEADERS`/`CONTINUATION` and `DATA` frames
into one write batch where flow control allows; head-only and bodyless responses send the head with
`END_STREAM` and never open their source, unknown-length, over-limit, `Trailer`-header and
overrunning non-attested responses stream as before, and `true` is the caller's attestation that
non-attested response body sources on the route are safe to pre-read. Under peer flow-control backpressure,
such as a zero or small initial stream send window, an eligible opted-in response remains on the
bounded fast path: it drains only its declared body of at most `4096` octets, buffers that bounded
body in the pure core response body, writes `HEADERS`, and withholds `DATA` until a peer
`WINDOW_UPDATE` supplies send credit, preserving header and body order with no loss; core flow
control is never bypassed. Source-side gated or backpressured sources stay on the streaming
machine under the default `inlineResponsePrefetch := false` and in ineligible-shape fallback,
while `true` remains the caller's attestation that route sources are safe to pre-read; no send
window is bypassed. `serveH2CarrierGroupPinnedStreaming` keeps its existing behavior
when `onAccepted?` is `none` (its optional trailing observer), and the public route signatures
are unchanged except for the two additive option fields. On
the five axes `serveH2CarrierGroupPinnedStreamingInline` is carrier-group/pinned/streaming/h2 with `n` workers = `n`
carriers = `n` acceptors, one per carrier/worker, and it is the route the focused `h2-carrier-group-pinned-streaming-inline-n`
arms drive (`bench-serving --mode h2-carrier-group-pinned-streaming-inline --workers n`). Its optional trailing
`onAccepted? : Option (Option Nat → IO Unit) := none` observes accepted connections through
`PinnedConn.acceptedLoopId?` on each connection's owner lane; `none` performs no observation
call.

`serveH2SinglePinnedStreaming` is the caller-owned h2c route on LeanIn `v0.30.0`'s public `Runtime.servePinned`.
The caller supplies its own `CarrierLoop`, executor, handler context, address, `H2StreamingHandler Context`
and required `onFailure`, with `H2InlineOptions` (`serverSettings`, `readControls`, fixed
`.inline` dispatch, and `inlineResponsePrefetch : Bool := false`), `count?` and `announce`, and
the route returns
`IO (Except LeanIn.Runtime.PinnedServeFailure Unit)` unchanged. The trailer-aware sibling
`serveH2SinglePinnedStreamingTrailers` takes an `H2TrailerStreamingHandler` over `H2Response`.
`Runtime.servePinned` accepts on
the caller's loop with `count?`/announce/close-once rollback and stop-safe drain and launches each
accepted `PinnedConn` body non-blockingly on the accepting worker's owner lane with pinned delivery
installed; typed `PinnedServeRefusal` (`.nonOwner`, `.unregisteredThread`, `.stoppedLane`) and
`PinnedServeFailure` (`.refused`, `.failed`) pass through unchanged. The connection core is
`serveH2CarrierGroupPinnedStreaming`'s with fixed `.inline`; its Pinned-native owner-lane
connection loop reads through `PinnedConn.recvOnDeliverRoute` or `PinnedConn.recvWithPinned` and
writes through `PinnedConn.send`/`sendAll`, non-fast inline streaming response pumps run as
owner-lane `BlockingPool.spawnBlockingDirect` continuations returning to the owner so the owner
observes a peer reset during a live response, every non-head-only trailer-free response uses
uniform non-final DATA plus one empty final DATA `END_STREAM` framing, and every streaming pump is
credit-bounded by `Http.H2.Server.maxResponsePendingBytes`. It maps
`H2InlineOptions.inlineResponsePrefetch` into
inline delivery for non-attested sources: an eligible strict attested eager response is delivered
from its attested bytes on the owner lane regardless of the option; otherwise, with the default
`false`, every non-attested inline response body source streams through the generic streaming
machine (`HEADERS` on the owner lane before opening or pulling, owner-lane pump feeding non-final
DATA per non-empty piece and one empty final DATA `END_STREAM` through
`BlockingPool.spawnBlockingDirect` continuations returning to the owner); with `true`, it shares the bounded
inline response fast path (`h2InlineResponseBufferLimit`, 4096) for eligible known-length
non-`Trailer` non-attested response bodies while other responses keep streaming, and `true` is
the caller's attestation that response body sources on the route are safe to pre-read; the public
route signature is unchanged except for the additive option fields. The route owns and shuts down its response-source blocking pool
(width `serveH2SharedPoolWidth` = 16, `shutdownAndWait` waits for every worker and is unbounded if
a job never returns) and reads the diagnostic `H2_STAGE_INSTRUMENT` as
`serveH2CarrierGroupPinnedStreaming` does. On executor stop, registered pinned
awaits close with `LeanIn.Runtime.pinnedClosedMessage`; the route stays in flight while an
admitted body is parked and returns
`.error (.failed (.userError LeanIn.Runtime.pinnedClosedMessage))` after its terminal, with no
response written and an empty `onFailure` register. Stream-local failure callback rows are pinned
for the unchanged connection core by `http-server-leanin-h2-shared-serve-contract` and
`http-server-leanin-h2-failure-contract`, the inline HTTP/2 response fast-path opt-in fast and
fallback rows, H2FP1–H2FP20 attested inline and mailbox rows and immediate-data/no-lookahead
uniform framing, H2FP21–H2FP23 inline owner-lane/v0.30 rows (synchronous fast path,
deferred-handler bounded handoff, gated prefetch/default-false generic/reset-during-pull
fallbacks, and eager/controlled-read path with pre-fired read-control stop), default-false
streaming rows
(including known-small sources gated at `openReader` or first pull delivering `HEADERS` while the
gate is held), and the non-attested `.mailbox` control by
`http-server-leanin-h2-inline-fastpath-contract`, the bodyless mailbox rows in the dispatch,
reset-drain, failure, credit and body-order contracts, and the caller-owned serve
contract pins the connection callback rows and the empty register under executor stop; blocking-pool shutdown and the
stage-instrument dump are inherited implementation and diagnostic behavior rather than assertions
of the new check. `Runtime.serveShared` still publishes its delivery route
before the body runs (the direct-view branch installs it before the handler; the fallback
`Conn.serveBody` publishes it in its first step), and `Conn.servePinned` still refuses an
already-served connection through its one-shot `Conn.setDelivery` with the already-served message,
and `Runtime.servePinnedJoin` remains fixed-count batch join only, so the package's
`http-server-leanin-h2-shared-serve-contract` runtime-prerequisite row remains valid. On the
five axes `serveH2SinglePinnedStreaming` is single/pinned/streaming/h2: 1 acceptor on the caller loop and worker
index 0. It is not a scaling arm of the focused harness and takes no `onAccepted?` parameter.

Inline HTTP/2 connection overhead. Under `.mailbox` dispatch
(`serveH2CarrierGroupPinnedStreaming` with `.mailbox`), a compiled reader child spawned on the
connection's owner lane awaits `PinnedConn.recvWith?` under the route's clock and read controls
and forwards octets through the connection's event channel; under `.inline` dispatch
(`serveH2CarrierGroupPinnedStreaming` with `.inline`, `serveH2CarrierGroupPinnedStreamingInline`,
and `serveH2SinglePinnedStreaming`), a Pinned-native owner-lane connection loop reads directly
through `PinnedConn.recvOnDeliverRoute` (default) or `PinnedConn.recvWithPinned` (caller read
controls) and writes through `PinnedConn.send`/`sendAll` with no fixed/eager reader child or event
channel (only off-owner completions lazily create the bounded targeted `LaneHandoff.Mpsc` handoff
ring and its reader child). Inline handlers still run one at a time on the owner lane until
return, while a non-fast inline streaming response's body pump runs as an owner-lane
`BlockingPool.spawnBlockingDirect` continuation returning to the owner so the owner observes a
peer reset during a live response. Owner-lane synchronous head, body, trailers, publish and
inline-work bookkeeping actions run in step in the owner-lane step rather than as stop-registered
awaited operations. The inline request body
cursor is lazy: a bodyless `initialEndStream` cursor holds no progress ref and reports `.end`
directly, while a request with a body owns one cursor-owned progress ref whose state is created on
first pull; inline consumption advances by a head index without array copies, and buffer
append/drop avoid copies when the buffer is empty or wholly consumed. The diagnostic
`H2_STAGE_INSTRUMENT` writes one 23-field `h2-stage` record per sampled request: `request`,
`connection`, `stream`, `accept`, `read`, `decode`, `stream-open`, `handler-start`, `handler-done`,
`response-encode`, `write-complete`, `spawns`, `channel`, `outcome-awaits`, `locks`, `waits`,
`wake-alls`, `owner-stops`, `targeted-wakes`, `ring`, `sync-handlers`, `deferred-handlers`. The
`spawns` and `channel` fields are structural crossing counts: an attested eager or head-only
inline request sample reports `spawns=0` and `channel=0`, and a non-attested inline streaming
response keeps `spawns=0` and `channel=0` through its owner-lane pump, with
`outcome-awaits`/`ring`/`targeted-wakes` reporting blocking-pool continuations and handoff wakes
where they occur; `locks`, `waits` and `wake-alls` count H2 route-level
lock/condition-variable/wake-all operations instrumented by the route (not LeanIn-internal
runtime work, which is measured externally) and report zero on the eager inline path;
`owner-stops` counts connection owner-lane stop/handoff registrations made by route deferred
handoffs, `targeted-wakes` counts owner-lane targeted handoff completions, `ring` counts entries
placed through the connection's bounded targeted handoff queue and blocking-completion handoffs,
and `sync-handlers`/`deferred-handlers` count inline handlers completing on their first
synchronous step or suspending into the bounded owner-lane handoff. A `.mailbox` bodyless request
sample records `spawns=1` and
`channel=1` when its response is an eligible attested eager source, `spawns=4` and `channel=5`
for a non-attested streaming response, `spawns=0` and `channel=0` when reset retires it before its
worker starts, `spawns=1` and `channel=0` for a reset after handler start or an active-stream
`failAll` row, `spawns=1` and `channel=1` for a bodyless handler failure, and a bodyful mailbox
control records `spawns>=1` and `channel>=1`. Non-attested response body sources run on the
route's H2 blocking pool at width `serveH2SharedPoolWidth` (16) (one blocking-pool action for an
eligible opted-in `inlineResponsePrefetch := true` response, per-pull streaming otherwise),
while an eligible strict attested eager response is delivered from its attested bytes without a
reader open or blocking-pool hop. The inline path adopts LeanIn v0.30.0's eager owner-lane read
(`recvOnDeliverRoute` default, `recvWithPinned` with caller controls), `PinnedConn.state` sticky
snapshot and direct owner-lane sends; `readEvent` is not used for the default read because its
fallback delegates to `recvAsync`'s mutex/condvar arbiter, and the inline bounded handoff ring
remains `LaneHandoff.Mpsc` rather than the single-producer `StreamJob`, while P2 keeps its
per-stream capacity-1 `StreamJob` sink queue. The approved inline owner-lane acceptance scope is
the eager/ready fast path: attested eager/fixed response sources, already-buffered or bodyless
requests, and ready owner-lane send/receive carry no per-request route/runtime mutex, condvar,
global registry/stop-table lock, or wake-all, with bounded owner-targeted handoff only for
gated/off-owner work. Sequential empty-buffer receive fallback remains a documented residual
(#319): stop-registration/commit basemutex ~5/req, global `Leaf.watchCancel` observer locks (3/req,
8 wrapper-inclusive), `pinnedTaken` 2/req, and downstream inline `Task.Cancel.new` token-mint
allocations (2 `Std.Mutex` allocs/req, downstream); H2 non-eager `pthread_mutex` and
`CarrierLoop.notePoll` costs remain (`pthread_mutex_lock` increment 0.381/req; `CarrierLoop.notePoll`
increment 0.127/req, floor 3). Adverse rows are disclosed: inline allocator calls/req 1138.93→1195.36
and dispatch-inline 1151.93→1195.05 (with
Ir/req 196,155.1→141,093.3 and 198,503.8→141,050.6). Mailbox route adoption and speedups remain
deferred (#302/#298/#316) and are not claimed lock-free. No strict lock-free
sequential-empty-buffer, zero-allocation, or speedup claim is made. The
awaited handler computation, blocking-pool response action and controlled
`PinnedConn.recvWithPinned` reads remain pinned route awaits with LeanIn `v0.30.0` stop
registration and carrier wake. Paired workstation measurement at LeanIn `v0.26.1` under
`MemoryMax=6G`, `MemorySwapMax=0`, and `CPUQuota=400%` (`nproc=4`) recorded median `h2-carrier-group-pinned-streaming-inline-n`
req/s changes of +40.36% (n=1), +81.52% (n=2), +139.72% (n=4), and +89.93% (n=8), with n=8 still
CPU-bound near the 4-core cap (4 connections on 4 carriers, server CPU near 3.9 cores); callgrind
total Ir fell 24.16% (`h2-carrier-group-pinned-streaming-inline`) and 24.30% (`h2-carrier-group-pinned-streaming-dispatch-inline`), and inline stage `spawns` fell from 1
to 0. Values are recorded, never asserted; raw rows, construction, limits, and cadence are in
`docs/PERFORMANCE.md` under **Recorded workstation development-loop HTTP/2 inline connection
overhead measurement (LeanIn v0.26.1)**. The focused structural contract
`bench/contracts/h2-inline-overhead.sh` pins inline `spawns=0` and `channel=0` against the mailbox
`h2-carrier-group-pinned-streaming` control with no timing or throughput assertion.

`RequestLimits` bounds request-head bytes and fields, chunked-trailer fields, and, optionally,
decoded request-body octets. An over-limit request head receives `431` before the handler runs;
a declared fixed body over its cap receives `413`. A chunked body over its cap closes without a
status. An over-limit trailer gets `431` before dispatch on `serveH1SinglePinnedBuffered`; on streaming `serveH1CarrierGroupPinnedStreaming`,
the handler has already dispatched, so the connection closes without a status. The core routes
close the connection on a request-head refusal: malformed framing is `400`, and `501` applies
only when a final `chunked` transfer coding follows a coding this server does not implement. A
list without final `chunked` or with an earlier `chunked` receives `400`. Malformed chunked-body
framing is a body-read error, not a `400` request-head refusal. A connection is reused only for
two HTTP/1.1 messages that neither side marks `Connection: close`.

`serveH1SinglePinnedBuffered` takes a `ServerContext` built from the loop and executor created with
`Runtime.withCarrierLoop` and is called directly on that loop's owning thread with the address, the
`count?` bound, and an `announce` callback; it binds and announces its own listener and returns
with its serving result. `StdHandler` and `Compat` keep taking the listener the caller binds
and are started with `Runtime.runOn` on that same pair, passing it to
`Runtime.serveUntilStopped`. The loop, executor, context and pool stay inside the
`withCarrierLoop` continuation, and `ServerContext` carries the
`TransportLeanin.sharedPooledPool` built for exactly that loop and executor, so a `serveH1SinglePinnedBuffered`
handler reaches an upstream through `context.pool` on the serving loop without a nested
`Runtime.withCarrierLoop`. The handler enters on the caller's worker-0 lane and can perform a
`context.pool.sendBounded` exchange: on the supplied loop's owner thread the shared pool pins the
owner-sensitive program to worker 0's lane and drives the loop only until the operation completes,
and a caller that owns no carrier loop may also call it while the application keeps worker 0 and
the loop actively driven. A caller that owns a different loop is refused, and a LeanIn carrier
worker is not a supported caller. No caller-thread affinity is promised for code resumed after
that pool call, for the `onBodyFailure` callback, or for the response source. A handler that
directly re-enters `Runtime.runOn` for its own client exchange is not a claimed use case. The
pinned routes
take no `ServerContext`; their handler receives the caller's own context value, and no
owner-pinned `Context.pool` is exposed.

`serveH1CarrierGroupPinnedDispatch` is a pinned group-carrier route with a dispatch seam: per accepted connection a
required `DispatchSelection` chooses between inline execution on the connection's owner lane and
a bounded dispatch mailbox. A mailbox job runs as a runtime computation off the connection's
lane (`IO` is lifted into it) after the route has buffered the request body on the owner lane;
the connection awaits the offered job's outcome in `PinnedConn.awaitLeaf` and never parks its
lane. A mailbox offer is non-blocking: each mailbox is a bounded queue over
`LeanIn.Runtime.LaneHandoff.Mpsc` woken by a `LeanIn.Runtime.SharedWake` registration, and
`Mailbox` is opaque over that implementation; when every mailbox is full the job enters the
withheld queue and is re-offered once a drain frees room, so a full mailbox withholds that
connection without enqueueing a job. `MailboxLaneHandoffContract` pins the dispatch mailbox's
public behavior. An exact attested eager fixed response is sent on the owner lane without opening
a reader; a generic, mismatched, unknown-length or gated response source runs its
`openReader`/`next` work on the route's blocking pool, a HEAD or no-body response writes the head
alone and never opens its source, and the dispatch seam does not depend on how a handler is
written. The inline selection's owner-lane bookkeeping steps are fused using `OwnerLaneCell`
state and atomics while preserving admission, cancellation, teardown, report and FIFO semantics.
The mailbox selection remains the merged base implementation (request state and route counters
under their base locks, `PinnedConn.awaitLeaf` result delivery, and base mailbox job code and
drain loops) and is deferred on `#298`/`#302`/`#316`; it is not claimed lock-free or faster. The route's
teardown closes a `.mailbox` selection's mailbox through `Mailbox.shutdown`, which refuses later
offers with a named `IO.userError`, drains every queued and withheld job without dropping any,
seals each mailbox queue and waits for every drain loop to exit, and reports `loopsStopped` and
`withheldDrained`; `Mailbox.counts` and clock-free `Mailbox.waitFor` observe `admitted`,
`withheld`, `running` and `completed`, and `Mailbox.closeChannels` is the non-waiting close for
the pre-carrier startup-error path. The
[package README](packages/http-server-leanin/README.md) documents the selection shape and the
route's contracts.

Two compatibility routes serve `Std.Http`-shaped handlers. `HttpServerLeanin.StdHandler` is the
streaming route: its handler has the `Std.Http.Server` request and response shape, its
`onContinue` decides `100-continue`, request head, framing, keep-alive and interim decisions stay
with the package-local compatibility driver on the pinned v0.9.2 behavior, and a `Date` is
generated when the response carries none. `HttpServerLeanin.Compat` is the buffered route: it
serves a stock `Std.Http.Server.Handler` after reading the whole request body, generates no `Date`,
and does not consult the stock `onContinue` or `onFailure` hooks. Both compatibility routes run
that driver over LeanIn's runtime and transport APIs and import no `LeanIn.Http` module; the eleven HTTP/1.1 serving routes above (the nine core routes plus the two H1 streaming-response-sink siblings `serveH1CarrierGroupPinnedStreamingSink` and `serveH1SinglePinnedStreamingSink`) use the shared `Http` parser, framing, and encoder, while
`serveH2CarrierGroupPinnedStreaming`, `serveH2CarrierGroupPinnedStreamingInline`, `serveH2SinglePinnedStreaming` and their streaming-response-sink siblings offer h2c HTTP/2 through the pure `Http.H2.Server` core. The [package README](packages/http-server-leanin/README.md) documents all fourteen canonical serving routes plus five streaming-response-sink sibling entry points and three trailer-aware H2 sibling entry points, their limits and their configuration.

The package also provides a reusable WebSocket server component, `HttpServerLeanin.WebSocket`, built
on the H1.1 `serveH1CarrierGroupPinnedStreamingUpgrade` handover over the pure
`Http.WebSocket.ServerSession` state. It validates RFC 6455 server handshakes with server
preference-order subprotocol selection and optional required subprotocol, returning typed
handshake refusals and deterministic bodyless refusal responses beside the ordered HTTP/1.1 101
head; requires masked client frames, reassembles fragments with control interleaving and joined-text
UTF-8 validation, answers pings with pongs, validates the close handshake with peer-close echo once
and no frame after close, and applies configured message, fragment, pending-buffer, read-chunk and
outbound queue bounds. Writes drain in acceptance order through one serialized writer under bounded
admission, and the connection returns a typed `WebSocketOutcome` for normal or peer close, protocol
or limit failure, stop or deadline, transport failure and handler failure. `WebSocketConnection` is
opaque with `next?`, send, ping/pong, `close`, `outcome?` and `isClosed?` operations, and
`webSocketHandover`, `webSocketUpgrade` and `webSocketHandler` serve mixed HTTP/SSE/WebSocket
routes. The component and its helpers are not a canonical route-matrix row and change no route or
sink count. The package check `http-server-leanin-websocket-server-contract` covers the pure
handshake and server-session rows together with loopback component rows, and the
`http-server-leanin-sse-websocket-interleaving-contract` check covers the direct-handover rows
beside the component-backed `/ws/component` interleaving row.

## Using the library

Import the core modules you need from an ordinary Lean file. The library's sources are ordinary,
non-module files: a file with a `module` header cannot import them, and importing the root `Http`
module is refused the same way as importing `Http.WebSocket.Handshake`. Keep the importing file
ordinary.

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

To carry a client exchange, use a client package: `import TransportStd` and call
`TransportStd.exchange`, or `import TransportLeanin` and call `TransportLeanin.openStream` or
`TransportLeanin.openExchange`. To select a protocol preference, the package facades do not
re-export the negotiation seam, so import `TransportStd.Negotiation` and call
`TransportStd.Negotiation.open`, or import
`TransportLeanin.Negotiation` and call `TransportLeanin.Negotiation.openStream`/`openExchange`
(with `Config.protocol`, default `.negotiate`, or `.http1`/`.http2`/`.http3`);
`TransportStd.Negotiation.plan`/`configure` and
`TransportLeanin.Negotiation.plan`/`configure`/`prepare` expose the pure `Http.Protocol` decision
(`Http.Protocol.securityOfUrl`/`decide`) and plan-derived `tlsAlpn`, and an unsupported preference
or scheme returns a typed refusal before carrier work. The one-shot `Negotiation.openStream`/
`openExchange` route stays HTTP/1.1-only (explicit `.http2` on `https` is refused there); the
pooled/multiplexed `TransportLeanin.Client` routes serve explicit `.http2` on `https` as verified
TLS HTTP/2 with ALPN `["h2"]`, and HTTPS `.negotiate` there as one verified TLS handshake
offering `["h2", "http/1.1"]` that selects H2 or the seeded bounded H1 TLS pool. To drive the
unified session stream policy,
construct an `Http.Session.Session` over a transport exposing `openStreamPolicy?` (for example
`TransportLeanin.H2.Outbound.sessionTransport` or `Http.Session.Pool.toTransport`), optionally set
`Config.ownerLane?`, and call `Http.Session.Session.openStreamWith`, `openDuplex` or
`openSubscription`; `StreamOptions` selects redirect following, a finite `maxBodyBytes` bound, an
`OwnerGuard` and the additive `retainBody` option (default `true`, preserving the existing
retaining `.streaming` behavior; `false` selects the `TransportLeanin.Client` HTTP/1.1 and
HTTP/2 `.streaming` non-retaining modes, where `next?` delivers `.head`, non-empty `.data`
pieces, non-empty `.trailers` and `.end` without retaining the body and `await` drains unread
pieces and returns metadata/trailers with an empty body; HTTP/2 non-retaining enforces cumulative
`maxBodyBytes` incrementally and resets only an over-bound stream with `RST_STREAM` CANCEL while
keeping the connection reusable, while non-`.streaming` kinds refuse typed
`.refusal (.unsupportedKind …)`), and the returned handles report typed
`StreamPolicyFailure` values. To serve,
`import HttpServerLeanin`: call
`HttpServerLeanin.serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1CarrierGroupPinnedDispatch` or `serveH1CarrierGroupPinnedDispatchWithReport` with
the executor, your own handler context, the carrier count and the address (plus a
`DispatchSelection` and optional `DispatchOptions` for the dispatched routes),
call `serveH2CarrierGroupPinnedStreaming` or `serveH2CarrierGroupPinnedStreamingInline` with the executor, handler context, carrier count, address,
handler and required `onFailure`, call `serveH2SinglePinnedStreaming` on the `withCarrierLoop` owning thread with
your executor, handler context, address, handler, required `onFailure`, optional `H2InlineOptions`,
`count?` and `announce` (including `H2InlineOptions.inlineResponsePrefetch`, default `false`),
call `serveH1SingleQueuedBuffered` on the `withCarrierLoop` owning thread
with the loop, a pool executor supplying at least `n` workers, your handler context, `n`, the
address, the handler, the required `onBodyFailure`, and optional
`RequestLimits`/`count?`/`announce`/`onAccepted?`, call `serveH1SinglePinnedStreaming` on the
`withCarrierLoop` owning thread with the loop, your executor, your handler context, the address,
a `PinnedStreamingHandler`, the required `onBodyFailure`, and optional
`RequestLimits`/`count?`/`announce`/`onAccepted?`/`readControls`, or call `serveH1SinglePinnedBuffered` on the `withCarrierLoop`
owning thread with a built
`ServerContext`, the address, the `count?` bound, and an `announce` callback; each route binds its
own listener. The package READMEs document their configuration
and event surfaces.

To build client values without a connection, `import Http.Client` and use
`Http.Client.Origin.ofUrl?` or `Http.Client.DestinationConfig.ofUrl?` for canonical-origin
destination configuration, `Http.Client.RequestBuilder` for requests,
`Http.Client.HeaderPolicy.merge`/`headersForHop` for deterministic header merging and
cross-origin credential stripping, and `Http.Client.Profile`/`Http.Client.Profile.prepareHop`
for default headers, auth, overrides and a pure destination-bound signer, plus
`Http.Client.RequestSigner`/`prepareBaseRequest`/`signHop` (from `Http.Client.Signer`) for the
destination-, body-, context- and replay-aware request signer hook. This surface opens no
socket, reads no clock, and carries no connection, transport or lifecycle handle; connection
state belongs to the client adapters.

To sign session requests, set `Http.Session.Config.profile` and/or
`Http.Session.Config.signer` and supply `Config.now` for the `SignerContext.timestampMs`
sample; the session reads no clock itself. The signer runs on every attempt and every redirect
hop from the unsigned hop base, after redirect resolution and cross-origin credential
stripping, with a one-based attempt number within the hop and a zero-based followed-redirect
count; the profile's pure `Signer` runs first, then the `RequestSigner`. A `RequestSigner` is
bound to its origin with `.bound` or explicitly allows any resolved origin with `.any`;
unresolved URLs are always refused. Streaming bodies expose `SignerBody.streaming` with either
the caller's `precomputedDigest?` digest (origin `.precomputed`) or a fresh-cursor fold through
`streamingDigest?` (origin `.streaming`), and a `.wholeBytes` requirement refuses every
streaming body before any source open. Signer failures reach `Session.run` as
`Failure.signer`, the source route as `SourceSendFailure.signer`, the bounded route as
`BoundedFailure.error (Failure.signer _)`, and stream routes as the signer's `describe` detail
through the stream adapter-failure channel. A profile without a signer still merges its
resolved defaults and auth into the request base once for the route. With either a profile
signer or a `RequestSigner`, replay after a retryable failure additionally requires signer
permission: `RequestSigner.allowRetry` (default `false`), or no replay for a profile-only
signer; each replay re-signs from the unsigned base. With no profile and no signer configured,
request bytes, headers and replay behavior keep their legacy behavior.

## Scope and limitations

- `Http.Client` is the pure client core: destination configuration, request builder, header
  policy, defaults/profile values and pure request-signer hook. It opens no socket, reads no
  clock, and carries no connection, transport or lifecycle handle; connection and lifecycle
  state stay with the client adapters.
- The client adapters speak HTTP/1.1 over their exchange routes; the `transport-leanin` session and
  outbound dispatcher also open HTTP/2 streams over one pinned connection, the pooled/multiplexed
  `TransportLeanin.Client` (`Client`, `Standalone`, `OriginPool`) routes carry verified TLS
  HTTP/2 under explicit `.http2` with ALPN `h2` on one reused connection (typed ALPN and
  certificate refusals, no silent HTTP/1.1 fallback) and under adaptive HTTPS `.negotiate` from a
  single verified TLS handshake offering `["h2", "http/1.1"]` that selects H2 or the seeded
  bounded H1 TLS pool (no post-selection fallback, choice cached per worker/origin/PoolKey), and
  the outbound dispatcher's redirect route
  follows redirect chains over cleartext h2c sessions (opening a new session across origins; TLS
  and retry integration are not part of that route). The one-shot exchange routes stay HTTP/1.1
  TLS only, `H2.Carrier`/`H2.Pool`/`H2.Outbound` stay
  cleartext, `TransportStd` is unchanged, verified TLS HTTP/2 non-retaining streaming is
  supported under explicit `.http2` and adaptive `.negotiate` (ALPN `h2`, no silent fallback)
  with its correctness contract rows and benchmark sections, and `postHandshakeAuth` remains
  unmapped in `TransportLeanin.Config`. The unified
  `Http.Session` stream policy applies retry, redirect, trace and body-bound controls to await-only,
  duplex, subscription and streaming streams through a transport's stream capability; the client
  adapters serve `.streaming`, while `Outbound.sessionTransport` serves await-only, duplex and
  subscription kinds. A `.streaming` stream delivers `StreamEvent.head` before body DATA,
  incremental non-empty `.data` pieces, optional non-empty `.trailers` and `.end`; HTTP/1.1 writes
  the request head and whole body or `bodySource` before reading the response head (write-first
  limit), while interleaved duplex request-body streaming remains HTTP/2-only and HTTP/1.1 refuses
  `.duplex`/`.subscription` typed. The server's routes speak HTTP/1.1 and its `serveH2CarrierGroupPinnedStreaming`, `serveH2CarrierGroupPinnedStreamingInline`
  and `serveH2SinglePinnedStreaming` routes serve h2c HTTP/2. Its streaming-sink
  `serveH2CarrierGroupPinnedStreamingSink` route accepts the opt-in trailing
  `(ownerLaneHandler : Bool := false)` parameter for owner-lane bodyful `.mailbox` handlers, and
  `H2BodyReader.toBodySource : H2BodyReader → IO Http.BodySource` exposes a fresh single-use,
  off-owner pullable `Http.BodySource` over a live H2 request body (length absent, trailers mapped
  to `.end`, reset/GOAWAY/error mapped to `.error`); composing it with upstream `.streaming`
  forwards a live request body incrementally with response head/status/headers pass-through, while
  `.duplex` remains raw piece-level only. gRPC is not implemented.
- Proxy `CONNECT`, cookie jars and S3 request signing are out of scope.
- The library does not negotiate content coding: it does not send `Accept-Encoding` or select a
  coding automatically. A caller that advertises gzip can decode a complete response body through
  `Http.Wire.Coding`.
- The legacy whole-response routes are unbounded. `Pool.sendBounded` and the session's bounded
  entry points enforce a finite assembled-body limit (1 MiB by default) and refuse rather than fall
  back when a carrier cannot enforce it.
- `Std.Async` offers no full client-socket close, so the `transport-std` and `websocket-std` close
  paths are best effort on the carrier handle, as described above.

## Build and checks

The toolchain is pinned by `lean-toolchain` to Lean 4.35.0, and the flake provides that official
release together with a C compiler, OpenSSL and libuv:

```bash
nix develop "path:$PWD" -c lake build
```

`lake build` builds the `Http` library, the default target. Each adapter package builds separately
from its directory. The conformance suite is its own package and drives the pure engine and policy
cases, the trace-pair oracle case, the `std` and `leanin` public routes, and the WebSocket cases:

```bash
nix develop "path:$PWD" -c bash -c 'cd tests/suite && lake build && lake exe http-suite'
```

The pure client core contract runs directly through `lake env lean`, starts no peer, and prints
one `PASS` line per assertion:

```bash
nix develop "path:$PWD" -c lake env lean --run tests/client/ClientCoreContract.lean
```

The pure request signer and session signing contract runs the same way, over scripted
in-memory transports and fixtures with no socket or clock read, and prints one `PASS` line per
assertion:

```bash
nix develop "path:$PWD" -c lake env lean --run tests/client/SignerContract.lean
```

The pure streaming vocabulary and HTTP/2 early-head observation contract runs the same way over
in-memory values and codec frames, printing one `PASS` line per assertion:

```bash
nix develop "path:$PWD" -c lake env lean --run tests/client/StreamContract.lean
```

The LeanIn client facade contract runs from the `transport-leanin` package directory and prints
one `PASS` or `FAIL` line per row:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build transport-leanin-client-facade-contract && lake exe transport-leanin-client-facade-contract'
```

The independent verification suite
`packages/transport-leanin/check/ClientVerificationContract.lean` has no `lake_exe` target and
runs through the package Lake environment after `lake build TransportLeanin` with the self-contained
LeanIn `libleanin_LeanIn.so` `--load-dynlib` flag. It prints one `PASS`, `FAIL` or `GAP` line per row for CV1-CV12; `GAP CV11`
records known limitations and never counts as a pass. Its exact focused command is in `AGENTS.md`:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build TransportLeanin && timeout --kill-after=1s 180s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/ClientVerificationContract.lean'
```

The client streaming contract
`packages/transport-leanin/check/ClientStreamingContract.lean` has no `lake_exe` target and runs
through the package Lake environment after `lake build TransportLeanin` with the self-contained
LeanIn `libleanin_LeanIn.so` `--load-dynlib` flag. It prints one `PASS` line per row for CS1-CS5
covering HTTP/2 early head/trailers, HTTP/1.1 incremental responses and reuse/close-on-abandon,
generic pool carrier streams, delayed-token SSE lifecycle rows, and cancel/deadline outcomes:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build TransportLeanin && timeout --kill-after=1s 120s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/ClientStreamingContract.lean'
```

The streaming proxy consumer fixture `tests/proxy/ProxyStreamingFixtureCheck.lean` builds the
`tests/proxy` package and prints one `PASS` or `FAIL` line per assertion across the four
downstream/upstream protocol cells; it covers delayed-token head/no-lookahead ordering,
headers/status/trailers, more than four concurrent streams, bounded backpressure and credit,
downstream/upstream cancel, upstream reset/timeout/GOAWAY mapping, H1 request streaming and
`RequestLimits`, the H2 bodyful deterministic finite 502 refusal with a bodyless control, and
connection reuse/drain; the v0.27.0 recorded fixture reports H2 request-body streaming/duplex as unsupported over the
public primitives, while the current fixture also covers PX9 opt-in live H2 request-body forwarding
and `.streaming` head pass-through rows with bodyless, default-gap and reset-scoping controls and a
dedicated test-only upstream-client executor lane (no library proxy route, policy or configuration):

```bash
nix develop "path:$PWD" -c bash -c 'cd tests/proxy && lake build proxy-streaming-fixture-check && timeout --kill-after=1s 180s lake exe proxy-streaming-fixture-check'
```

The independent standalone suite
`packages/transport-std/check/ClientStandaloneVerification.lean` also has no `lake_exe` target
and runs from the `transport-std` package Lake environment with no LeanIn dynamic libraries,
printing one `PASS` or `FAIL` line per row for SV1-SV5:

```bash
nix develop "path:$PWD" -c bash -c 'lake build && cd packages/transport-std && lake build && lake env lean --run check/ClientStandaloneVerification.lean'
```

The client facade benchmark `bench/contracts/client-facade-bench.sh` runs from the repository root
inside one dev-shell invocation, asserts output shape and construction relations without asserting
measured values, and prints raw workstation development-loop rows; the recorded run, host
metadata and raw rows are in `docs/PERFORMANCE.md`:

```bash
nix develop "path:$PWD" -c bash bench/contracts/client-facade-bench.sh
```

The focused scaling driver `bench/scripts/run-shared-scaling.sh` runs the fixed seventeen arms
`h1-carrier-group-queued-buffered-1`/`2`/`4`/`8`, `h1-carrier-group-pinned-buffered-1`/`2`/`4`/`8`,
`h1-single-queued-buffered-1`/`2`/`4`/`8`, `h1-single-pinned-streaming-1`, and `h2-carrier-group-pinned-streaming-inline-1`/`2`/`4`/`8` (default 5
alternating rounds across the seventeen arms = 85 measured runs, 2 s same-process discard warmup
plus a fixed 10 s
measured window in `h2load` duration mode, keyed metadata, raw per-arm/round files, and
accepted-connection distribution rows, with measured values never asserted):
`h1-carrier-group-queued-buffered-n` maps to `bench-serving --mode h1-carrier-group-queued-buffered --workers n` and
`HttpServerLeanin.serveH1CarrierGroupQueuedBuffered` (carrier-group/queued/buffered/h1, `n` workers = `n` carriers
= `n` acceptors), `h1-carrier-group-pinned-buffered-n` maps to `bench-serving --mode h1-carrier-group-pinned-buffered --workers n` and `HttpServerLeanin.serveH1CarrierGroupPinnedBuffered`
(carrier-group/pinned/buffered/h1, `n` workers = `n` carriers = `n` acceptors),
`h1-single-queued-buffered-n` maps to `bench-serving --mode h1-single-queued-buffered --workers n` and
`HttpServerLeanin.serveH1SingleQueuedBuffered` (single/queued/buffered/h1, 1 dedicated acceptor on
the caller-owned loop + `n` queued pool workers, `acceptors = 1`), `h1-single-pinned-streaming-1` maps to
`bench-serving --mode h1-single-pinned-streaming --workers 1` and
`HttpServerLeanin.serveH1SinglePinnedStreaming` (single/pinned/streaming/h1, 1 acceptor on the
caller-owned loop and worker 0 on that loop, `acceptors = 1`), and `h2-carrier-group-pinned-streaming-inline-n` maps to
`bench-serving --mode h2-carrier-group-pinned-streaming-inline --workers n` and `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline`
(carrier-group/pinned/streaming/h2, `n` workers = `n` carriers = `n` acceptors). The historical
single shapes `serveH1SinglePinnedBuffered` (single/pinned/buffered/h1) and `serveH2SinglePinnedStreaming`
(single/pinned/streaming/h2) are not scaling arms; `serveH1SinglePinnedBuffered` keeps `bench-serving --mode h1-single-pinned-buffered` preserved for the historical 20-arm matrix (the legacy `--mode h1-shared` alias remains accepted). The recorded
reference-instance baseline rows cover only the historical eight-arm run. The final v0.26.0
workstation development-loop verification recorded partial round-1 rows for all four
`h1-carrier-group-queued-buffered-n`, all four `h1-carrier-group-pinned-buffered-n`, and
`h1-single-queued-buffered-1` arms under **Final v0.26.0 workstation development-loop verification
(LeanIn v0.26.1)**; it is incomplete under issue #217 (`h1-single-queued-buffered-2/4/8`,
`h1-single-pinned-streaming-1` and all `h2-carrier-group-pinned-streaming-inline-n` arms have no
final-tree rows, and no complete 17-arm medians are claimed). Canonical reference-instance rows
remain pending. The harness construction, axes, recorded
fields, dry-run overrides, and commands are documented in `docs/PERFORMANCE.md` under **Focused
carrier-group scaling harness**. Its shape contract is:

```bash
nix develop "path:$PWD" -c bash bench/contracts/shared-scaling-shape.sh
```

The focused client performance harness `bench/scripts/run-client-perf.sh` is the focused client
measurement driver used for the pre-optimization baseline and the paired fast-path campaign: 13 declared client arms (`TransportLeanin.Client` per-worker
`n=1,2,4,8`, `Standalone`, and `OriginPool`; `TransportStd.Client` standalone; single-process Node
`node:http`/`node:http2`; hyper with explicit Tokio `single` and `multi` runtimes) over 8 workloads
(`bodyless`, `small`, `upload`, `streaming`, `duplex`, `subscription`, `handshake`, `backpressure`),
one fresh `anchor-hyper` loopback peer per job, a leading 40-key `cperf-meta` block, per-job
40-key `cperf` rows (28 legacy core keys plus the 12 standardized tail keys after `peer_port`,
with the optional LeanIn H2 backpressure suffix last for 42 keys), 41-key `cperf-headroom` rows
with `source_arm` last, raw 30/32-key LeanIn and 21-key legacy `std-standalone`/Node/hyper
`cperf-client` rows, standardized timing fields (`wall_s` measured-window wall, `client_cpu_s`
equal to `window_cpu_s` measured-window process CPU, `pre_window_cpu_s` process start through
warmup, `total_cpu_s` at measure end, `total_wall_s` driver entry to row), `cpu_construction`
values (`client-window-self` or `std-invocation-proc-tree`), `server_cpu_s` peer process-tree
with `server_cpu_construction=peer-proc-tree-invocation`, opt-in `ANCHOR_METRICS_DIR` sidecars
with the default 21-key anchor stdout row unchanged, `client_process_model`,
`client_role=client-vs-anchor`, `server_construction` from the peer `serve-server` line,
`match_class=diagnostic-only`, `matched_against=none`, `diagnostic_reason=focused-client-harness`,
bounded 514-bucket histogram sampling (`sampler_kind=bounded-log-histogram`,
`sampler_buckets=514`, `task_count`, `lane_loops`), separate warmup and measure phases with
strict `completed>0` retained (the earlier `completed=0` observation under issue #225 is fixed by
the separate phases), topology/pinning/load metadata, with measured values never asserted. The
historical client facade smoke benchmark `bench/contracts/client-facade-bench.sh`
and its `cfbench` rows are preserved. The focused shape contract is
`bench/contracts/client-perf-shape.sh` and the anchor workload contract is
`bench/contracts/anchor-workloads.sh`; the paired fast-path wrapper
`bench/scripts/run-client-fastpath-ab.sh` accepts both legacy 28/30-key `cperf` rows and
standardized 40/42-key rows (including mixed legacy-base/standardized-optimized runs) and both
legacy 44-key and standardized 50-key `cinv-timing` rows, and
`bench/contracts/client-fastpath-shape.sh` covers real new-schema rows. The full default matrix run is available as
`nix develop "path:$PWD" -c bash bench/scripts/run-client-perf.sh --rounds 3 --warmup-seconds 2 --measure-seconds 5 --out bench/results/client-perf-reference`
and is not required and has not been run or recorded here; no reference-instance rows are
recorded yet. The bounded canonical reference-instance baseline selection (all 13 arms for
`bodyless`, `small`, `handshake`, and `backpressure` plus representative arms for `upload`,
`streaming`, `duplex`, and `subscription`, with 3 rounds, 2 s warmup, and 5 s measure) remains
pending on the leased reference instance and is not recorded by this verification; the final
v0.26.0 workstation development-loop paired client fast-path and client scaling rows are
recorded under **Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)**,
while canonical reference-instance rows remain pending. Construction, workloads, limits, and commands are in
`docs/PERFORMANCE.md` under **Focused client performance harness**.

Paired mode for the focused scaling driver requires both `--server-a PATH` and `--server-b PATH`
(skipping the `bench-serving` build), accepts `--arms CSV` (a subset of the fixed seventeen
declared arms) and `--git-head-a REV`, `--git-head-b REV`, `--leanin-a REV`, `--leanin-b REV`,
runs one fresh server process per (arm, side, round), runs side A then side B on odd rounds and
side B then side A on even rounds with the selected arms in the order given or exact reverse, and
prints `scaling-pair` rows carrying `side=A|B`, `scaling-connection` rows carrying `side`, and raw
files `<arm>-<side>-r<round>.txt`; single-binary invocation and its defaults are unchanged. The
stage decomposition driver `bench/scripts/run-stage-decomposition.sh` accepts `--server-bin PATH`
for a supplied server binary, `--no-build` to skip the `bench-serving`/`bench-h2-stage` build, and
`--git-head REV` to record the revision in `stage-driver-meta`; its default behavior and
construction are unchanged. The focused inline HTTP/2 structural contract
`bench/contracts/h2-inline-overhead.sh` checks `spawns=0` and `channel=0` for `--mode h2-carrier-group-pinned-streaming-inline`
and `--mode h2-carrier-group-pinned-streaming-dispatch-inline` and `spawns>=1` for the `--mode h2-carrier-group-pinned-streaming` mailbox control through
`H2_STAGE_INSTRUMENT`, asserting output shape only and never timing or throughput values:

```bash
nix develop "path:$PWD" -c bash bench/contracts/h2-inline-overhead.sh
```

The client facade per-request performance investigation harness
`bench/scripts/run-client-investigation.sh` provides `profile`, `timing`, and `compare` modes and
measures native `--native` compiled client execution separately from the default interpreted
`lake env lean --run` execution, with its focused shape contract
`bench/contracts/client-investigation-shape.sh`; construction, workloads, commands,
attribution, ranked candidates, and limits are in `docs/PERFORMANCE.md` under **Client facade
per-request performance investigation (LeanIn v0.26.1)**.

The client scaling and cluster-anchor harness `bench/scripts/run-client-scaling.sh` drives
`TransportLeanin.Client` per-worker scaling (`n=1,2,4,8`), `Standalone`, `OriginPool`,
`TransportStd.Client` standalone, Node single-process and multi-process cluster anchors, hyper
single/multi runtime-thread parity, and `loadgen-anchor-h1`/`loadgen-anchor-h2` ceiling rows over
the same `anchor-hyper` loopback peer; its 35 declared arms include `--matrix default|matched`
(matched selects 24 matched reference/ceiling arms at bodyless and concurrency 8, giving 26
matched-reference rows plus 2 ceiling-reference rows across both protocols), fixed-order 56-key
`cscale-meta` (with `cpu_quota_source`, `matrix_profile`, and `matched_construction` before
`caveat`), 57-key `cscale` rows (11 standardized tail keys after `source_row`, optional LeanIn H2
delegated backpressure suffix last after `diagnostic_reason`), 24-key `cscale-child` rows, and the
46-key wrapper prefix grammar; its LeanIn timing backend is the driver
`bench/scripts/client-scaling-leanin-driver.lean` with profile concurrency parity, its Node cluster
wrapper is `bench/scripts/node-cluster-client.mjs`, and its rows carry standardized timing and CPU
constructions (`wall_s`, `client_cpu_s` equal to `window_cpu_s`, `pre_window_cpu_s`,
`total_cpu_s`, `total_wall_s`, `client-window-self|client-window-child-sum|loadgen-window-proc-tree|std-invocation-proc-tree`,
`server_cpu_s` peer process-tree with `server_cpu_construction=peer-proc-tree-invocation`), role
and match classification (`client_role=client-vs-anchor|loadgen-anchor-server-ceiling`,
`match_class=matched-reference|diagnostic-only|ceiling-reference`, `server_construction`,
`matched_against`, `diagnostic_reason`), opt-in `ANCHOR_METRICS_DIR` sidecars with the default
21-key anchor stdout row unchanged, `cpu_quota=unavailable` accepted with `cpu_quota_source=none`,
bounded 514-bucket histogram sampling, separate warmup and measure phases with strict
`completed>0` (issue #225), and loadgen ceiling rows distinct from serving-matrix server-side
h2load rows; its shape contract is
`bench/contracts/client-scaling-shape.sh` with measured values never asserted. Construction,
workloads, commands, recorded workstation rows, limits, and the pending reference-instance
selection are in `docs/PERFORMANCE.md` under **Client scaling and cluster anchors (LeanIn
v0.26.1)**; the final v0.26.0 workstation development-loop verification (shared-scaling incomplete
under issue #217, H1 old-shape and callgrind rows, H2 callgrind and stage attribution, paired
client fast-path and client scaling rows) is recorded in `docs/PERFORMANCE.md` under **Final
v0.26.0 workstation development-loop verification (LeanIn v0.26.1)** and in
`bench/scripts/H1-VERIFICATION.md` under **Recorded v0.26.0 final verification (LeanIn
v0.26.1)**; canonical reference-instance rows remain pending and no measured values are recorded here.

The serving matrix driver `bench/scripts/run-serving-matrix.sh` has a `--profile default` (the
historical twenty-arm matrix) and a `--profile matched` (26 matched-worker arms pairing Node cluster
workers, hyper single/explicit-multi runtimes, and Lean carrier-group workers at 1/2/4/8 for
HTTP/1.1 and HTTP/2 under one fixed h2load construction). Anchor servers expose their worker/runtime
controls (Node `--execution cluster --workers N`, hyper `--runtime single|multi --tokio-workers N`)
and emit `serve-server` metadata that the driver validates. Construction, the matched-worker
definition, the recorded 26-arm table, and the diagnostic-only unmatched-thread rule are in
`docs/PERFORMANCE.md` under **Recorded workstation development-loop matched-worker serving matrix
(2026-12-21)**; raw outputs stay outside the tracked repository and measured values are never
asserted.

The matched-client reference matrix is the `--matrix matched` profile of the client scaling
harness over the 24-arm matched set: 22 matched-reference arms (`lean-client-n1/n2/n4/n8`, Node
single and cluster-c2/c4/c8, hyper single and multi-t1/t2/t4/t8) plus the two
`loadgen-anchor-h1`/`loadgen-anchor-h2` ceiling rows. All connections equal workers, concurrency
8, `m=1` for HTTP/1.1 and `m=8` for HTTP/2,
`max_connections=default`, workload `bodyless`, one shared `anchor-hyper` server construction,
warmup 0.3 s, measure 1.0 s, rounds 1, and no pinning. Match classes distinguish
`matched-reference`, `diagnostic-only` (unmatched construction rows, never reference evidence),
and `ceiling-reference`; the loadgen ceiling rows are not the server-side h2load rows of
`bench/scripts/run-serving-matrix.sh`. The recorded 28-row table, host/toolchain/load metadata,
standardized metric definitions, 514-bucket histogram and profile parity, issue #225 status, and
limits/cadence are in `docs/PERFORMANCE.md` under **Recorded workstation development-loop
matched-client reference matrix (2026-12-22)**; raw outputs stay outside the tracked repository and
measured values are never asserted.

The paired client fast-path harness `bench/scripts/run-client-fastpath-ab.sh` provides
`canonical`, `timing`, and `profile` modes: it extracts the nominated base revision with
`git archive`, validates and materializes the pinned LeanIn/sc_tls dependencies, builds the base
and optimized trees sequentially, runs `bench/scripts/run-client-perf.sh` and
`bench/scripts/run-client-investigation.sh` as subprocesses in alternating base/optimized order
per round, accepts both legacy 28/30-key `cperf` rows and standardized 40/42-key rows (pairing
mixed legacy-base/standardized-optimized runs) and both legacy 44-key and standardized 50-key
`cinv-timing` rows with the six-key sampler tail before `server_cpu_s`, and prints fixed-order
34-key `cfab-meta`, ordered `cfab-event`, and `cfab-pair` rows
with row-local `unit`/`construction` and `ratio_opt_over_base` fields; raw paired outputs stay
untracked under `bench/results/client-fastpath-ab/`. Its shape contract
`bench/contracts/client-fastpath-shape.sh` asserts CLI, refusal, provenance, pairing, legacy,
standardized, mixed-schema and real new-schema row coverage, parser control, `#211`
duplex-exemption, and cleanup behavior without asserting measured values.
Construction, host, paired rows, preserved contracts, limits, and cadence are in
`docs/PERFORMANCE.md` under **Client fast-path implementation and paired measurements (LeanIn
v0.26.1)**. The final v0.26.0 workstation development-loop paired client fast-path rows are
recorded under **Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)** in
`docs/PERFORMANCE.md`; canonical reference-instance rows remain pending.

The linked package READMEs describe their APIs and configuration; see [Further reading](#further-reading).
`AGENTS.md` documents the repository and each package's build and check commands, including the
suite trace contracts, the package seam contracts, and the `websocket-leanin` check.

The root package has no dependencies. The client adapters and the server package pin the shared TLS session `sc_tls` at
`v0.9.0` (`d6496a88f9a08288b9fb418a40144095175deb86`); `transport-leanin`, `websocket-leanin`,
`http-server-leanin`, the nested `http-server-leanin/check/contracts` package, `bench`,
`tests/suite` and `tests/proxy` pin LeanIn at `v0.34.0`
(`49e73fd50da0d53ab2f9dbf07b659b24ef84397d`). The server package adds non-canonical server-side
TLS H1/H2/WSS listener routes (`ServerTlsConfig`, `ServerTlsContext`, `ServerTlsFailure`,
`serveTlsH1CarrierGroupPinnedStreaming`, `serveTlsH2CarrierGroupPinnedStreaming`,
`serveTlsH1CarrierGroupPinnedStreamingUpgrade`, `serveTlsCarrierGroupPinned`) over that pin; they
are documented in `packages/http-server-leanin/README.md` and change no canonical route-table row,
arm count, or cleartext route. The
server package's `http-server-leanin-h1-fastpath-adoption-contract` records 412 assertions for
the H1 pinned streaming, pinned buffered group and dispatch inline owner-lane fast-path rows,
their fallback and eager-receive controls, the public `Runtime.Pinned.start`/`startOn`/`PinnedEntry`
pinned-lane entry and the qualifying `serveH1SinglePinnedBuffered` direct-op counts, with base
`c8f963d` red on the scenarios' own `pinnedTaken` assertions.
The server package's `http-server-leanin-h1-route-fastpath-contract` pins 1135 assertions including R6 finite streaming-response-sink route parity for the attested eager fixed
response fast path and generic fallback controls across the public H1 pinned streaming, upgrade,
dispatch and buffered routes, the lazy bodyless request cursor, and bodyful/error parity. The
server package's `http-server-leanin-proxy-streaming-sink-contract` pins 1316 assertions across PS1–PS10 for the H1/H2 streaming-response-sink API and sibling routes: head-flush/no-lookahead/pieces/trailers/cancel/finite parity, N=20 concurrency/no-pool, and bounded backpressure/credit/reset. No tracked source imports a
`LeanIn.Net.WebSocket` module; the WebSocket clients and handshake encode through the core
`Http.WebSocket.Base64.encode`. The `leanin` package requirement remains for the TCP carrier,
runtime, and the server package's compatibility routes, whose package-local driver runs on those
runtime and transport APIs while preserving the pinned v0.9.2 behavior. The library is Apache-2.0;
see `LICENSE` and `NOTICE`.

## Further reading

- [http-server-leanin](packages/http-server-leanin/README.md) — the fourteen canonical serving routes plus five streaming-response-sink sibling entry points and
  three trailer-aware H2 sibling entry points, request
  limits, the caller-owned loop for `serveH1SinglePinnedBuffered`, `serveH1SingleQueuedBuffered`,
  `serveH1SinglePinnedStreaming`, `serveH1SinglePinnedStreamingSink` and `serveH2SinglePinnedStreaming`, `serveH2SinglePinnedStreamingSink`
  and the context for `serveH1SinglePinnedBuffered`/`StdHandler`/`Compat`, and the build and checks
- [transport-std](packages/transport-std/README.md)
- [transport-leanin](packages/transport-leanin/README.md)
- [websocket-std](packages/websocket-std/README.md)
- [websocket-leanin](packages/websocket-leanin/README.md) — the RFC 6455 client over the
  `transport-leanin` carrier, serialized write admission for concurrent sends, close admission
  `.busy` and documented stop-then-close, deferred-pong flush before the local close frame,
  additive `Config.closeTimeout`/outbound config fields, mailboxes, batch sends and pings, batch
  receive and message views, retained-offset `Socket` views, the background pump and keepalive,
  the long-lived client shape contract, its byte-stream view and read composition, and the
  failure channels

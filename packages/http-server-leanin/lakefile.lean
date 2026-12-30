import Lake
open Lake DSL

/-
The `http-server-leanin` package. `HttpServerLeanin` is the library and the default target.

The package requires the root `http` package, the `transport-leanin` path dependency, and LeanIn
directly at the v0.37.0 release tag. The path dependency's workspace and pin are not edited here.
-/

package «http-server-leanin» where
  version := v!"0.18.1"
  description := "The LeanIn server adapter package."
  keywords := #["http", "server", "leanin"]
  license := "Apache-2.0"
  fixedToolchain := true

/-- The shared HTTP package. -/
require http from "../.."

/-- The existing LeanIn HTTP adapter. -/
require «transport-leanin» from "../transport-leanin"

/-- LeanIn, pinned to the v0.37.0 release tag. -/
require leanin from git "https://github.com/scidonia/leanin"@"v0.37.0"

/-- The shared TLS session, pinned to the v0.9.0 release tag. The server TLS context and
per-connection record session come from `Tls.Server`. -/
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"v0.9.0"

/-- The library. The root module is `HttpServerLeanin`, and the submodule glob adds every module
under `HttpServerLeanin/`. `precompileModules := true` builds and loads the module precompilation
archive, because LeanIn 0.15 module files carry `@[extern]` opaques whose native implementation
lives in LeanIn's `netuv` and `pinned_cell` extern archives, which a plain olean build cannot
resolve. -/
@[default_target]
lean_lib HttpServerLeanin where
  globs := #[.one `HttpServerLeanin, .submodules `HttpServerLeanin]
  precompileModules := true

/-- The `serveH1CarrierGroupPinnedStreaming` route check: one loopback exchange through the package's public group-carrier route
with a caller-owned handler context. It is not a default target, so a plain build does not require
the check source. `-luv` is the libuv LeanIn's socket shim wraps; `-lssl -lcrypto` are the OpenSSL
the package's TLS dependency wraps. -/
lean_exe «http-server-leanin-c3-check» where
  root := `C3ServeContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The `serveH1SinglePinnedBuffered` route check covers loopback success, the C13 205 bodyless Content-Length
refusal, and the 100/101 informational refusals with their body-failure reports. It is not a
default target and uses the same native link arguments as the `serveH1CarrierGroupPinnedStreaming` route check. -/
lean_exe «http-server-leanin-c4-check» where
  root := `C4ServeSharedContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The same-loop pool check: one external request through the public `serveH1SinglePinnedBuffered` route whose
handler calls the context's own pool against the same served route's `/c5/upstream` target on the
caller-owned loop over that route's bound listener, with the downstream parsed status and body
bound to the exact upstream handler response and its body source. It is not a default target and
links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-c5-check» where
  root := `C5SameLoopPoolContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The streaming-body check: loopback exchanges through the pinned `serveH1CarrierGroupPinnedStreaming` route that observe live
request and response bodies, response framing, and refusal before commitment. It is not a default
target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-c6-check» where
  root := `C6StreamingContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The keep-alive check: sequential HTTP/1.1 exchanges on one connection through the pinned
`serveH1CarrierGroupPinnedStreaming` route and the caller-owned `serveH1SinglePinnedBuffered` route, with an explicit close request ending
reuse. It is not a default target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-c7-check» where
  root := `C7KeepAliveContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The request-framing check: the pinned `serveH1CarrierGroupPinnedStreaming` route and the caller-owned `serveH1SinglePinnedBuffered` route
refuse malformed request framing before dispatch and end the connection after the refusal.
It is not a default target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-c8-check» where
  root := `C8RequestFramingContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The configured request-limits check: the pinned `serveH1CarrierGroupPinnedStreaming` route and the caller-owned
`serveH1SinglePinnedBuffered` route apply the caller's head-byte, field-count, fixed-body, chunked-body, and
trailer-field caps and refuse a request over each cap at the boundary the cap governs. It is not a
default target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-c9-check» where
  root := `C9RequestLimitsContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The `Std.Http`-shaped route check: loopback exchanges through the public
`StdHandler.serveH1SinglePinnedStreaming` route observe request and peer conversion, `Expect` handling, response
status and body policy, known-length enforcement, and failure notification. It is not a
default target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-c10-check» where
  root := `C10StdHandlerContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The buffered stock-handler compatibility route check: loopback exchanges through the public
`Compat.serveH1SinglePinnedBuffered` route with a `Std.Http.Server.Handler` value. It is not a default target and links
with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-c11-check» where
  root := `C11CompatContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The event-stream check: one loopback exchange through the pinned `serveH1CarrierGroupPinnedStreaming` route reads an
unknown-length event stream up to its first chunk, then a second connection on the same listener
must complete while the producer is still blocked, before the stream is released and its terminal
chunk is observed. It is not a default target and links with the same native arguments as the route
checks. -/
lean_exe «http-server-leanin-c12-check» where
  root := `C12SseContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The compiler-resolved import-closure check: it resolves every package library and check module
with `Lean.importModules` and rejects a closure containing any `LeanIn.Http` module. It is not a
default target, imports no native library, and needs no additional link arguments. -/
lean_exe «http-server-leanin-import-closure-check» where
  root := `ImportClosureCheck
  srcDir := "check"
/-- The pure HTTP/2 server connection core contract: drives the public `Http.H2.Server` handshake,
request-head, receive-credit, refusal and response-window entry points over pure values. It is not
a default target, is pure, and needs no native link arguments. -/
lean_exe «http-server-leanin-h2-server-core-contract» where
  root := `H2ServerCoreContract
  srcDir := "check"

/-- The C2 pinned upgrade-route check: loopback exchanges through the group-carrier `serveH1CarrierGroupPinnedStreamingUpgrade`
route bind a valid 101 handover's raw post-head bytes and its channel response to the actions of
the Pinned continuation, and cover the typed refusal and route-keeps-serving outcomes. It is not a
default target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-c2-pinned-upgrade-contract» where
  root := `C2PinnedUpgradeContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The upgrade-handover route check: loopback exchanges through the public `serveH1CarrierGroupPinnedStreamingUpgrade` route
observe the post-head bytes a continuation receives, the typed refusal and listener survival for
a non-101 handover, and the request-entity guard against protocol bytes. It is not a default
target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-w2-upgrade-contract» where
  root := `W2UpgradeContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The SSE/WebSocket interleaving route check: one `serveH1CarrierGroupPinnedStreamingUpgrade` listener serves a gated SSE
stream, a REST response, and a live WebSocket handover, and the check asserts the REST exchange
completes and frames round-trip while the SSE producer is still held. It is not a default target
and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-sse-websocket-interleaving-contract» where
  root := `SseWebSocketInterleavingContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The WebSocket server contract: a check-owned loopback peer drives the public WebSocket
server handshake and frame exchange over a real socket. It is not a default target and links
with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-websocket-server-contract» where
  root := `WebSocketServerContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The shared harness module the HTTP/2 route contracts import: the check-owned loopback raw
HTTP/2 client and the route/gate helpers. A `lean_exe` compiles only its root module, so the
contracts' shared module is registered here as a library. It is not a default target. -/
lean_lib «http-server-leanin-h2-contract-support» where
  srcDir := "check"
  roots := #[`H2Peer]

/-- The HTTP/2 route contract for the preface answer and two framed requests on distinct streams:
a check-owned loopback peer speaks raw HTTP/2 to the public `serveH2CarrierGroupPinnedStreaming` route. It is not a default
target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h2-preface-contract» where
  root := `H2PrefaceContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The HTTP/2 route contract for a stalled stream worker withholding its stream receive credit
while a sibling completes: a check-owned loopback peer speaks raw HTTP/2 to the public `serveH2CarrierGroupPinnedStreaming`
route with one stream's handler held on a check-owned gate. It is not a default target and links
with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h2-credit-contract» where
  root := `H2CreditContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The HTTP/2 route contract for draining a reset stream's mailbox: a check-owned loopback peer
resets request streams mid-exchange and observes the handler register and sibling completion
through the public `serveH2CarrierGroupPinnedStreaming` route. It is not a default target and links with the same native
arguments as the route checks. -/
lean_exe «http-server-leanin-h2-reset-drain-contract» where
  root := `H2ResetDrainContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The HTTP/2 route contract for body octets in stream order, asserted by offset contiguity: a
check-owned loopback peer fragments a request body across padded and unpadded DATA frames and
compares its delivery with a one-frame control through the public `serveH2CarrierGroupPinnedStreaming` route. It is not a
default target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h2-body-order-contract» where
  root := `H2BodyOrderContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The HTTP/2 route failure-policy check: a check-owned loopback peer drives the public `serveH2CarrierGroupPinnedStreaming`
route's failure paths — a stream-local pre-response handler failure, connection-level flow-control
and oversized-head refusals, and a mailbox under backpressure — and observes the wire frames, the
handler register, and the required `onFailure` callback register. It is not a default target and
links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h2-failure-contract» where
  root := `H2FailureContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The HTTP/2 seam contract: the repository's own HTTP/2 client session stack drives the public
`serveH2CarrierGroupPinnedStreaming` route over one real loopback TCP connection, pinning a single response, two concurrent
streams on one connection with distinct stream identities, and a pre-response stream failure
scoped to its stream while a sibling completes. It is not a default target and links with the same
native arguments as the route checks. -/
lean_exe «http-server-leanin-h2-seam-contract» where
  root := `H2SeamContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The HTTP/2 dispatch contract: the public `serveH2CarrierGroupPinnedStreaming` dispatch selection, with `.mailbox` as the
default and `.inline` running without a per-stream mailbox channel or worker computation. It is not
a default target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h2-dispatch-contract» where
  root := `H2DispatchContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The HTTP/2 outbound seam contract: the dispatched outbound client drives the public `serveH2CarrierGroupPinnedStreaming`
route over one real loopback TCP connection, pinning that a parked consumer's handle await does
not occupy the connection lane while the server completes a sibling stream and the parked handle
then returns its own scripted response. It is not a default target and links with the same native
arguments as the route checks. -/
lean_exe «http-server-leanin-h2-outbound-seam-contract» where
  root := `H2OutboundSeamContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
/-- The H1 machine-seam contract: the scheduled `recvTimed` branch at the public H1 route over
check-owned loopback sockets under a non-swept harness clock, and the `Server.liftIO`
IO-exception capture at the public buffered route with a scripted throwing response body source.
It is not a default target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h1-machine-contract» where
  root := `H1MachineContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H1 compatibility fast-path contract: loopback exchanges through the public
`HttpServerLeanin.H1.serveConn` route pin keep-alive, framing, continue, streaming, refusal and
bodyless fast-path behavior. It is not a default target and links with the same native arguments
as the route checks. -/
lean_exe «http-server-leanin-h1-compat-fastpath-contract» where
  root := `H1CompatFastPathContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H1 shared-route fast-path check: loopback exchanges through the public
`HttpServerLeanin.serveH1SinglePinnedBuffered` route observe the bodyless request reader, exact-length and
unknown-length response bodies, bodyless and HEAD responses, Content-Length refusal, and the
connection reuse policy. It is not a default target and links with the same native arguments as
the route checks. -/
lean_exe «http-server-leanin-h1-shared-fastpath-contract» where
  root := `H1SharedFastPathContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H1 shared-loop check: loopback scenarios through the public
`HttpServerLeanin.serveH1SinglePinnedBuffered` route observe multi-request keep-alive reuse across bodyless,
fixed-length and chunked requests with an explicit close; the head, framing, body and trailer
refusal paths with a same-run valid control; per-connection failure containment and a throwing
`onBodyFailure` callback; handler entry on the caller's worker-0 lane; and the informational
refusal with exactly one complete framed normal response. It is not a default target and links
with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h1-shared-loop-contract» where
  root := `H1SharedLoopContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H1 shared-group check: loopback scenarios through the public
`HttpServerLeanin.serveH1CarrierGroupQueuedBuffered` route observe the group's shared listener and port across
carriers, shared-handler exchange semantics, per-connection failure containment and callback
propagation, accepted-connection observation, and the one-carrier instance. It is not a default
target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h1-shared-group-contract» where
  root := `H1SharedGroupContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H1 carrier-group pinned buffered check: loopback scenarios through the public
`HttpServerLeanin.serveH1CarrierGroupPinnedBuffered` route observe the group's shared listener and port
across carriers, accepting-carrier owner-lane handling, buffered shared-handler exchange
semantics, per-connection failure containment and callback propagation, accepted-connection
observation, and the one-carrier instance. It is not a default target and links with the same
native arguments as the route checks. -/
lean_exe «http-server-leanin-h1-pinned-buffered-group-contract» where
  root := `H1PinnedBufferedGroupContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The HTTP/2 shared-serve route check: a check-owned loopback raw HTTP/2 peer drives the public
`serveH2CarrierGroupPinnedStreamingInline` route with `p = 2` carriers and observes owner-lane inline handling, exact
SETTINGS and response wire binding, failure and read-control wiring, and the caller-owned
`Runtime.serveShared`/`Conn.servePinned` runtime prerequisite. It is not a default target and
links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h2-shared-serve-contract» where
  root := `H2SharedServeContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The HTTP/2 caller-owned serve route check: a check-owned loopback raw HTTP/2 peer drives the
public `serveH2SinglePinnedStreaming` route over a caller-owned `CarrierLoop` and observes the route exchange,
typed refusals with a same-run valid control, stop-safe drain, and owner-lane inline handling. It
is not a default target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h2-caller-owned-serve-contract» where
  root := `H2CallerOwnedServeContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
/-- The HTTP/2 inline response fast-path route contract: a check-owned loopback raw HTTP/2
peer drives the public inline HTTP/2 response routes and observes response frame parity,
source open/pull boundaries, flow control, typed failures, reset/stop, and streaming fallback.
It is not a default target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h2-inline-fastpath-contract» where
  root := `H2InlineFastPathContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The HTTP/2 pinned raw-op contract: a check-owned loopback client drives a pinned connection
body accepted by the public `Runtime.servePinned` route through the awaited `PinnedConn` send and
receive operations, the per-call receive controls and close/cancel races, and the caller-owned
`serveH2SinglePinnedStreaming` route's owner-lane, non-blocking launch and stop-safe drain outcomes. It is not a default
target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h2-pinned-raw-op-contract» where
  root := `H2PinnedRawOpContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H1 fast-path adoption contract: the public P252 pinned entry, the owner-lane worker
observations, and the single-owner direct raw fast path on the H1 routes. It is not a default
target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h1-fastpath-adoption-contract» where
  root := `H1FastPathAdoptionContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H1 single-acceptor queued buffered route check: loopback scenarios through the public
`HttpServerLeanin.serveH1SingleQueuedBuffered` route observe the dedicated acceptor on the
caller-owned loop, queued handler distribution across the pool workers, buffered exchange and
refusal semantics, failure containment, and the route controls. It is not a default target and
links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h1-single-queued-contract» where
  root := `H1SingleQueuedContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H1 single-acceptor pinned streaming route check: loopback scenarios through the public
`HttpServerLeanin.serveH1SinglePinnedStreaming` route observe the single acceptor and owner-lane
affinity on the caller-owned loop, live incremental request bodies, streamed response sources,
request limits and refusals, failure containment and callback-error precedence, typed refusals,
and stop-safe drain. It is not a default target and links with the same native arguments as the
route checks. -/
lean_exe «http-server-leanin-h1-single-pinned-streaming-contract» where
  root := `H1SinglePinnedStreamingContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H1 route fast-path contract: loopback scenarios through the public pinned streaming and
upgrade routes observe attested eager fixed response sources without opened readers, bodyless and
bodyful request-cursor parity, generic and gated fallback controls, trailer and error behavior, and
handover continuation bytes. It is not a default target and links with the same native arguments as
the route checks. -/
lean_exe «http-server-leanin-h1-route-fastpath-contract» where
  root := `H1RouteFastPathContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H1 streaming-sink head containment contract: loopback scenarios through the public
`HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` and
`HttpServerLeanin.serveH1SinglePinnedStreamingSink` routes observe malformed-head 400 refusals,
truncated/timed-out/closed head containment, sibling service, route results and callback
handling. It is not a default target and links with the same native arguments as the route
checks. -/
lean_exe «http-server-leanin-h1-sink-head-containment-contract» where
  root := `H1SinkHeadContainmentContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H1 streaming-sink failure notification contract: loopback scenarios through the public
`HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` route observe its additive optional
`onBodyFailure` callback on contained head failures, its silence for answered malformed-400
refusals and under the default no-op call form, and its group-fatal callback-error precedence.
It is not a default target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h1-sink-failure-notification-contract» where
  root := `H1SinkFailureNotificationContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H1 streaming-sink producer containment contract: loopback scenarios through the public
`HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` and
`HttpServerLeanin.serveH1SinglePinnedStreamingSink` routes observe pre-head handler and
response-plan failure containment, post-head streaming producer failure wire behavior, sibling
service, route results, callback reporting and group-fatal startup refusals. It is not a default
target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h1-sink-producer-containment-contract» where
  root := `H1SinkProducerContainmentContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H1 streaming-sink `Expect: 100-continue` policy contract: loopback scenarios through the
public `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` and
`HttpServerLeanin.serveH1SinglePinnedStreamingSink` routes observe the `Expect: 100-continue`
policy for accepted, refused and unsupported requests (rows EC1-EC10). It is not a default target
and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h1-sink-expect-continue-contract» where
  root := `H1SinkExpectContinueContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The streaming response-sink route contract: check-owned loopback clients and an HTTP/2 peer
drive the public owner-lane streaming response sink/plan routes of both protocols, observing head
commitment before producers, backpressured pieces, trailers, request trailers, close/reset/stop
cancellation and no blocking-pool pinning. It is not a default target and links with the same
native arguments as the route checks. -/
lean_exe «http-server-leanin-proxy-streaming-sink-contract» where
  root := `ProxyStreamingSinkContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The HTTP/2 request-body streaming and duplex-primitive contract: check-owned loopback raw
HTTP/2 peers and an origin peer drive the opt-in owner-lane handler route and the live
`H2BodyReader.toBodySource` bridge across incremental forwarding, bidirectional head pass-through,
bounded flow control, and reset/GOAWAY scoping. It is not a default target and links with the same
native arguments as the route checks. -/
lean_exe «http-server-leanin-h2-request-duplex-contract» where
  root := `H2RequestDuplexContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The server TLS context check: builds `ServerTlsContext` values through the public
`HttpServerLeanin.Tls` surface with no route and no socket, covering config acceptance and
read-only accessors, typed setup refusals, and free idempotence. It generates its certificate,
key, and CA material at run time with the local `openssl` CLI under a private temporary directory
and removes it on exit. It is not a default target and links with the same native arguments as the
route checks. -/
lean_exe «http-server-leanin-server-tls-context-contract» where
  root := `ServerTlsContextContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The HTTP/1.1 server TLS route check: drives the public
`HttpServerLeanin.serveTlsH1CarrierGroupPinnedStreaming` route with an independent OpenSSL client
peer built from `check/contracts/server-tls-peer.c`, covering exchange, keep-alive, streaming,
clean close versus abrupt truncation, public write-half semantics, ALPN policy and pre-bind
refusals, handshake deadline and cancellation, optional fail-closed client-certificate
verification, per-connection failure containment, shared-context concurrency and repeated
connections with explicit free, and a cleartext raw-route control. It generates its certificate,
key, and CA material at run time with the local `openssl` CLI under a private temporary directory
and removes it on exit. It is not a default target and links with the same native arguments as the
route checks. -/
lean_exe «http-server-leanin-server-tls-h1-contract» where
  root := `ServerTlsH1Contract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The HTTP/2 server TLS route check: drives the public
`HttpServerLeanin.serveTlsH2CarrierGroupPinnedStreaming` route with an independent OpenSSL client
peer built from `check/contracts/server-tls-h2-peer.c`, covering the TLS preface and SETTINGS
exchange, multiplexed streams, flow control, reset, GOAWAY, failure callbacks, ALPN selection and
refusal, TLS 1.2 refusal, pre-bind compatibility refusals, per-connection failure containment,
shared-context concurrency, repeated connections with explicit free, and a cleartext h2c route
control. It generates its certificate, key, and CA material at run time with the local `openssl`
CLI under a private temporary directory and removes it on exit. It is not a default target and
links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-server-tls-h2-contract» where
  root := `ServerTlsH2Contract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The WebSocket upgrade and unified ALPN server TLS route check: drives the public
`HttpServerLeanin.serveTlsH1CarrierGroupPinnedStreamingUpgrade` and
`HttpServerLeanin.serveTlsCarrierGroupPinned` routes with an independent OpenSSL client peer built
from `check/contracts/server-tls-ws-peer.c`, covering WSS handshake and frame echo over TLS, clean
close and truncation isolation, raw plaintext injection and ciphertext wire observation, refused
handover isolation, ALPN selection and pre-bind refusals, unified listener branch mapping, shared
context concurrency, repeated connections with explicit free, and cleartext raw upgrade and h2c
route controls. It generates its certificate, key, and CA material at run time with the local
`openssl` CLI under a private temporary directory and removes it on exit. It is not a default
target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-server-tls-upgrade-contract» where
  root := `ServerTlsUpgradeContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The HTTP/2 server telemetry contract: loopback raw h2c peers drive the public group, inline
and single-pinned routes with check-owned observers, route-template resolvers, stream-local
factories, handlers and body sources, covering one lifecycle per stream, payload bytes, duration
presence, parse refusal, peer reset, handler failure, GOAWAY and handler-visible local context.
It is not a default target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-h2-telemetry-contract» where
  root := `H2TelemetryContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The server telemetry contract: drives pinned HTTP/1 routes over loopback with the telemetry seam
active and inert. It is not a default target and links the same native arguments as the route
checks. -/
lean_exe «http-server-leanin-telemetry-contract» where
  root := `ServerTelemetryContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The unified H1/h2c/TLS streaming-sink route contract: loopback cleartext and TLS clients drive
the public unified streaming-sink routes' protocol selection, refusal containment, backpressure
and telemetry behavior. It is not a default target and links with the same native arguments as the
route checks. -/
lean_exe «http-server-leanin-unified-sink-contract» where
  root := `UnifiedSinkContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The Unix-domain H1 streaming-sink contract: loopback AF_UNIX clients drive the public
`HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix` route over a filesystem socket path,
covering the shared H1 sink behavior and pre-parse connection admission. It is not a default
target and links with the same native arguments as the route checks. -/
lean_exe «http-server-leanin-unix-streaming-sink-contract» where
  root := `UnixStreamingSinkContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

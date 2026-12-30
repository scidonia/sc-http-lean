# transport-leanin

The HTTP/1.1 adapter over LeanIn's carrier and the shared TLS session. The TCP one-shot exchange
runs over one TCP client — the owner-affine `LeanIn.Net.Tcp.PinnedClient` by default, or the
ordinary `LeanIn.Net.Tcp.Client` selected with `Config.clientKind := .ordinary` — and a separate
fixed-authority `TransportLeanin.Unix` carrier runs an `http` exchange over one filesystem-path
Unix-domain socket; the pure `Http.Engine` decides every wire outcome, and an `https` exchange
drives a `Tls.Session` over that same TCP carrier.
The pooled and multiplexed `TransportLeanin.Client` routes (`Client`, `Standalone`, `OriginPool`)
also carry verified TLS HTTP/2 under explicit `.http2` with ALPN `h2` on one reused connection,
and under adaptive HTTPS `.negotiate`, which chooses one HTTP/2 connection actor or a seeded
bounded HTTP/1.1 TLS pool from a single verified TLS ALPN handshake offering `["h2", "http/1.1"]`.
The adaptive `.negotiate` offer never contains `h3`: it opens no Alt-Svc discovery or UDP/QUIC
probe or connection while HTTP/3 is disabled, explicit `.http3` keeps the typed `.reserved .http3`
refusal before any socket, pool, or carrier work, and there is no silent fallback from
HTTP/3 to HTTP/2 or upgrade from HTTP/2 to HTTP/3. `TransportQuic` is the separate standalone
explicit opt-in HTTP/3 client over UDP/QUIC with ALPN `h3` until unified integration.

The exchange's carrier seam is built from a `Transport` record: one cancelable bounded read, one
send-all write, and one release, with the TCP clients' own outcome shapes. Every stop and
absolute-deadline classification stays in the seam above the record, so a carrier observation
reaches the engine through the same mapping whichever record supplies it. For `http` and `https`
the record is built from the selected client: `tcpTransport` builds it from the default pinned
client, whose release reaches `closePinned`, the package's one pinned teardown, and
`tcpTransportUnpinned` builds it from the ordinary `LeanIn.Net.Tcp.Client`, whose release is not
owner-lane. The TLS session runs over the same record either way. The module also exposes
`InternalTesting.connectionWithTransport`, a public test-only constructor that builds a
`Connection` over a supplied record, so a check can complete an exchange over an in-memory carrier
that is not a pinned TCP client or Unix-domain carrier.

The module also carries the pinned HTTP/2 session route: a session opens response streams over
one long-lived pinned connection through `h2Pool` → `Pool.toTransport` → `Session.openStream`, and
two concurrent streams return their own responses with the peer's stream identifiers asserted. The
route's behavior is pinned by the five contracts the package registers in the repository's
`AGENTS.md` — the connection carrier, the end-to-end session stream, two concurrent streams,
failure scoping (a mid-connection stream reset is a typed failure on its own stream while the
sibling completes; a peer GOAWAY fails both active handles typed), and credit rows (request-body
DATA frames the peer validates against every granted credit row). The route speaks the shared
`Http.Session` stream capability, not the HTTP/1.1 exchange. With the default
`Config.ownerLane? := none`, `h2Pool` injects `some (ownerLane executor lp)`, so the default
`perOwner` mode partitions connections per observed worker with one connection per key;
`currentOwnerLane?` and `ownerLane` are public, and `Pool.toTransport` exposes the pool's
`openStreamRaw` through `openStreamPolicy?`. Unified `.duplex` and `.subscription` streams over
this pool are refused typed as `.refusal (.unsupportedKind kind)`, and the pinned `h2Carrier`
leaves the optional `closeGracefully?` and `connectionEnd?` hooks unset, keeping its existing
failure mapping and plain `close` path.

Beside that pool route, the module carries the outbound HTTP/2 dispatcher route: one session opens
streams over a single long-lived pinned connection through `TransportLeanin.H2.Outbound` —
`Outbound.connect`, `Session.openStream` from any thread, `StreamHandle.await`, and `Session.close`.
`Outbound.connect` accepts two placements. Called on the carrier loop's owning thread inside
`Runtime.withCarrierLoop`, it issues the connect on worker 0's lane and returns after the h2c
handshake completes, with the connect body running the handshake and then the dispatcher lane
there; the lane performs the HTTP/2 protocol work. Called from a task on any driven lane k of the
same executor, it issues the connect on lane k, homes the session there, and returns once the root
task is accepted, before the handshake; the handshake outcome then surfaces through the session's
typed surfaces: the `Session.close` note, typed `openStream` refusals, and per-handle failures.
Any other caller returns typed `.connectFailed`. `Outbound.connect` reads the h2c handshake's
server SETTINGS and the dispatcher lane's connection frames through `PinnedConn.recvWith?` under
the caller's `Controls`: `clock`, `stop`, `readDeadline` and `deadlineAt` apply to the handshake and
every lane connection read. Each read's relative bound is `readDeadline` reduced by the
whole-millisecond remainder of `deadlineAt` on `clock`, floored, whichever ends sooner; a boundary
already at or past the absolute instant, or a reduced bound of zero, fails as `.error .deadline`
before a read is submitted, and a fired `stop` is the read's stop arm. A pre-fired stop makes
connect return `.error (.receiveFailed "the HTTP/2 server SETTINGS read was stopped")`, and a spent
zero read deadline makes it return
`.error (.receiveFailed "the HTTP/2 server SETTINGS read reached its deadline")`; after a clean
handshake, a stop or deadline retires the active handle as
`.error (.connectionLost "the HTTP/2 connection read was stopped")` or
`.error (.connectionLost "the HTTP/2 connection read reached its deadline")` and surfaces through
`Session.close` as `some (.receiveFailed …)` with the same detail. The default
`Controls.withoutStop hooks clock` — a never-set stop token, no read deadline and no absolute
deadline — preserves the existing read behavior. The session's wake and completion push is keyed to
its owner lane (worker 0 or lane k), not to a literal worker 0. A task mid-step on lane k must not
synchronously await a result that only lane k's progress can produce; the loop-owning thread
drives and awaits through `Runtime.runOn` while the carrier drives lane k, and off-lane threads use
condvar waits. `Session.openStream` is callable from any thread, offers the
stream command to the lane non-blockingly, and returns a per-stream handle; `StreamHandle.await`
reports that stream's assembled response or a typed `StreamFailure` (`connectionLost`, `transport`,
`refused`, `cancelled`, or `deadline`), and `Session.close` ends the session. A peer `RST_STREAM`
retires only its own stream: that stream's handle fails typed `StreamFailure.transport` carrying the
route's rendered HTTP/2 protocol-refusal detail while sibling streams on the same session complete.
`StreamHandle.deadline` and `StreamHandle.cancel` deliver caller-supplied per-stream signals to the
lane through the mailbox: an accepted signal retires that stream alone with one `RST_STREAM`
carrying the CANCEL code (8), its handle's `await` reports `StreamFailure.deadline` or
`StreamFailure.cancelled`, and siblings complete untouched; signaling an already-settled handle is
a benign no-op returning `.ok ()`. A response that arrives before the request's body source has
finished pulling retires the stream through `StreamHandle.await` with the body gate finished, so
the body worker stops pulling. `Session.openStreamDuplex` returns an opaque `DuplexHandle`
whose `read?` delivers response DATA pieces incrementally — one piece per response DATA frame's
application payload — as the lane observes them off the wire while the request's streamed body
source keeps pulling under the credit discipline, and whose `await` reports the authoritative
assembled `Response` at retirement. The pure core publishes the decoded response head only at
retirement, so `read?` is DATA-level only: the response status and headers arrive through `await`,
and response trailers are not represented in `read?`. A request body may be buffered or streamed
from a `Request.bodySource` under credit: the off-lane body worker pulls at most one piece beyond
the octets already written to the wire, and withheld body work resumes on a `WINDOW_UPDATE` or
SETTINGS credit wake.

`Outbound.sessionTransport` exposes one connected dispatcher session through the pure
`Http.Session.Transport` seam. Its `openStreamPolicy?` serves `.awaitOnly` through
`Session.openStream`, `.duplex` through `Session.openStreamDuplex`, and `.subscription` through
the dispatcher's per-subscription delivery queue; its whole-response `send` refuses with typed
`Error.invalidUrl` detail because the transport serves multiplexed streams only. Over that
transport, `Http.Session.Session.openStreamWith`, `openDuplex` and `openSubscription` apply the
session's retry, redirect, trace, body-bound and owner-guard policy, returning `StreamPolicyFailure`
values whose policy refusals are `StreamRefusal` and whose adapter failures map the outbound
`StreamFailure` outcomes onto the unified `Http.Session.StreamFailure` constructors. A
subscription opened through the unified session takes an `Http.Session.SubscriptionHandle`: its
dedicated delivery worker records a thrown callback or thrown `next?` as
`StreamPolicyFailure.deliveryFailed`, reported by `await` and `complete`; a typed `next?` failure
(owner refusal or transport) passes through `await` unchanged, a missing `next?` is recorded as
`.refusal (.unsupportedKind .subscription)`, and a normal response and completion propagate
unchanged.

The module also exposes the exchange-shaped redirect-following route
`Outbound.connectRedirecting`, cleartext h2c prior-knowledge like `Outbound.connect`. It remains
owner-thread-only on worker 0's lane, issued on the carrier loop's owning thread inside
`Runtime.withCarrierLoop`, because its synchronous stream awaits cannot run from a mid-step driven
lane; it owns every session it opens
and closes them all before returning the final `Response` or a typed `RedirectFailure` (`stream` or
`unsupportedLocation`). Each followable redirect's `Location` is resolved as an RFC 3986 reference
against the request's URL and decided by `Http.Policy.Redirect.decide` against the caller's
`Http.Policy.Redirect.Limits` (ten redirects by default). A hop whose destination has the same
origin under the policy's `sameOrigin` rule (scheme and host compared without case, effective
ports with implicit HTTP 80 and HTTPS 443) opens a new stream on the same session using the
policy's next request; a cross-origin hop closes the current session, resolves the destination
authority through `Config.resolver` under the h2 route's `http`-only and 1..65535 port rules,
opens a new session on the owner lane, and sends the next stream there. Every followed hop sends
the policy's next request unmodified, so the shared policy removes `Authorization`, `Cookie` and
`Proxy-Authorization` on a cross-origin hop, removes a caller-supplied `Host` field on every hop
(the request fields derive `:authority` from the destination URL), removes `Content-Length` and
`Transfer-Encoding` when the body is dropped, and adjusts method, body and `bodySource` as the
status prescribes: 301 and 302 replay a `POST` as a bodiless `GET`, 303 becomes a bodiless `GET`
with `HEAD` kept, and 307 and 308 preserve method, body and source. A redirect that would replay a
request body source whose pull already delivered body octets is not followed: the redirect
response is returned as it is and the trace records `RedirectTraceResult.blocked` with the
resolved destination; a redirect that drops the body is still followed, and the dropped source is
never reopened. The hop cap's exhaustion returns the last redirect response as-is; a
non-followable status or a followable response with no `Location` is returned as-is without
reading `Location`; a present but unrepresentable `Location` reports
`RedirectFailure.unsupportedLocation` carrying the raw value; and a resolver, scheme, port or
connect refusal on a cross-origin hop reports `RedirectFailure.stream (.transport …)` with the
adapter's error class before any second request is sent. The additive `onTrace` callback receives
`RedirectTrace` events in h/1.1 order: one `attempt` event per hop numbered from one on every hop,
and a `redirect` event after resolution and decision and before the next hop is sent or the
terminal return, carrying the raw `Location` and the `RedirectTraceResult` (`resolved`, `blocked`
or `unsupported`) the route took there.

Beside the stream and duplex handles, `Session.openSubscription` opens one subscription stream from
any thread and delivers its response DATA application payloads to the caller's `onMessage` callback
through a dedicated per-subscription worker. The seam is keyed on the dispatcher's stream binding
and carries no GraphQL protocol semantics — no messages, no `subscribe`/`next`/`complete` protocol
verbs, no operation types, and no wire-level operation id — so the GraphQL profile layer belongs
upstream of this package as a future consumer of this seam. `SubscriptionHandle` is an opaque token
over the embedded stream handle: `await` reports the assembled authoritative response at
retirement, and `cancel` and `deadline` keep the stream handle's signal behavior and typed
outcomes. `SubscriptionHandle.complete` is the orderly close: for a subscription opened with a
streamed `Request.bodySource` it finishes the body gate so the body worker stops pulling and ends
the request side through the core's END_STREAM lifecycle, retiring when the peer completes its
response side so `await` reports the assembled response and the delivery queue ends; for a
bodyless or buffered request the whole request side is already submitted to the core (a buffered
body is framed under credit), so `complete` is a benign `.ok ()` no-op without a mailbox
round-trip; and `complete` is idempotent, returning `.ok ()` on an already-completed or retired
subscription. A peer reset or protocol refusal retires the subscription typed
`StreamFailure.transport` carrying the route's rendered refusal detail, and connection loss
retires it typed `StreamFailure.connectionLost`; a caller `cancel` or `deadline` retires only its
own stream with its typed outcome while siblings complete. The route's
behavior is pinned by eleven route contracts under `check/` — the
session contract (`transport-leanin-h2-outbound-session-contract`: an owner-thread connect and
bodyless stream end to end, an off-owner connect refusal, and a non-owner thread opening a stream
without the owner driving the loop and awaiting its own response while the owner drives the loop),
the lane-release contract (`transport-leanin-h2-outbound-lane-release-contract`: a stream awaited on
the owner thread and one awaited on a non-owner thread both complete, and a sibling completes while
another stream's consumer is parked before awaiting its handle), the loss contract
(`transport-leanin-h2-outbound-loss-contract`: a peer GOAWAY, an end of input, and an abrupt reset
each fail the active handles with `StreamFailure.connectionLost` carrying the cause while
`Session.close` reports `Error.receiveFailed` with the same episode's detail, and closing during a
parked await fails the handle typed while the close reports clean), the credit contract
(`transport-leanin-h2-outbound-credit-contract`: zero-window streaming and buffered bodies wait for
granted credit while the peer validates every DATA frame's stream, octets, credit, frame limit and
END_STREAM, a failing `bodySource` ends its stream typed `refused`, and a refused post-close open
pulls no source), the reset-scoping contract
(`transport-leanin-h2-outbound-reset-scoping-contract`: a peer `RST_STREAM` with INTERNAL_ERROR (2)
on the first-arrived of two active streams fails that stream's own handle typed
`StreamFailure.transport` carrying the refusal rendered for `ProtocolError.reset 2` while the
sibling completes with its own 200/`ok` response and `Session.close` reports clean), the
stream-signals contract
(`transport-leanin-h2-outbound-stream-signals-contract`: a deadline row and a cancel row each
deliver the signal on one stream's handle, observe `StreamFailure.deadline` or
`StreamFailure.cancelled` on that handle, confirm a second signal on the settled handle returns
`.ok ()`, and observe the sibling's own 200/`ok` response while the peer validates on the wire that
exactly one `RST_STREAM` carrying the CANCEL code (8) arrives on the signaled stream and no other
stream is reset), and the duplex contract (`transport-leanin-h2-outbound-duplex-contract`: a gated
streamed request body keeps pulling while `DuplexHandle.read?` delivers response DATA pieces
`early` then `late` and then `none`, the handle completes with the assembled 200/`earlylate`
response at retirement while the sibling completes its own 200/`ok` response, and the peer
validates on the wire that request DATA arrives after response DATA on the duplex stream), the
profile-routing contract (`transport-leanin-h2-outbound-profile-routing-contract`: two
subscriptions opened before either is awaited each deliver only their own stream's interleaved
response DATA payloads in wire order to their own off-owner worker, each `await` reports its own
assembled 200 response, and the package-local loopback peer validates the wire), the profile-fanout
contract (`transport-leanin-h2-outbound-profile-fanout-contract`: one subscription's consumer parked
inside its callback leaves the lane publishing, so a sibling subscription delivers both its
payloads and awaits its own 200 response while the gate holds, and the parked consumer drains its
queued payloads in wire order after release while the peer validates the wire), and the
profile-close contract (`transport-leanin-h2-outbound-profile-close-contract`: a streamed-body
subscription's `complete` ends its request side with an empty DATA frame carrying END_STREAM on
the wire after the already-sent `req-alpha` piece, the peer serves its responses only after that
END_STREAM and every delivery arrives after `complete` returned, while a second `complete` and a
bodyless request's `complete` return `.ok ()`,
a peer reset carrying INTERNAL_ERROR (2) fails that subscription typed `StreamFailure.transport`
with the rendered `ProtocolError.reset 2` detail, connection loss fails both subscriptions typed
`StreamFailure.connectionLost` matching `Session.close`'s `Error.receiveFailed` detail, and a
caller cancel retires only its own stream with one `RST_STREAM` carrying the CANCEL code (8) and
typed `StreamFailure.cancelled`, with siblings completing and the peer validating the wire), and
the connect-redirect contract (`transport-leanin-connect-redirect-contract`: a same-origin 302/302/
200 chain on one accepted connection with the byte-equal final body and the exact trace sequence
(per-hop attempt numbering restarting at one, each resolved destination bound to the next attempt's
request URL), hop-cap exhaustion returning the capped 302 as-is, non-followable and missing-`Location`
responses returned as-is with no redirect event, an unrepresentable `Location` reported typed, a
cross-origin hop opening a second connection with the first closed before the second opens and the
resolver record binding host and served array, the origin-rule rows (case-shifted scheme and host
keep one connection; a differing port opens the next session), same-origin credentials retained and
cross-origin credentials stripped with `:authority` rebound per hop, the buffered and streamed
replay matrix including a started source's blocked 307 returned as-is and a body-dropping 302
followed without reopening the source, and the early-response rows), plus the standalone
connect-placement, wake-key, owner-affinity, pinned-receive and outbound-mailbox contracts under
`check/contracts/`, and the top-level `check/H2OutboundLaneHandoffContract.lean`, unified
stream policy contract `check/ClientStreamPolicyContract.lean` and client streaming contract
`check/ClientStreamingContract.lean`, described under Build and check.

## Unix-domain carrier

`TransportLeanin.Unix` is the path-pinned HTTP/1.1 client carrier over a filesystem-path Unix-domain
socket. It is `http`-only and additive: it does not change the TCP one-shot exchange, the pooled or
multiplexed `Client` routes, or the `Client`/`Standalone` facades.

`FixedAuthority` is the connection's one canonical authority. Its constructor is private and its
public fields are the read-only canonical `host : String` and `port : Nat` (default `80`);
`FixedAuthority.of? (host : String) (port : Nat := 80) : Option FixedAuthority` is the only
builder. `of?` refuses an empty host, brackets, whitespace and control characters, a host carrying
an embedded port, and a port outside 1..65535; it lowercases an accepted host, validates a
colon-bearing host through `Http.Url.parse?` as an unbracketed RFC 3986 IPv6 literal, and stores
it unbracketed. `FixedAuthority.hostHeader : FixedAuthority → String` renders the canonical `Host`
value as `Http.Url.authorityHost host` plus `:port` only when `port != 80`.

`TransportLeanin.Unix.carrier` adapts an owner-lane `LeanIn.Runtime.PinnedConn` obtained from
`LeanIn.Net.Unix.connectPinned` to the exchange seam's `Transport` record. Its read arms
`PinnedConn.recvWith?` with the exchange's relative or absolute per-read bound and the caller's
stop token at most 65536 bytes per call (a per-call deadline or stall maps to `.deadline`, and a
caller stop that won maps to `.ok none`); its send elides empty bytes and writes non-empty bytes
through `sendAllAsync`; its release closes the pinned connection on worker 0's lane through
`Pinned.start`, mapping a refused, failed, cancelled or lane-stopped close to `.cleanupFailed`.
`TransportLeanin.Unix.sessionTransport` is the public `Http.Session.Transport
TransportLeanin.Error IO` over a `path : ByteArray`, a `FixedAuthority`, a `TransportLeanin.Config`,
the supplied executor and carrier loop, and a `controls : IO TransportLeanin.Controls` factory.

For every `send` or `sendBounded?`, `sessionTransport` validates the request before any connect or
write: the URL scheme (compared lowercased) must be `http` (otherwise `.unsupportedScheme`), its
effective port must be 1..65535 and equal the fixed authority's port and its lowercased host must
equal the authority's host (otherwise `.invalidUrl`), and the request must carry exactly one `Host`
field whose value equals `authority.hostHeader` exactly; an absent, duplicate or differing `Host`
is `.invalidHost`. The transport never injects, replaces, trims or canonicalizes `Host`: the
caller supplies the canonical value, and on a followed redirect the caller's `Http.Session`
`prepareHop` hook must supply it. An accepted request is mapped for the exchange to scheme `http`,
the stored canonical host and port, and the caller's path and query; the caller's own `Request`
value stays unchanged.

The owner-lane precondition runs next, before anything is enqueued, connected or written: the
calling OS thread must be the supplied carrier loop's exact recorded owner thread, must own a
registered carrier loop, and the executor must not be stopping; any other caller returns typed
`.connectFailed` and queues nothing. A fresh carrier is opened and dispatched on worker 0's pinned
lane for each `send`/`sendBounded?`, so retry attempts use fresh carriers. `connectPinned` receives
the configured connect timeout clamped to `UInt32` and reduced by the floored whole-millisecond
remainder of `Controls.deadlineAt`; an already-set stop refuses `.protocolFailed .cancelled` before
connect, an already-reached absolute deadline refuses `.connectFailed` before connect, and a
deadline reached after connect closes the fresh connection explicitly before any exchange starts.
The exchange then carries one closing whole-response HTTP/1.1 exchange under the caller's
`Controls`, so cancellation and relative/absolute deadline behavior match the carrier seam.

`TransportLeanin.exchangeOverTransport (config : Config) (request : Request) (controls : Controls)
(transport : Transport) (limit? : Option Nat := none) : EA Response` is the public whole-response
entry over a supplied byte-carrier record. It validates and renders the request before any carrier
write and closes the supplied carrier exactly once on every path — validation refusal, write, read
or protocol failure, cancellation, deadline, over-limit refusal and success. A close failure beside
a primary failure joins both as `.cleanupFailed` naming the primary and the release failure; a
close failure on an otherwise successful exchange is the returned `.cleanupFailed`.

`sendBounded?` supplies its body limit to the bounded exchange, so a response whose body crosses
the limit fails typed `.protocolFailed (.wire (.bodyTooLarge limit))`, wrapped as
`Http.Session.BoundedFailure.error`; there is no unbounded fallback. Through
`Http.Session.Session`, same-authority redirects follow the shared `Http.Session` policy, and a
same-authority followed hop needs its canonical `Host` from the caller's `prepareHop` or is
refused `.invalidHost`; a cross-authority redirect's foreign hop is refused `.invalidUrl` before
any connect or write on that hop, while the shared policy strips `Authorization`, `Cookie` and
`Proxy-Authorization` on that hop. Retry and redirect policy remain those of `Http.Session`.

First-slice limits: `sessionTransport` exposes only `send` and `sendBounded?`; `sendSource?`,
`openStream?` and `openStreamPolicy?` are `none`. There is no pooling or connection reuse, no
`Client` or `Standalone` facade change, no TLS over Unix (the scheme is always `http`), no HTTP/2
or WebSocket over Unix, and only a filesystem socket path is supported (no abstract namespace).

## Client facade

`TransportLeanin.Client` is the direct-import facade for a multi-worker client, an opt-in shared
origin pool, a worker-bound standalone client and owner-bound stream handles. Callers write
`import TransportLeanin.Client`; the package root `TransportLeanin` does not re-export the module.
The facade exposes `Error`, the configuration vocabulary (`ConnectionConfig`, `PoolKey`,
`ConnectionConfig.poolKey`, `Config`, `Standalone.Config`), opaque `Client`, opaque `OriginPool`,
opaque `Standalone` and the owner-bound `StreamHandle`; no `Subclient` declaration exists. The
existing `Pool` and `H2` surfaces are unchanged.

### Configuration and errors

`ConnectionConfig` carries the connection-level settings for one destination: `protocol : Http.Protocol.Preference := .negotiate`, `tls : Http.Client.TlsConfig := {}`, `limits : Http.Wire.Limits := {}`, `recvChunkSize : UInt64 := 65536`, `connectTimeout : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 10000`, `h2ReceiveWindow : Http.H2.ReceiveWindowSettings := {}` and `resolver : LeanIn.Net.Resolver := default`.
`Http.Client.TlsConfig` carries `verification : Http.Client.Verification := {}` (`caFile`),
`clientIdentity : Option Http.Client.ClientIdentity := none`, `serverName : Option String := none`
and `postHandshakeAuth : Bool := false`. `serverName` is the connection-level TLS server-name
override for SNI and peer-certificate verification: when `some name` (a valid DNS hostname per
`Http.Client.TlsConfig.validServerName`), TLS verification uses that name while the URL authority
still names the connection address, resolver input, canonical origin, redirect/credential
policy, and HTTP/WebSocket `Host` header; `none` verifies the URL host as before. The override is
never DNS-resolved, and an invalid value is refused before any resolver lookup or socket with the
transport's `Error.tlsFailed (Tls.Error.setup)` (wrapped by the client error channel).
`ConnectionConfig.poolKey config origin` builds the `PoolKey` compatibility key: the canonical
`origin` plus `protocol`, `tls` (including `serverName`), `limits`, `recvChunkSize`,
`connectTimeoutMs` (whole milliseconds, non-positive clamped to zero) and `h2ReceiveWindow`. Path,
query and request headers never participate, and the function-valued `resolver` is excluded: two
configurations differing only in resolver share an entry and use the resolver of the entry's
opening owner, while configurations differing only in `tls.serverName` or `h2ReceiveWindow` never
share a connection or pool entry.
`PoolKey` derives `Repr`, `BEq` and `DecidableEq`; `ConnectionConfig` derives no `Repr` or `BEq`
because `resolver` is function-valued. `ConnectionConfig.protocol` and `PoolKey.protocol` carry
the same `Http.Protocol.Preference` as `Http.Client.DestinationConfig.protocol` and
`TransportStd.Config.protocol`; no separate HTTP/3 capability knob exists. The default
`.negotiate` excludes HTTP/3: where HTTP/2 over TLS is carried it offers `["h2", "http/1.1"]`
(HTTP/2 with HTTP/1.1 fallback in one ALPN handshake), a route or capability set carrying only
HTTP/1.1 offers `["http/1.1"]`, and cleartext keeps the existing h2c prior-knowledge/HTTP/1.1
choice. It never offers, selects, or upgrades to HTTP/3 and opens no Alt-Svc discovery or
UDP/QUIC probe or connection while HTTP/3 is disabled. Pure helpers `Http.Protocol.Preference.isAutomatic`,
`Http.Protocol.Preference.requestsHttp3`, `Http.Protocol.automaticAlpn`, and
`Http.Client.DestinationConfig.requestsHttp3` expose the policy. Explicit `.http3` returns the
typed `.reserved .http3` refusal before any socket, pool, or carrier work; explicit `.http2` and
`.http1` pin their transport; there is no silent fallback from HTTP/3 to HTTP/2 or upgrade from
HTTP/2 to HTTP/3. `TransportQuic` remains the standalone explicit opt-in HTTP/3 client over
UDP/QUIC with ALPN `h3` until unified integration.

`Config` carries `connection : ConnectionConfig := {}`, `retry : Http.Policy.Retry.Policy Nat := {}`, `redirectLimits : Http.Policy.Redirect.Limits := {}`, `maxBodyBytes : Nat := Http.Wire.defaultMaxBodyBytes`, `maxConnections : Nat := 1`, `pendingLimit : Nat := 64`,
`drainDeadlineMs : Nat := 5000`, `profile : Option Http.Client.Profile := none`, `signer : Option Http.Client.RequestSigner := none`, `now : IO Nat := pure 0`, `pool : Option OriginPool := none` and `telemetry : Http.Telemetry.Observer := {}`. `maxConnections` bounds the HTTP/1.1 connections one worker opens per
destination (the HTTP/2 connection is always one); `pendingLimit` bounds the per-worker pending
queue; `drainDeadlineMs` is the finite drain deadline in milliseconds. `pool := none` keeps
private per-worker state closed with the client; `pool := some pool` shares refcounted per-worker
entries keyed by `PoolKey`.

`Config.telemetry` and `Standalone.Config.telemetry` attach the observer-agnostic
`Http.Telemetry.Observer` seam. The default `{}` (`Http.Telemetry.Observer.inert`) is inert: no
headers are prepared or injected, no callback has an effect, no clock is read for telemetry, and
no socket, negotiation or IO is added, so requests, failures, connection sharing and pool keys
are unchanged. The observer is not part of `PoolKey` or `EndpointConfig`, so configurations
differing only in `telemetry` share pool entries and connections. With a supplied observer, each
accepted request through `Client.run`/`runOn`/`openStream`/`openStreamOn` and
`Standalone.run`/`runOn`/`openStream`/`openStreamOn` reports one logical client lifecycle. Each of
those entries accepts a trailing defaulted `TransportLeanin.Client.CallOptions := {}` with
`parent : Option Http.Telemetry.TraceContext := none` and
`destinationRole : Option Http.Telemetry.DestinationRole := none`. Pre-start
refusals (owner, closed, destination, placement, unsupported stream kind/options,
`maxAttempts := 0`, base preparation failure) emit no callbacks; `onClientStart` reports the
caller's method and URL and a protocol hint that is the fixed selected protocol (explicit
`.http1`/`.http2` or cleartext h2c) or the cached adaptive HTTPS selection, and `none` before the
first adaptive HTTPS `.negotiate` handshake has selected a protocol; `prepareHop` runs at the
start of every hop (hop 0 and each followed redirect) before signing and `prepareAttempt` runs
before every attempt after signing, with non-empty returned headers merged over the request
(same-name injection overriding existing fields, an empty array leaving it unchanged);
`onPayload` reports each nonempty request/response increment (whole bodies, pulled
`bodySource` pieces, whole responses, and streaming response payloads delivered through `next?`
plus the `await` remainder) with its hop and attempt; `onAttempt` reports each attempt's outcome
and accumulated request/response bytes; `onRetry` precedes a replay with the policy delay and
outcome; `onRedirect` reports a redirect decision with `.followed`, `.notFollowed`, `.hopLimit`,
`.blocked` or `.unsupportedLocation`; and `onClientComplete` runs exactly once per request or
handle as the last callback, including on `cancel`/`deadline` (with `.failure .cancelled` or
`.failure .deadline`), carrying `retries`, `redirects` and byte totals equal to the sum of
`onPayload` increments, with `durationMs` left `none`. Handle operations `streamId?`,
`unprocessed?`, `complete` and the `*On` placement helpers add no duplicate callbacks; hook
exceptions are not caught or typed: a throwing hook can stall the carrier run rather than return a
typed error, so hooks are expected not to throw (no typed-error return guarantee); the core
`Http.Session` propagates its own hook exceptions unchanged.

Each entry resolves its parent inside the request's `Task.Async` entry:
`TransportLeanin.Client.captureParent` reads the ambient `LeanIn.Task.Local` through
`TransportLeanin.Client.parentOfLocal`, preferring the typed `Task.Local.traceContext` and falling
back to a legacy `trace` string only when the typed context is absent; precedence is explicit
`CallOptions.parent`, then the ambient local, then `none`. The call allocates one nonzero
lifecycle token through `Http.Session.nextRequestId` before placement, so `requestId`, resolved
parent and `destinationRole` stay stable on every record (client start, hop and attempt
preparation contexts, attempt observations and terminal lifecycle), including `retainBody := false`
streams and cross-worker handle `*On` operations. `destinationRole` is carried on the records
only: `prepareHop`/`prepareAttempt` still prepare headers from the request span, and only the
optional `packages/http-otel` adapter maps the role into its context.

The seam type and callback vocabulary live in the core package: `Http.Telemetry` in
`Http/Telemetry.lean` defines the inert-by-default `Observer` record, the bounded `Outcome` and
`FailureKind` values, `RouteTemplate`, `PayloadBytes`, `TraceContext`, `DestinationRole` and the
client/server lifecycle records. `Http.Session.Config.telemetry` accepts the same observer for
direct session use; `Http.Session.CallOptions` (`requestId? : Option Nat := none`, `parent`,
`destinationRole`) and `Http.Session.nextRequestId` carry the per-call lifecycle token and seam
fields, with `some 0` and `none` allocating a fresh nonzero token and a supplied nonzero token
honored. The pure core session does not capture ambient locals and reports only
`CallOptions.parent`. `Config.telemetry`
and `Standalone.Config.telemetry` forward that observer unchanged through the policy loop; parse
failures and body/style limits surface as their bounded `.failure` kinds, retries and redirects
stay within the configured policy bounds, and the terminal lifecycle totals equal the reported
increments with `durationMs` `none` because the adapter reads no telemetry clock. An application
that wants OpenTelemetry emission can wrap the observer with the optional `packages/http-otel`
adapter (`HttpOtel.ClientAdapter.new` and pass `adapter.observer` as `Config.telemetry`), which
injects W3C headers and records spans and metrics from the same callbacks; see
[docs/TELEMETRY.md](../../docs/TELEMETRY.md) for the full seam and adapter reference. The core
seam check drives the public session entries and `Http.Telemetry` values over in-memory transports
and observers after the library is built:

```bash
nix develop "path:$PWD" -c lake build
nix develop "path:$PWD" -c lake env lean --run tests/telemetry/Check.lean
```

`Error` is an inductive refusal and lifecycle vocabulary whose constructors are kept distinct:
`protocolRefused (Http.Protocol.Refusal)`, `unresolvedDestination (Url)`, `wrongDestination (expected actual : Http.Client.Origin)`, `unboundContext`, `wrongWorker (expected actual : Http.Session.OwnerToken)`, `wrongExecutor`, `busy (detail : String)`, `closing`, `closed`,
`drainDeadline`, `connectionLost (detail : String)`, `goAwayUnprocessed (lastStreamId : UInt32)`,
`h2ResponseFrameBudgetExceeded (limit : Nat)`, `invalidH2ReceiveWindow (detail : String)`,
`streamProtocol (error : Http.H2.ProtocolError)`, `transport (TransportLeanin.Error)` and
`signer (Http.Client.SignerFailure)`. A typed `.streamProtocol error` preserves the whole typed
`Http.H2.ProtocolError`, and `.protocol (.tooManyFrames limit)` keeps the existing
`.h2ResponseFrameBudgetExceeded limit` mapping; the other constructors and representations are
unchanged. The protocol mapping is applied consistently on the stream, exchange and
connection-error paths. `Error.toString` and the `ToString Error` instance render one line naming
the class and detail (for example `HTTP/2 response frame budget exceeded: 1024 frames` for
`.h2ResponseFrameBudgetExceeded 1024`, `invalid HTTP/2 receive window settings: <detail>` for
`.invalidH2ReceiveWindow detail` and `HTTP/2 protocol refusal: {reprStr error}` for
`.streamProtocol error`); a prose detail never stands in for a class. The retry classifier marks
`.streamProtocol _` retryable, preserving the prior flattened `receiveFailed` behavior for a peer
protocol refusal, while non-idempotent replay remains governed by request
idempotence/replayability and the signer `allowRetry`. `Error.unprocessedFor? (streamId : UInt32) : Error → Bool` is pure and matches `Http.Session.h2Unprocessed?`: true for typed
`.streamProtocol (.reset 0x7)` (REFUSED_STREAM) and for GOAWAY above `streamId` (including
`.goAwayUnprocessed lastStreamId`), false for other resets, GOAWAY at or below `streamId`, and
non-protocol errors. The owner-checked
`StreamHandle.unprocessed? (handle) (error)` returns
`LeanIn.Task.Async (Except (StreamPolicyFailure Error) Bool)` bound to the handle's current
stream id, returning `false` when no stream identifier is allocated, and `StreamHandle` remains
opaque.

### HTTP/2 receive-window configuration and tv-fuse usage

`ConnectionConfig.h2ReceiveWindow` and the matching `Standalone.Config.h2ReceiveWindow` (default
`{}`) carry `Http.H2.ReceiveWindowSettings`, the opt-in client receive-window scaling and
credit-batching configuration. Its defaulted fields are `initialStreamWindowSize : Nat := 65535`
(accepted `1..2147483647`), `connectionReceiveWindow : Nat := 65535` (accepted
`65535..2147483647`; RFC 9113 flow control cannot shrink the connection window below the
protocol initial 65,535) and `windowUpdateThreshold : Nat := 0` (accepted `0..2147483647`).
`initialStreamWindowSize` rejects 0 because this client sends no initial stream `WINDOW_UPDATE`,
so a zero stream window would never receive response DATA; `ReceiveWindowSettings.validate`
returns a detail naming the field, its observed value and its accepted interval. On every
H2-capable plan (explicit `.http2`, cleartext h2c `.negotiate`, and https adaptive `.negotiate`)
the backend validates the settings before any socket, handshake or actor start and refuses an
invalid value as the typed `Error.invalidH2ReceiveWindow detail`; explicit `.http1` ignores the
field. `h2ReceiveWindow` is part of `PoolKey`, so configurations differing only in it never
share a connection or pool entry. The pure core also exposes `Http.H2.ReceiveWindowSettings`,
`defaultReceiveWindowSettings`, `ReceiveWindowSettings.validate`, `clientSettingsFor`,
`initialConnectionWindowUpdate?` and `Multiplexer.initialStateWith`; `Multiplexer.newWithConfig`
validates before any carrier read or write, while `Multiplexer.new` and the one-shot
`Http.H2.exchange` keep the default preface, SETTINGS and no flow-control change.

At connection setup the defaults are byte-identical to the previous default: SETTINGS carries
only `ENABLE_PUSH: 0`, no stream-0 `WINDOW_UPDATE` is sent, and credit returns immediately per
frame and per acknowledgement (threshold 0 reproduces the base action order). A non-default
`initialStreamWindowSize` appends `SETTINGS_INITIAL_WINDOW_SIZE` to client SETTINGS; a
`connectionReceiveWindow` above 65,535 writes one stream-0 `WINDOW_UPDATE` with increment
`connectionReceiveWindow - 65535` after SETTINGS and before the server SETTINGS is read. New
response streams start with the configured stream receive window, and a DATA frame above either
peer-visible receive window is the connection-level flow-control refusal. Peer SETTINGS
send-window changes, zero and small peer windows, the 31-bit overflow refusal, the `.negotiate`
ALPN policy and the no-`h3` rule are unchanged; no HTTP/3 behavior changes.

Credit batching uses the flush rule `pending > 0 && (threshold == 0 || pending >= threshold || remainingWindow <= threshold)`; a flush writes stream then connection `WINDOW_UPDATE` frames for
the exact pending amount. With threshold `n > 0`, withheld credit is bounded by `n - 1` (or by
the configured window when smaller) and the `remainingWindow <= threshold` arm keeps the peer
from stalling while credit is pending. Retaining DATA returns both windows' wire credit (padding
included, since padding is charged on receive) by the rule; non-retaining DATA never returns
stream credit before the consumer's `.ackResponseData`, while connection credit is restored
independently so siblings proceed, and empty or padding-only DATA restores stream credit
immediately. Withheld stream credit is discarded with the stream on retire, cancel, deadline,
`RST_STREAM` or GOAWAY, while connection pending credit is retained until its flush rule or
cleared by `failAll`; an acknowledgement overflow retires only that stream with `RST_STREAM`
FLOW_CONTROL_ERROR and a stream-scoped protocol flow-control failure. Unconsumed non-retaining
data on a stream is bounded by the configured stream receive window and total in-flight response
data across streams by the configured connection receive window; retained bodies remain bounded
by the per-response frame budget and `maxBodyBytes`. `StreamOptions.coalesceChunkSize` still
applies only to HTTP/2 `.streaming`, merges already-queued pieces at pop time and carries the
summed wire credit so one acknowledgement restores the exact summed stream credit; a larger
configured stream window raises the queued coalescing bound (default 65,535 octets, at most
49,152 octets with 16 KiB frames).

For tv-fuse on release `v0.34.0`: use `.negotiate` per endpoint (Cosmos endpoints negotiate ALPN
`h2`; Blob endpoints negotiate no ALPN and fall back to HTTP/1.1, while explicit `.http2` refuses
Blob), share one `LeanIn.Runtime.Executor` across endpoints with worker counts measured at
1/2/4/8 (baseline 4), and size the Blob HTTP/1.1 pool with `ConnectionConfig.maxConnections` (the
1/2/4/8 ladder; baseline 4 workers x 4 connections = 16 connections with `pendingLimit 64`). Use
non-retaining `.streaming` (`retainBody := false`) with bounded consumption for large transfers
and `coalesceChunkSize := some 65536` only when coalescing H2 pieces; Cosmos queries multiplex
over one H2 connection per `(worker, origin)`. The H1 pool and the H2 connection are alternative
routes selected by the ALPN outcome, not interchangeable capacity. The default remains
65535/65535/0; recommended opt-in `h2ReceiveWindow` profiles to measure, not claimed defaults,
are `{ initialStreamWindowSize := 262144, connectionReceiveWindow := 1048576, windowUpdateThreshold := 65536 }` and the larger `{ initialStreamWindowSize := 1048576, connectionReceiveWindow := 8388608, windowUpdateThreshold := 262144 }`. Raising the stream window
raises the per-stream memory bound for unconsumed non-retaining data and raising the connection
window raises the aggregate in-flight response bytes across streams; retained bodies stay bounded
by the response frame budget and `maxBodyBytes`. Measure these profiles against tv-fuse's traffic
as diagnostics with no thresholds; the loopback rows are recorded in `docs/PERFORMANCE.md` under
**Recorded workstation development-loop mixed HTTP/2 and HTTP/1.1 client benchmark**.

`Http.Session.StreamOptions` carries the defaulted per-call controls `followRedirects := true`,
`maxBodyBytes := none`, `ownerGuard := .shared` and the additive `retainBody := true` and
`coalesceChunkSize : Option Nat := none`; the existing fields, defaults and derivations are
unchanged. `retainBody` and `coalesceChunkSize` are `TransportLeanin.Client` facade options, and
`Http.Session`'s own streaming driver ignores them.
With the default `true`, HTTP/1.1 `.streaming` keeps today's retaining behavior: `next?`
delivers `.head`, non-empty `.data` pieces in wire order, non-empty `.trailers` and `.end`, and
`await` returns the assembled body. With `retainBody := false`, HTTP/1.1 and HTTP/2 `.streaming`
are non-retaining: the same event order omits empty data pieces and empty trailer arrays and
never retains or appends the body in the H2 core or facade, and `await` at any point drains any
unread remainder without retaining, counts all delivered octets cumulatively against
`maxBodyBytes`, and returns the terminal `Response` with metadata and trailers and
`body := ByteArray.empty`; repeated `await` returns the same cached terminal `Response`. Cancel
and deadline deliver typed `.stream (.cancelled)` or `.stream (.deadline)`, a read failure
delivers the existing typed transport failure, and an over-bound `next?` or `await` returns
typed `.refusal (.bodyTooLarge limit)`: HTTP/1.1 closes the carrier (close-on-abandon), while
HTTP/2 resets only that stream with `RST_STREAM` CANCEL and keeps the connection reusable;
terminal outcomes stay sticky for later calls. Normal completion returns a reusable HTTP/1.1
carrier to its pool and leaves the HTTP/2 connection reusable, while cancel, deadline, read
failure and over-bound refusal close the HTTP/1.1 carrier and remove it from the pool. HTTP/2
non-retaining stream receive credit is withheld per stream until consumption, so unconsumed
data on one stream is bounded by that stream's receive window (65,535 octets by default, or the
connection's configured `h2ReceiveWindow.initialStreamWindowSize`) while connection credit is
restored by the connection flush rule so siblings proceed; non-retaining DATA frames are exempt from the
1024-frame response budget while header blocks keep it. Default retaining HTTP/2 `.streaming`
enforces cumulative response DATA application payload octets incrementally at arrival against
`options.maxBodyBytes` or the destination/client limit (padding excluded; exact bound allowed):
crossing records sticky `.refusal (.bodyTooLarge limit)` on `next?`/`await`, drops queued
events so refusal precedes them, resets only that stream with one `RST_STREAM` CANCEL, feeds
the crossing frame through the retired-stream path for connection credit without retaining its
payload or spending active-stream frame budget, and keeps the connection, siblings and reuse
usable. Below the bound, assembled body, metadata, trailers and `await` are unchanged; padding
and empty DATA, coalescing (application payload counted once at arrival and pop-time merge),
the 1,024-frame response budget for responses within their body bound, non-retaining,
reset/GOAWAY/cancel/deadline, TLS H2/h2c and H1 behavior are unchanged. Non-`.streaming` HTTP/2
kinds (`.awaitOnly`, buffered, `.duplex`, `.subscription`) retain their existing
post-await/policy bound behavior; all H1 behavior is unchanged; non-`.streaming` kinds with
`retainBody := false` refuse typed `.refusal (.unsupportedKind …)` without opening a stream or
sending request bytes. The adapter does not force-interrupt an `IO` `BodyReader.next` parked
inside a caller's `Request.bodySource`: `StreamHandle.cancel` and `StreamHandle.deadline` stop
late request-body offers from the adapter's `BodyGate`, and once the stream terminates any
piece the caller's source returns later is discarded without a wire DATA frame, while the
caller's own stop or queue close must unblock a parked `BodyReader.next` and the unblocked
read's result is then discarded. Do not rely on cancel or deadline to wake a blocked
`BodyReader.next`; no automatic wake is claimed. On HTTPS HTTP/2 `.streaming`, the non-retaining
`bodySource` behavior is pinned by `transport-leanin-https-h2-streaming-contract`, covering
response `.head`/`.data` arriving before request END_STREAM under flow-control credit,
connection and per-stream `WINDOW_UPDATE` timing, headers-only responses, cancel/deadline
scoping with a parked caller-owned reader, and an interleaved burst with a TLS 1.3 KeyUpdate
probe; no `.wantRead`-during-write failure reproduced on either schedule, though the client read
arm may process the KeyUpdate before the next write, so no production fix is claimed.

With `coalesceChunkSize := some n` (`n > 0`) on an HTTP/2 `.streaming` handle, consecutive
already-queued same-stream non-empty `.data` events merge at pop time into one `.data` event of
at most `n` application-payload octets; a lone first piece larger than `n` is delivered
unchanged, and a lone or partial queued batch flushes immediately without waiting for more
network data. `none` (the default) and `some 0` keep per-piece delivery; HTTP/1.1, the
non-`.streaming` kinds `.awaitOnly`, `.duplex` and `.subscription`, and generic `Http.Session`
transports ignore the option. Coalescing preserves exact byte order and totals, the
`.head`/`.data`/`.trailers`/`.end` ordering and empty-piece omission, and stops merging at any
non-`.data` event. Each merged non-retaining event carries the summed wire credit (padding
included) of its source events, so one acknowledgement on consumption restores the exact summed
stream receive credit; unconsumed data stays bounded by the stream receive window (65,535
octets by default, or the connection's configured `h2ReceiveWindow.initialStreamWindowSize`),
and no persistent coalescing buffer, task or wire frame is added. A
coalesced event's application-payload octets count once cumulatively against `maxBodyBytes`, and
a crossing event records the sticky typed `.refusal (.bodyTooLarge limit)` and resets only that
stream with `RST_STREAM` CANCEL as in the per-piece path. Default retaining HTTP/2 `.streaming`
behavior below the bound, non-retaining HTTP/2 `.streaming` behavior, and HTTP/1.1 behavior are
unchanged. Because the client advertises a 16,384-octet receive frame limit and the default
stream receive window is 65,535 octets, non-retaining coalescing with 16 KiB frames is bounded
by the queued window at 3 frames/49,152 octets even for a larger target (a configured larger
stream receive window raises that bound to the stream window), while retaining mode's immediate
default-threshold credit can reach a 4x16 KiB/64 KiB target.

### Client

`Client` is opaque with no public constructor, field or eliminator. `Client.new {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config) (controls : IO TransportLeanin.Controls) : IO (Except Error Client)` validates that a configured shared pool belongs to the same executor
(`wrongExecutor`) and is not closed (`closed`), and allocates empty state without opening any
socket.

`Client.run (client : Client) (request : Request) (options : CallOptions := {}) : LeanIn.Task.Async (Except (Http.Session.Failure Error) Response)` and `Client.openStream (client : Client) (request : Request) (kind : Http.Session.StreamKind := .awaitOnly) (options : Http.Session.StreamOptions := {}) (call : CallOptions := {}) : LeanIn.Task.Async (Except (Http.Session.StreamPolicyFailure Error) StreamHandle)` are
`LeanIn.Task.Async` operations. Each call observes `Async.currentOwnerLane?` before any state
access: an absent lane returns typed `unboundContext`, a foreign executor `wrongExecutor`, and a
request is routed to that worker's private connection state keyed by `(worker, PoolKey)` and
created lazily single-flight, or to the configured `OriginPool` entry. HTTP/2 uses strictly one
connection per worker and destination with the server's `SETTINGS_MAX_CONCURRENT_STREAMS`
admission and bounded FIFO pending queue; HTTP/1.1 uses the bounded per-worker pool with
`maxConnections` (default 1) lazy growth, bounded FIFO queue and typed `busy` overflow before
write. Profile defaults and request overrides, per-attempt/hop signing, retry, redirects and
`maxBodyBytes` are applied by the shared policy: retry and replay follow the request's
idempotence/replayability and signer `allowRetry`; a started request-body source is not replayed
or followed across a replay-preserving redirect, while a body-dropping redirect is followed
without reopening the source. On HTTP/2 a peer GOAWAY reports streams above `lastStreamId` as
typed `goAwayUnprocessed` (also classified unprocessed by `Error.unprocessedFor?` and
`StreamHandle.unprocessed?`), drains streams at or below it without overlapping a replacement
connection, and honours `drainDeadlineMs`; a transport loss fails active work with typed
`connectionLost` without silent replay. The production per-response frame budget remains
`Http.H2.Multiplexer.maxFramesPerStreamResponse = 1024` frames for a retaining response
(HEADERS, DATA and trailers), while non-retaining `.streaming` DATA frames are exempt and header
blocks keep the budget. When a retaining response exceeds that budget, the connection-level
HTTP/2 protocol refusal ends the connection and fails every active stream on it with the typed
`h2ResponseFrameBudgetExceeded 1024` refusal instead of `connectionLost`, `receiveFailed` or a
per-stream `.bodyTooLarge` refusal; the outcome is sticky on repeated `next?`/`await` calls,
classifies permanent with no replay, and a later request opens a replacement connection. An
8 MiB retaining response (within the budget) succeeds with the full body, and a 16 MiB
`retainBody := false` non-retaining response succeeds because DATA frames are exempt from the
frame budget. The HTTP/2 connection actor keeps one outstanding
spawned read arm per connection lane: ordinary opens, `next?` pulls, request-body
chunk/end/fail offers and close wake the lane without cancelling a live native read, so a
completion the carrier has already accepted is delivered as response HEADERS/DATA instead of
being discarded under concurrent `.duplex` and `.subscription` traffic. The read arm's stop is
cancelled only at terminal teardown, while read deadlines, per-stream cancel/deadline signals,
flow control, owner-lane access and typed failures keep their existing behavior.

On `https`, the pooled/multiplexed routes share the same verified TLS inputs
(`ConnectionConfig.tls.verification.caFile`, the optional paired client certificate/key, the
optional `ConnectionConfig.tls.serverName` override for SNI and peer-certificate verification,
and the plan's ALPN offer): explicit `.http2` selects one verified TLS HTTP/2 connection per worker and
destination offering only ALPN `["h2"]`, with no silent HTTP/1.1 fallback; explicit `.http1`
selects the bounded HTTP/1.1 TLS pool with ALPN `["http/1.1"]`; cleartext `.negotiate` and
`.http2` keep plaintext h2c prior knowledge with no TLS or ALPN. HTTPS `.negotiate` performs one
verified TLS handshake on the first request offering ALPN `["h2", "http/1.1"]` and selects `h2`
for one HTTP/2 connection actor adopting that already-handshaked connection, or `http/1.1` or no
ALPN for the bounded HTTP/1.1 TLS pool seeded with that same connection (later pool connections
offer ALPN `["http/1.1"]` only). No probe connection or second handshake is opened, the
selection is cached per `(worker, origin, PoolKey)` with a single-flight first negotiation, and a
failed first negotiation is not cached, so a later request retries one fresh handshake. After
selection there is no protocol fallback: an H2 replacement offers ALPN `["h2"]` only and H2
failures stay typed connection loss, GOAWAY drain, reset or response frame-budget refusal;
adaptive H1 serves await-only and
`.streaming` (retaining and non-retaining) and refuses `.duplex`/`.subscription` typed
`.unsupportedKind` before pool work. On explicit `.http2`, a `run` call refuses an unoffered ALPN
selection at the handshake as typed
`Failure.transport (.transport (.tlsFailed .handshake))`, an absent selection as
`Failure.transport (.transport (.unsupportedAlpn "none"))`, and a defensive selection other than
`h2` as `Failure.transport (.transport (.unsupportedAlpn protocol))`; on adaptive `.negotiate`,
`h2` selects H2, `http/1.1` or no ALPN selects H1, an unoffered selection fails the handshake as
`Failure.transport (.transport (.tlsFailed .handshake))`, and any other selection maps to the
defensive `Failure.transport (.transport (.unsupportedAlpn protocol))` (unreachable through a
compliant TLS stack). With `ConnectionConfig.tls.serverName := some name`, the valid DNS name is
the session's SNI and peer-certificate identity on every pooled/multiplexed route
(`Standalone`, `Client`, `OriginPool`, adaptive `.negotiate`, explicit `.http2`/`.http1`) while
the URL authority still names the connection address, resolver input, canonical origin,
redirect/credential policy, and `Host` header; `none` verifies the URL host. The override is
never DNS-resolved, is preserved across H2 replacement connections, and is part of `PoolKey`
through `tls` while the resolver remains excluded, so different overrides never share a pool
entry or connection. An invalid override is refused before any resolver lookup or socket as
`.error (.transport (.tlsFailed .setup))` from `Standalone.new`, as
`Failure.transport (.transport (.tlsFailed .setup))` from `Client.run`/`OriginPool`, or as
`.stream (.transport (.tlsFailed .setup))` from `Client.openStream`; a wrong override, or no
override against a certificate that does not name the URL host, is `hostnameMismatch`, an
untrusted or unreadable CA is `untrustedCa` or `caFile`, and mTLS identity
is unaffected. The resolver/hosts workaround that mapped a certificate DNS name to loopback is
superseded; `resolver` resolves only the URL authority. An untrusted CA or hostname mismatch is
`Failure.transport (.transport (.tlsFailed .untrustedCa))` or
`Failure.transport (.transport (.tlsFailed .hostnameMismatch))`; a zero `recvChunkSize` on the
explicit TLS HTTP/2 route is refused before connecting as
`.error (.transport .invalidRecvChunkSize)` from `Standalone.new` (or a typed
`invalidRecvChunkSize` transport
refusal on the first request where the `Client` backend opens lazily), and on the adaptive
`.negotiate` and explicit `.http1` TLS routes it is typed `invalidRecvChunkSize` before
connecting on first use; no refusal falls back to the other protocol or opens a second
connection. Flow control, reset/GOAWAY/failure scoping, cancellation and deadline signals, and
typed connection loss are preserved over TLS, and a raw transport end without `close_notify` is
connection loss rather than a clean HTTP/2 end. `postHandshakeAuth` has no mapping in
`TransportLeanin.Config` and remains unmapped; verified TLS HTTP/2 serves the same non-retaining
`.streaming` mode and semantics over ALPN `h2` with no silent fallback, covered by the extended
TLS contract (`tls-h2-non-retaining-streaming`) and the HTTP/2 benchmark's cleartext h2c rows
(TLS benchmark rows not measured); adaptive HTTPS `.negotiate` benchmark rows are recorded in
`docs/PERFORMANCE.md` as loopback workstation diagnostics with their stated limits.
`TransportLeanin.H2.Carrier`, `H2.Pool` and `H2.Outbound` stay cleartext h2c-only, and the
one-shot `TransportLeanin.openStream`/`openExchange` route stays HTTP/1.1 TLS-only.

The additive placement and async-close helpers `Client.runOn`, `Client.openStreamOn` and
`Client.closeAsync` place a request, stream open or close on a chosen worker from any task or
lane without blocking a lane; `Client.runOn` and `Client.openStreamOn` accept the same trailing
defaulted `CallOptions`; see Async shared-Executor embedding below.

`Client.close (client : Client) : IO (Option Error)` is an `IO` entry point callable from an
unpinned task. It must not be called from one of the client executor's worker lanes: such a call
returns `some (.busy ...)` without changing the client. Otherwise it marks the client closing
first, so new and queued calls report typed `closing` (and `closed` after close), drains and
closes every per-worker backend on its owner worker up to `drainDeadlineMs`, releases pooled
references and closes entries whose last reference drops, marks the client closed, and returns
the first typed close failure or `none` idempotently. Called on an already-stopped executor it
marks the client closed and returns `none`. New operations on a stopping executor report typed
`closed`; parked active actor work is bounded by the pinned actor and `PinnedEntry` settlement
rather than an independent cancellation race. `Client.close` never requires the caller to run on
every worker lane.

### OriginPool

`OriginPool` is opaque and opt-in through `Config.pool`. `OriginPool.new {cap : Nat} (e : LeanIn.Runtime.Executor cap) (controls : IO TransportLeanin.Controls) : IO OriginPool` creates
an empty pool with no socket and no entry. Entries are keyed by `(worker, PoolKey)` and
refcounted per referencing `Client`: clients on the same worker with the same key share one
connection backend, and a differing key never shares. `ConnectionConfig.poolKey` includes the
protocol, TLS configuration (including `TlsConfig.serverName`), wire limits, `recvChunkSize`,
connect budget and `h2ReceiveWindow`, so clients differing in any of these do not share; clients with matching keys
share one backend, including a verified TLS HTTP/2 connection under explicit `.http2`. `Client.close` decrements the references it
holds and closes an entry when its last reference drops. `OriginPool.close (pool : OriginPool) : IO Unit` refuses new retains and uses with typed `closed`, closes entries as their references
drop, and is idempotent. `Standalone` never touches a pool.

### Standalone

`Standalone` is opaque and bound to the owner worker that constructs it.
`Standalone.new {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Standalone.Config) (controls : IO TransportLeanin.Controls) : LeanIn.Task.Async (Except Error Standalone)` binds
the current owner lane and plans the destination protocol through `Negotiation.plan` before any
socket: cleartext `.negotiate` and `.http2` select one h2c prior-knowledge connection actor;
explicit `.http1` selects the bounded HTTP/1.1 TLS pool with ALPN `["http/1.1"]`; `https`
`.negotiate` performs one verified TLS handshake on first use offering ALPN `["h2", "http/1.1"]`
and selects one HTTP/2 connection actor for `h2` or the bounded HTTP/1.1 TLS pool seeded with
that connection for `http/1.1` or no ALPN, later pool connections offering `["http/1.1"]` only;
explicit `.http2` on `https` selects one verified TLS HTTP/2 connection actor offering ALPN
`["h2"]` with the configured trust anchor and optional paired client identity;
`.http3` and unsupported schemes return typed `protocolRefused` (the adapter capabilities carry
HTTP/1.1 over `http`/`https`, cleartext h2c prior knowledge, and HTTP/2 over verified TLS). The
selection belongs
to the instance only and never to a global cache; two standalones of one origin keep independent
connections, and no registry or per-worker map is used.

`Standalone.run` and `Standalone.openStream` have the same request and stream result types as
`Client.run` and `Client.openStream`, accept the same trailing defaulted `CallOptions`, and apply
the same shared policy. HTTP/1.1 serves
await-only and streaming streams and refuses `.duplex`/`.subscription` typed as
`.refusal (.unsupportedKind kind)` before any pool work; HTTP/2 serves await-only, duplex,
subscription and streaming streams. `Standalone.close : Standalone → LeanIn.Task.Async (Except Error (Option Error))` is owner-only, refuses queued work
with `closing`, drains active work up to the deadline, closes its connection pool or connection
and settles its pinned actor, and is idempotent. An absent lane returns typed `unboundContext`, a
foreign executor `wrongExecutor` and another worker of the same executor `wrongWorker`; stream
operations use the policy refusal vocabulary, so an absent lane is `.refusal .unboundContext`
and another worker or executor is `.refusal .wrongWorker`.

The additive helpers `Standalone.newOn`, `Standalone.runOn`, `Standalone.openStreamOn` and
`Standalone.closeOn` place construction, a request, a stream open or close on a chosen worker
lane of the standalone's executor; see Async shared-Executor embedding below.

`Standalone.Config` carries `destination : Http.Client.DestinationConfig` (origin, protocol
preference, TLS security, retry, redirect limits and body bound), `limits : Http.Wire.Limits := {}`, `recvChunkSize : UInt64 := 65536`, `connectTimeout : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 10000`, `h2ReceiveWindow : Http.H2.ReceiveWindowSettings := {}`, `resolver : LeanIn.Net.Resolver := default`,
`maxConnections : Nat := 1`,
`pendingLimit : Nat := 64`, `drainDeadlineMs : Nat := 5000`, `profile : Option Http.Client.Profile := none`, `signer : Option Http.Client.RequestSigner := none`, `now : IO Nat := pure 0` and `telemetry : Http.Telemetry.Observer := {}`.

### StreamHandle

`StreamHandle` is an opaque handle owned by the worker lane that opened it. Its operations
`streamId?`, `next?`, `await`, `complete`, `cancel`, `deadline` and `unprocessed?` all return `LeanIn.Task.Async (Except (Http.Session.StreamPolicyFailure Error) α)` and observe `Async.currentOwnerLane?`
before touching the adapter: an absent lane returns `.refusal .unboundContext`; another worker
or executor returns `.refusal .wrongWorker`; only the opening owner lane reaches the underlying
session, stream or policy driver. Handles never migrate and delivered pieces stay on the owner
lane. `streamId?` reports the stream identifier when the transport exposes one; `next?` pulls
the next incremental event (`.piece` value pieces for `.duplex`, `.message` payloads for
`.subscription`, and `.head` before non-empty `.data` pieces, optional non-empty `.trailers` and
`.end` for `.streaming`); `await` waits for the terminal response, draining the body under
the handle's body bound (`options.maxBodyBytes` or the destination/client default) and returning
the terminal `Response` with its `trailers`; `complete`
completes the client side; `cancel` and `deadline` deliver their per-stream signals, stopping
late request-body offers through the adapter's `BodyGate` and discarding a later returned piece
without wire DATA once the stream terminates, without force-interrupting a `BodyReader.next`
parked inside the caller's `BodySource` (the caller's own stop or queue close must unblock that
read, and cancel or deadline is not a wake for it);
`unprocessed?` reports whether a typed `Error` proves the handle's current stream unprocessed,
returning `false` when no stream identifier is allocated. Because the
handle's operations check the owner before touching the adapter, a refused call produces no
adapter effect. For `.streaming`, HTTP/1.1 writes the request head and whole body or `bodySource`
before reading the response head (write-first limit, with interleaved duplex request-body
streaming HTTP/2-only); completion returns a reusable HTTP/1.1 carrier to its pool while read
failure, cancel or deadline closes it, and HTTP/2 publishes the early response head from
`Http.H2.Multiplexer.stepObserved` through `H2Connection.nextEvent`. Pooled `Client`
(`Config.pool`) uses the same path, and the generic `Http.Session.Pool` `openStreamRaw`
`.streaming` route serves the same event order over a carrier's `exchangeStream` with reuse and
close-on-abandon. With the default `retainBody := true`, a below-bound response assembles and
`await` returns the body; on HTTP/2 `.streaming`, crossing the bound refuses incrementally at
DATA arrival with sticky `.refusal (.bodyTooLarge limit)` on `next?`/`await`, dropping queued
events, resetting only that stream with one `RST_STREAM` CANCEL, and keeping the connection
reusable (see Configuration and errors). With `retainBody := false` on this
`TransportLeanin.Client` HTTP/1.1 or HTTP/2 `.streaming` handle, `await` drains unread pieces
without retaining and returns the terminal metadata and trailers with an empty body, with
HTTP/2 resetting only an over-bound stream and leaving the connection reusable (see
Configuration and errors). On HTTP/2 `.streaming`,
`coalesceChunkSize` selects pop-time coalescing of already-queued consecutive `.data` events as
described under Configuration and errors.

The owner-binding placement helpers `streamIdOn?`, `nextOn?`, `awaitOn`, `completeOn`,
`cancelOn` and `deadlineOn` place the corresponding operation on the handle's own owner binding
and work from any lane or executor; see Async shared-Executor embedding below.

### Async shared-Executor embedding

`TransportLeanin.Client` supports an async shared-Executor embedding: tasks on any lane of one
shared multi-carrier `LeanIn.Runtime.Executor` drive `Client`, `Standalone` and `StreamHandle`
without a blocking bridge and without `Runtime.runOn`. The additive placement helpers submit the
existing operation to the target worker through public `LeanIn.Runtime.Spawn.spawnOn` and await
it cooperatively with `LeanIn.Task.Async.await`, so the waiting task occupies no lane:

```lean
def Client.runOn (client : Client) (worker : Nat) (request : Request)
    (options : CallOptions := {}) :
    LeanIn.Task.Async (Except (Http.Session.Failure Error) Response)
def Client.openStreamOn (client : Client) (worker : Nat) (request : Request)
    (kind : Http.Session.StreamKind := .awaitOnly)
    (options : Http.Session.StreamOptions := {})
    (call : CallOptions := {}) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) StreamHandle)
def Client.closeAsync (client : Client) : LeanIn.Task.Async (Option Error)

def Standalone.newOn {cap : Nat} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (config : Config) (controls : IO TransportLeanin.Controls) :
    LeanIn.Task.Async (Except Error Standalone)
def Standalone.runOn (s : Standalone) (worker : Nat) (request : Request)
    (options : CallOptions := {}) :
    LeanIn.Task.Async (Except (Http.Session.Failure Error) Response)
def Standalone.openStreamOn (s : Standalone) (worker : Nat) (request : Request)
    (kind : Http.Session.StreamKind := .awaitOnly)
    (options : Http.Session.StreamOptions := {})
    (call : CallOptions := {}) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) StreamHandle)
def Standalone.closeOn (s : Standalone) (worker : Nat) :
    LeanIn.Task.Async (Except Error (Option Error))

def StreamHandle.streamIdOn? (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) (Option UInt32))
def StreamHandle.nextOn? (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error)
        (Option Http.Session.StreamEvent))
def StreamHandle.awaitOn (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Response)
def StreamHandle.completeOn (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit)
def StreamHandle.cancelOn (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit)
def StreamHandle.deadlineOn (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit)
```

A `spawnOn` refusal maps by kind onto the existing typed `Error` classes with no new constructor:
`.invalidWorker` (a worker outside the executor's lane range) maps to `.busy` carrying the
placement detail, `.foreignWorker` maps to `.wrongExecutor`, and `.stoppedLane` maps to
`.closed`. The mapped error is returned as `.error (.transport mapped)` from `Client.runOn` and
`Standalone.runOn`, as `.error (.stream (.transport mapped))` from `Client.openStreamOn`,
`Standalone.openStreamOn` and every `StreamHandle.*On` helper, as `.error mapped` from
`Standalone.newOn` and `Standalone.closeOn`, and as the first close failure `some mapped` from
`Client.closeAsync`.

Owner rules: `Client.runOn` and `Client.openStreamOn` target that worker's per-worker
`(worker, PoolKey)` state and the opened handle is owner-bound to that worker.
`Standalone.runOn`, `Standalone.openStreamOn` and `Standalone.closeOn` still enforce the
standalone's owner check on the placed lane, so placing them on another worker returns the
existing typed `wrongWorker` (or `.refusal .wrongWorker` for stream operations), while
`Standalone.newOn` binds the chosen worker as owner. `StreamHandle.*On` place the operation on
the handle's own owner binding and work from any lane or executor; direct `streamId?`, `next?`,
`await`, `complete`, `cancel` and `deadline` calls from another worker, a foreign executor or an
unbound context keep their typed `.refusal .wrongWorker` or `.refusal .unboundContext`, and
handles never migrate.

Close and drain: `Client.close` remains the `IO` unpinned-coordinator entry point and refuses
client worker lanes with `.busy`. `Client.closeAsync` is callable from any task or lane: it
marks the client closing first so new and queued work reports `closing`/`closed`, closes each
per-worker backend on its owner worker concurrently through `Runtime.Spawn.spawnOn` and awaits
them cooperatively, releases pooled references, returns the first typed close failure or `none`
idempotently, and marks an already-stopping executor closed and returns `none`.
`Standalone.close` remains owner-only `LeanIn.Task.Async`, and `Standalone.closeOn` places it on
a worker.

For per-endpoint protocol selection use `.negotiate` per endpoint: an `https` `.negotiate`
endpoint offers `["h2", "http/1.1"]` in one verified TLS handshake and caches the selection per
`(worker, origin, PoolKey)`. Selection of `h2` uses one multiplexed HTTP/2 connection per
`(worker, origin)` with `SETTINGS_MAX_CONCURRENT_STREAMS` admission and a bounded FIFO queue;
selection of `http/1.1` or no ALPN uses the bounded HTTP/1.1 pool with `maxConnections` lazy
growth and `pendingLimit` typed `busy`. Explicit `.http2` against an HTTP/1.1-only endpoint is
refused typed at the handshake with no fallback. `.negotiate` never offers `h3`, and no
HTTP/3 or protocol-policy change is made.

Limits: there is no cross-worker stream migration, no blocking IO bridge and no `Runtime.runOn`
on the async path; the existing `Pool`/`Exchange`/`H2` and `Http.Client`/`Http.Protocol`
surfaces are unchanged.

### Verification and benchmark

The facade's behavior is covered by `transport-leanin-client-facade-contract`, the client
telemetry contract `transport-leanin-client-telemetry-contract`
(`check/ClientTelemetryContract.lean`), the HTTP/2 duplex
receive-cancellation contract `transport-leanin-client-h2-duplex-receive-contract`
(`check/ClientH2DuplexReceiveContract.lean`), the independent
no-`lake_exe` verification suite `check/ClientVerificationContract.lean`, the client streaming
contract `check/ClientStreamingContract.lean`, the non-retaining HTTP/1.1 streaming contract
`transport-leanin-client-non-retaining-stream-contract`
(`check/ClientNonRetainingStreamContract.lean`), the HTTP/2 non-retaining streaming contract
`transport-leanin-client-http2-non-retaining-contract`
(`check/ClientHttp2NonRetainingContract.lean`), the HTTP/2 retaining response-frame-budget
contract `transport-leanin-client-h2-retaining-budget-contract`
(`check/ClientH2RetainingBudgetContract.lean`), the HTTP/2 retaining-body-bound contract
`transport-leanin-client-h2-retaining-body-bound-contract`
(`check/ClientH2RetainingBodyBoundContract.lean`), the HTTP/2 protocol-error contract
`transport-leanin-client-h2-protocol-error-contract`
(`check/ClientH2ProtocolErrorContract.lean`, loopback peer `fixtures/h2/h2-peer.c`), the HTTP/2
coalescing contract `transport-leanin-client-h2-coalesce-contract`
(`check/ClientH2CoalesceContract.lean`), the HTTP/2 client receive-window contract
`transport-leanin-client-h2-receive-window-contract`
(`check/ClientH2ReceiveWindowContract.lean`, loopback peer
`check/ClientH2ReceiveWindowPeer.c`), the verified TLS HTTP/2 contract
`transport-leanin-tls-h2-client-contract`
(`check/TlsH2ClientContract.lean`, loopback peer `check/TlsH2Peer.c`), the HTTPS HTTP/2
streaming `bodySource` contract `transport-leanin-https-h2-streaming-contract`
(`check/HttpsH2StreamingContract.lean`, loopback peer `check/HttpsH2StreamingPeer.c`), and the
async shared-Executor embedding contract/benchmark `transport-leanin-async-embed-contract`
(`check/AsyncEmbedContract.lean`, loopback TLS peer `check/AsyncEmbedPeer.c`, rows AE1-AE10 with
observed `OBSERVE` diagnostics and no thresholds); the client facade
benchmark is `bench/contracts/client-facade-bench.sh`,
the large-body non-retaining benchmark is `bench/scripts/run-client-large-body.sh`, the HTTP/2
non-retaining benchmark is `bench/scripts/run-client-http2-nonretaining-bench.sh`, the
HTTPS/TLS client H2 vs H1 benchmark is `bench/scripts/run-tls-client-bench.sh`, and the mixed
HTTP/2 and HTTP/1.1 client benchmark is `bench/scripts/run-client-h2-mixed-bench.sh` with shape
contract `bench/contracts/h2-client-flow-shape.sh`. The Linux-only Unix-domain carrier contract
`transport-leanin-unix-carrier-contract` (`check/UnixCarrierContract.lean`, rows UNIX1–UNIX10) is
also described under Build and check. All are described
under Build and check, with the recorded benchmark rows in `docs/PERFORMANCE.md`; the large-body
run is recorded under **Recorded non-retaining H1 client streaming benchmark (LeanIn v0.34.0)**,
the HTTP/2 run is recorded under **Recorded non-retaining HTTP/2 client streaming benchmark
(LeanIn v0.34.0)**, the coalescing run is recorded under **Recorded HTTP/2 client DATA
coalescing benchmark (LeanIn v0.34.0)**, and the HTTPS/TLS run is recorded under **Recorded
HTTPS/TLS client H2 vs H1 benchmark (LeanIn v0.34.0)**. Paired client
runtime profile/timing rows, per-request counts and remaining LeanIn #302 asks are recorded in
`check/ClientRuntimeOverheadEvidence.md`. The C1/C2/C3 client work and paired overhead rows are
recorded in `docs/PERFORMANCE.md` under **Recorded v0.27.0 client work (LeanIn v0.30.0)**, and
the P3 client streaming surface is recorded under **Recorded v0.27.0 streaming proxy primitives
and fixture (LeanIn v0.30.0)**; mailbox route adoption and speedups remain deferred (`#298`
option 2+1 / scope ruling, `#302`/`#316`), unmatched-thread rows are diagnostic-only and
matched-thread rows are the only accepted Node/hyper comparison, and LeanIn `v0.37.0` is the
current pin with upstream #337 fail-closed Unix peer credentials and #338 listener-generic
long-lived pinned serve and Unix connection abstraction, on top of v0.36.0's #334
`Pinned.local`/`Pinned.withLocal` for ambient `Task.Local` in
Pinned computations, #327/#328 `Task.Local`/`TraceContext`, #329 metered lifecycle
counters, #319 bounded owner-wait Stage 0, #332 (IoSource cross-carrier wake), #325 `Pinned.spawn`
first-step owner-lane placement, the removal of the three local spawn-start workarounds in
`packages/http-server-leanin`, and the `#315`/`#316` teardown fixes and `#319`/`#298`/`#302`
bounded fast paths recorded under **Recorded LeanIn v0.37.0 pin adoption and runtime
verification**; the v0.36.0 adoption remains under **Recorded LeanIn v0.36.0 pin adoption and
runtime verification**.

The final v0.27.0 matched-thread reference instance client rows, including the partial
`bodyless`/`small` coverage and the `anchor-hyper` H2 failure, are recorded in `docs/PERFORMANCE.md`
under **Recorded v0.27.0 matched-thread reference instance (LeanIn v0.34.0)**.

## Requirements

The package depends on the root `http` package and two pinned runtime dependencies:

```lean
require http from "../.."
require leanin from git "https://github.com/scidonia/leanin"@"v0.37.0"
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"v0.9.0"
```

The root dev shell provides the pinned toolchain, `libuv`, OpenSSL, and the C compiler the linked
check executable needs. LeanIn is the `v0.37.0` release (`2e26b6a4ba14334a3b6ccef70828019dda986a52`), which contains
`LeanIn.Net.Tcp`, `LeanIn.Net.Transport` and `recvSized?`, together with the public pinned-lane
entry `Pinned.start`/`PinnedEntry` and the worker/owner-lane observations. The manifest resolves
the inherited `«leanin-core»` package-relative at `.lake/packages/leanin/leanin-core` with no
`«leanin-core-proofs»` entry. The `v0.29.0` release line from `v0.26.1` carries #285
(`leanin-core`/`leanin-core-proofs` package split with the one self-contained
`libleanin_LeanIn.so` loaded through one `--load-dynlib` entry preserved), #291 (netuv
event-ready return, parked wake handshake, owner-loop wheel wake elision, wake-registry unlock,
no write-request allocation on full/partial `uv_try_write`), #290 (owner-origin commit fast paths,
TLS lane provenance and fast owner predicates, targeted per-lane wakes, owner raw delivery wake
skip), #292 (Pinned owner-lane primitives), #293 (chosen-worker placement, rehome and direct
raw-slot lanes), #294 (async/executor primitives), and carried #286/#287 (raw callbacks marked MT
before publication and carrier-loop raw/direct drain on abort/stop, fixing the #217 crash and
idle-peer EOF hang); #278 is deferred. No public API is removed and no production source adoption
of the new HTTP features is made. It supplies the concurrency runtime and the TCP carrier only:
it declares no `sc_tls` requirement and ships no TLS module, so the
`sc_tls` `v0.9.0` session above is this package's own direct dependency. The adapter keeps the
socket and feeds the session, which performs no transport I/O of its own.

The `v0.29.1` patch release from `v0.29.0` carries #295: an owner-lane eager pinned send fast path
on the existing `PinnedConn.sendOnDeliverRoute`, `sendAllOnDeliverRoute`, `send` and `sendAll` APIs,
with no public API, signature, typed-outcome or awaitability-row change. Full eager owner-lane
success performs one synchronous owner-thread borrowed `uv_try_write`/`uv_try_writev` with no
per-send `Std.Mutex`/`Std.Condvar`, stop/raw/direct registry, `Leaf.watchCancel`,
`sub_lock`/wake/`uv_async_send`, or payload copy or allocation, guarded by a fixed per-connection
native atomic write-order guard; decline, `EAGAIN`, partial-prefix exact remainder (never resent),
close, stop and cancel use the existing fallback engine unchanged. OWN9/OWN10 contracts and
callgrind/paired P295 records are upstream; wall time is inconclusive and no throughput claim is
made. Existing `PinnedConn.send` and `PinnedConn.sendAll` call sites benefit when owner-lane and
eager-eligible without source change; `sendAsync`/`sendAllAsync` remain the existing
queued/machine-await path.

The `v0.29.2` patch release from `v0.29.1` carries #297: an owner-lane eager pinned receive fast
path on the existing `PinnedConn.recvOnDeliverRoute`, `recv?`, `recvWithPinned`, `recvWith?` and
`recvAsync` APIs, with no public API, signature, typed-outcome, awaitability-row or semantic
change. The eager path uses a new owner-read slot and the lock-free atomic `np_ticket_next`,
removing per-read `carrierLoops` lookup, raw/direct registry registration and withdrawal, per-read
Lean ticket lock, and per-loop table/poll mutex work from eager receive; the native `sub_lock`
park/wake/application handshake remains (+2 `uv_mutex_lock` per read). Decline (foreign, closed,
busy or stopped), direct-view, timed or stalled, and awaited Join receives keep the existing
general/fallback path unchanged; the `recvAsync` mutex/condvar arbiter is unchanged. OWN8-OWN12
contracts and P297 callgrind records are upstream; callgrind gives deterministic symbol-count
evidence only, with no wall-time, throughput, ratio or threshold claim, and there is no
lossless-cancelable receive promise. Retained #298 residuals are stop registration/`commitStopItemCore`,
`Leaf.watchCancel`/context-cancel observer, `Task.Cancel.new`, `ProcessWaits.register`, pinned
scheduling `pinnedTaken`, mailbox basemutex/pthread costs, the metered executor `fireMetered` lock,
and remaining owner-read fast-path costs. The package's WebSocket and carrier reads go through
`LeanIn.Net.Tcp.PinnedClient.recv?`/`Tcp.recv?`, outside the five `PinnedConn` surfaces and
unchanged at `v0.29.2`; the client runtime later adopts the v0.29.3+ `PinnedConn` receive and
`Pinned.liftIO` fast paths as recorded below, and no HTTP feature or route is adopted.

The `v0.29.3` patch release from `v0.29.2` carries #300: a no-controls owner-lane eager
receive/settlement fast path on the direct `PinnedConn.recvOnDeliverRoute`, `recv?`,
`recvWithPinned`, `recvWith?` and `recvAsync` APIs and the narrow internal compiled carried
pinned-body `route.awaitOp` receive shape for `recvWith?`/`recvAsync`, with no public API,
signature, awaitability-row, typed-outcome, stop, fresh-token or fallback-semantics change.
Already-buffered bytes or observed EOF settle inline on the owner lane through the new internal
`np_ctx_owner_read_buffered` export (`OwnerBufferedRead`/`OwnerBufferedReadPlan`/
`ownerBufferedRead` bridge), removing per-request `OwnerStop` registration/commit,
`Leaf.watchCancel`, `Task.Cancel.new`, `ProcessWaits.register` and pinned scheduling
`pinnedTaken` on that common no-controls shape. A decline, controls-present (deadline or stop),
parked or empty buffer, first EOF before EOF observation, closed/cancelled/error gate, or
aliased/stored/ascribed/different-`PinnedConn` operand keeps the existing typed fallback
(`fastControlledRecv`/general controlled receive or `(PinnedConn.route c).awaitOp`). OWN8-OWN14
contracts, including OWN13/OWN14 eager zero-delta and callgrind relations, and P300 callgrind
records are upstream; callgrind supplies deterministic symbol-count evidence only, with no
wall-time, throughput, ratio or threshold claim. Retained #298 residuals remain
mailbox/`Task.Join`/`Drain`, native `sub_lock` (+2 `uv_mutex_lock`/read), owner-thread TLS
admission/direct-gate atomics, per-entry atomic spin bit, `np_ticket_next`, foreign withdrawal
context-registry lock, generic `Pinned.placeOn`/`route.run` wrapper floors and the metered
executor `fireMetered` lock; no lossless-cancelable receive promise and no general weak-memory
proof are claimed. The HTTP/2 outbound reader machine remains on `PinnedConn.recvWith?`, gaining
the eager path when route controls are the default empty controls, with deadline- or
stop-controlled routes using the typed fallback; the HTTP/2 client connection read path now uses
`PinnedConn.recvWithPinned` with per-lane read-stop reuse. Carried v0.29.2 fixes are unchanged;
no HTTP feature is adopted.

The `v0.30.0` release from `v0.29.3` carries #303, #304, #305 and #298, with carried v0.29.3
#300 unchanged. #303 adds owner-lane non-blocking readiness and select: `PinnedConn.readEvent`
(`Task.EAsync LeanIn.Net.Error PinnedConnEvent` with `.readable bytes`/`.peerClose`/
`.peerReset`), sticky `PinnedConn.state`/`PinnedConnState` (`closed`, `writeShutdown`,
`peerClosed`, `peerReset`), and successful `PinnedConn.shutdown` recording the sticky
`PinnedConnState.writeShutdown` field. #304 adds public Pinned owner-lane client streaming:
`Pinned.liftIO`, `Pinned.awaitTask` (the verified public name; no `Pending.awaitTask`
exists), `PinnedClient.openSession`, and `PinnedBodySource`/`ClientSession`/`StreamHandle`
with one active stream per session, one-chunk pump and backpressure. #305 adds per-carrier
client actor/session ownership and chosen-worker stream jobs through `WorkerBinding`,
`OwnerSession` and `StreamJobOwner`. #298 adds the bounded native `LeanIn.Runtime.StreamJob`
queue over `c/stream_job.c` (fixed positive capacity of accepted-but-unsettled items,
borrowed/owned push, FIFO batches, settle-released backpressure, strict owner-route
single-waiter wakes, idempotent close/cancel/destroy). Limits and residuals: no
wall-time/throughput/ratio/latency threshold or timing claim, and no C/weak-memory/
linearizability/zero-copy/async-borrowed-write proof claim; accepted concurrent native
operations are non-recallable; the `StreamMailbox` per-job ticket/waiter-list path remains
the unchanged explicit fallback and its targeted-wake residual is deferred on #298; #302
remains next-minor work after remeasurement; generic pollable fd/IoSource #308 and FUSE
primitives remain separate future/0.31.0 work (FUSE adapter-side); #311 BlockingPool
cooperative cancellation remains a later general candidate; #309/#310/#312/#313 closed with
no separate LeanIn work requested; the carried #300 eager no-controls receive/settlement
fast path and its documented fallback and retained costs are unchanged. Existing
`PinnedConn.shutdown` call sites in `Client/H2Connection.lean` record the sticky
`writeShutdown` flag on success without source change. The client runtime adopts
`Pinned.liftIO` (internal `pinnedLift` in `Client/Runtime.lean`) for short owner-lane state
operations and `PinnedConn.recvWithPinned` for HTTP/2 connection reads, with per-call
owner-check/pool-resolution caching and reusable H1/H2 stop tasks; paired client profile/timing
rows, per-request counts and remaining LeanIn #302 asks (general zero-allocation `Pinned.liftIO`,
direct owner-lane client I/O without per-op Join/Cancel/ticket/route/stop machinery, cheaper
OwnerToken/mark_mt) are recorded in
`packages/transport-leanin/check/ClientRuntimeOverheadEvidence.md`; no HTTP route or feature is
adopted. The standard full gate, focused contracts, upstream v0.30.0
readiness/streaming/queue/ownership contracts, and #217 probes are recorded in
`docs/PERFORMANCE.md` under **Recorded LeanIn v0.30.0 pin adoption and runtime
verification**.

The `v0.34.0` release from `v0.30.0` carries #308, #315, #316, #317, #298, #302, #319, #311,
#322 and #323. #315 makes `Pinned.finally` run a refused finalizer's first step inline on the
registered owner lane during owner-executor stop drain and preserve the closed cause; #316 adds
teardown-safe owner-lane delivery and opt-in `Submitted.cancel`/`drain`/`cancelAndDrain`; #317
adds `PinnedConnReadiness`/`observeReadiness`/`readinessAsync` with connection-private lookahead
drained in order by every receive surface; #298 adds the bounded owner-wake fast path for
`StreamJob`/`Mpsc`; #302 adds bounded client and internal fast paths and removes
`PinnedClient.requireOwner` with zero downstream call sites; #319 trims `FastRecvState`
allocations; #311 adds cooperative `BlockingToken` cancellation for `BlockingPool`; #322/#323
add the opt-in `LeanIn.FS` File bridge and path-based `LeanIn.FS.Namespace` with
`libfile_core.a` folded into `libleanin_LeanIn.so`. Limits and residuals: `StreamMailbox` list
bookkeeping remains deferred under #298; broader client runtime #302 asks and the `Pinned`
representation cleanup remain deferred; #319 makes no strict lock-free sequential-receive
claim; #311 is cooperative only with no forced syscall preemption; #322/#323 cover POSIX
regular files and directories only, with no `io_uring`, no FIFO/buffered sequential wrapper, no
`openat` or fd-relative handles, and cancellation cannot recall an admitted syscall; no timing,
ratio, throughput or weak-memory claim is made. Existing `PinnedClient` uses and
`PinnedConn`/`StreamJob`/`BlockingPool` call sites need no source change, and no HTTP route or
feature is adopted. The pin, audit, stop-drain SC7 red/green evidence, focused contract results
and verification commands for this pin are recorded in `docs/PERFORMANCE.md` under
**Recorded LeanIn v0.34.0 pin adoption and runtime verification**.

The `v0.34.1` release from `v0.34.0` carries upstream #325, which places
`LeanIn.Runtime.Pinned.spawn`'s child first step on the owner pinned lane with no public API or
awaitability change. The three local spawn-start workaround helpers in
`packages/http-server-leanin/HttpServerLeanin/WebSocket.lean`, `Server.lean` and `H2.lean` are
removed in favor of plain `LeanIn.Runtime.Pinned.spawn`, with no route or public API change and
`sc_tls` unchanged at `v0.9.0` (`d6496a88f9a08288b9fb418a40144095175deb86`). The pin, #325
adoption, workaround removal and observed shape/build results are recorded in `docs/PERFORMANCE.md`
under **Recorded LeanIn v0.34.1 pin adoption and runtime verification**.

The `v0.37.0` release is the current pin: it carries upstream #337 fail-closed Unix peer
credentials and #338 listener-generic long-lived pinned serve and Unix connection abstraction,
with additive public API and no production Lean source adaptation; `sc_tls` unchanged at
`v0.9.0`. The `v0.36.0` release carried upstream #334 `Pinned.local`/`Pinned.withLocal`
for ambient `Task.Local` in Pinned computations (additive; no existing Pinned signatures or
public API/behavior change), on top of v0.35.0's #327/#328 `Task.Local`/`TraceContext`, #329
metered lifecycle counters, #319 bounded owner-wait Stage 0 and carried #332 (IoSource
cross-carrier wake), and the hand-written `runWithAbort` call site in
`TransportLeanin.H2.Outbound` continues to pass `ctx.«local»`. The v0.36.0 adoption remains
recorded in `docs/PERFORMANCE.md` under **Recorded LeanIn v0.36.0 pin adoption and runtime
verification**; the v0.37.0 adoption is recorded under **Recorded LeanIn v0.37.0 pin adoption
and runtime verification**.

## API

| Entry point | Purpose |
| --- | --- |
| `openStream : Config → Request → Controls → Task.EAsync Error Stream` | Resolve and connect the request's authority, write the request, and return after the final response head. |
| `openExchange : Config → Request → Controls → Task.EAsync Error Exchange` | Resolve and connect the request's authority, write the request head, and return a pull handle before a source-backed request body is first pulled. The first `Exchange.nextEvent` reads the response head; the next pull writes the body and reports a write failure. For peers that answer before the request body completes. |
| `ExchangeEvent` | `.head Http.StreamResponse` or `.piece Http.StreamPiece`. |
| `Exchange.nextEvent : Exchange → Task.EAsync Error (Option ExchangeEvent)` | Pull the final head first, then body pieces and trailers; `none` after completion. |
| `Exchange.nextEventWhileSending : Exchange → Task.EAsync Error (Option ExchangeEvent)` | Admit request-body source steps while reading the response. Once the final head is observed, no further source step is admitted and no later request-body chunk is written. An already-admitted pull is in flight even if its callback begins executing after the head; its result is discarded. One typed `.sendFailed` follows response completion for an abandoned source, then later pulls return `none`. |
| `Exchange.close : Exchange → Task.EAsync Error (Except ConnectionError Unit)` | End the handle early: discard an unwritten deferred request body without pulling it, close the carrier, and make later `nextEvent` calls return `none`. Idempotent. |
| `Stream.response : Http.StreamResponse` | The final head, available before any body byte. |
| `Stream.read? : Stream → Task.EAsync Error (Option Http.StreamPiece)` | Pull one body chunk or the trailer section; `none` after completion. |
| `Stream.close : Stream → Task.EAsync Error Unit` | Release the carrier early. Idempotent. |
| `Config` | The engine's `Limits`, TLS read size and connect timeout (capped by `Controls.deadlineAt`), the carrier's `clientKind` (`.pinned` by default, or `.ordinary` for the ordinary `LeanIn.Net.Tcp.Client`), the host resolver (`resolver`, `LeanIn.Net.Resolver.default` by default), CA trust anchor (`caFile`), optional TLS server-name override (`tlsServerName : Option String := none`, used for SNI and peer-certificate verification over `https` while the URL authority still names the connection address, resolver input, origin, redirect/credential policy, and `Host` header; never resolved; invalid values refused as `Error.tlsFailed (Tls.Error.setup)` before any resolver lookup or socket), optional paired client certificate/key (`tlsClientCertFile`/`tlsClientKeyFile`, both `none` by default), the protocol preference (`protocol : Http.Protocol.Preference := .negotiate`; consulted by `TransportLeanin.Negotiation`), and ALPN offer (`tlsAlpn`). `Config` derives no `Repr` or `BEq` instance because `resolver` is function-valued. |
| `Config.tlsVerificationHost : Config → String → String` | Returns the TLS verification and SNI host: the configured `tlsServerName` when present, otherwise the URL host. The connection address, resolver input, origin, redirect/credential policy, and `Host` header stay the URL authority. |
| `TransportLeanin.Negotiation.capabilities` / `http1Capabilities` / `h2cCapabilities` | The route capabilities: `capabilities` carries `http1` over `http` and `https`, `h2OverTls`, and `h2cPriorKnowledge` (`h2cUpgrade := false`); `http1Capabilities` carries only `http1`; `h2cCapabilities` carries only `h2cPriorKnowledge`. |
| `TransportLeanin.Negotiation.planWith : Http.Protocol.Capabilities → Config → Request → Except Http.Protocol.Refusal Http.Protocol.Plan` | Decides the plan from `Config.protocol`, the destination scheme (`http`/`https`; any other scheme is `.unsupportedScheme`), and the supplied capabilities. `plan` uses `capabilities`: on `https`, explicit `.http2` plans `http2`/`tls` with ALPN `["h2"]` and no fallback, `.negotiate` plans `http2`/`tls` with ALPN `["h2", "http/1.1"]` and `fallback := some .http1`, and `.http1` plans `http1`/`tls` with ALPN `["http/1.1"]`; cleartext `.negotiate` and `.http2` select h2c prior knowledge. The pooled/multiplexed client routes resolve the `.negotiate` plan over `https` by one verified TLS handshake offering the plan's ALPN list and select the HTTP/2 actor for `h2` or the seeded bounded HTTP/1.1 TLS pool for `http/1.1` or no ALPN; explicit `.http2` uses the TLS HTTP/2 actor and explicit `.http1` the bounded HTTP/1.1 TLS pool. `planHttp1` uses `http1Capabilities` (so it still refuses explicit `.http2` on `https`), and `planH2c` uses `h2cCapabilities`. |
| `TransportLeanin.Negotiation.configure : Config → Http.Protocol.Plan → Config` / `prepare : Config → Request → Except Http.Protocol.Refusal (Http.Protocol.Plan × Config)` | `configure` applies the plan's ALPN offer to `tlsAlpn` and leaves every other field, including `tlsServerName`, unchanged; `prepare` returns the overall `plan` paired with the configured value, or the typed refusal before any carrier work. `prepare` follows `plan`, so explicit `.http2` on `https` returns the `http2`/`tls` plan with configured `tlsAlpn := #["h2"]`, and `.negotiate` on `https` returns the configured `http2`/`tls` fallback plan (`fallback := some .http1`), whose pooled/multiplexed backend selects the protocol from the first handshake. |
| `TransportLeanin.Negotiation.openStream : Config → Request → Controls → Task.EAsync Error (Except Http.Protocol.Refusal Stream)` / `openExchange : Config → Request → Controls → Task.EAsync Error (Except Http.Protocol.Refusal Exchange)` | The one-shot exchange routes plan under `planHttp1` first and stay HTTP/1.1-engine routes: an unsupported preference or scheme returns `.error refusal` before any carrier or socket work (`.negotiate` falls back to HTTP/1.1 TLS on `https`, explicit `.http2` on `https` is refused typed, `.http3` is reserved); a supported plan calls the existing `openStream`/`openExchange` with the plan's ALPN offer, leaving transport failures on the `Error` channel. The pooled/multiplexed client routes do not go through this one-shot wrapper; HTTPS `.negotiate` there selects H2 or the seeded H1 TLS pool from one verified TLS handshake. |
| `Http.Protocol` | The pure decision surface: `Preference`, `Selected`, `Security`, `H2Cleartext`, `Refusal`, `Capabilities`, `Plan`, `securityOfUrl`, `decide`, and the policy helpers `Preference.isAutomatic`, `Preference.requestsHttp3` and `automaticAlpn`; no IO, clock, socket, or runtime. `decide .http3` returns the typed `.reserved .http3` refusal, and automatic `.negotiate` never offers `h3`. |
| `Controls` | The caller's runtime `hooks` and `clock`, its stop token, the relative `readDeadline` bound for each carrier read, and the absolute `deadlineAt` instant, in nanoseconds on `clock.now`, for the whole exchange; `Outbound.connect` applies `clock`, `stop`, `readDeadline` and `deadlineAt` to its handshake and dispatcher-lane connection reads. `Controls.withoutStop hooks clock` makes a never-set token with neither bound. |
| `Error` | URL/scheme refusals, resolve/connect/send/receive failures, a typed `Tls.Error`, an unsupported negotiated ALPN, an invalid TLS read geometry, the engine's typed `Failure`, and cleanup failure. A connect refused because the absolute deadline had already passed is `.connectFailed`; an expired TLS handshake or response read is `.protocolFailed .deadlineExpired`. The additive `Error.unsupportedScheme`, `Error.invalidUrl` and `Error.invalidHost` constructors render `unsupported scheme: ...`, `invalid URL: ...` and `invalid host: ...` respectively. |
| `TransportLeanin.Unix.FixedAuthority` | The Unix carrier's canonical connection authority with private constructor and public read-only canonical `host : String` and `port : Nat` (default `80`), built only by `FixedAuthority.of?`. |
| `TransportLeanin.Unix.FixedAuthority.of? : String → Nat → Option FixedAuthority` | `FixedAuthority.of? host port := 80` refuses an empty host, brackets, whitespace and control characters, an embedded port and a port outside 1..65535; lowercases an accepted host, validates a colon-bearing host through `Http.Url.parse?` as an unbracketed RFC 3986 IPv6 literal, and stores it unbracketed. |
| `TransportLeanin.Unix.FixedAuthority.hostHeader : FixedAuthority → String` | Renders the canonical `Host` value as `Http.Url.authorityHost host` plus `:port` only when `port != 80`. |
| `TransportLeanin.Unix.carrier : Executor cap → LeanIn.Runtime.PinnedConn → TransportLeanin.Transport` | Adapts an owner-lane `PinnedConn` from `LeanIn.Net.Unix.connectPinned` to the exchange seam's byte-carrier record: 65536-byte bounded cancelable read, send-all of non-empty bytes, and owner-lane close through `Pinned.start`. |
| `TransportLeanin.Unix.sessionTransport : ByteArray → FixedAuthority → Config → Executor cap → LeanIn.Runtime.Io.CarrierLoop → IO Controls → Http.Session.Transport TransportLeanin.Error IO` | The fixed-authority `Http.Session.Transport`: validates scheme `http`, URL authority and the single exact canonical `Host` before any connect or write, exposes only `send` and `sendBounded?`, opens one fresh pinned Unix carrier per call and closes it exactly once. |
| `TransportLeanin.exchangeOverTransport : Config → Request → Controls → Transport → Option Nat → EA Response` | Carries one whole HTTP/1.1 response over a supplied byte-carrier record, closing it exactly once on every path; a close failure beside a primary failure joins both as `.cleanupFailed`. |

`Stream.read?` delivers `Http.StreamPiece.data` and `Http.StreamPiece.trailers` in engine order. The
body is never assembled here: each data piece is one chunk as the engine emitted it. The trailer
section is delivered once, including an empty one, and completion follows as `none`.

## Pool

`TransportLeanin.Pool` exposes the adapter to `Http.Session.Pool`. Callers obtain the unchanged
`Http.Session.Transport` seam with `Http.Session.Pool.toTransport` and may keep the returned pool to
call `Http.Session.Pool.sweep`.

| Entry point | Signature |
| --- | --- |
| `pooledCarrier` | `{cap : Nat} (config : Config) (executor : LeanIn.Runtime.Executor cap) (lp : LeanIn.Runtime.Io.CarrierLoop) (controls : IO Controls) : Http.Session.Pool.Carrier Connection Error` |
| `pooledPool` | `{cap : Nat} (poolConfig : Http.Session.Pool.Config Error) (config : Config) (executor : LeanIn.Runtime.Executor cap) (lp : LeanIn.Runtime.Io.CarrierLoop) (controls : IO Controls) : IO (Http.Session.Pool Connection Error)` |
| `sharedPooledPool` | Same signature and result as `pooledPool`; explicit shared-call route. |

`pooledPool` is the owner-lane default. It and `pooledCarrier` submit every operation's root on
worker 0's pinned lane of the supplied executor and pin every resumed step there, so operations
and `PinnedClient` carriers stay on worker 0's lane while another worker is active. A
`PinnedClient` step that lands on a foreign worker is refused. Create the loop with
`Runtime.withCarrierLoop` on its owning thread; create and use the pool and every carrier it hands
out inside that same continuation. Neither the pool nor its carriers may outlive the loop.

`sharedPooledPool` supports the supplied-loop owner and a loopless non-carrier caller. A caller
owning a different loop is refused, and a LeanIn carrier-task caller is unsupported. On the
supplied-loop owner thread, the call passes the owner-TID check, dispatches pinned to worker 0, and
`Runtime.runOn` drives worker 0 and the loop only for the wait. A loopless caller dispatches
owner-sensitive work on worker 0 and blocks; it must keep worker 0 and its owner loop actively
driven while calls are outstanding; this wrapper starts no driver and has no nonzero-worker route.
Complete every call and close carriers on the owner lane before shutting down the loop and
executor.

## Carrier and engine

`Engine.start` renders the request head and body. The adapter writes those once, then feeds every
received plaintext byte to `Engine.step` as `.received`. The head is delivered before body bytes,
so `openStream` returns at the head and the caller pulls the rest.

`openExchange` writes only the rendered request head before it returns; a request without a source
writes its whole body too. Its first `Exchange.nextEvent` reads the response, so the final head is
delivered while a source-backed request body is still unpulled; the pull after the head writes that
source and reports a write failure as the typed error. A stop or deadline already signalled before
that deferred pull is observed before the source is opened or pulled; a source callback already
running is not preempted, because `BodySource.openReader` and `BodyReader.next` take no stop
parameter. The handle runs one closing-mode exchange, so completion, a terminal failure, or
`Exchange.close` releases the carrier. `Exchange.close` ends the handle early: it discards an
unwritten deferred source without pulling it, closes the carrier, and makes later
`Exchange.nextEvent` calls return `none`; it is idempotent. This route is additive: `openStream`
still writes the whole request before it returns at the head.

`Exchange.nextEventWhileSending` admits each deferred-body source step before arming its response
read. Once a final head is observed, no further source step is admitted and no later request-body
chunk is written. An already-admitted pull is in flight even if its user callback begins executing
after the head; its result is discarded and never written. Ready-step ordering is not covered by a
deterministic test; an already-admitted callback may begin after the final head, but its result is
discarded and not written. The response body and trailers continue
in engine order; after completion, one later pull reports the typed `.sendFailed`, then later pulls
return `none`.

Every carrier read runs on the caller's `Controls.hooks` and `Controls.clock` through the selected
client's `recv?` (`LeanIn.Net.Tcp.PinnedClient.recv?`, or `LeanIn.Net.Tcp.recv?` for the ordinary
client), which reads at most 65536 bytes per call. Its bound is the caller's relative
`Controls.readDeadline` and the whole-millisecond remainder of the absolute `Controls.deadlineAt`,
whichever ends sooner; that remainder is floored, so the requested wait is never longer than the
time left when it is computed. A read boundary already at or past the absolute instant fails
without a carrier read. After a successful carrier read returns bytes, the same clock is read again
and the typed deadline is returned instead of those bytes when the instant has been reached, because
buffered readiness can win the carrier's own race; the same check precedes delivery of engine- or
session-buffered pieces. A buffered peer byte is therefore not delivered past it. The carrier's
stop and bound signals are separate engine inputs: a stop becomes `.cancel`, an expired relative
bound or a reached absolute deadline becomes `.deadline`, and a clean end becomes `.endOfInput`. A
cancellation and an expired bound are therefore distinct `Http.Engine.Failure` values, and neither
is ever reported as an end of input.

## TLS

`https` creates a `Tls.Session` for the URL's host by default. With
`Config.tlsServerName := some name`, the session is created with
`Config.tlsVerificationHost url.host` (the override, or the URL host under `none`), so SNI and
peer-certificate verification use the valid DNS name while the connection address, resolver
input, canonical origin, redirect/credential policy, and `Host` header still come from the URL
authority; `none` preserves URL-host verification. The override is never DNS-resolved, and
`resolver` resolves only the URL authority. The resolver/hosts workaround that mapped a
certificate DNS name to loopback is superseded. Verification has no off switch: the session
checks the chain against the platform store plus `Config.caFile`, checks the peer name against
the URL host or configured override, and requires TLS 1.2 or later. The platform store is the
file and directory OpenSSL resolves from `SSL_CERT_FILE`, `SSL_CERT_DIR` and its compiled-in
defaults, and with neither override in effect and no certificate in the effective trust file, the
first distribution bundle that yields one is used. A refused setup, chain, name, or protocol is
`Error.tlsFailed`; a missing or unreadable trust anchor is the same class.

`Config.tlsServerName` accepts a non-empty ASCII DNS hostname of dot-separated labels, each 1 to
63 characters of ASCII letters, digits, or hyphen, starting and ending with a letter or digit,
at most 253 bytes total, with no leading or trailing dot and no empty label. Dotted-decimal IPv4
matches the grammar; an IPv6 literal, whitespace or control/NUL characters, non-ASCII text, `_`,
`:`, `/`, a leading or trailing hyphen, the empty string, an empty label, and overlong labels or
names are invalid. Both the direct routes (`validateRequest`, before any resolver lookup or
socket) and the pooled/multiplexed routes (`Backend.create`, before any socket) validate an
`https` override and refuse an invalid value as `Error.tlsFailed (Tls.Error.setup)` (wrapped as
`.transport (.tlsFailed .setup)` through the client facade). Without an override the same
certificate by IP fails at the handshake as `Error.tlsFailed (Tls.Error.hostnameMismatch)`, as
does a wrong override; an untrusted or unreadable CA remains `.untrustedCa` or `.caFile`, and
mTLS client identity and server chain verification are unchanged.

The optional `Config.tlsClientCertFile` and `Config.tlsClientKeyFile` must be supplied together;
both default to `none`, preserving server-only client-auth behavior. A one-sided pair is
`Error.tlsFailed (Tls.Error.setup)` before the handshake. An unreadable client certificate or key
is `Error.tlsFailed (Tls.Error.clientCertificate)` or `Error.tlsFailed (Tls.Error.clientKey)`, and a
valid key that does not match its certificate is `Error.tlsFailed (Tls.Error.clientKeyCheck)`. When
a strict peer requires a client identity and its alert is readable, the result is
`Error.tlsFailed (Tls.Error.clientIdentityRequired)`. Server chain and hostname verification remain
enabled as described above.

The ALPN offer preserves `Config.tlsAlpn`'s order. After the handshake the adapter accepts only
`none` or `some "http/1.1"`; a different negotiated selection is `Error.unsupportedAlpn protocol`,
returned before the carrier is constructed and before any HTTP request bytes are written. An
`https` exchange with `recvChunkSize == 0` is `Error.invalidRecvChunkSize`, refused before the
connect, the session, or any request effect; plain HTTP is not governed by this TLS bound. The
invalid-size message is exactly
`invalid TLS configuration: recvChunkSize must be greater than zero`.

The raw TCP end is not an HTTP end. When the carrier reports it, the adapter calls
`Tls.Session.inputEof` after every received byte has been fed. Only the session's `close_notify`
outcome (`Tls.Session.read` returning `eof`) reaches the engine as `.endOfInput`; a stream that
ends without it is `Tls.Session.read`'s `.truncated`, reported as `Error.tlsFailed .truncated` and
never as a completed HTTP message. `Error.isTlsTruncated` names that case.

The paragraphs above describe the one-shot HTTP/1.1 exchange route, which stays HTTP/1.1-only, so
`openStream`/`openExchange` still refuse explicit `.http2` over `https`. The pooled/multiplexed
`Client`, `Standalone` and `OriginPool` routes reuse the same verified TLS session inputs
(`caFile`, the paired client certificate/key, the optional `serverName`/`tlsServerName` override
or URL-host check, TLS 1.2 or later and the ALPN offer): explicit `.http2` establishes one verified TLS HTTP/2 connection actor with the offer
`["h2"]`, a `run` call refuses an unoffered selection at the handshake as
`Failure.transport (.transport (.tlsFailed .handshake))`, an absent selection as
`Failure.transport (.transport (.unsupportedAlpn "none"))`, and a defensive selection other than
`h2` as `Failure.transport (.transport (.unsupportedAlpn protocol))`, all before any HTTP/2
preface or request byte, with no HTTP/1.1 fallback and no second connection; explicit `.http1`
keeps the bounded HTTP/1.1 TLS pool with ALPN `["http/1.1"]`; HTTPS `.negotiate` performs one
verified TLS handshake offering `["h2", "http/1.1"]` and selects the HTTP/2 actor on `h2` or the
bounded HTTP/1.1 TLS pool seeded with that connection on `http/1.1` or no ALPN, with later pool
connections offering ALPN `["http/1.1"]` only, the selection cached per `(worker, origin, PoolKey)`, a failed first negotiation not cached, and no post-selection protocol fallback (an
unoffered selection fails the handshake as `tlsFailed .handshake`, and an H2 replacement offers
ALPN `["h2"]` only); cleartext `.negotiate`/`.http2` stay plaintext h2c prior knowledge with no
TLS or ALPN. A zero
`recvChunkSize` on the explicit TLS HTTP/2 route is refused before connecting as the construction
error `.error (.transport .invalidRecvChunkSize)` (`Standalone.new`) or typed
`invalidRecvChunkSize` on first use where the backend opens lazily, and on the adaptive
`.negotiate` and explicit `.http1` TLS routes it is refused as typed `invalidRecvChunkSize`
before connecting on first use; that value bounds each TLS plaintext read. A raw
transport end without `close_notify` on the HTTP/2 route is a connection loss, never
a clean HTTP/2 end, and orderly close performs a best-effort TLS shutdown whose failure is the
close note. `postHandshakeAuth` is not mapped into `TransportLeanin.Config` and remains unmapped;
HTTP/2 non-retaining large-body streaming is served by the `TransportLeanin.Client` HTTP/2
`.streaming` route (`retainBody := false`), with remaining limits recorded below (per-stream
receive-window bound, exempt DATA frames, empty-body `await`, and the omission of a 16 MiB
retaining benchmark row because the 1024-frame response budget counts its DATA and header
frames).
`TransportLeanin.H2.Carrier`, `H2.Pool` and `H2.Outbound` remain cleartext h2c-only. The adaptive
`.negotiate` offer never contains `h3`, and no Alt-Svc discovery or UDP/QUIC probe or connection
exists while HTTP/3 is disabled; explicit `.http3` is refused as the typed `.reserved .http3`
before any socket, pool, or carrier work, and `TransportQuic` is the separate standalone explicit
opt-in HTTP/3 client over UDP/QUIC with ALPN `h3` until unified integration.

## Deadlines and cancellation limits

The cancelable read is the selected client's `recv?`, so a stop or an expired bound ends a parked
response read without consuming buffered bytes; each call returns at most 65536 bytes.
`Controls.readDeadline` is per read: time an exchange spends outside a carrier read does not count
against the next read. `Controls.deadlineAt` is absolute: each read is additionally bounded by the
whole-millisecond remainder of the time left before that instant, computed by flooring so a
sub-millisecond remainder never makes the requested wait longer than the time left. A boundary
already at or past it fails without starting the read; a successful carrier read re-reads the clock
and returns the typed deadline instead of its bytes when the instant has been reached, because
buffered readiness can win the carrier's race; and TLS plaintext or engine output buffered before the
instant is not delivered after it because the same check precedes delivery. A peer that stays inside
every per-read bound therefore cannot extend the exchange past `deadlineAt`.

A `101 Switching Protocols` response ends the HTTP exchange: `Stream.takeover?` transfers the
carrier with the caller's stop token, clock, and relative `readDeadline`, and clears the exchange's
`deadlineAt`, so the absolute HTTP deadline does not extend into raw switched-protocol traffic.

The TCP connect is not raced against the stop token or either bound. A deadline that has already
passed refuses the connect as `.connectFailed` before it starts. The adapter's intended policy is
to cap the connect timeout by the remaining absolute budget: the pinned route caps
`LeanIn.Net.Tcp.PinnedClient.connect`, and under `Clock.live` this is intended to bound the
live-clock connect at whole-millisecond resolution, while an injected clock does not interrupt an
in-flight TCP/DNS connect. The unpinned route caps `LeanIn.Net.Tcp.connectHostWithClock`'s budget
the same way and measures it on the caller's clock, so an injected clock decides the whole connect
budget. A post-connect clock check runs only after a successful connection. The contracts in
`check/contracts/ConnectBudgetContract.lean` pin, through `Config.resolver`, that the pinned HTTP/2
and ordinary HTTP/1.1 connects fail at the absolute DNS-inclusive budget on an injected clock, and
that the default pinned HTTP/1.1 connect tries the resolver's addresses in order with failover to
a serving second address; per-address budget accounting is out of scope here and belongs to
LeanIn's PHC scenario. Neither a plain request write nor the transport write of TLS ciphertext is
preempted at the instant. A TLS request write can still need more protocol input; that carrier
read uses the caller's `Controls`, so a stop or expired bound can end it while the write is in
progress.

During response pumping, these signals pass through `ReadSignal.toEngineInput` as engine `.cancel`
or `.deadline`. During the TLS handshake or a TLS write's protocol-input read, the same signal is
returned directly as `.protocolFailed .cancelled` or `.protocolFailed .deadlineExpired`. A terminal
response-read failure triggers best-effort carrier cleanup — on the owning lane for the pinned
client, and from whichever step runs the exchange for the ordinary client. For the pinned client,
`Stream.close` and pool-driven teardown must also run on that lane; the ordinary client's release
is not owner-lane, and `Connection.close` admits any step. LeanIn `v0.34.1` compares
executor tokens in `Pinned.cancel` and `Pinned.await`, so on the pinned client a cancellation from
a same-numbered worker of a foreign executor is refused; a foreign pinned close and per-write
cancellation remain absent, and the pinned close stays owner-affine. `Stream.close` awaits the
carrier close and remains idempotent.
`Error.isDeadlineExpired` recognizes the `.protocolFailed .deadlineExpired` outcome; a connect
refused because the absolute deadline had already passed is `.connectFailed` and does not match it.

## Import closure

The criterion is **direct-source-only**: the sources owned by this package do not import or use
`Std.Async` directly. The literal transitive closure is nevertheless impossible to keep free of
`Std.Async` while LeanIn carries the exchange. `Config` imports `LeanIn.Runtime.Clock` for the
caller's clock type, and that module publicly imports `Std.Async.Timer`, whose `Std` import reaches
`Std.Async`; `LeanIn.Net.Tcp` reaches it too through `LeanIn.Runtime.Basic` and
`LeanIn.Runtime.Io`. That transitive closure is **unmet** by construction and cannot be corrected
in this package without changing LeanIn or abandoning the agreed TCP carrier; neither is done here.
The owned sources also import LeanIn by construction. The root `Http` library, whose closure the
repository requires to contain neither LeanIn nor `Std.Async`, is unchanged.

## Build and check

Run the build and check from the repository root through the root dev shell. The artifact
directory holds both peer binaries and copies of the tracked server certificate fixtures; the
check generates client identity and malformed-load inputs beneath it. A check of the owner-lane
`pooledCarrier`/`pooledPool` route must create its loop with `Runtime.withCarrierLoop` on the
calling thread and call every pool operation on that owning thread inside the continuation; the
pool submits each operation's root on worker 0's pinned lane and `Runtime.runOn` drives worker 0
and the loop only for the wait. A `sharedPooledPool` owner-thread check runs on the thread owning
its supplied loop; `Runtime.runOn` drives worker 0 and the loop until completion. A caller owning a
different loop is refused. A loopless non-carrier check must keep worker 0 and the owner loop
actively driven until calls finish; the wrapper starts no driver and supports no nonzero worker.
Close carriers on the owner lane before loop/executor shutdown. Build artifacts stay outside the
package tree:

```bash
artifacts=$(mktemp -d /tmp/transport-leanin-check.XXXXXX)
trap 'rm -rf "$artifacts"' EXIT
mkdir -p "$artifacts/certificates"
cp packages/transport-leanin/peer/fixtures/ca.crt \
   packages/transport-leanin/peer/fixtures/server.crt \
   packages/transport-leanin/peer/fixtures/server.key \
   packages/transport-leanin/peer/fixtures/untrusted.crt "$artifacts/certificates/"
export ARTIFACTS="$artifacts"
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  cc -O2 -std=c11 -Wall -Wextra -o "$ARTIFACTS/transport-leanin-peer" peer/peer.c -lssl -lcrypto &&
  cc -O2 -std=c11 -Wall -Wextra -o "$ARTIFACTS/transport-leanin-mtls-peer" check/MtlsPeer.c -lssl -lcrypto &&
  lake build &&
  lake build transport-leanin-check &&
  timeout --kill-after=1s 60s lake exe transport-leanin-check "$ARTIFACTS/transport-leanin-peer" "$ARTIFACTS/certificates" "$ARTIFACTS/transport-leanin-mtls-peer"'
```

The 60-second process-group timeout wraps only the executable after the compiler and Lake build
steps; it prevents a stalled peer/alert readiness or check case from hanging the invocation.

The committed fixtures under `peer/fixtures/` are the TLS material: `ca.crt` is the authority the
verified-success case trusts, `server.crt` and `server.key` are a leaf for the DNS name
`localhost` issued by it, and `untrusted.crt` is a different authority used as the trust-refusal
case's anchor. Their validity is fixed (2020-01-01 through 2049-12-31), so a run depends on no
clock-relative certificate creation; the check copies the four files into its artifact directory.
The client-identity checks generate a client CA, certificate, matching and mismatched keys, and
malformed client certificate/key files in that directory.

The peer binds `127.0.0.1` on an ephemeral port, prints `PORT <n>`, and serves one connection.
Plain modes are `normal`, `chunked`, `close`, `hold`, `stall`, and `trickle`; TLS modes are
`tls`, `tls-close`, `tls-truncated`, `tls-stall`, `tls-alpn-h1`, `tls-alpn-h2`, and
`tls-alpn-first`; the latter selects the first protocol supported by the peer in the client offer.
All TLS modes take `--cert <dir>/server.crt --key <dir>/server.key`. In `trickle` mode, the peer
prints `READY` after sending a five-byte response head; each line on stdin releases the next body
byte, so the caller controls when the bytes arrive. Stall modes print one `READY` line after the
request is fully received, and ALPN modes report `REQUEST` or `NO_REQUEST` for their decrypted
channel.

The separate strict mTLS peer is built from `check/MtlsPeer.c` and requires a TLS 1.3 client
certificate issued by the generated client CA. It binds only `127.0.0.1`, prints `PORT` and
`LISTENING` after the listener is ready, and reports `SUBJECT` only after accepting the client's
identity. A missing required identity produces `ALERT_SENT` after the peer sends its TLS alert;
the peer serves the same fixed five-byte response as the TLS peer.

The check executable is `transport-leanin-check`, with its root module under `check/`. It is not a
default target, so a plain `lake build` does not require the driver source; build it by name once
its driver is present. The peer executable and certificate directory are the first two arguments,
or `TRANSPORT_LEANIN_PEER` and `TRANSPORT_LEANIN_CERTIFICATES`; the strict mTLS peer is the optional
third argument. Supply it to exercise client-identity success and required-identity refusal; when
omitted, the check notes that those peer cases are skipped while setup/load refusal cases still run.
All paths name artifact copies, never generated paths in the package tree.

The package's checks stay here; the repository conformance suite does not collect them.

The Linux-only Unix-domain carrier contract is `transport-leanin-unix-carrier-contract`
(`check/UnixCarrierContract.lean`, root module `UnixCarrierContract`, `srcDir := "check"`, native
link args `-luv -lssl -lcrypto`). It is a non-default Lake target: a plain default `lake build`
does not build it, it is not part of the repository default gate, and it does not run on non-Linux
hosts. It uses temporary filesystem socket paths with no external network or external process, and
prints one `PASS UNIX<n>` or `FAIL UNIX<n>: detail` line per row, exiting nonzero on any failure:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build transport-leanin-unix-carrier-contract && lake exe transport-leanin-unix-carrier-contract'
```

Its ten rows are `UNIX1` fixed-authority validation and canonicalization; `UNIX2` fixed-length
exchange and canonical URL and `Host` mapping; `UNIX3` chunked exchange and non-default port;
`UNIX4` authority and single-`Host` refusal before connect/write with acceptance control; `UNIX5`
same-authority redirect follow versus absent-`Host` refusal; `UNIX6` cross-authority redirect
refusal and credential stripping; `UNIX7` retry preservation with fresh carriers; `UNIX8` bounded
body limit and capability surface; `UNIX9` owner-lane precondition and `connectPinned`; and
`UNIX10` cancellation, deadline, and bounded close including the `exchangeOverTransport`
close-count seam.

The client facade behavior contract is `transport-leanin-client-facade-contract`. It runs from
the package directory with its check-owned in-process loopback HTTP/1.1 and HTTP/2 peer on
`127.0.0.1` ephemeral ports and a harness clock for drain deadlines; no external process, fixture
file, public network, wall-clock sleep, elapsed-time assertion or model is used. CF26-CF29 read
only the Linux process `/proc/self/stat` fields 14+15 and `/proc/self/status` `VmRSS` as
fixed-count segment observations; no elapsed time or throughput is asserted. It prints one
`PASS <id>` or `FAIL <id>: detail` line per row and exits nonzero on any failure:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build transport-leanin-client-facade-contract &&
  lake exe transport-leanin-client-facade-contract'
```

Its 36 rows cover the facade end to end: `CF1` multi-worker `Client` partition and owner
resolution; `CF2` HTTP/2 single connection and stream-limit queue; `CF3` HTTP/1.1 default queue,
typed `busy` and cancelled waiter; `CF4` HTTP/1.1 lazy growth and reuse; `CF5` HTTP/1.1
backpressure, body bound and stream laziness; `CF6` per-standalone negotiation (cleartext h2c, h1 and `.negotiate` rows, socketless https
`.http2` construction and typed `.http3` refusal); `CF7` HTTP/2
flow-control backpressure and consumer-gated `WINDOW_UPDATE`; `CF8` default-retry GOAWAY replay
and no-replay controls; `CF9` GOAWAY drain deadline; `CF10` default-retry transport loss and
failed-open controls; `CF11` HTTP/2 close lifecycle; `CF11-client` multi-worker `Client.close`
and worker-stop outcomes; `CF12` `OriginPool` refcount, compatibility key and closing; `CF13`
and `CF13-h2` standalone worker binding and no registry for HTTP/1.1 and HTTP/2; `CF14`,
`CF14-client` and `CF14-h2` owner-bound stream handles, including `Client` handles and HTTP/2
duplex and subscription kinds; `CF15-profile` defaults, redirects and body bound;
`CF15-signer` signing per attempt and hop with destination binding, digest views and replay
gating; `CF15-retry` retry policy semantics; `CF15-retry-buffered` buffered started-body
retry/redirect control; `CF16` owner observation and pinned lifecycle; and `CF17-preserve` a
compile-time preservation control that elaborates exact-signature bindings for the existing
`TransportLeanin.pooledCarrier`/`pooledPool`/`sharedPooledPool`, `Connection`/`Stream`/`Takeover`/
`Exchange` types and `H2`/`H2.Outbound` exports before printing its row. The additive rows are
`CF18-fastpath-h2-buffered` HTTP/2 buffered fast-path control; `CF19-fastpath-h2-fallback`
HTTP/2 fallback body-source and stream controls; `CF20-fastpath-h2-failures` HTTP/2 buffered
completion-latch failure and queue controls; `CF21-fastpath-h1-pool` HTTP/1.1 idle-slot reuse,
non-reusable close, lazy growth, queueing, cancellation and opening-reservation controls;
`CF22-fastpath-h1-stream-fallback` HTTP/1.1 buffered/stream fallback and body-source controls;
`CF23-fastpath-h1-close-ordering` HTTP/1.1 close-during-connect, close-command priority and
queued-waiter FIFO controls; `CF24-fastpath-h2-stream-pull` HTTP/2 streaming, fragmentation,
interleaving and fallback controls; `CF25-fastpath-h2-stream-failures` HTTP/2 buffered-frame
failure, loss, reset, GOAWAY and stream-queueing controls; `CF26-h2-handle-reuse` bounded
handle-table reuse and stale-token isolation; `CF27-h2-cancel-goaway-close` cancel/deadline,
GOAWAY/connection-loss and close lifecycle controls; `CF28-h2-handle-release` open-failure,
policy retry/redirect supersession and upload/duplex/subscription release controls; and
`CF29-h2-long-run` fixed-count segmented steady-state CPU/RSS regression over buffered and
`openStream` paths; `CF21` and `CF23` pin the corrected HTTP/1.1 opening-reservation capacity
accounting and close ordering at the existing public pool boundary.

The independent verification suite `check/ClientVerificationContract.lean` is ordinary
non-`module` Lean with no `lake_exe` target; it runs from the package directory through the Lake
environment after `lake build TransportLeanin` with the self-contained LeanIn `libleanin_LeanIn.so`
`--load-dynlib` flag. It
drives the public `TransportLeanin.Client` facade (`Client`, `Standalone`, `OriginPool`,
`StreamHandle`, config values, `Negotiation.plan` and `Http.Protocol.decide`) through check-owned
in-process loopback HTTP/1.1 and h2c peers bound to `127.0.0.1` ephemeral ports, with a
`HarnessClock` for drain deadlines and no external process, fixture file, C peer, TLS peer, public
network, wall-clock sleep, elapsed-time assertion or private adapter state. It prints one
`PASS <id>`, `FAIL <id>: detail` or `GAP <id>: detail` line per row for CV1-CV12 and exits
nonzero on any failure; a `GAP` never counts as a pass. CV1-CV10 and CV12 cover connection counts
and lazy single-flight open, `OriginPool` refcount and compatibility key, owner/wrong-worker
refusals and owner-pinned stream handles, bounded queue and flow-control backpressure, GOAWAY
no-overlap drain/`lastStreamId` retry and drain deadline, transport loss versus clean close,
`Client.close` and worker stop, per-worker protocol negotiation (pure
`Negotiation.plan`/`Http.Protocol.decide` rows including `h2OverTls := true` and the HTTPS
`.negotiate`/`.http2` plans, cleartext h2c/h1 loopback peers, socketless `Standalone`
construction for explicit `.http2` over HTTPS, `Client` HTTPS `.http2` first-request
`connectionLost` under an empty resolver before any socket, and typed `.http3` refusal with a
same-peer `.http1` control), defaults merge and cross-origin redirect stripping, signer per
attempt/hop with destination binding and streaming digest, and preservation bindings for the
existing `Pool`/`H2` surfaces. CV11 records known limitations: `GAP CV11` is emitted when the h1
cancel/deadline terminal await returns the synthetic head response `ok status 200 body ""`,
stating that known h1 stream-policy limitation rather than verified behavior, and the row records
the h2 `.awaitOnly` non-streaming `maxBodyBytes` typed `bodyTooLarge` outcome observed at await
while retaining HTTP/2 `.streaming` enforces incrementally (covered by
`transport-leanin-client-h2-retaining-body-bound-contract`), the repeated lower `lastStreamId` GOAWAY while draining observed in CV5, and the H2 config `limits`/`recvChunkSize` inspection limitation
(HTTP/2 `limits` is not applied; `recvChunkSize` is applied only as the TLS plaintext read bound
on the verified TLS HTTP/2 route and is part of `PoolKey`). Live TLS ALPN handshake is not re-run
here because `lake env lean --run` loads the LeanIn dynlibs but does not link `sc_tls`'s
`extern_lib openssl`; pure `Negotiation.plan`/`Http.Protocol.decide` rows and cleartext h1/h2c
loopback peers cover negotiation, while live TLS ALPN selection/refusal is covered by the
existing `transport-leanin-check` tls-alpn rows and by `transport-leanin-tls-h2-client-contract`.
Its focused command is in `AGENTS.md`:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build TransportLeanin && timeout --kill-after=1s 180s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/ClientVerificationContract.lean'
```

The verified TLS HTTP/2 and adaptive ALPN client contract `transport-leanin-tls-h2-client-contract`
(`check/TlsH2ClientContract.lean`, root module `TlsH2ClientContract`, `srcDir := "check"`;
loopback peer `check/TlsH2Peer.c`) runs from the package directory as its own `lake_exe`
executable linking `-luv -lssl -lcrypto`. It requires `TRANSPORT_LEANIN_TLS_PEER` (absolute path to
the peer compiled from `check/TlsH2Peer.c` with
`cc -O2 -std=c11 -Wall -Wextra -pthread ... -lssl -lcrypto`) and `TRANSPORT_LEANIN_CERTS` (a
writable directory outside the repository), generates a loopback CA, a `DNS:localhost` leaf and
an independent untrusted CA in that directory with `openssl` at startup, and writes no
certificate into the repository. It prints one `PASS <id>` or `FAIL <id>: detail` line per row
and exits nonzero on any failure. Its twenty-nine rows are
`tls-h2-standalone-multiplex-reuse`, `tls-h2-standalone-independence`,
`tls-h2-client-multiplex-reuse`, `tls-h2-originpool-shared-refcount-key`,
`tls-h2-alpn-refusal-no-fallback`, `tls-h2-certificate-refusals`,
`tls-h2-reset-goaway-scoping-reuse`, `tls-h2-flow-control-zero-window`,
`tls-h2-cancel-deadline-scoping`, `tls-h2-truncation-connection-loss`,
`tls-negotiation-capabilities-plan`, `tls-h1-preserved-http1`,
`h2c-cleartext-preserved`, `tls-h2-non-retaining-streaming`,
`adaptive-negotiate-h2-selected`, `adaptive-negotiate-h1-selected`,
`adaptive-negotiate-no-alpn-h1`, `adaptive-negotiate-alpn-unsupported`,
`adaptive-explicit-preserved`, `adaptive-cert-refusal-preserved`,
`adaptive-client-worker-cache`, `adaptive-originpool-shared-decision`,
`adaptive-h2-sse-multiplex`, `adaptive-h2-goaway-loss-replacement`,
`adaptive-h2-reset-cancel-deadline`, `adaptive-h1-pool-sizing`,
`adaptive-h1-streaming-abandon`, `adaptive-close-idempotent-drain` and
`adaptive-tls-refusals`. The non-retaining row covers the
`h2-nonretaining` events/empty-DATA omission/trailers/cached empty-body `await` with connection
reuse and default retaining control, non-retaining `h2-signal-cancel` and `deadline`, and
`h2-reset` path-bound `nr-reset-b`/`nr-after` with typed `.streamProtocol (.reset 7)` failure
matched structurally by `isResetStream 7` and reuse; the adaptive rows cover one-handshake ALPN
selection and H2/H1 adoption
(`adaptive-negotiate-*`), unoffered-selection refusal taxonomy beside explicit `.http2`
controls, per-worker `Client` caching and `OriginPool` shared decision, adaptive H2
non-retaining SSE multiplex, GOAWAY/connection-loss replacement with H2-only offers,
reset/cancel/deadline scoping, adaptive H1 pool growth/FIFO/typed stream refusals, adaptive H1
streaming retain/abandon, close idempotence and drain deadlines, and adaptive TLS
refusals/zero geometry/truncation; `check/TlsH2Peer.c` adds the `serve-adaptive`,
`serve-adaptive-h1`, `serve-h1-no-alpn`, `serve-h1-multi`, `serve-alternating`,
`serve-hold-handshake`, `serve-h2-sse` and refusal modes while keeping its prior modes.
It covers verified TLS HTTP/2 multiplexing and one-connection reuse on
`Standalone`, `Client` and shared `OriginPool`; typed ALPN refusal with no fallback and no second
connection; trusted, untrusted-CA, hostname-mismatch and zero-`recvChunkSize` outcomes; typed
`.streamProtocol` reset matching and GOAWAY scoping, zero-window upload credit, cancel/deadline
CANCEL reset, and truncation connection loss beside clean-close controls; the pure `Negotiation` capability/plan/configure/prepare
values; the preserved explicit HTTPS `.http1` H1 TLS route and adaptive HTTPS `.negotiate`
single-handshake selection; and preserved cleartext h2c. Its
focused command is in `AGENTS.md`:

```bash
nix develop "path:$PWD" -c timeout --kill-after=1s 60s bash -c 'cd packages/transport-leanin && artifacts=$(mktemp -d /tmp/transport-leanin-tls-h2.XXXXXX) && trap "rm -rf \"$artifacts\"" EXIT && mkdir -p "$artifacts/certificates" && cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/tls-h2-peer" check/TlsH2Peer.c -lssl -lcrypto && lake build transport-leanin-tls-h2-client-contract && TRANSPORT_LEANIN_TLS_PEER="$artifacts/tls-h2-peer" TRANSPORT_LEANIN_CERTS="$artifacts/certificates" lake exe transport-leanin-tls-h2-client-contract'
```

The HTTPS HTTP/2 streaming `bodySource` contract `transport-leanin-https-h2-streaming-contract`
(`check/HttpsH2StreamingContract.lean`, root module `HttpsH2StreamingContract`,
`srcDir := "check"`; loopback peer `check/HttpsH2StreamingPeer.c`) runs from the package directory
as its own `lake_exe` executable linking `-luv -lssl -lcrypto`, driving public
`TransportLeanin.Client` `Standalone`, `openStream`, `StreamHandle` and typed outcomes against a
check-owned OpenSSL TLS peer selecting ALPN `h2` on `127.0.0.1` at an ephemeral port, with
runtime-generated certificates under an absolute temporary directory outside the repository and
no public network. It requires `TRANSPORT_LEANIN_HTTPS_H2_PEER` (absolute path to the compiled
peer) and `TRANSPORT_LEANIN_HTTPS_H2_CERTS` (writable certificate directory outside the
repository), generates the certificate material with `openssl` at startup, prints one
`PASS <id>` or `FAIL <id>: detail` line per row, and exits nonzero on any failure. Its six rows
are `https-h2-streaming-bidi-early-response` (two concurrent `.streaming` POSTs with gated
`Request.bodySource` and `options := { retainBody := false }`; response `.head`/`.data` arrive
before request END_STREAM while gated body pulls continue under flow-control credit, with exact
both-direction request bytes/END and response bytes/trailers/end),
`https-h2-streaming-nonretaining-credit` (connection `WINDOW_UPDATE 0` restored immediately for
request A's data while zero stream-level `WINDOW_UPDATE` is written for A before `.data`
consumption, exactly one stream
update after the pop, sibling completion, and reuse/close/reuse on one connection),
`https-h2-streaming-headers-only` (one HEADERS block with `END_HEADERS|END_STREAM` yields `.head`
then `.end` with no `.trailers`, status and headers in `.head` and the terminal `Response`, empty
trailers and body, and a cached `await`), `https-h2-streaming-cancel-deadline` (cancel and
deadline each reset only their stream with `RST_STREAM` CANCEL code 8 while the sibling
completes; late body offers stop via `BodyGate`; a parked `BodyReader.next` is not
force-interrupted and unblocks only on the caller's own stop or queue close, with the later piece
discarded and zero late DATA after reset), `https-h2-streaming-interleaved-burst` (an interleaved
TLS bidirectional burst with exact both-stream reconstruction and no `.wantRead`-during-write
failure) and `https-h2-streaming-interleaved-burst-keyupdate` (the same script with a TLS 1.3
KeyUpdate request on the first response write, probing a legitimate post-handshake read-on-write;
neither schedule reproduced `.wantRead`, with the caveat that the client read arm may process the
KeyUpdate before the next write, so no production fix is claimed):

```bash
nix develop "path:$PWD" -c timeout --kill-after=1s 60s bash -c 'cd packages/transport-leanin && artifacts=$(mktemp -d /tmp/transport-leanin-https-h2.XXXXXX) && trap "rm -rf \"$artifacts\"" EXIT && mkdir -p "$artifacts/certificates" && cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/https-h2-streaming-peer" check/HttpsH2StreamingPeer.c -lssl -lcrypto && lake build transport-leanin-https-h2-streaming-contract && TRANSPORT_LEANIN_HTTPS_H2_PEER="$artifacts/https-h2-streaming-peer" TRANSPORT_LEANIN_HTTPS_H2_CERTS="$artifacts/certificates" lake exe transport-leanin-https-h2-streaming-contract'
```

The TLS server-name override contract for the direct `https` routes is
`transport-leanin-tls-server-name-contract` (`check/TlsServerNameContract.lean`, root module
`TlsServerNameContract`, `srcDir := "check"`; loopback peer `check/TlsServerNamePeer.c`) and runs
from the package directory as its own `lake_exe` linking `-luv -lssl -lcrypto`. It requires
`TRANSPORT_LEANIN_TLS_SERVER_NAME_PEER` and `TRANSPORT_LEANIN_TLS_SERVER_NAME_CERTS`; the
certificate material is generated at run time with `openssl` in a temporary directory outside the
repository (a CA, an untrusted CA, a server leaf with `SAN DNS:service.example.test,DNS:alt.example.test,DNS:localhost`,
a bad CA file, and a client CA and identity for mTLS), and the peer binds only `127.0.0.1`. Its
eight rows are `h1-direct-override-success`, `h1-no-override-hostname-mismatch`,
`h1-wrong-override-hostname-mismatch`, `h1-untrusted-ca-refusal`, `h1-invalid-override-setup`,
`h1-negotiation-preserves-override`, `h1-mtls-identity-preserved` and
`h1-default-none-preserved`; they assert typed success and error outcomes, resolver lookups only
for `127.0.0.1`, peer-observed `Host`, SNI and client subject, and zero resolver calls and
accepted sockets for invalid overrides. Each row prints `PASS <id>` or `FAIL <id>: detail` and
the executable exits nonzero on failure:

```bash
nix develop "path:$PWD" -c timeout --kill-after=1s 180s bash -c '
  set -e
  cd packages/transport-leanin
  artifacts=$(mktemp -d /tmp/transport-leanin-tls-server-name.XXXXXX)
  trap "rm -rf \"$artifacts\"" EXIT
  mkdir -p "$artifacts/certificates"; certs="$artifacts/certificates"
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/ca.key" -out "$certs/ca.crt" -days 2 -subj "/CN=transport-leanin tls server-name CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/untrusted-ca.key" -out "$certs/untrusted-ca.crt" -days 2 -subj "/CN=transport-leanin tls server-name untrusted CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client-ca.key" -out "$certs/client-ca.crt" -days 2 -subj "/CN=transport-leanin tls server-name client CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
  printf "not a pem certificate\n" > "$certs/bad-ca.crt"
  openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/server.key" -out "$certs/server.csr" -subj "/CN=service.example.test"
  printf "subjectAltName=DNS:service.example.test,DNS:alt.example.test,DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n" > "$certs/server.ext"
  openssl x509 -req -in "$certs/server.csr" -CA "$certs/ca.crt" -CAkey "$certs/ca.key" -CAcreateserial -out "$certs/server.crt" -days 2 -sha256 -extfile "$certs/server.ext"
  openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client.key" -out "$certs/client.csr" -subj "/CN=transport-leanin tls server-name client/O=Scidonia Check"
  printf "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n" > "$certs/client.ext"
  openssl x509 -req -in "$certs/client.csr" -CA "$certs/client-ca.crt" -CAkey "$certs/client-ca.key" -CAcreateserial -out "$certs/client.crt" -days 2 -sha256 -extfile "$certs/client.ext"
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/tls-server-name-peer" check/TlsServerNamePeer.c -lssl -lcrypto
  lake build transport-leanin-tls-server-name-contract
  TRANSPORT_LEANIN_TLS_SERVER_NAME_PEER="$artifacts/tls-server-name-peer" TRANSPORT_LEANIN_TLS_SERVER_NAME_CERTS="$artifacts/certificates" lake exe transport-leanin-tls-server-name-contract
'
```

The TLS server-name override contract for the public client facade is
`transport-leanin-tls-server-name-client-contract` (`check/TlsServerNameClientContract.lean`,
root module `TlsServerNameClientContract`, `srcDir := "check"`; loopback peer
`check/TlsServerNameClientPeer.c`) and runs from the package directory as its own `lake_exe`
linking `-luv -lssl -lcrypto`. It requires `TRANSPORT_LEANIN_TLS_SERVER_NAME_CLIENT_PEER` and
`TRANSPORT_LEANIN_TLS_SERVER_NAME_CLIENT_CERTS`; the certificate material is generated at run time
with `openssl` in a temporary directory outside the repository (a CA, an untrusted CA, a server
leaf with `SAN DNS:service.example.test,DNS:alt.example.test,DNS:localhost`, a bad CA file, and a
client CA and identity for mTLS), and the peer binds only `127.0.0.1`. Its thirteen rows are
`client-standalone-override-protocol-matrix`, `client-client-override-protocol-matrix`,
`client-originpool-override-protocol-matrix`, `client-no-override-hostname-mismatch`,
`client-wrong-override-hostname-mismatch`, `client-untrusted-ca-refusal`,
`client-invalid-override-setup`, `client-mtls-override-success-preserved`,
`client-default-none-preserved`,
`client-poolkey-equality-includes-server-name-excludes-resolver`,
`client-standalone-different-overrides-isolated`, `client-originpool-same-override-shared` and
`client-originpool-different-overrides-isolated`; they drive `Standalone`, `Client` and
`OriginPool` across explicit `.http2`, adaptive `.negotiate` and explicit `.http1`, asserting
typed success and error outcomes, per-connection SNI, `Host`/`:authority` from the URL authority,
resolver lookups only for `127.0.0.1`, mTLS identity, zero resolver calls and accepted sockets for
invalid overrides, and pool-key isolation by `tls.serverName` with resolver still excluded. Each
row prints `PASS <id>` or `FAIL <id>: detail` and the executable exits nonzero on failure:

```bash
nix develop "path:$PWD" -c timeout --kill-after=1s 240s bash -c '
  set -e
  cd packages/transport-leanin
  artifacts=$(mktemp -d /tmp/transport-leanin-tls-server-name-client.XXXXXX)
  trap "rm -rf \"$artifacts\"" EXIT
  mkdir -p "$artifacts/certificates"; certs="$artifacts/certificates"
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/ca.key" -out "$certs/ca.crt" -days 2 -subj "/CN=transport-leanin tls server-name client CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/untrusted-ca.key" -out "$certs/untrusted-ca.crt" -days 2 -subj "/CN=transport-leanin tls server-name untrusted CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client-ca.key" -out "$certs/client-ca.crt" -days 2 -subj "/CN=transport-leanin tls server-name client CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
  printf "not a pem certificate\n" > "$certs/bad-ca.crt"
  openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/server.key" -out "$certs/server.csr" -subj "/CN=service.example.test"
  printf "subjectAltName=DNS:service.example.test,DNS:alt.example.test,DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n" > "$certs/server.ext"
  openssl x509 -req -in "$certs/server.csr" -CA "$certs/ca.crt" -CAkey "$certs/ca.key" -CAcreateserial -out "$certs/server.crt" -days 2 -sha256 -extfile "$certs/server.ext"
  openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client.key" -out "$certs/client.csr" -subj "/CN=transport-leanin tls server-name client/O=Scidonia Check"
  printf "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n" > "$certs/client.ext"
  openssl x509 -req -in "$certs/client.csr" -CA "$certs/client-ca.crt" -CAkey "$certs/client-ca.key" -CAcreateserial -out "$certs/client.crt" -days 2 -sha256 -extfile "$certs/client.ext"
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/tls-server-name-client-peer" check/TlsServerNameClientPeer.c -lssl -lcrypto
  lake build transport-leanin-tls-server-name-client-contract
  TRANSPORT_LEANIN_TLS_SERVER_NAME_CLIENT_PEER="$artifacts/tls-server-name-client-peer" TRANSPORT_LEANIN_TLS_SERVER_NAME_CLIENT_CERTS="$artifacts/certificates" lake exe transport-leanin-tls-server-name-client-contract
'
```

The client facade benchmark `bench/contracts/client-facade-bench.sh` runs from the repository
root inside one dev-shell invocation, builds `bench-serving` once with
`(cd bench && lake build bench-serving)` and `TransportLeanin` once, starts one fresh
`bench-serving` process per arm (`--mode h2-carrier-group-pinned-streaming` or
`--mode h1-single-pinned-buffered`, `--workers 1`, FIFO-held stdin; the legacy `h2-serve` and
`h1-shared` tokens remain accepted as deprecated input aliases), and runs a generated temporary
Lean driver under
`packages/transport-leanin/.lake/build/client-facade-bench/` through the package `lake env lean`
with the self-contained LeanIn `libleanin_LeanIn.so` `--load-dynlib` flag. It asserts output shape and construction relations
only, never measured values, and prints keyed `cfbench-meta` and `cfbench` rows covering
per-worker h2 connection/handshake overhead, h2 stream concurrency and h1.1 backpressure, and
h1.1 `maxConnections` sizing. The recorded run, host metadata and raw rows are in
`docs/PERFORMANCE.md`:

```bash
nix develop "path:$PWD" -c bash bench/contracts/client-facade-bench.sh
```

The focused client performance harness `bench/scripts/run-client-perf.sh` covers the
`TransportLeanin.Client` surfaces as the per-worker `Client` arms `lean-client-n1`,
`lean-client-n2`, `lean-client-n4`, `lean-client-n8`, the worker-bound `lean-standalone`, and
the shared `lean-originpool` (`clients=2` on one worker entry). It measures those arms over the
`bodyless`, `small`, `upload`, `streaming`, `duplex`, `subscription`, `handshake`, and
`backpressure` workloads against the common `anchor-hyper` loopback peer alongside Node
`node:http`/`node:http2` and hyper single/multi-runtime anchors, with per-side client and server
CPU, topology/pinning/load metadata, and peer headroom rows. The LeanIn H2 backpressure arm
consumes and validates the fixed 98,304-byte (96 KiB) prefix and cancels because the production
`Http.H2.Multiplexer.maxFramesPerStreamResponse = 1024` response frame bound ends a full 256 KiB
response in `tooManyFrames 1024` at the 64 KiB window and a cancelled stream fragments reuse on
the next stream; its rows carry `backpressure_prefix_bytes=98304 backpressure_cancel=true`, a
pre-optimization limit rather than full-body completion. That 1024-frame budget bounds a
retaining response (HEADERS, DATA and trailers); non-retaining responses exempt DATA frames
while header blocks keep the budget. The focused shape contract is:

```bash
nix develop "path:$PWD" -c bash bench/contracts/client-perf-shape.sh
```

Construction, workloads, commands, limits, and the pending canonical reference-instance baseline
are in `docs/PERFORMANCE.md` under **Focused client performance harness**. The final v0.26.0
workstation development-loop verification at LeanIn `v0.26.1`, including paired client fast-path
and client scaling rows, is recorded under **Final v0.26.0 workstation development-loop
verification (LeanIn v0.26.1)**; canonical reference-instance rows remain pending. The historical
`bench/contracts/client-facade-bench.sh` rows remain preserved as workstation smoke history.

The client scaling and cluster-anchor harness `bench/scripts/run-client-scaling.sh` and its
direct LeanIn timing driver `bench/scripts/client-scaling-leanin-driver.lean` extend these
client surfaces to per-worker `n=1,2,4,8` scaling, `maxConnections` and HTTP/2 concurrency
sweeps, `Standalone`/`OriginPool` comparisons, and Node cluster/hyper runtime-thread anchors;
construction, commands, and workstation rows are in `docs/PERFORMANCE.md` under **Client
scaling and cluster anchors (LeanIn v0.26.1)**, with the shape contract
`bench/contracts/client-scaling-shape.sh`. The final v0.26.0 workstation development-loop
client scaling rows are recorded under **Final v0.26.0 workstation development-loop verification
(LeanIn v0.26.1)**; canonical reference-instance rows remain pending.

The large-body client streaming benchmark `bench/scripts/run-client-large-body.sh` (driver
template `bench/scripts/client-large-body-driver.lean`, loopback peer
`bench/scripts/large-body-peer.c`) compares default retaining (`--modes retain`, `options := {}`)
and non-retaining (`--modes no-retain`, `options := { retainBody := false }`) HTTP/1.1
`.streaming` over `standalone`, `client-n2` and `originpool` routes across body sizes 1, 4 and
16 MiB per stream with 32768-byte peer chunks, one fresh loopback peer per row, `--warmup`
discard passes and one measured pass, recording `clarge-meta` and `clarge` rows with throughput,
process CPU and RSS fields. It prints one keyed row per `(mode, route, size)` and asserts no
measured value. Its recorded workstation run is in `docs/PERFORMANCE.md` under **Recorded
non-retaining H1 client streaming benchmark (LeanIn v0.34.0)**:

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-client-large-body.sh --sizes 1,4,16 --rounds 1 --warmup 1
```

The HTTPS/TLS client H2 vs H1 benchmark `bench/scripts/run-tls-client-bench.sh` (driver template
`bench/scripts/tls-client-driver.lean`, loopback peer `bench/scripts/tls-client-peer.c`) runs
from the repository root inside one dev-shell invocation, builds `TransportLeanin` once,
compiles the loopback TLS peer and generates a loopback CA and `DNS:localhost` leaf with
`openssl` in a temporary directory outside the repository, and runs one discard warmup pass and
one measured pass per arm against a fresh `127.0.0.1` peer. It compares explicit `.http2` HTTPS
(`h2-tls`, one reused TLS connection carrying multiplexed streams) against `.http1` HTTPS
(`h1-tls`, the bounded HTTP/1.1 TLS pool with `maxConnections := concurrency`) through the public
`TransportLeanin.Client` route, prints keyed `tlsmeta` and `tlsbench` rows, and asserts no
measured value. Its recorded workstation run is in `docs/PERFORMANCE.md` under **Recorded
HTTPS/TLS client H2 vs H1 benchmark (LeanIn v0.34.0)**:

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-tls-client-bench.sh --requests 1000 --rounds 1 --warmup 1 --out <external raw output directory>/tls-client-bench-final
```

The HTTP/2 client non-retaining streaming benchmark `bench/scripts/run-client-http2-nonretaining-bench.sh`
(driver template `bench/scripts/client-http2-streaming-driver.lean`, loopback peer
`bench/scripts/http2-streaming-peer.c`) compares default retaining (`--modes retain`,
`options := {}`) and opt-in non-retaining (`--modes no-retain`,
`options := { retainBody := false }`) HTTP/2 `.streaming`; the additive `retain-coalesce`
(`options := { coalesceChunkSize := some 65536 }`) and `no-retain-coalesce`
(`options := { retainBody := false, coalesceChunkSize := some 65536 }`) modes are accepted
beside them while the default `--modes` remains `retain,no-retain`, and the retaining
frame-budget precheck covers `retain-coalesce` like `retain`. It drives one worker, one public
`Client` configured `protocol := .http2` and `maxConnections := 1`, and one shared connection
per row, with `N` pinned streaming tasks. It covers bounded SSE (`--sse-streams`, `--sse-frames`,
`--sse-frame-bytes`, `--sse-interval-ms`), large-body ranges (`--sizes` MiB in `--chunk-bytes`
DATA frames) and paused-consumer (`--paused-bytes`) workloads, one fresh loopback peer per pass,
`--warmup` discard passes and one measured pass per row, `h2bmeta` metadata and `h2bench` rows,
and no measured-value assertion. It is cleartext h2c only (`--routes tls-h2` is refused by the
peer); the paired large sizes are 1 and 4 MiB, and the 16 MiB row is non-retaining-only because
the retaining 1024-frame response budget counts HEADERS, DATA and trailers (1024 DATA + 2 header
frames = 1026 > 1024), not because of a runtime budget. Its recorded workstation run is in
`docs/PERFORMANCE.md` under **Recorded non-retaining HTTP/2 client streaming benchmark (LeanIn
v0.34.0)**; TLS benchmark rows and a same-workload HTTP/1.1 comparison are not measured there:

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-client-http2-nonretaining-bench.sh \
  --workloads sse,large,paused --modes retain,no-retain --routes h2c \
  --sse-streams 8,16,32 --sse-frames 256 --sse-frame-bytes 128 --sse-interval-ms 1 \
  --sizes 1,4 --paused-bytes 4194304 --chunk-bytes 16384 --rounds 1 --warmup 1 \
  --out <external raw output directory>/n240-h2nonretaining-final
nix develop "path:$PWD" -c bash bench/scripts/run-client-http2-nonretaining-bench.sh \
  --workloads large --modes no-retain --routes h2c --sizes 16 --chunk-bytes 16384 \
  --rounds 1 --warmup 1 --out <external raw output directory>/n240-h2nonretaining-16mib
nix develop "path:$PWD" -c bash bench/scripts/run-client-http2-nonretaining-bench.sh \
  --workloads sse,large,paused --modes retain,no-retain,retain-coalesce,no-retain-coalesce \
  --routes h2c --sse-streams 8,16,32 --sse-frames 256 --sse-frame-bytes 128 \
  --sse-interval-ms 1 --sizes 1,4 --paused-bytes 4194304 --chunk-bytes 16384 \
  --rounds 1 --warmup 1 --out <external raw output directory>/h2-coalesce-full
nix develop "path:$PWD" -c bash bench/scripts/run-client-http2-nonretaining-bench.sh \
  --workloads large --modes no-retain,no-retain-coalesce --routes h2c --sizes 16 \
  --chunk-bytes 16384 --rounds 1 --warmup 1 \
  --out <external raw output directory>/h2-coalesce-16mib
```

The existing `Pool` and `H2` surfaces and the root `Http` import closure are unchanged. The
repository full gate is unchanged:

```bash
nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
```

Three additional behavior contracts run from the package directory as their own executables:
`transport-leanin-connect-race-contract` drives the public `TransportLeanin.connect` resolution
race with a caller-supplied recording resolver and opens a check-owned `127.0.0.1` listener only
in its lookup-win row (no peer process); `transport-leanin-send-admission-contract` drives the
send-pump admission at the public `openExchange`/`Exchange.nextEventWhileSending` entries
against the tracked `fixtures/suite/peer.c` fixture peer, which it compiles with `cc` into a
temporary directory outside the repository and starts on loopback; and
`transport-leanin-pool-wait-contract` drives the public `sharedPooledPool` raw-`IO.Error`
rethrow through an injected resolver and opens no peer or listener. The checks use loopback only
and no external network, and each executable exits nonzero on an assertion failure.

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build transport-leanin-connect-race-contract &&
  lake exe transport-leanin-connect-race-contract &&
  lake build transport-leanin-send-admission-contract &&
  lake exe transport-leanin-send-admission-contract &&
  lake build transport-leanin-pool-wait-contract &&
  lake exe transport-leanin-pool-wait-contract'
```

Ten standalone contracts carry their run commands in their file headers and have no `lake_exe`
target, so each runs through `lake env lean ... --run` after `lake build TransportLeanin`: the
five under `check/contracts/` (`ConnectPlacementContract.lean`, `ConnectWakeKeyContract.lean`,
`OwnerAffinityContract.lean`, `OutboundPinnedRecvContract.lean` and
`OutboundMailboxContract.lean`), `check/H2OutboundLaneHandoffContract.lean`,
`check/ClientStreamPolicyContract.lean`, `check/ClientStreamingContract.lean`,
`check/SettleAsDataGuardContract.lean` and
`check/ClientVerificationContract.lean`. The five under `check/contracts/`,
`check/H2OutboundLaneHandoffContract.lean` and `check/ClientStreamPolicyContract.lean` also take
a peer compiled into a temporary directory outside the repository, and those seven wrap their
Lean program in a process timeout; `check/ClientVerificationContract.lean` wraps its run in a
180-second timeout, and `check/ClientStreamingContract.lean` runs its in-process loopback peers
with no external peer files. All ten load the self-contained LeanIn `libleanin_LeanIn.so`
`--load-dynlib` flag, which bundles the LeanIn native libraries and the LaneHandoff common and Mpsc
libraries used by the commands that import `TransportLeanin.H2.Outbound` (including
`check/ClientStreamPolicyContract.lean`, which also takes three peer paths, and
`check/ClientVerificationContract.lean`).

`check/ClientStreamPolicyContract.lean` pins the unified session stream policy and its pool and H2
adapter alignment in 18 rows. Its pure rows run in process over in-memory `Transport`/`RawStream`
and `Pool.Carrier`/`Pool.Multiplex` fixtures plus the live LeanIn owner-lane row
(`csp-h2pool-owner-lane`): `csp-unified-await-policy`, `csp-unified-streaming-policy`,
`csp-unified-duplex-policy`,
`csp-unified-subscription-policy`, `csp-subscription-delivery-failure`,
`csp-owner-guard-refusals`, `csp-unsupported-kind-and-raw-errors`,
`csp-pool-owner-single-connection`, `csp-pool-owner-handle-refusal`,
`csp-pool-idle-eviction-no-reconnect`, `csp-pool-goaway-vs-loss`, `csp-pool-closure-drain`,
`csp-pool-duplex-and-unsupported-kind`, `csp-pool-policy-stream-limit`, and `csp-h2pool-owner-lane`.
The three loopback rows (`csp-loopback-duplex-unified-policy`,
`csp-loopback-subscription-unified-policy`, `csp-loopback-owner-guard`) drive
`Outbound.sessionTransport` and the pure session entries over three compiled peer arguments
`[duplexPeer, profilePeer, h2Peer]`: `check/H2OutboundDuplexPeer.c`,
`check/H2OutboundProfilePeer.c`, and the tracked `fixtures/h2/h2-peer.c` with `-lssl -lcrypto`.
Each row prints `PASS <row-id>` or `FAIL <row-id>: <details>`; each missing loopback peer argument
fails its row with a named `setup:` failure and makes the executable exit nonzero. The file header
carries the focused command with the temporary peer builds and the self-contained LeanIn
`libleanin_LeanIn.so` `--load-dynlib` flag. Its `csp-unified-streaming-policy` row pins ordered
`.streaming` head/data/trailers/end pass-through, cumulative data body-bound refusal, typed
cancel/deadline without replay, missing raw `next?` refusal, and head-delivery blocking redirect
or replay with non-delivery controls.

`check/ClientStreamingContract.lean` pins the client `.streaming` facade and pooled lifecycle in
five rows with check-owned in-process loopback HTTP/1.1 and h2c peers: CS1 HTTP/2 early head
before DATA, ordered data pieces, trailers, end and terminal response trailers; CS2 HTTP/2
cancel/deadline/reset and pooled connection reuse/close; CS3 HTTP/1.1 incremental
head/data/trailers/end, keep-alive reuse, close-on-abandon, write-first request body, and
`.duplex`/`.subscription` refusals; CS4 generic `Http.Session.Pool` carrier-stream `.streaming`
reuse/close-on-abandon and missing-`exchangeStream` refusal plus pooled HTTP/1.1 reuse; and CS5
delayed-token SSE complete/cancel/deadline and pooled reuse rows for HTTP/1.1 and HTTP/2. Its
focused command is in `AGENTS.md`; the repository-root pure streaming vocabulary and early-head
contract is `tests/client/StreamContract.lean` (SS1-SS3).

The non-retaining HTTP/1.1 streaming contract is
`transport-leanin-client-non-retaining-stream-contract`
(`check/ClientNonRetainingStreamContract.lean`, root module `ClientNonRetainingStreamContract`,
`srcDir := "check"`). It runs from the package directory as its own check executable against a
check-owned in-process loopback HTTP/1.1 peer on `127.0.0.1` ephemeral ports, with
deterministic gates and no external process, fixture file, C peer, TLS, public network,
wall-clock sleep, elapsed-time assertion or private adapter state. Its seven rows are
`nr-default-retaining-control` (default `{}` retaining control over an 8 MiB body),
`nr-event-order-no-retention` (`retainBody := false` event order, exact bytes,
metadata/trailers with empty cached `await` body, and bounded `VmRSS` delta),
`nr-await-semantics` (direct and partial-consumption drains, cached repeated `await`,
cancel/deadline/read-failure typed outcomes and carrier close), `nr-max-body-bytes` (cumulative
bound refusal, sticky refusal and under-limit completion), `nr-reuse-close-on-abandon`
(completion reuse and fresh carrier after cancel, deadline, over-bound refusal and read
failure), `nr-multiworker-client-originpool` (two-worker shared `OriginPool` per-worker reuse)
and `nr-refusals` (typed `.refusal (.unsupportedKind …)` for H1 non-`.streaming` kinds with
`retainBody := false`, with no accepts or request bytes; HTTP/2 `.streaming` non-retaining is
served and covered by the HTTP/2 client contract). Each row
prints `PASS <id>` or `FAIL <id>: detail` and the executable exits nonzero on any failure:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build transport-leanin-client-non-retaining-stream-contract &&
  lake exe transport-leanin-client-non-retaining-stream-contract'
```

The HTTP/2 non-retaining streaming contract is
`transport-leanin-client-http2-non-retaining-contract`
(`check/ClientHttp2NonRetainingContract.lean`, root module `ClientHttp2NonRetainingContract`,
`srcDir := "check"`, `lake_exe` linking `-luv -lssl -lcrypto`). It runs from the package
directory against a check-owned in-process loopback h2c peer on `127.0.0.1` ephemeral ports with
deterministic gates and no external process, fixture file, C peer, TLS, public network,
wall-clock sleep, elapsed-time assertion or private state. Its eleven rows are
`http2nr-default-retaining-control`, `http2nr-event-order-no-retention`,
`http2nr-await-semantics`, `http2nr-max-body-bytes`, `http2nr-end-reuse`,
`http2nr-nonstreaming-refusals`, `http2nr-concurrent-large-range`,
`http2nr-long-lived-sse-over-frame-cap`, `http2nr-slow-consumer-backpressure`,
`http2nr-goaway-drain-loss-scoping` and `http2nr-large-range-slow-reader`. Reset failures in the
scoping rows match the typed `Error.streamProtocol (.reset 7)` constructor structurally; each
row prints `PASS <id>` or `FAIL <id>: detail` and the executable exits nonzero on any failure:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build transport-leanin-client-http2-non-retaining-contract &&
  lake exe transport-leanin-client-http2-non-retaining-contract'
```

The HTTP/2 client DATA coalescing contract is
`transport-leanin-client-h2-coalesce-contract`
(`check/ClientH2CoalesceContract.lean`, root module `ClientH2CoalesceContract`, `srcDir := "check"`, `lake_exe` linking `-luv -lssl -lcrypto`). It runs from the package directory against a
check-owned in-process loopback h2c peer and a compact check-owned in-process loopback HTTP/1.1
peer on `127.0.0.1` ephemeral ports, with deterministic gates and no external process, fixture
file, C peer, TLS, public network, wall-clock sleep, elapsed-time assertion or private state.
Its eight rows are `HC1` (a lone small non-retaining DATA piece is delivered promptly without
waiting for the target or later network frames), `HC2` (multiple already-queued small DATA
pieces coalesce up to the target with exact boundaries, ordering, totals and stream credit in
non-retaining and retaining modes beside a default per-frame control and a queued-window-bounded
stream), `HC3` (partial queued data flushes on idle/end, queue ordering is preserved, empty and
padding-only DATA frames are omitted without splitting coalescing, and exact application and
wire credit totals hold), `HC4` (lone oversize piece, target-equal pieces and 16 KiB-frame
controls with the advertised frame and window limits recorded as evidence), `HC5` (cumulative
`maxBodyBytes` counting over coalesced events, sticky refusal, single stream-scoped
`RST_STREAM` CANCEL, sibling progress, connection reuse, exact and under-bound acceptance and
cached await semantics), `HC6` (non-retaining summed wire credit including padding, no stream
credit before consumption, padded coalesced delivery, and flat memory over a long coalesced
stream), `HC7` (peer reset matched structurally as typed `Error.streamProtocol (.reset 7)`,
GOAWAY, caller cancel/deadline and abrupt loss with queued coalesced data, preserving queued
delivery and exact typed terminal scoping) and `HC8` (default retaining
and non-retaining per-frame preservation controls, HTTP/1.1 unchanged with and without the
option, and the cleartext/TLS scope note). Each row prints `PASS <id>` or `FAIL <id>: detail`
and the executable exits nonzero on any failure:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build transport-leanin-client-h2-coalesce-contract &&
  lake exe transport-leanin-client-h2-coalesce-contract'
```

The async shared-Executor embedding contract/benchmark is
`transport-leanin-async-embed-contract` (`check/AsyncEmbedContract.lean`, root module
`AsyncEmbedContract`, `srcDir := "check"`, `lake_exe` linking `-luv -lssl -lcrypto`; focused
loopback TLS peer `check/AsyncEmbedPeer.c`). It needs an absolute compiled peer path in
`TRANSPORT_LEANIN_ASYNC_PEER` and an absolute writable certificate directory in
`TRANSPORT_LEANIN_ASYNC_CERTS`; the peer is compiled into a temporary directory outside the
repository with `cc -O2 -std=c11 -Wall -Wextra -pthread ... -lssl -lcrypto`, certificates are
generated with `openssl` at startup into that directory, peers bind only `127.0.0.1` ephemeral
ports with no public network, and the peer and temporary directory are reaped. Its rows are
`AE1` placement API and typed placement refusals with signature preservation bindings, `AE2`
`Standalone.*On` placement and owner checks, `AE3` stream owner-lane `*On` semantics with typed
foreign/unbound refusals, `AE4` HTTP/1.1 pool `maxConnections` 1/2/4/8 with 4 KiB GET
concurrency 8/16/32 and 16/64 MiB non-retaining streams, `AE5` HTTP/2 multiplex concurrency
2/4/8 on one connection, `AE6` cancel/deadline/reset/GOAWAY scoping, `AE7` mixed FUSE-like lane
tasks with held-gate sibling progress, `AE8` per-endpoint `.negotiate` H2/H1 selection with
explicit `.http2` and `.http3` refusal controls, `AE9` `closeAsync` drain/deadline/pooled/
standalone/unpinned close, and `AE10` the shared matrix printing `OBSERVE` diagnostics with no
elapsed-time thresholds. Each row prints `PASS <id>` or `FAIL <id>: detail` and the executable
exits nonzero on any failure:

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

The HTTP/2 receive-window pure-core contracts run from the repository root through
`lake env lean --run` with no peer, socket or public network:
`tests/h2/ReceiveWindowConfigContract.lean` covers `ReceiveWindowSettings` defaults, scaling,
validation ranges and peer SETTINGS send-window preservation in rows `rw-config-defaults`,
`rw-config-scaling`, `rw-config-validation` and `rw-config-peer-settings`;
`tests/h2/CreditBatchContract.lean` covers threshold-0 immediate credit, retaining batching,
non-retaining withholding and acknowledgement overflow, and empty/padding-only restore with
retire/reset scoping in rows `credit-batch-default-immediate`,
`credit-batch-retaining-threshold`, `credit-batch-nonretaining-withhold` and
`credit-batch-empty-padding-retire`; and `tests/h2/MultiplexerReceiveWindowContract.lean` drives
the public `Http.H2.Multiplexer.newWithConfig` over a scripted in-memory carrier in rows
`mux-rw-invalid-refused`, `mux-rw-preface-and-order` and `mux-rw-default-new`:

```bash
nix develop "path:$PWD" -c lake env lean --run tests/h2/ReceiveWindowConfigContract.lean
nix develop "path:$PWD" -c lake env lean --run tests/h2/CreditBatchContract.lean
nix develop "path:$PWD" -c lake env lean --run tests/h2/MultiplexerReceiveWindowContract.lean
```

The HTTP/2 client receive-window loopback contract is
`transport-leanin-client-h2-receive-window-contract`
(`check/ClientH2ReceiveWindowContract.lean`, root module `ClientH2ReceiveWindowContract`,
`srcDir := "check"`, `lake_exe` linking `-luv -lssl -lcrypto`; loopback peer
`check/ClientH2ReceiveWindowPeer.c` compiled with
`cc -O2 -std=c11 -Wall -Wextra -pthread ... -lssl -lcrypto`). It requires
`TRANSPORT_LEANIN_H2_RW_PEER` (absolute path to the compiled peer) and
`TRANSPORT_LEANIN_CERTS` (a writable certificate directory outside the repository where the
contract generates a loopback CA and `DNS:localhost` leaf with `openssl`), binds only
`127.0.0.1`, and prints one `PASS <id>` or `FAIL <id>: detail` line per row. Its six rows are
`client-rw-refusal-poolkey` (invalid `h2ReceiveWindow` refused typed with detail before any peer
accept on `Standalone.new` and a `Client` request, configs differing only in `h2ReceiveWindow`
producing distinct `PoolKey` values, and explicit `.http1` ignoring the invalid H2 setting),
`client-rw-many-streams` (tuned TLS `.negotiate` advertising `SETTINGS_INITIAL_WINDOW_SIZE 262144` and stream-0 `WINDOW_UPDATE 1048576-65535`, 8/16/32 concurrent small and large
`.streaming` retaining responses with exact bytes on one accepted connection, fewer batched
`WINDOW_UPDATE`s than DATA frames with exact restored sums, and a default control advertising no
`INITIAL_WINDOW_SIZE`), `client-rw-nonretaining-backpressure` (a paused non-retaining stream
stalling at the configured stream window while a sibling completes, consumption restoring
credit, `coalesceChunkSize` none vs 65536 with exact bytes and summed credit, and a
`maxBodyBytes` crossing as a sticky stream-scoped refusal over a reusable connection),
`client-rw-peer-window-settings` (zero server initial window parking an upload until a peer
`WINDOW_UPDATE`, tuned-window response reception, a peer SETTINGS overflow failing
connection-level typed, and a small peer window still receiving the tuned response),
`client-rw-reset-goaway-sibling` (peer `RST_STREAM`, caller cancel and caller deadline each
scoped to their own stream while the sibling and a later request complete on one connection)
and `client-rw-h1-pool-control` (`.negotiate` against an HTTP/1.1-only ALPN peer completing
concurrent gated requests at `maxConnections` 1/2/4/8 within the pool bound with no H3 offered
and H2 settings not changing H1 behavior, while explicit `.http2` refuses the H1-only peer
typed):

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  artifacts=$(mktemp -d /tmp/transport-leanin-h2-rw.XXXXXX) &&
  trap "rm -rf \"$artifacts\"" EXIT &&
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-rw-peer" check/ClientH2ReceiveWindowPeer.c -lssl -lcrypto &&
  lake build transport-leanin-client-h2-receive-window-contract &&
  TRANSPORT_LEANIN_H2_RW_PEER="$artifacts/h2-rw-peer" TRANSPORT_LEANIN_CERTS="$artifacts/certificates" \
    lake exe transport-leanin-client-h2-receive-window-contract'
```

The mixed HTTP/2 and HTTP/1.1 client benchmark
`bench/scripts/run-client-h2-mixed-bench.sh` (driver template
`bench/scripts/client-h2-mixed-driver.lean`, loopback TLS peer `bench/scripts/http2-mixed-peer.c`)
runs from the repository root inside one dev-shell invocation, builds `TransportLeanin` once,
compiles the peer into a temporary directory, generates runtime loopback CA and leaf certificates
with `openssl` there, starts fresh `127.0.0.1` H1 and H2 peers per pass, copies the driver into
`packages/transport-leanin/.lake/build/client-h2-mixed-bench/` and removes temporary state on
exit. It covers tv-fuse's pinned shape: Blob H1 `.negotiate` small pages (4 KiB, closed-loop
1000 requests) with the `maxConnections` 1/2/4/8 ladder, concurrency 8/16/32 and Executor
workers 1/2/4/8; Blob large non-retaining bodies (16/64 MiB, optional `--large-sizes 16,64,450`)
at concurrency 1/2/4; Cosmos H2 manifest/slice/title-card/point/body mix at concurrency 2/4/8
under the `default`, `tuned` and `large` receive-window profiles, plus an H1 comparison over the
H1 peer; mixed shared-Executor traffic (400 small page GETs at concurrency 16 or 32 plus two
coalesced large H2 streams and four Cosmos queries); and coalescing none vs 65536 on H2
streaming non-retaining.
Options include `--arms`, `--workers-list`, `--max-connections-list`, `--concurrency-list`,
`--requests`, `--large-sizes`, `--h2-profiles`, `--rounds`, `--warmup`, `--out`,
`--server-cpus`, `--client-cpus` and `--driver-timeout`; it prints fixed-order `h2mixmeta` keys
with pin hashes and `script_sha256`/`driver_sha256`/`peer_sha256`, one `h2mix` row per pass with
workload, route, protocol, settings, timing, CPU/RSS and peer accept fields, and keeps raw files
under `--out`. It asserts no threshold and uses no public network. The advisory shape contract is:

```bash
nix develop "path:$PWD" -c bash bench/contracts/h2-client-flow-shape.sh
```

The loopback benchmark command acquires the shared heavy build lock and writes raw output
outside the repository:

```bash
flock /run/current-system/sw/bin/flock /tmp/maren-heavy-build.lock \
  nix develop "path:$PWD" -c bash bench/scripts/run-client-h2-mixed-bench.sh --out <external raw output directory>/h2-client-mixed
```

The HTTP/2 retaining response-frame-budget contract is
`transport-leanin-client-h2-retaining-budget-contract`
(`check/ClientH2RetainingBudgetContract.lean`, root module `ClientH2RetainingBudgetContract`,
`srcDir := "check"`, `lake_exe` linking `-luv -lssl -lcrypto`). It runs from the package
directory against a check-owned in-process loopback h2c peer on `127.0.0.1` ephemeral ports with
deterministic gates and no external process, fixture file, C peer, TLS, public network,
wall-clock sleep, elapsed-time assertion or private state. Its four rows are `HB1` (the
`Http.H2.maxFramesPerStreamResponse == 1024` constant and a 16 MiB retaining over-budget
response refused with the typed `h2ResponseFrameBudgetExceeded 1024` error at streaming `next?`,
streaming and await-only `await`, and buffered `run` on `Standalone` and `Client`, with sticky
repeated calls and no replay), `HB2` (connection/stream scoping: a concurrent sibling on the
same connection observes the same typed refusal, no client per-stream `RST_STREAM` is sent, the
connection ends, and a later request succeeds on a replacement connection), `HB3` (an 8 MiB
retaining response within the budget succeeds with the exact head, 512 DATA pieces, trailers,
full body and connection reuse) and `HB4` (a 16 MiB `retainBody := false` non-retaining
response succeeds with all 1024 DATA pieces, credit updates, empty cached `await` body and no
client `RST_STREAM`). Its reset helper matches the typed `Error.streamProtocol (.reset code)`
constructor rather than rendered prose. Each row prints `PASS <id>` or `FAIL <id>: detail` and
the executable exits nonzero on any failure:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build transport-leanin-client-h2-retaining-budget-contract &&
  lake exe transport-leanin-client-h2-retaining-budget-contract'
```

The HTTP/2 retaining-body-bound contract is
`transport-leanin-client-h2-retaining-body-bound-contract`
(`check/ClientH2RetainingBodyBoundContract.lean`, root module
`ClientH2RetainingBodyBoundContract`, `srcDir := "check"`, `lake_exe` linking
`-luv -lssl -lcrypto`). It runs from the package directory against check-owned in-process
loopback h2c and H1 peers on `127.0.0.1` ephemeral ports with deterministic gates and no
wall-clock sleep, elapsed-time assertion, public network or private state. Its rows are
`RBB1`–`RBB8`: incremental crossing before completion with sticky refusal, dropped queued events
and a single stream-scoped `RST_STREAM` CANCEL before release/reuse; exact-bound success;
padding/empty DATA and application-octet-only crossing; coalescing with the bound plus a
non-retaining control; the retaining 1,024-frame budget control; non-retaining control;
reset/GOAWAY/cancel/deadline/loss scoping and sibling continuation; and H1 unaffected. Each row
prints `PASS <id>` or `FAIL <id>: detail` and the executable exits nonzero on any failure:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build transport-leanin-client-h2-retaining-body-bound-contract &&
  lake exe transport-leanin-client-h2-retaining-body-bound-contract'
```

The client HTTP/2 protocol-error contract is
`transport-leanin-client-h2-protocol-error-contract`
(`check/ClientH2ProtocolErrorContract.lean`, root module `ClientH2ProtocolErrorContract`,
`srcDir := "check"`, `lake_exe` linking `-luv -lssl -lcrypto`). It runs from the package
directory against the tracked plaintext loopback HTTP/2 peer `fixtures/h2/h2-peer.c` compiled into
a temporary directory outside the repository (modes `two-stream-reset` and `two-stream-goaway`,
bound to `127.0.0.1` on an ephemeral port, no public network or TLS), with the peer executable
from `TRANSPORT_LEANIN_PEER` or the program argument, harness-clock controls and retry pinned to
one attempt. Its three rows are `h2-protocol-error-values` (public `Error.streamProtocol`
preserves the whole typed `Http.H2.ProtocolError`, its one-line `toString` is
`HTTP/2 protocol refusal: {reprStr error}`, existing `Error` representations and `toString` arms
are unchanged, and `Error.unprocessedFor?` implements the truth table),
`h2-protocol-error-reset-loopback` (peer mode `two-stream-reset` resets stream 1 with code 7, the
caller receives typed `.streamProtocol (.reset 7)` with the rendered detail,
`StreamHandle.unprocessed?` is true for the returned error and false for `.reset 8`, and the
stream-3 sibling completes with status 201 and body `sibling`) and
`h2-protocol-error-goaway-loopback` (peer mode `two-stream-goaway` sends GOAWAY code 11 with
`lastStreamId 1`, stream 3 receives typed `.goAwayUnprocessed 1`, `StreamHandle.unprocessed?` is
true above `lastStreamId 1` for both `.goAwayUnprocessed 1` and `.streamProtocol (.goAway 11 1)`
and false on the at-or-below stream-1 handle, and cleanup is deterministic). Each row prints
`PASS <id>` or `FAIL <id>: detail` and the executable exits nonzero on any failure:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  artifacts=$(mktemp -d /tmp/transport-leanin-h2-protocol-error.XXXXXX) &&
  trap "rm -rf \"$artifacts\"" EXIT &&
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto &&
  lake build transport-leanin-client-h2-protocol-error-contract &&
  TRANSPORT_LEANIN_PEER="$artifacts/h2-peer" lake exe transport-leanin-client-h2-protocol-error-contract'
```

The client HTTP/2 duplex receive-cancellation contract is
`transport-leanin-client-h2-duplex-receive-contract`
(`check/ClientH2DuplexReceiveContract.lean`). It runs from the package directory as its own
executable against a check-owned in-process loopback h2c peer on `127.0.0.1` ephemeral ports with
deterministic gates and a harness clock; no external process, fixture file, public network,
wall-clock sleep, elapsed-time assertion or private adapter state is used. It prints one
`PASS <id>` or `FAIL <id>: detail` line per row and exits nonzero on any failure:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build transport-leanin-client-h2-duplex-receive-contract &&
  lake exe transport-leanin-client-h2-duplex-receive-contract'
```

Its two rows are `client-h2-duplex-receive-cancellation-retains-frames` (eight concurrent
`.duplex` POST streams on one public `Standalone` connection, each stream's gated request
`BodySource` offering one non-empty piece per round while the peer answers each client DATA frame
with one contiguous response burst — `HEADERS 200` once, then response DATA chunks with
`END_STREAM` on the final burst — under an explicit ordering where stream 0's round-0 response
burst is written while a harness-clock-scheduled owner-lane gate body pulls its first piece
through the public handle and the other streams start only after that burst; each stream's `next?`
returns exactly the scripted response DATA pieces in wire order as `some (.piece (.data bytes))`,
`await` returns status 200, version major 2, exact headers and exact concatenated body octets, and
the peer observes each request HEADERS path, concatenated request DATA equal to the scripted body
pieces, END_STREAM and no client `RST_STREAM`) and
`client-h2-duplex-receive-intact-burst-control` (a bodyless GET on a fresh public `Standalone`
connection to the same peer whose response is the same scripted shape sent as one intact burst
with no concurrent request-body offers; `next?` returns every scripted DATA piece in order,
`await` returns the exact 200/major-2 response, and the peer validates its request HEADERS and
observes no client `RST_STREAM`).

The client telemetry contract is `transport-leanin-client-telemetry-contract`
(`check/ClientTelemetryContract.lean`). It runs from the package directory as its own executable
against check-owned in-process loopback HTTP/1.1 and h2c peers on `127.0.0.1` ephemeral ports
with deterministic gates, a harness clock for deadline rows and a recording
`Http.Telemetry.Observer`; no external process, fixture file, public network, wall-clock sleep,
elapsed-time assertion or private adapter state is used. It prints one `PASS <id>` or
`FAIL <id>: detail` line per row and exits nonzero on any failure:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build transport-leanin-client-telemetry-contract &&
  lake exe transport-leanin-client-telemetry-contract'
```

Its eighteen rows cover the seam end to end: `CT1` inert default, explicit `{}` and
`Observer.inert` configurations yield field-equal responses and byte-equal peer requests with no
injected headers, and pre-start refusals (`maxAttempts := 0`, wrong destination, unresolved
destination on `Client.run`) emit no callbacks while a valid control is non-empty; `CT2` one
client span per buffered request over HTTP/1.1 and HTTP/2 with exact start method/URL/protocol,
hop and attempt header injection observed at the peer, payload increments and attempt bytes,
lifecycle totals, zero-length response omission, `runOn` single-span delegation, and pooled
concurrent requests on one connection with independent records; `CT3` retries, a redirect chain,
hop limit and an unrepresentable `Location` with `onRetry` delay/outcome, per-hop `prepareHop`
and per-attempt `prepareAttempt` at the peer, `onRedirect` kinds, attempt numbering restarting
per hop, and exact retry/redirect counts and byte totals; `CT4` whole-body and source-backed
request bytes, response bytes, a blocked redirect with a started source, and a transport failure
before any response preserving bodies, increments and typed outcomes; `CT5` stream
`openStream`/`next?`/`await` over HTTP/1.1 and h2c emitting one start and one complete, peer-bound
preparation headers, request and incremental-plus-remainder response payload increments counted
once, and no duplicate callbacks from repeated `await`/`streamId?`/`complete`; `CT6` stream
`cancel`/`deadline` ending a live handle once with `.failure .cancelled`/`.failure .deadline` and
observed bytes, no callbacks from a later `await` or repeated signal, normal completion, and
blocked retries after delivery starts; `CT7` stream retries, redirect chains, blocked
source/delivery redirects and an unrepresentable `Location` with per-hop/per-attempt preparation,
`onRetry`, `onRedirect`, counts and byte totals; and `CT8` pooled `Client.openStream`/
`OriginPool` sharing and `openStreamOn`/handle `*On` delegation each producing one span per
request, zero callbacks for pre-start refusals with a non-empty control, and the observer excluded
from pool identity. `CT2`-`CT8` also assert one consistent nonzero `requestId` token on every
record of each logical request with default `parent := none` and `destinationRole := none`. The
ten `CP-S1` rows are `CP-S1-ambient-typed` (typed `Task.Local` marker installed directly and
through `Async.withLocal` converts to the expected `TraceContext` parent and reaches every record,
with typed `traceContext` preferred over a conflicting legacy `trace`), `CP-S1-ambient-legacy-trace`
(legacy `trace` traceparent parsed when typed is absent; empty legacy trace yields `parent := none`), `CP-S1-root-fallback` (no typed or legacy marker yields `parent := none`,
`destinationRole := none` and one consistent nonzero token across buffered and streaming
entries), `CP-S1-ambient-placement` (ambient parent captured on worker 0 reaches direct and
worker-1 placed `runOn`/`openStreamOn` calls, while placement refusal emits zero callbacks),
`CP-S1-explicit-parent` (additive `CallOptions.parent` overrides a different ambient local on all
four `Standalone`/`Client` entries including worker-1 placement, and applies without an ambient
local), `CP-S1-token-carry` (retries, redirects, buffered/streaming entries and separate logical
requests keep one consistent nonzero token with distinct tokens across requests),
`CP-S1-concurrent-streams` (two concurrent same-method/same-URL streams on one client carry
distinct tokens and parents, and cross-worker `awaitOn`/`cancelOn`/`deadlineOn` emit exactly one
lifecycle per handle attributed to its own token and parent), `CP-S1-role-carry`
(`CallOptions.destinationRole` is carried on every record for buffered and streaming
`Standalone`/`Client` entries across retry/redirect with control semantics unchanged; omitted
reports `none`), `CP-S1-nonretain-token` (`retainBody := false` normal end, cancel and deadline
streams, including cross-worker handle operations, keep one nonzero token and non-retaining
byte/end/cancel semantics with a single lifecycle), and `CP-S1-nonretain-role` (`retainBody := false`
with explicit/ambient parent and `CallOptions.destinationRole` carries token, parent and role
across end, cancel and deadline paths, including cross-worker handle operations, with control
bytes and semantics unchanged).

`check/contracts/ConnectPlacementContract.lean` pins a driven-lane `Outbound.connect`: a lane-1
task on a three-carrier executor, with lane 0's carrier thread held from the B-open wait through
`Session.close` and lane 2 held across both stream outcomes, gets `.ok session` homed on lane 1,
streams A and B complete with their own responses (200/`first-body` and 201/`second`, version
major 2), and `Session.close` returns `none`; its peer is the tracked
`fixtures/h2/h2-peer.c` compiled with `-pthread` and the TLS libraries.
`check/contracts/ConnectWakeKeyContract.lean` drives the same public route with the tracked
`fixtures/h2/h2-peer.c` and the same lane-0 and lane-2 holds, pinning that the command wake and
completion pushes reach owner lane 1. `check/contracts/OwnerAffinityContract.lean` pins the
owner-affinity `pooledPool` route against `peer/peer.c` in mode `reuse-distinct-response`: two
path-distinct requests `/caller-a` and `/caller-b` return `first` and `other` on one reused
carrier under a live competing carrier 1 and worker-0 pump controls, with the carrier-1 gate task
held and the sweep reporting no close failure. `check/contracts/OutboundPinnedRecvContract.lean`
pins the outbound dispatcher's pinned receive controls through the public `Outbound.connect`,
`Session.openStream`, `StreamHandle.await` and `Session.close` entries and the public `Controls`
record against the tracked loopback h2c peer `check/contracts/OutboundPinnedRecvPeer.c` compiled
with `-pthread` and no TLS library: its five rows cover the default fresh-stop handshake and
bodyless GET with `Session.close` returning `none`, a pre-fired stop failing connect with
`.error (.receiveFailed "the HTTP/2 server SETTINGS read was stopped")`, a spent zero read deadline
failing connect with `.error (.receiveFailed "the HTTP/2 server SETTINGS read reached its deadline")`,
a stop fired after a clean handshake failing the awaited handle with
`.error (.connectionLost "the HTTP/2 connection read was stopped")` and `Session.close` reporting
`some (.receiveFailed "the HTTP/2 connection read was stopped")`, and a harness-clock advance to
the absolute deadline before a bodyless GET failing the handle with
`.error (.connectionLost "the HTTP/2 connection read reached its deadline")` and `Session.close`
reporting `some (.receiveFailed "the HTTP/2 connection read reached its deadline")`. Each row runs
on the carrier loop's owner thread with an executor that starts no background carriers, so the
lane is driven only by `StreamHandle.await` and `Session.close` without sleeping; the compiled peer
is passed as the first argument or through `TRANSPORT_LEANIN_PEER`.
`check/contracts/OutboundMailboxContract.lean` pins the outbound dispatcher's bounded command
mailbox behavior through the public `Outbound.connect`, `Session.openStream`, `Session.close`,
`Session.openSubscription`, `StreamHandle.await`/`cancel`/`deadline` and
`SubscriptionHandle.await`/`complete` entries and
caller-owned body sources against the tracked loopback h2c peer
`check/contracts/OutboundMailboxPeer.c` compiled with `-pthread` and no TLS library: its four rows
cover capacity-64 full refusal/FIFO (64 bodyless opens fill the mailbox before lane drive, the
65th open and a cancel while full return the exact full-mailbox failure, awaiting handles 0..63
yields each handle's decimal ordinal body in FIFO order, a later open yields `64`, cancelling
`/sig` yields canceled while `/keep` completes, and the peer prints REQ 0..66 and one RST 65 8),
cross-thread wake cycles (a dedicated non-owner OS thread opens a bodyless stream while the owner
drives no lane until `StreamHandle.await`, yielding 200/version 2 and the cycle's ordinal body in
order), blocking body offer and close (a gated three-piece streamed body parks the body offer, no
further pull occurs and a full-mailbox refusal is observed while the offer waits, draining 64
queued opens echoes the joined body with one `openReader` and four `next` observations, and a
second phase closes the session while the body offer waits with an idempotent second close, the
exact closed-before-complete streamed-handle failure, and no wire for the queued opens), and
closed refusal/idempotence (two bodyless streams and a bodyless subscription open before lane
drive, both `Session.close` calls return `none`, post-close open/cancel/deadline return the exact
closed-session failures, `SubscriptionHandle.complete` returns `.ok ()`, awaiting the handles
fails with the exact closed-before-complete failure, and the peer prints no REQ or RST). Each row
runs on the carrier loop's owner thread with an executor that starts no background carriers, so
the lane is driven only by `StreamHandle.await` and `Session.close`; the compiled peer is passed
as the first argument or through `TRANSPORT_LEANIN_PEER`, and the standalone interpreter run is
wrapped in a 60-second timeout. The contract is implementation-agnostic and remains green on the
current `Mpsc` owner-wake outbound mailbox.

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build TransportLeanin &&
  artifacts=$(mktemp -d /tmp/transport-leanin-connect-placement.XXXXXX) &&
  trap "rm -rf \"$artifacts\"" EXIT &&
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto &&
  timeout --kill-after=1s 20s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/contracts/ConnectPlacementContract.lean "$artifacts/h2-peer"'

nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build TransportLeanin &&
  artifacts=$(mktemp -d /tmp/transport-leanin-connect-wake-key.XXXXXX) &&
  trap "rm -rf \"$artifacts\"" EXIT &&
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto &&
  timeout --kill-after=1s 20s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/contracts/ConnectWakeKeyContract.lean "$artifacts/h2-peer"'

nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build TransportLeanin &&
  artifacts=$(mktemp -d /tmp/transport-leanin-owner-affinity-pool.XXXXXX) &&
  trap "rm -rf \"$artifacts\"" EXIT &&
  cc -O2 -std=c11 -Wall -Wextra -o "$artifacts/peer" peer/peer.c -lssl -lcrypto &&
  timeout --kill-after=1s 30s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/contracts/OwnerAffinityContract.lean "$artifacts/peer"'

nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build TransportLeanin &&
  artifacts=$(mktemp -d /tmp/transport-leanin-pinned-recv.XXXXXX) &&
  trap "rm -rf \"$artifacts\"" EXIT &&
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/contracts/OutboundPinnedRecvPeer.c &&
  timeout --kill-after=1s 60s lake env lean \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
    --run check/contracts/OutboundPinnedRecvContract.lean "$artifacts/peer"'

nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build TransportLeanin &&
  artifacts=$(mktemp -d /tmp/transport-leanin-mailbox.XXXXXX) &&
  trap "rm -rf \"$artifacts\"" EXIT &&
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/contracts/OutboundMailboxPeer.c &&
  timeout --kill-after=1s 60s lake env lean \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
    --run check/contracts/OutboundMailboxContract.lean "$artifacts/peer"'
```

`check/H2OutboundLaneHandoffContract.lean` pins the outbound dispatcher's owner-lane wake and
close delivery through the public `Outbound.connect`, `Session.openStream`, `Session.close` and
`StreamHandle.await` entries against the tracked loopback h2c peer
`check/contracts/OutboundMailboxPeer.c` compiled with `-pthread` and no TLS library: its two rows
cover `outbound-lane-wake-while-read-parked` (a peer withholding ordinal 0 leaves stream 0 live
with its response withheld while a dedicated non-owner OS thread observes `REQ 0`, opens stream
1, awaits its own 200/version-major-2/body `"1"` response, and closes the session while the
owner's stream-0 await returns the exact closed-before-complete failure) and
`outbound-lane-close-wakes-parked-owner` (a helper stream 1 completes while stream 0 is withheld
and the owner's `Session.close` returns `none`, waking the parked lane and failing stream 0 with
the exact closed-before-complete detail); both rows expect peer lines `["REQ 0", "REQ 1"]` with
no `RST` and peer exit 0. Each row runs on the carrier loop's owner thread with an executor that
starts no background carriers and no sleeping, passes the compiled peer as its first argument or
through `TRANSPORT_LEANIN_PEER`, and runs under a 60-second outer timeout:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build TransportLeanin &&
  artifacts=$(mktemp -d /tmp/transport-leanin-lane-handoff.XXXXXX) &&
  trap "rm -rf \"$artifacts\"" EXIT &&
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/contracts/OutboundMailboxPeer.c &&
  timeout --kill-after=1s 60s lake env lean \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
    --run check/H2OutboundLaneHandoffContract.lean "$artifacts/peer"'
```

`check/SettleAsDataGuardContract.lean` pins the compiled item guard on the connect race's spawned
children through `TransportLeanin.InternalTesting.raceResolution`, with no socket, DNS, real clock,
sleep, peer, or external file: a raw `IO.Error` thrown from the resolution child's first step or
from an item queued through its shared route settles that child's handle and the race outcome with
the injected error, the cancelled deadline child settles with its token set, the winner's token is
not set, and no exception escapes the run. It loads the self-contained LeanIn `libleanin_LeanIn.so` `--load-dynlib` flag
and runs in-process without a peer:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  lake build TransportLeanin &&
  lake env lean \
    --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
    --run check/SettleAsDataGuardContract.lean'
```

## Scope

The HTTP/1.1 exchange runs one request per connection. The pinned HTTP/2 session route, the
outbound dispatcher and redirect-following routes, and the pooled/multiplexed
`TransportLeanin.Client` routes with verified TLS HTTP/2 under explicit `.http2` (ALPN `h2`) and
adaptive HTTPS `.negotiate` above are the HTTP/2 story; the one-shot
`openStream`/`openExchange` route stays HTTP/1.1 TLS only (HTTPS `.negotiate` there falls back
to HTTP/1.1 TLS), and the outbound dispatcher routes are
cleartext h2c only. Redirect following does not integrate retry (retry stays the `Http.Session`
policy's feature, applied to whole-response exchanges and unified stream routes), and HPACK
details, gRPC, proxy CONNECT, cookie jars, TLS for the outbound h2 routes, compression
negotiation and `postHandshakeAuth` mapping are out of scope. The remaining HTTP/2 non-retaining
limits are the per-stream receive-window bound (65,535 octets by default, or the configured
`h2ReceiveWindow.initialStreamWindowSize`), no 1024-frame DATA cap in non-retaining mode
(header blocks keep the budget), the empty-body non-retaining `await`, and the 16 MiB retaining
frame-budget omission in the recorded benchmark; the benchmark is h2c-only and TLS correctness
is covered by its contract. HTTP/2 client DATA coalescing is opt-in and adds no wire frame, task
or persistent buffer; its non-retaining merge batch is bounded by the stream receive window
(65,535 octets by default, at most 49,152 octets with 16 KiB frames, or the configured
`h2ReceiveWindow.initialStreamWindowSize`), a larger target is an upper bound only, and no 64 KiB
inbound DATA frame is possible under the advertised 16,384-octet frame limit. The HTTP/2
receive-window settings are opt-in and default to the 65,535-octet windows with immediate credit
return; raising them trades memory for flow-control headroom and is not a claimed default.
`Accept-Encoding` is not sent and no decoding is performed. The Unix-domain client carrier is
fixed-authority and filesystem-path only: it speaks `http` over a Unix socket, exposes only
whole-response `send`/`sendBounded?`, and adds no pooling, streaming, source, TLS, HTTP/2,
WebSocket or `Client`/`Standalone` facade support.

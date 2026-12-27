# transport-std

The HTTP/1.1 adapter over `Std.Async`: one exchange runs over one
`Std.Async.TCP.Socket.Client`. On the HTTP/1.1 route the pure `Http.Engine` decides every wire
outcome; a negotiated `h2` carrier on the one-shot route is driven by `Http.H2.exchange` instead.

## Scope

The adapter carries `http`, verified `https`, and, only on the one-shot `TransportStd.exchange`
route, an `https` session that negotiated `h2`. `TransportStd.exchange` resolves the request's
authority and connects a client socket on every route; for `https` it first establishes the shared
`Tls.Session`, verifies the peer's certificate, and checks the negotiated ALPN protocol before
writing any request bytes. On the HTTP/1.1 route it then writes the request head and body and
returns a live `TransportStd.Exchange`, and `TransportStd.nextEvent` delivers the response head,
body chunks, trailers, and completion in the order the engine emits them.

On the direct routes a negotiated `h2` is reachable only when `Config.tlsAlpn` offers it; the
default offer `#[]` is unchanged and does not include it. `TransportStd.Negotiation` derives
`tlsAlpn` from `Config.protocol` through `configure` (the default `.negotiate` offers
`["h2", "http/1.1"]` on `https` so the one-shot `exchange` selects h2 or falls back to HTTP/1.1;
explicit `.http2` on `https` uses `H2Carrier.connect` with the `h2`-only offer; explicit `.http1`
offers only `http/1.1`; cleartext carries HTTP/1.1), and returns a typed refusal before any socket
or carrier work for `.http2` on cleartext, `.http3`, and non-`http`/`https` schemes. The existing
routes read only their existing fields, `tlsServerName`, and `tlsAlpn`. The one-shot route hands such a carrier to
the existing one-stream
`Http.H2.exchange` instead of the HTTP/1.1 engine. It carries one stream, with no multiplexing and
no general flow control. `exchange` returns the handle before any h2 frame is written, so the
caller's first `nextEvent` drives the connection preface, the request write, and the response read,
returning the head. `openExchange`, `connect`, and every route over a reused carrier accept only
`http/1.1` or no ALPN selection, and refuse `h2` as `Error.alpnMismatch`.

Client protocol policy applies across the adapter's routes, with the adaptive offer scoped by
route capabilities. The automatic `.negotiate` preference excludes HTTP/3 everywhere and opens
no Alt-Svc discovery or UDP/QUIC probe or connection while HTTP/3 is disabled; explicit `.http3`
returns the typed `.reserved .http3` refusal before any socket or carrier work; there is no
silent fallback from HTTP/3 to HTTP/2 after choosing HTTP/3 and no silent upgrade from HTTP/2 to
HTTP/3. On the one-shot `TransportStd.Negotiation.open` / `TransportStd.exchange` route over
`https` where HTTP/2 over TLS is carried, automatic `.negotiate` offers `["h2", "http/1.1"]`
(HTTP/2 with HTTP/1.1 fallback in one ALPN handshake) and never offers `h3`; a route or
capability set carrying only HTTP/1.1 offers `["http/1.1"]`, and cleartext keeps the existing
HTTP/1.1 choice. `TransportStd.Client` has HTTP/1.1-only capabilities (`{ http1 := true }`), so
`.negotiate` over `https` plans HTTP/1.1 with ALPN `["http/1.1"]` (cleartext plans HTTP/1.1 with
no ALPN), and explicit `.http2`/`.http3` are refused typed before any socket. `openExchange`,
`connect`, and every route over a reused carrier accept only `http/1.1` or no ALPN selection and
refuse `h2` as `Error.alpnMismatch`. `TransportStd` has no HTTP/3 route and no hidden
UDP/QUIC/Alt-Svc path. The standalone explicit opt-in HTTP/3 client is the separate
`TransportQuic` adapter (`packages/transport-quic`) over UDP/QUIC with ALPN `h3`, not wired into
`Http.Client` or `Http.Protocol` until unified integration. The pure policy helpers are
`Http.Protocol.Preference.isAutomatic`, `Http.Protocol.Preference.requestsHttp3`,
`Http.Protocol.automaticAlpn`, and `Http.Client.DestinationConfig.requestsHttp3`; the same
preference is carried by `DestinationConfig.protocol`, `TransportStd.Config.protocol`, and the
LeanIn client's `ConnectionConfig.protocol`/`PoolKey.protocol`, with no new stored field or
capability knob.

On the HTTP/1.1 route the response body is streamed rather than assembled. Each `Event.body`
contains one nonempty chunk as the transport delivered it; a caller that needs a whole body
accumulates it itself. On the negotiated `h2` route, the pull after the head returns the one
`Event.body` the one-stream exchange accumulated when the body is nonempty; later pulls return the
trailers and then completion.

`TransportStd.Client` is the additive standalone client route, imported directly rather than
through the root facade. Its capabilities are HTTP/1.1 only: `.negotiate` over `https` plans
HTTP/1.1 with the `["http/1.1"]` ALPN offer, cleartext `.negotiate` plans HTTP/1.1 without ALPN,
and explicit `.http2` or `.http3` is refused typed before any socket. The existing one-shot
`TransportStd.Negotiation.open` h2 route is unchanged.

`TransportStd.Config.tlsServerName : Option String := none` is the optional server-name override
for SNI and peer-certificate verification over `https`; `Config.tlsVerificationHost config urlHost`
returns the override when present and the URL host otherwise. With `some name`, TLS verification
uses that valid DNS name while the connection address, resolver input, canonical origin,
redirect/credential policy, and HTTP/WebSocket `Host` header still come from the URL authority;
`none` verifies the URL host as before. The override is never DNS-resolved, so `resolver` resolves
only the URL authority. The resolver/hosts workaround that mapped a certificate DNS name to
loopback is superseded. An invalid `https` override is refused in `openCarrier` before any resolver
lookup or socket as `Error.tls .setup` (through `TransportStd.Client.run` as
`Failure.transport (.transport (.tls .setup))` and through `WebSocketStd.connect` as phase
`.setup` with cause `.transport (.tls .setup)`); a wrong override, or no override against a
certificate that does not name the URL host, fails at the handshake as
`Error.tls .hostnameMismatch`, an untrusted or unreadable CA as `.untrustedCa` or `.caFile`,
and mTLS identity is unaffected. `Config.tlsServerName` is validated as a non-empty ASCII DNS
hostname of dot-separated labels of 1 to 63 letters, digits, or hyphens, each starting and ending
with a letter or digit, at most 253 bytes total, with no leading or trailing dot or empty label;
IPv4 dotted-decimal matches, while an IPv6 literal, whitespace or control/NUL characters,
non-ASCII text, `_`, `:`, `/`, an edge hyphen, an empty string, and overlong labels or names are
invalid. The shared `sc_tls` pin is unchanged at `v0.9.0`.

## Requirements

The package depends on the root `http` package and pins the shared TLS session to its release tag:

```lean
require http from "../.."
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"v0.9.0"
```

The `sc_tls` dependency provides the shared session and its OpenSSL bridge. TLS verification is
always enabled; a caller can add a CA file to the platform trust store through `Config.tlsCaFile`.
`Config.tlsClientCertFile` and `Config.tlsClientKeyFile` are an optional PEM client certificate and
matching private key, passed together to that session. Supplying neither keeps the server-only
behaviour; supplying only one is refused as `Error.tls .setup` before the handshake, a certificate
or key that cannot be loaded is `.clientCertificate` or `.clientKey`, and a key that does not match
its certificate is `.clientKeyCheck`. A peer that requests the identity decides whether to trust
it, and the server certificate remains verified under the same rules. A TLS 1.3 peer that requires
a client certificate and receives none yields `Error.tls .clientIdentityRequired` at the exchange
call or its first response pull when its fatal alert is readable, while a TLS 1.2 requirement
carries no dedicated reason and is reported as `.handshake`.
If a reset discards the alert before it is readable, the exchange retains the existing
`Error.sendFailed` outcome.

`Config.tlsPostHandshakeAuth` is opt-in TLS 1.3 post-handshake authentication, `false` by default.
Left false, the session leaves the `post_handshake_auth` extension out of the ClientHello. Set
true, a TLS 1.3 peer may request the client identity after the handshake: the configured
certificate/key pair answers the request, and a request arriving with no configured identity is
reported as `Error.tls .clientIdentityRequired`. This adapter covers the request a peer makes after
it has received the application request data. A peer that requests the identity before the request
bytes are written is not promised: the write path feeds ciphertext without servicing the session's
read, so that request may surface the existing `Error.sendFailed` outcome. Acceptance is a TLS
result, not an HTTP one: a peer's post-handshake report arrives as non-HTTP plaintext, which the
one-shot exchange refuses as `Error.protocolFailed` on its first pull, and no HTTP response, parsed
body, or verified client subject is implied. The setting has no effect on TLS 1.2 and does not
change the reset fallback above.

## API

| Entry point | Purpose |
| --- | --- |
| `exchange : Config → Request → IO (Except Error Exchange)` | Resolve, connect, and perform the verified TLS handshake for `https`. On the HTTP/1.1 route, write the request before returning the live exchange. On a negotiated `h2` carrier, return the handle before any h2 frame is written: the first `nextEvent` drives the preface, the request write, and the response read and returns the head, and later pulls return the remaining events one per pull. |
| `openExchange : Config → Request → IO (Except Error Exchange)` | Resolve, connect, perform the verified TLS handshake for `https`, and write the request head, returning the live exchange before a source-backed request body is first pulled. The first `nextEvent` reads the response head; the next pull writes the body and reports a write failure. For peers that answer before the request body completes. |
| `Exchange.nextEventWhileSending : Exchange → IO (Except Error (Option Event))` | On an `openExchange` handle, drive the deferred source write while reading response events. |
| `Exchange.close : Exchange → IO (Except ConnectionError (Option Error))` | End the handle early: discard an unwritten deferred request body without pulling it, release the carrier through the adapter's best-effort teardown, and report its close note. Idempotent; a later `nextEvent` returns `none`. |
| `nextEvent : Exchange → IO (Except Error (Option Event))` | Pull the next response increment; `none` after completion or terminal failure. |
| `Event` | `.head ResponseHead`, `.body ByteArray`, `.trailers (Array Header)`, or `.complete`. |
| `Config` | `limits`, `recvChunkSize`, `deadline`, `connectTimeout`, `cancel`, `tlsCaFile`, `tlsServerName : Option String := none`, `tlsClientCertFile`, `tlsClientKeyFile`, `tlsPostHandshakeAuth`, `tlsAlpn` (default `#[]`), and `protocol : Http.Protocol.Preference := .negotiate` (consulted by `TransportStd.Negotiation`; the existing routes ignore it). The default `.negotiate` excludes HTTP/3 and opens no Alt-Svc or UDP/QUIC path; explicit `.http3` is refused typed before any socket or carrier work. |
| `Config.tlsVerificationHost : Config → String → String` | Returns the TLS verification and SNI host: the configured `tlsServerName` when present, otherwise the URL host. The connection address, resolver input, origin, redirect/credential policy, and `Host` header stay the URL authority. |
| `TransportStd.Negotiation.capabilities` | What the adapter carries: HTTP/1.1 over `http` and `https`, and HTTP/2 over TLS (`http1 := true`, `h2OverTls := true`); no cleartext h2c route. |
| `TransportStd.Negotiation.plan` / `configure` | `plan : Config → Request → Except Http.Protocol.Refusal Http.Protocol.Plan` decides from `Config.protocol`, the URL scheme, and `capabilities`; `configure : Config → Http.Protocol.Plan → Config` applies the plan's ALPN offer to `tlsAlpn` and leaves every other field unchanged. |
| `TransportStd.Negotiation.open : Config → Request → IO (Except TransportStd.Negotiation.Error TransportStd.Negotiation.Opened)` | Plans and opens one exchange. A typed refusal is `.error (.refused refusal)` before any socket or carrier work; explicit `.http2` over `https` drives `H2Carrier.connect` and returns `.ok (.h2Carrier carrier)` with a setup/ALPN `ConnectError` mapped to `.error (.h2Carrier error)`; every other supported plan drives `exchange` and returns `.ok (.exchange exchange)` with a `TransportStd.Error` mapped to `.error (.exchange error)`. |
| `TransportStd.Negotiation.Error` / `Opened` | `Error` is `.refused Http.Protocol.Refusal`, `.exchange TransportStd.Error`, or `.h2Carrier TransportStd.H2Carrier.ConnectError`; `Opened` is `.exchange TransportStd.Exchange` or `.h2Carrier TransportStd.H2Carrier`, both existing handles unchanged. |
| `TransportStd.Client` | Import the module directly as `TransportStd.Client`; the package root `TransportStd` facade does not re-export it. It defines `Error`, `Config`, `capabilities`, `plan`, the opaque `Client` type, and `Client.new`, `Client.newPerWorker`, `Client.run`, and `Client.close`. |
| `TransportStd.Client.Error` | `protocolRefused Http.Protocol.Refusal`, `unresolvedDestination Http.Url`, `foreignOrigin (expected actual : Http.Client.Origin)`, `closed`, `perWorkerUnsupported`, `cannotEnforceBodyBound`, or `transport TransportStd.Error`; `deriving Repr, BEq`, with `Error.toString` and a `ToString` instance that delegates `.transport` to `TransportStd.Error.toString`. `cannotEnforceBodyBound` is the typed projection of the carrier seam's bounded-capability refusal. |
| `TransportStd.Client.Config` | `destination : Http.Client.DestinationConfig` (canonical origin, protocol preference, connection TLS/mTLS/verification in `destination.tls`, including `TlsConfig.serverName` as the SNI/verification override, retry policy, redirect limits, and whole-response `maxBodyBytes`), the adapter engine settings `limits`, `recvChunkSize`, `deadline`, `connectTimeout`, `cancel`, and the session hooks `profile : Option Http.Client.Profile`, `signer : Option Http.Client.RequestSigner`, `now : IO Nat := pure 0`. TLS settings come only from `destination.tls`. |
| `TransportStd.Client.capabilities` / `plan` | `capabilities` is `{ http1 := true }` (HTTP/1.1 only, no h2 or h2c). `plan : Config → Except Http.Protocol.Refusal Http.Protocol.Plan` is pure (`DestinationConfig.protocolPlan capabilities`): `.negotiate` over `https` plans HTTP/1.1 with ALPN `["http/1.1"]`, cleartext `.negotiate` plans HTTP/1.1 with no ALPN, and explicit `.http2`/`.http3` return the typed refusal without I/O. The one-shot `TransportStd.Negotiation.open` h2 route is unchanged. |
| `TransportStd.Client.Client` | Opaque public type: no public constructor, field, eliminator, or recursor; every value comes from `Client.new` or `Client.newPerWorker`. |
| `TransportStd.Client.Client.new` / `Client.newPerWorker` | `new : Config → IO (Except Error Client)` decides `plan` first and returns `.error (.protocolRefused refusal)` before any socket; on success it derives the adapter `Config` from the engine settings, `destination.tls`, and the plan ALPN, builds the carrier, and allocates empty state with no connection opened and no clock read. `newPerWorker : Config → IO (Except Error Client)` always returns `.error .perWorkerUnsupported` without opening a socket. |
| `TransportStd.Client.Client.run : Client → Request → IO (Except (Http.Session.Failure Error) Response)` | Runs one request through `Http.Session.Session.runWithBodyLimit` with `destination.maxBodyBytes`, `destination.retry`, `destination.redirectLimits`, and the configured profile/signer/now over the client's single serialized connection; see Standalone client below. |
| `TransportStd.Client.Client.close : Client → IO (Option Error)` | Idempotently marks the client closed, closes any retained connection through the carrier, and returns a non-clean close as `some (.transport error)`; a clean close and every repeated close return `none`. Later runs return `.closed` before any connection or write. |
| `Http.Protocol` | The pure decision surface imported by this seam: `Preference`, `Selected`, `Security`, `H2Cleartext`, `Refusal`, `Capabilities`, `Plan`, `securityOfUrl`, `decide`, and the policy helpers `Preference.isAutomatic`, `Preference.requestsHttp3` and `automaticAlpn`; no IO, clock, socket, or runtime. `.http3` returns the typed `.reserved .http3` refusal, and automatic `.negotiate` never offers `h3`. |
| `Error` | Typed URL, resolve, connect, send, receive, TLS, ALPN, deadline, cancellation, engine protocol, and one-stream HTTP/2 exchange failures. |
| `Cancel.new` / `Cancel.signal` | Create a one-shot cancellation handle and signal it from another task or thread. |

`TransportStd.Pool.pooledCarrier` and `pooledPool` keep their existing pooled behavior. On an
exchange failure the active `Exchange` is now closed through `Exchange.close` before the typed
failure is returned, releasing the carrier claim: a clean close preserves the original typed
failure, including `WireError.bodyTooLarge limit`, and a non-clean close returns the typed cleanup
error rather than leaving the carrier claimed.

`TransportStd.Connection` and `TransportStd.Takeover` are capabilities over private carrier state:
`TransportStd.connect` issues the connection and `Exchange.takeover?` issues the takeover, and
every library-issued handle dispatches its operations through the library's private handler. A
caller-authored value of one of these types is not a library-issued object. A caller-authored
value owns no raw socket/connection/takeover of its own, so it cannot bypass admission or close;
if it delegates, it acts only through the library-issued handle's gated operations, not around
them, and its own results are its own. The write-admission and close guarantees therefore cover
every operation that reaches a carrier through a library-issued handle.

`Config.deadline` is an optional absolute `Std.Time.Millisecond.Offset` measured from the start of
`exchange`, `openExchange`, or, on a reused carrier, from the start of `Connection.start`. A parked
read waits only for the remaining time; the deadline is not restarted for each read.
`Config.connectTimeout` is an optional absolute budget, measured from the start of `exchange`
or `connect`, for establishing the carrier: name resolution and every resolved-address TCP connect
attempt share this one budget rather than restarting it per attempt. It stops applying once a TCP
connection exists, so the TLS handshake, request writes, and response reads are governed by
`deadline` alone. A setup operation that has not finished by the effective bound — the earlier of
`connectTimeout` and the exchange deadline — returns the typed `Error.deadlineExpired`. With
`connectTimeout` unset, the exchange deadline is that bound. `Config.cancel` is an optional `Cancel`
handle, initially unsignalled. Calling `Cancel.signal token` is idempotent.

For HTTPS, `tlsCaFile` adds a CA file to the platform trust roots; when it is `none`, only the
platform roots are used, and when neither `SSL_CERT_FILE` nor `SSL_CERT_DIR` takes effect and the
compiled-in trust file yields no certificate, the first common distribution bundle that yields one
is consulted. Verification cannot be disabled. `tlsAlpn` offers the caller's protocols
in preference order; the default empty array offers no ALPN extension and no `h2`, so the existing
HTTP/1.1 behavior is unchanged. No selection is treated as HTTP/1.1. If the peer selects a protocol
other than `http/1.1`, or selects `h2` on a route other than the one-shot `exchange`, the exchange
returns the typed `Error.alpnMismatch` without writing the HTTP request. When the caller does offer
`h2` through `tlsAlpn` and the peer selects it, the one-shot `exchange` hands the carrier to the
one-stream HTTP/2 exchange. `TransportStd.Negotiation.configure` replaces `tlsAlpn` with the plan's
offer (`["h2", "http/1.1"]` for `.negotiate` over TLS, `["h2"]` for explicit `.http2` over TLS,
`["http/1.1"]` for explicit `.http1` over TLS, and `[]` for cleartext); the default field and
direct-route behavior remain unchanged. That offer never contains `h3`, and `TransportStd` keeps no
HTTP/3 route and no hidden Alt-Svc or UDP/QUIC path; explicit `.http3` is refused as the typed
`.reserved .http3` before any socket or carrier work, and no silent fallback from HTTP/3 to HTTP/2
or upgrade from HTTP/2 to HTTP/3 exists. `TransportQuic` is the separate explicit opt-in HTTP/3
client over UDP/QUIC with ALPN `h3` until unified integration. `Config.tlsServerName` is carried unchanged by
`TransportStd.Negotiation.configure` and validated in `openCarrier` before any resolver lookup or
socket; an invalid `https` override returns `Error.tls .setup`, while a wrong override, or no
override against a certificate that does not name the URL host, returns
`Error.tls .hostnameMismatch`. With a valid override the TLS session's verification and
SNI host is the override (`Config.tlsVerificationHost request.url.host`) while the resolver,
connection address, origin, and `Host` header still use `request.url`; the override is never
resolved.

With both identity paths set, the session presents the certificate when the peer requests one. The
one-shot HTTP/1.1 `exchange`, `H2Carrier.connect`, and a connection opened by `connect` and reused
through `Connection.start` are the routes on which the peer accepts the configured identity;
`openExchange` reaches the same TLS setup and carries the identity into its handshake. On a
one-shot `exchange` whose ALPN negotiates `h2`, identity acceptance during TLS setup is the only
client-identity result, and no completed H2 response with the configured identity is claimed. No
other route's client identity is claimed.

Post-handshake authentication is covered only at the after-request-data timing the setting
describes. The runtime check drives the pinned TLS peer through the one-shot `exchange` with the
configured identity: the peer writes its raw report only after verifying that identity, and the
first pull returns `Error.protocolFailed` for those non-HTTP bytes; the same request and peer with
no configured identity return `Error.tls .clientIdentityRequired` on the first pull. That report
is TLS plaintext, not an HTTP response: the check parses no body, binds no client subject, and
does not use the peer process's exit status as evidence. A paired `H2Carrier.connect` case reads
only the raw TLS extension status: the enabled session advertises `post_handshake_auth` and its
post-handshake request succeeds, while the default-false session omits the extension and the peer
refuses the request as the missing extension. That pairing is raw TLS status, not an HTTP or mTLS
application exchange.

The TLS pump drains session output after every operation and resumes a short plaintext write at the
accepted offset. A deferred request body source of any length, including a known-length source
larger than one 16 KiB TLS record and split pieces, is written across TLS records to completion,
resuming accepted offsets beside the response read. It passes transport EOF once through
`Tls.Session.inputEof`. During response
reading, peer `close_notify` is a clean TLS end; TCP EOF without that alert is
`Error.tls .truncated`. If EOF arrives while a request write waits for input, a clean
`close_notify` returns a typed send failure because the request cannot be completed; bare TCP EOF
remains `Error.tls .truncated`.

TLS failures retain their `Tls.Error` value in `Error.tls` (for example an untrusted CA, hostname
mismatch, or `truncated` stream). A one-shot `exchange` that handed a negotiated `h2` carrier to the
one-stream HTTP/2 exchange reports that exchange's refusals as the additive typed
`Error.h2 (Http.H2.ExchangeError)`, which preserves its transport, protocol, compression, and
request classes; a carrier failure keeps its own `Error` class. Deadline and cancellation failures
are `Error.deadlineExpired` and `Error.cancelled`; wire/decoder failures remain
`Error.protocolFailed`. Once `exchange` returns an `Exchange`, a response-path failure is returned
once and every later pull returns `.ok none`. On the HTTP/1.1 route an initial request-send failure
is returned by `exchange` before an `Exchange` exists; on the negotiated `h2` route the handle is
already returned before any frame is written, so a preface or request-send failure is returned by
the first `nextEvent`.

## Standalone client

`TransportStd.Client` is the additive standalone-shaped client over `TransportStd`: one `Client`
owns at most one lazy, serialized, reusable HTTP/1.1 connection to its canonical destination
origin. It has no per-worker `Client`, no owner-lane capability, no `OriginPool`, and no
`maxConnections` knob. It composes the pure `Http.Client` destination, profile, header-policy, and
signer values with the shared `Http.Session` redirect, retry, signing, and bounded-body rules; the
module imports no LeanIn or owner-lane type, the package root `TransportStd` facade is unchanged,
and callers import `TransportStd.Client` directly.

`Client.new` decides the destination plan first: `.negotiate` over `https` plans HTTP/1.1 with the
`["http/1.1"]` ALPN offer and cleartext `.negotiate` plans HTTP/1.1 with no ALPN offer. Explicit
`.http2` (TLS or cleartext) and `.http3` are refused as `Error.protocolRefused` before any socket is
allocated; the separate one-shot `TransportStd.Negotiation.open` route keeps its h2 behavior. On
success, TLS verification, the optional server-name override (`DestinationConfig.tls.serverName`
mapped to `TransportStd.Config.tlsServerName`), client identity, and post-handshake authentication
come from `DestinationConfig.tls`, the ALPN offer from the plan, and the engine settings from
`Client.Config`; no name resolution, connect, or clock read happens until a run. A `run` with an
invalid `https` override returns `Failure.transport (.transport (.tls .setup))` before any resolver
lookup or socket; with a valid override the URL authority still names the resolution/connect
address and `Host` header, while SNI and verification use the override, and a wrong override, or
no override against a certificate that does not name the URL host, returns the typed
`hostnameMismatch`.

`Client.run` binds each request to the configured `destination.origin` before any connection or
write: a URL with no canonical `http`/`https` origin returns `Failure.transport (.unresolvedDestination url)`, and a different origin returns `Failure.transport (.foreignOrigin expected actual)`. Same-origin redirect hops are followed within `destination.redirectLimits`.
Profile defaults are merged once into the base request, redirect resolution derives each hop from
it, and each attempt and hop is signed afresh with a fresh signer context through the profile's
`Signer` then the `RequestSigner`, with the injected `now`. A cross-origin redirect hop is refused
before any foreign connection or write, as `Failure.transport (.foreignOrigin ...)` from the origin
guard or `Failure.signer (.wrongDestination ...)` when a bound profile signer refuses it; no
cross-origin hop is followed and no cross-origin request bytes are written. The session applies the
destination retry policy: resolve, connect, send, and receive failures and `.protocolFailed (.wire .headIncomplete)` are retryable, every other typed failure is permanent, and replay additionally
requires an idempotent request and the signer policy's replay permission: a `RequestSigner` must
have `allowRetry` true, and a profile-only signer permits no replay. Every replay re-signs from
the unsigned hop base.

Every run uses the bounded route with `destination.maxBodyBytes` through `runWithBodyLimit`; there
is no fallback to the unbounded route. An over-limit body returns `Failure.transport (.transport (.protocolFailed (.wire (.bodyTooLarge limit))))`, naming the exact limit. The pooled carrier
supplies `exchangeBounded?` and the client sets `sendBounded?`, so runs take the bounded carrier
route; a missing carrier bounded capability would surface as `.transport .cannotEnforceBodyBound` before any send.

Exchanges are serialized behind the client state mutex: the connection is acquired lazily on the
first run, reused while the carrier reports it reusable, and closed and dropped on a non-reusable
response or failure. Failed exchanges close their active `Exchange` through `Exchange.close`,
releasing the carrier claim: a clean teardown preserves the original exchange outcome, including a
typed `bodyTooLarge` failure, while a non-clean teardown surfaces the typed close error instead of
silently discarding it (`Failure.transport (.transport closeError)` from `Client.run`). There is no
streaming or source-body route, no idle timer, and no background task. `Client.close` is
idempotent, closes any retained connection, returns a non-clean close as `some (.transport error)`,
and marks the client closed so later runs return `Failure.transport .closed` before any connection
or write. `Client.newPerWorker` returns `.error .perWorkerUnsupported` before opening a socket.

The focused client performance harness `bench/scripts/run-client-perf.sh` includes one
`TransportStd.Client` arm, `std-standalone`: standalone HTTP/1.1 only (`workers=1`,
`max_connections=1`, `m=1`, one serialized reusable connection with offered concurrency serialized
behind it) over the `bodyless`, `small`, `upload`, `handshake` (cold/reuse), and `backpressure`
workloads. `streaming`, `duplex`, and `subscription` are not applicable to this surface (no
streaming, duplex, subscription, or source-body route) and the harness emits no row for them. Its
focused shape contract is:

```bash
nix develop "path:$PWD" -c bash bench/contracts/client-perf-shape.sh
```

Construction, workloads, commands, limits, and the pending canonical reference-instance baseline
are in `docs/PERFORMANCE.md` under **Focused client performance harness**. The final v0.26.0
workstation development-loop verification at LeanIn `v0.26.1` is recorded under **Final v0.26.0
workstation development-loop verification (LeanIn v0.26.1)**; canonical reference-instance rows
remain pending.

The client scaling harness `bench/scripts/run-client-scaling.sh` records the `std-standalone`
timing rows through the investigation harness alongside LeanIn, Node cluster, and hyper parity
rows; construction, commands, and workstation rows are in `docs/PERFORMANCE.md` under **Client
scaling and cluster anchors (LeanIn v0.26.1)**. The final v0.26.0 workstation development-loop
rows are recorded under **Final v0.26.0 workstation development-loop verification (LeanIn
v0.26.1)**; canonical reference-instance rows remain pending.

## Streaming and event order

The engine emits the final response head first, then body chunks, the trailer section, and
`.complete`. It does not retain the response body; it retains only the unfinished head or trailer
line it is reading, within `Config.limits`. A caller that needs a whole body accumulates it itself.

`openExchange` is the additive early-head route. It renders and writes the request head in the
closing mode and returns before a source-backed request body is first pulled; a request without a
source writes its whole body before returning. The first `nextEvent` reads the response, so the
final head arrives while the source is still unpulled, and the next pull writes that source.
Opening the source, a source-reported failure, or a source callback failing is reported once as
`Error.sendFailed`; a carrier-write, deadline, or cancellation failure keeps its typed class
(`Error.sendFailed`, `Error.deadlineExpired`, or `Error.cancelled`). A terminal failure leaves an
already-delivered head unchanged. A stop or deadline already signalled before that deferred pull is
observed before the source is opened or pulled; a source callback already running is not
preempted, because `BodySource.openReader` and `BodyReader.next` take no cancellation parameter.
`Exchange.close` ends the handle early: it discards an unwritten deferred source, closes the
carrier through the adapter's best-effort teardown, and makes every later `nextEvent` return
`none`. This route expects a peer that answers before it has consumed the whole request body. A
peer that waits for the body blocks the head pull until the exchange deadline or cancellation
fires, so a request whose body must precede the response uses `exchange`.

`Exchange.nextEventWhileSending` is the concurrent early-response pull for an `openExchange`
handle. If a final response arrives before the body source is exhausted, no later source pull or
transport write is started, though a source callback already running may finish and its result is
discarded; a native write already issued cannot be preempted. Response events remain in engine
order, including body chunks, any trailers, and `.complete` for a normally completed response.
After `.complete`, one later pull from either
`nextEvent` or `nextEventWhileSending` reports the pending `Error.sendFailed` for the abandoned
source; subsequent pulls return `.ok none`.

One `Exchange` has one consumer: pull events sequentially. The engine state and socket are
single-owner values, so two concurrent `nextEvent` calls on one exchange would race them.

## Deadlines and cancellation limits

A parked read races `Std.Async.TCP.Socket.Client.recvSelector` against the remaining deadline and
the caller's cancellation selector. If either signal wins, it is fed to `Http.Engine.step` as
`.deadline` or `.cancel`; the engine stops the exchange and the adapter returns the corresponding
typed error. The same signals are checked at phase boundaries, including after name resolution,
between resolved-address connection attempts, after connect, before writes, and between reads.

If either `Config.connectTimeout` or the exchange deadline is set, the earlier of the set bounds
limits the caller's wait for carrier setup. Cancellation is observed only at phase boundaries and
does not independently bound an in-flight lookup or connect. `exchange` and `connect` race name
resolution and each TCP connect attempt against that limit, and report the typed
`Error.deadlineExpired` when it passes.
`Std.Async` has no selector for `DNS.getAddrInfo` or TCP connect and no close for a client socket,
so a lookup or connect already in flight continues after the caller has the failure and retains its
own resources until it completes. Its eventual result is not adopted, and a completion observed at
or after the bound is reported as `Error.deadlineExpired` rather than a connect or resolve failure.
The connect budget ends at the TCP connection and does not cover the TLS handshake, request writes,
or response reads.

Socket writes use an API with no selector for cancelling that operation, so a write already in
progress can outlast a deadline or cancellation signal; the signal is observed at the next phase
boundary after control returns. Parked socket reads are cancellable and are not subject to this
limitation.

`Std.Async` also exposes no full close operation for a client socket. Closing a carrier is best
effort: for HTTPS, the adapter calls `Tls.Session.shutdown`, sends the resulting `close_notify`,
and frees the TLS session; for both schemes it shuts down the socket's write side, so the peer can
observe EOF. The adapter does not claim that the remaining client-socket resources have been
reclaimed; `Std.Async` may finalize them later. A close failure is available through
`Exchange.closeError?` and does not replace an already-decided one-shot response outcome; a pooled
carrier's failed exchange cleanup and the standalone client's non-clean teardown instead return the
typed cleanup error rather than silently discarding it, while a clean teardown preserves the
original outcome.

Pull through completion or a terminal failure to release the carrier. `Exchange.close` does the
same for an early exchange without pulling an unwritten source. If a caller abandons a live
exchange without either, the adapter releases neither eagerly.

The package's runtime check exercises those limits with real loopback sockets and the real
monotonic clock. Its waits are bounded per phase, and a missed bound is a failure rather than a
pass:

- A returned, unpulled `Exchange` that is kept reachable leaves the loopback peer's read side
  `OPEN`; the peer reports that with `recv(MSG_PEEK | MSG_DONTWAIT)`. An explicit `Exchange.close`
  makes the same detector report `EOF`. These are peer-side observations only: they do not show
  that the local socket or file descriptor was reclaimed. The pinned `Std.Async` exposes no
  `TCP.Socket.Client.close` and no deterministic drop callback, so an abandoned live exchange
  keeps its socket and TLS session until the runtime finalizer runs.
- A loopback listener with a full accept queue and `connectTimeout` of 400 ms made `connect`
  return the typed `Error.deadlineExpired`. The native connect was not cancelled: after the queued
  accepts were drained, a late accept observed that connection within 3 s. Tracked connections and
  any pending accept are cleaned up within a 3 s bound. The pinned API also has no listener close,
  so the listener reference is dropped and its descriptor is left to the runtime finalizer.
- A TLS peer that completes the handshake and then does not read keeps a streamed 64 MiB request
  write in flight past a 1 s exchange deadline: the exchange task remains pending after the
  deadline because the deadline does not select on the in-flight native `sendAll`. After the peer
  is released, the write returns and the next phase boundary observes the expired deadline, so the
  exchange returns the typed `Error.deadlineExpired` within 15 s. The error path closes the carrier
  through `Tls.Session.shutdown` on the at-rest session, which queues and sends `close_notify`
  before the socket write-side shutdown; the strict peer then observes the clean close
  (`read=0`, `ssl_error=6`, `received_shutdown=1`) and exits 0. The same strict peer detector also
  runs a separate explicit `Exchange.close` control in the same run: closing an unpulled exchange
  exercises `Exchange.close` and observes the same clean tuple and exit 0, with no server reply.

The runtime executable is run under `timeout --kill-after=1s 75s`, and the focused `std-connect`
suite child under `timeout --kill-after=1s 15s`. Because these cases wait on real operations, their
bounds are per-phase fail-fast watchdogs around the behaviour deadline under test; they are not a
claim that the whole suite is deterministic under load.

## Build and check

Run the commands through the repository flake. From the repository root, compile both package-local
HTTP peers and build the package:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-std &&
  cc -O2 -std=c11 -Wall -Wextra \
    -o peer/transport-std-peer peer/peer.c &&
  cc -O2 -std=c11 -Wall -Wextra \
    -o peer/transport-std-runtime-peer peer/runtime-peer.c &&
  lake build
'
```

`lake build` elaborates the library and all four default-target check executables; it does not run
the checks.
Run the HTTP and runtime checks separately:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-std &&
  lake exe transport-std-check
'

nix develop "path:$PWD" -c bash -c '
  cd packages/transport-std &&
  timeout --kill-after=1s 75s lake exe transport-std-runtime-check
'
```

The H2 carrier check is a native executable target; build and run it with:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-std &&
  lake build transport-std-h2-carrier-check &&
  lake exe transport-std-h2-carrier-check
'
```

The TLS server-name override contract `transport-std-tls-server-name-contract`
(`check/TlsServerNameContract.lean`, root module `TlsServerNameContract`, `srcDir := "check"`;
loopback peer `check/TlsServerNamePeer.c`) is a native executable target linking `-lssl -lcrypto`;
build and run it by name from the package directory. It requires
`TRANSPORT_STD_TLS_SERVER_NAME_PEER` and `TRANSPORT_STD_TLS_SERVER_NAME_CERTS`; the certificate
material is generated at run time with `openssl` in a temporary directory outside the repository
(a CA, an untrusted CA, a server leaf with `SAN DNS:service.example.test,DNS:alt.example.test,DNS:localhost`,
and a client CA and identity for mTLS), and the peer binds only `127.0.0.1`. Its nineteen rows are
`direct-exchange-override-success`, `direct-open-exchange-override-success`,
`direct-connect-override-success`, `direct-h2carrier-connect-override-success`,
`direct-negotiation-preserves-override`, `direct-no-override-hostname-mismatch`,
`direct-wrong-override-hostname-mismatch`, `direct-untrusted-ca-refusal`,
`direct-invalid-override-setup`, `direct-mtls-identity-preserved`,
`direct-default-none-preserved`, `client-negotiate-override-success`,
`client-http1-override-success`, `client-no-override-hostname-mismatch`,
`client-wrong-override-hostname-mismatch`, `client-untrusted-ca-refusal`,
`client-invalid-override-setup`, `client-mtls-preserved` and `client-default-none-preserved`. They
assert typed success and `Error.tls`/`ConnectFailure`/`Http.Session.Failure` refusals, peer-observed
SNI, `Host`, ALPN and client subject, resolver lookups only for `127.0.0.1`, and zero resolver
calls and accepted sockets for invalid overrides. Each row prints `PASS <id>` or
`FAIL <id>: detail` and the executable exits nonzero on failure:

```bash
nix develop "path:$PWD" -c timeout --kill-after=1s 180s bash -c '
  set -e
  cd packages/transport-std
  artifacts=$(mktemp -d /tmp/transport-std-tls-server-name.XXXXXX)
  trap "rm -rf \"$artifacts\"" EXIT
  mkdir -p "$artifacts/certificates"; certs="$artifacts/certificates"
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/ca.key" -out "$certs/ca.crt" -days 2 -subj "/CN=transport-std tls server-name CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/untrusted-ca.key" -out "$certs/untrusted-ca.crt" -days 2 -subj "/CN=transport-std tls server-name untrusted CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client-ca.key" -out "$certs/client-ca.crt" -days 2 -subj "/CN=transport-std tls server-name client CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
  openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/server.key" -out "$certs/server.csr" -subj "/CN=service.example.test"
  printf "subjectAltName=DNS:service.example.test,DNS:alt.example.test,DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n" > "$certs/server.ext"
  openssl x509 -req -in "$certs/server.csr" -CA "$certs/ca.crt" -CAkey "$certs/ca.key" -CAcreateserial -out "$certs/server.crt" -days 2 -sha256 -extfile "$certs/server.ext"
  openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client.key" -out "$certs/client.csr" -subj "/CN=transport-std tls server-name client/O=Scidonia Check"
  printf "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n" > "$certs/client.ext"
  openssl x509 -req -in "$certs/client.csr" -CA "$certs/client-ca.crt" -CAkey "$certs/client-ca.key" -CAcreateserial -out "$certs/client.crt" -days 2 -sha256 -extfile "$certs/client.ext"
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/tls-server-name-peer" check/TlsServerNamePeer.c -lssl -lcrypto
  lake build transport-std-tls-server-name-contract
  TRANSPORT_STD_TLS_SERVER_NAME_PEER="$artifacts/tls-server-name-peer" TRANSPORT_STD_TLS_SERVER_NAME_CERTS="$artifacts/certificates" lake exe transport-std-tls-server-name-contract
'
```

The deferred BodySource HTTPS contract `transport-std-bodysource-contract`
(`check/BodySourceContract.lean`, root module `BodySourceContract`, `srcDir := "check"`; loopback
capture peer `check/BodySourcePeer.c`) is a native executable target linking `-lssl -lcrypto`.
It is self-contained: it creates a fresh temporary directory outside the repository with
`IO.FS.createTempDir`, generates a CA and localhost leaf certificate with `openssl`, compiles
`check/BodySourcePeer.c` with
`cc -O2 -std=c11 -Wall -Wextra -pthread ... -lssl -lcrypto`, runs one fresh peer per row, and
removes the temporary directory afterwards. It requires `cc` and `openssl` on `PATH`; the peer
binds only `127.0.0.1`, uses no public network, and commits no certificates. Its eight rows are
`bs-tls-16384-boundary`, `bs-tls-16385-first-over-threshold`, `bs-tls-32768`,
`bs-tls-16m-one-piece`, `bs-tls-16m-split-16k`, `bs-tls-16m-split-64k`,
`bs-tls-16m-whole-body` and `bs-plain-32768`. The deferred TLS rows drive the public
`TransportStd.openExchange` + `Exchange.nextEventWhileSending` route with a known-length
`Http.BodySource`; `bs-tls-16m-whole-body` is the whole-body control through
`TransportStd.exchange` + `Exchange.nextEvent`, and `bs-plain-32768` is the plain HTTP control.
Each row configures a relative 5000 ms `Config.deadline` under an outer
`timeout --kill-after=1s 120s` safety bound and asserts the exact captured request head bytes,
exact body byte count, the order-sensitive FNV-1a 64 digest of the deterministic pattern body,
a response status 200 with body `body-ok` and `.complete`, and peer `complete=1` with exit 0.
Each row prints `PASS <id>: <summary>` or `FAIL <id>: <details>`, and the executable exits
nonzero on failure:

```bash
nix develop "path:$PWD" -c timeout --kill-after=1s 120s bash -c '
  cd packages/transport-std &&
  lake build transport-std-bodysource-contract &&
  lake exe transport-std-bodysource-contract
'
```

The protocol negotiation contract `check/ProtocolNegotiationContract.lean` is a standalone Lean
file with no `lake_exe` target; it imports both `TransportStd.Negotiation` and
`TransportLeanin.Negotiation`, so it runs through `lake env lean --run` from the `tests/suite` Lake
environment with the self-contained LeanIn `libleanin_LeanIn.so` loaded. It prints one `PASS <id>: ...` or
`FAIL <id>: ...` line per row and exits nonzero on failure; `cc` must be on `PATH` to compile the
loopback peer. PN1–PN2 pin the pure `Http.Protocol`
decision table and this adapter's defaults, capabilities, `plan`, and `configure` rows; PN3–PN6
drive cleartext loopback rows against the tracked `peer/peer.c` in `length` mode (`.negotiate`
HTTP/1.1 fallback, explicit `.http1`, and typed `.http2`/`.http3` refusals paired with a same-peer
`.http1` control, no TLS bridge, no public network); PN7–PN8 pin `TransportLeanin.Negotiation`'s
pure rows and `openStream`/`openExchange` typed refusals with an injected recording resolver and a
same-wrapper `.http1` control, without a socket. It compiles its `length` peer into a fresh
directory under `packages/transport-std/.lake/build/protocol-negotiation-contract/` and removes
that peer directory afterwards.

```bash
nix develop "path:$PWD" -c bash -c 'cd tests/suite && lake build && lake env lean --load-dynlib=../../packages/transport-leanin/.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run ../../packages/transport-std/check/ProtocolNegotiationContract.lean'
```

The standalone client contract `check/ClientStandaloneContract.lean` is a standalone Lean file with
no `lake_exe` target; it imports `TransportStd.Client` and the pure `Http.Client` values, so it
runs from the package Lake environment with no LeanIn dynamic libraries loaded. It prints one
`PASS <id>: ...` or `FAIL <id>: ...` line per row CL1–CL11 and exits nonzero on failure. CL1–CL2
pin the pure negotiation plan and construction-refusal rows and the profile
defaults/auth/overrides merge; CL3–CL4 drive a same-origin redirect with per-hop signing and a
cross-origin redirect refused before any foreign connection or write; CL5–CL6 cover connection
reuse/serialization, close idempotence, later-run `.closed` refusal, and the body bound with no
unbounded fallback; CL7–CL9 cover signer refusal before any write, per-worker acquisition typed
unsupported with no socket, and unresolved/foreign initial destinations refused before any socket;
CL10–CL11 cover retry/replay gated by signer `allowRetry` and lazy first-run connection opening.
The client streaming vocabulary and client work are recorded in `docs/PERFORMANCE.md` under
**Recorded v0.27.0 client work (LeanIn v0.30.0)**; its SV1–SV5 contract rows are the recorded
transport-std verification. The final v0.27.0 matched-thread reference instance client rows are
recorded in `docs/PERFORMANCE.md` under **Recorded v0.27.0 matched-thread reference instance
(LeanIn v0.34.0)**. It
compiles the tracked `peer/peer.c` into a fresh temporary directory under
`packages/transport-std/.lake/build/client-standalone-contract/` with `cc` on `PATH`, uses
check-owned loopback listeners beside it, uses no public network or TLS, and removes its temporary
peer directory afterwards. The root command builds the root `Http` library (including
`Http.Client.Request`) and the package `TransportStd` library (including `TransportStd.Client`),
then runs the contract from the package environment:

```bash
nix develop "path:$PWD" -c bash -c 'lake build && cd packages/transport-std && lake build && lake env lean --run check/ClientStandaloneContract.lean'
```

The independent standalone verification suite `check/ClientStandaloneVerification.lean` is
likewise a standalone Lean file with no `lake_exe` target; it imports `TransportStd.Client` and
the pure `Http.Client` values and runs from the package Lake environment after the root and
package builds with no LeanIn dynamic libraries loaded. It drives the public
`TransportStd.Client` `capabilities`, `plan`, `Client.new`, `Client.newPerWorker`, `Client.run`
and `Client.close` entries against check-owned `Std.Async.TCP.Socket.Server` loopback listeners
bound to `127.0.0.1` ephemeral ports, recording accepts, request heads, headers, bodies and
closes with post-run control connections; no wall-clock read, sleep, timer, TLS peer, C peer or
public network is used. Each row prints one `PASS <id>: ...` or `FAIL <id>: ...` line and any
failed assertion exits nonzero; `GAP` is never used as a pass. SV1 covers pure plans, typed
`.http2`/`.http3` construction refusals before any socket with a same-listener `.http1` control,
`newPerWorker` returning typed `.perWorkerUnsupported` with no socket, and the standalone public
surface; SV2 covers lazy single-connection opening, concurrent runs bound to distinct per-path
response bodies with no pending second request bytes, idempotent close, post-close `.closed`
refusal, and clean connection disposition with peer-observed close and fresh later connection;
SV3 covers request line, `Host`, profile defaults/overrides and single auth header, same-origin
redirect with per-hop signer contexts, cross-origin redirect typed refusal before foreign
connect/write, hop cap and body bound (`bodyTooLarge 4` beside a bound-5 control); SV4 covers
signer destination binding, whole-body/empty-body signer acceptance and refusal before request
bytes, preflight refusals and `allowRetry`-gated retry replay; SV5 covers the standalone public
surface and two independent clients on one listener. Existing standalone contract rows CL1-CL11
remain covered by `check/ClientStandaloneContract.lean`. `TransportStd.Client` exposes no
source-body route, so streaming source-body digest views are neither probed nor claimed; live
TLS ALPN handshake is not re-run here and remains covered by the package's existing TLS contract,
and a non-clean carrier close note is not deterministically inducible over plaintext loopback and
remains an inspection limitation. The root command builds the root `Http` library and the package
`TransportStd` library (including `TransportStd.Client`), then runs the suite from the package
environment:

```bash
nix develop "path:$PWD" -c bash -c 'lake build && cd packages/transport-std && lake build && lake env lean --run check/ClientStandaloneVerification.lean'
```

With the local peer present, `transport-std-check` prints one `PASS` or `FAIL` line per case; it
lists all failed checks in that case's `FAIL` line. The executable exits nonzero if any case fails.

The base and runtime HTTP peers are package-local and bind only to `127.0.0.1`. The base check
covers response framing, request echo, HEAD, the peer-observed single `Connection: close` field,
and terminal receive failure. The runtime check covers deadlines, cancellation, a phase-boundary
signal, the peer-observed retained-`OPEN`/explicit-close-`EOF` limit, a real loopback connect
continuation, a real TLS request-write stall, TLS request/response streaming, clean
`close_notify`, truncated TLS input, an untrusted certificate, and the client identity: a peer that
requires one on a one-shot HTTPS exchange, a mismatched key, an incomplete pair, a connection
opened by `connect` and reused through `Connection.start`, TLS setup for a negotiated-H2
one-shot exchange, and TLS 1.3 post-handshake authentication requested after the request bytes
(accepted with a configured identity; refused as `.clientIdentityRequired` without one), plus the
h2 carrier's same-run raw extension-status pair. It compiles the pinned
dependency's shared TLS peer and the tracked `check/abandonment-peer.c` and
`check/TlsStallPeer.c` fixtures into temporary directories, and generates temporary localhost
certificates; `cc` and `openssl` must be on `PATH`. No public network is used.

Override the base HTTP peer with the first argument or `TRANSPORT_STD_PEER`. The runtime peer can
be overridden with its first argument or `TRANSPORT_STD_RUNTIME_PEER`; its second argument or
`SC_TLS_BRIDGE_PEER_C` selects the shared TLS peer source. The runtime check removes its temporary
fixture binaries and certificate material when it finishes.

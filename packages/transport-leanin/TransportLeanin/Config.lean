/-
  What one exchange is told about its response bounds, its reads, and its TLS verification.

  There is no switch that disables certificate verification: the shared `Tls.Session` verifies the
  chain and the peer name, and this adapter exposes the trust anchor, an optional server-name
  override for SNI and name verification, an optional client identity, and the ALPN offer it adds
  to that verification. A missing or failing anchor is a typed TLS refusal, never a silent
  downgrade.

  Protocol policy: `.negotiate` is the single adaptive HTTP/2/HTTP/1.1 ALPN handshake and never
  offers `h3`; `.http3` is an explicit-only typed refusal before any socket work. This adapter's
  `TransportLeanin.Client` is the TCP/TLS HTTP/1.1 and HTTP/2 route, while `TransportQuic` is the
  separate UDP/QUIC explicit HTTP/3 client route until unified integration.
-/
import Http.Protocol
import Http.Wire.Types
import LeanIn.Net.Resolver
import LeanIn.Runtime.Clock
import LeanIn.Task.Basic

namespace TransportLeanin

/-- Which TCP client one exchange's carrier is built from. The pinned client is owner-affine: the
carrier step that connected its handle owns it, and every operation on it must return to that
owner. The ordinary client is not owner-affine: its carrier can be driven from any step that
holds it, so a caller that owns no carrier loop can carry an exchange through the pool without
an owner-affine carrier. The default is the pinned client, so every route that does not select a
kind behaves exactly as before. -/
inductive ClientKind where
  /-- The owner-affine `LeanIn.Net.Tcp.PinnedClient`: the carrier step that connected the handle
  owns it, and every later read, write and close runs on that owner. -/
  | pinned
  /-- The ordinary `LeanIn.Net.Tcp.Client`: no owner binding, the same typed read outcomes, and
  a release that is not owner-lane. -/
  | ordinary
deriving Repr, BEq

/-- The bounds, read geometry, and TLS inputs of one exchange. -/
structure Config where
  /-- The head and trailer bounds the engine enforces while decoding the response. -/
  limits : Http.Wire.Limits := {}
  /-- The most plaintext bytes one TLS session read asks for. An `https` exchange refuses a zero
  value with `Error.invalidRecvChunkSize` before connecting; plain HTTP is not governed by it. -/
  recvChunkSize : UInt64 := 65536
  /-- The total deadline for establishing the TCP connection. -/
  connectTimeout : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 10000
  /-- Which TCP client the exchange's carrier is built from. The default is the pinned client,
  so every existing route is unchanged; `.ordinary` builds the carrier from the ordinary
  `LeanIn.Net.Tcp.Client`, whose release is not owner-lane, so a caller that owns no carrier
  loop can carry an exchange through the pool without an owner-affine carrier. -/
  clientKind : ClientKind := .pinned

  /-- The resolver the host connect uses to turn the URL's authority into the addresses it
  tries, in the order the resolver returns them. The default is `LeanIn.Net.Resolver.default`,
  the runtime's libuv-backed lookup, so every route that does not configure a resolver resolves
  as before. The field is function-valued, so `Config` carries no derived `Repr` or `BEq`
  instance. -/
  resolver : LeanIn.Net.Resolver := LeanIn.Net.Resolver.default

  /-- A certificate-authority file added to the platform trust store. Verification itself cannot
  be turned off. -/
  caFile : Option String := none
  /-- A PEM client certificate presented when the TLS peer requests one, supplied together with
  `tlsClientKeyFile`. `none` on both fields keeps the session's server-only behaviour; supplying
  only one of the pair is refused as `Error.tlsFailed (Tls.Error.setup)` before the handshake. A
  client certificate or key that cannot be loaded is refused as
  `Error.tlsFailed (Tls.Error.clientCertificate)` or `Error.tlsFailed (Tls.Error.clientKey)`.
  Whether a peer requests and trusts the identity is the peer's decision, and the server certificate
  is verified under the unchanged trust rules either way. -/
  tlsClientCertFile : Option String := none
  /-- The PEM private key matching `tlsClientCertFile`, supplied together with it. A client
  certificate or key that cannot be loaded is refused as
  `Error.tlsFailed (Tls.Error.clientCertificate)` or `Error.tlsFailed (Tls.Error.clientKey)`, and a
  key that does not match its certificate is refused as
  `Error.tlsFailed (Tls.Error.clientKeyCheck)`. -/
  tlsClientKeyFile : Option String := none
  /-- Optional TLS server name used for SNI and peer-certificate verification over `https`
  instead of the URL authority. The connection address, resolver input, canonical origin,
  redirect/credential policy, and `Host` header still come from the URL authority, and the name is
  never resolved. An invalid name is refused as `Error.tlsFailed (Tls.Error.setup)` before any
  socket or resolver work; `none` verifies against the URL host as before. -/
  tlsServerName : Option String := none
  /-- The ALPN protocols offered on an `https` exchange, in preference order. The session sends
  them in this order and the adapter does not reorder them. -/
  tlsAlpn : Array String := #["http/1.1"]
  /-- The protocol preference consulted by `TransportLeanin.Negotiation`. `.negotiate` is the
  single adaptive HTTP/2 with HTTP/1.1 fallback ALPN handshake and never offers `h3`; `.http1`
  and `.http2` force one protocol; `.http3` is explicit-only and refused typed before any socket
  or pool work. Existing routes (`openStream`, `openExchange`, `connect`, and the H2 routes) read
  only their existing fields and `tlsAlpn`; `TransportLeanin.Negotiation.configure` sets
  `tlsAlpn` from the plan. -/
  protocol : Http.Protocol.Preference := .negotiate

namespace Config

/-- The host the TLS session verifies and sends as SNI: the configured `tlsServerName` override
when present, otherwise the URL host. The connection address and `Host` header stay the URL
authority. -/
def tlsVerificationHost (config : Config) (urlHost : String) : String :=
  config.tlsServerName.getD urlHost

end Config

/-- The runtime seams, cancellation token, and bounds one exchange runs under.

The caller supplies the hooks and the clock: the adapter reads no clock of its own for a response.
`readDeadline` is a relative bound on each carrier read rather than a total exchange budget, so time
an exchange spends between reads does not count against a read that has not started. `deadlineAt` is
the separate absolute instant, a reading of that clock rather than a duration, so it is never
restarted and a peer that stays inside every per-read bound still fails once the exchange passes it.
A bound that expires and a stop that is set are separate values, and the adapter feeds them to the
engine as the engine's own `.deadline` and `.cancel` inputs rather than folding either into an end
of input. -/
structure Controls where
  /-- The caller's runtime hooks. Every carrier read is attributed to them. -/
  hooks : LeanIn.Runtime.Hooks
  /-- The caller's clock. Every carrier read's bound, every absolute-deadline check, and every
  post-read check of a successful carrier read is measured on it. -/
  clock : LeanIn.Runtime.Clock
  /-- The caller's cancellation token. Setting it stops a parked carrier read as a cancellation,
  not as a peer close. -/
  stop : LeanIn.Task.Task Unit
  /-- The relative bound on each carrier read. `none` means the read has no relative bound; an
  absolute `deadlineAt` still bounds it. -/
  readDeadline : Option Std.Time.Millisecond.Offset := none
  /-- An absolute instant, in monotone nanoseconds on `clock.now`, by which every response read must
  have completed. `none` means the exchange has no absolute bound. Unlike `readDeadline` this is not
  a duration restarted per read: each carrier read is bounded by the whole-millisecond remainder of
  the time left before the instant, floored so a sub-millisecond remainder never makes the requested
  wait longer than the time left, and a read boundary already at or past it fails without starting.
  A successful carrier read re-reads the clock and returns the typed deadline instead of its bytes
  when the instant has been reached, because buffered readiness can win the carrier's race; the same
  check precedes delivery of buffered pieces. It also reduces the connect timeout and bounds TLS
  protocol-input waits; a connect refused because the instant had already passed is
  `.connectFailed`, while an expired TLS handshake or response read is `.protocolFailed
  .deadlineExpired`, and a request write already in flight is not preempted. The pinned connect API
  measures its reduced timeout on the live clock: under `Clock.live` the timeout bounds the connect
  (at whole-millisecond resolution), while an injected clock cannot interrupt an in-flight TCP/DNS
  connect at the injected instant. The ordinary connect (`.clientKind := .ordinary`) measures its
  reduced timeout on the caller's clock through `Tcp.connectHostWithClock`, so an injected clock
  decides the whole connect budget instead. -/
  deadlineAt : Option Nat := none

namespace Controls

/-- Controls over the caller's own hooks and clock, with a stop token nobody sets, no read bound,
and no absolute deadline. The hooks and clock are the caller's; this constructs neither. -/
def withoutStop (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock) : IO Controls := do
  let cell ← LeanIn.Task.Join.new
  let token ← LeanIn.Task.Cancel.new
  return { hooks := hooks, clock := clock, stop := ⟨cell, token⟩ }

end Controls

end TransportLeanin

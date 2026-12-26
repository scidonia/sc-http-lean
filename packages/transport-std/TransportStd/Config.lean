/-
  What one exchange is told about its response bounds, its reads, its deadline and its TLS trust.

  A `Config` carries only what the adapter performs: the engine's head and trailer bounds, the size
  of one parked read, the exchange-wide deadline, the carrier-setup timeout, the cancellation
  handle, the trust an `https` exchange verifies against, an optional server-name override for SNI
  and peer-certificate verification, an optional client identity the TLS session presents, and
  whether that session offers TLS 1.3 post-handshake authentication. It
  carries no timer of its own: the
  deadline is measured by one exchange from the moment it starts, and a cancelled exchange stops at
  a parked read or at the next phase boundary. Setup waiting is bounded by the earlier of the setup
  timeout and the exchange deadline; the native lookup and connect themselves are not cancelled.

  Protocol policy: `.negotiate` is the single adaptive HTTP/2/HTTP/1.1 ALPN handshake and never
  offers `h3`; `.http3` is explicit-only and refused typed before any socket or carrier work.
  This adapter is the TCP/TLS HTTP/1.1 and HTTP/2 route while `TransportQuic` is the separate
  UDP/QUIC explicit HTTP/3 route until unified integration.
-/
import Http.Protocol
import Http.Wire.Types
import Std.Time
import TransportStd.Cancel

namespace TransportStd

/-- The bounds, signals and TLS trust of one exchange.

  No `Repr` or `BEq` instance: `cancel` is a live runtime handle, so a structural comparison of two
  configurations would compare identities rather than parameters. -/
structure Config where
  /-- The head and trailer bounds the engine enforces while decoding the response. -/
  limits : Http.Wire.Limits := {}
  /-- The most bytes one parked read asks the socket for. -/
  recvChunkSize : UInt64 := 65536
  /-- The exchange-wide deadline, measured from the moment `exchange` starts or, on a reused
  carrier, from the moment `Connection.start` starts. A parked read races the remaining time, so
  the deadline is absolute rather than restarted per read. `none` is no deadline. -/
  deadline : Option Std.Time.Millisecond.Offset := none
  /-- The budget for establishing the carrier: name resolution and every TCP connect attempt,
  measured once from the moment `exchange` or `connect` starts and shared by every resolved-address
  attempt rather than restarted per attempt. It stops applying once a TCP connection exists, so
  the TLS handshake, request writes, and response reads are governed by `deadline` alone. A setup
  that does not finish by the earlier of this budget and `deadline` is reported as
  `Error.deadlineExpired`; the native lookup or connect is not cancelled. `none` leaves the
  exchange deadline as the setup bound. -/
  connectTimeout : Option Std.Time.Millisecond.Offset := none
  /-- The cancellation handle a caller fires from another thread or task. `none` is no
  cancellation. -/
  cancel : Option Cancel := none
  /-- The certificate-authority file an `https` exchange adds to the platform trust store. `none`
  trusts only the platform roots. Verification of the peer's certificate is not optional. -/
  tlsCaFile : Option String := none
  /-- Optional TLS server name used for SNI and peer-certificate verification over `https` instead
  of the URL authority. The connection address, resolver input, canonical origin,
  redirect/credential policy, and `Host` header still come from the URL authority, and the name is
  never resolved. An invalid name is refused as `.tls .setup` before any socket or resolver work;
  `none` verifies against the URL host as before. -/
  tlsServerName : Option String := none
  /-- A PEM client certificate presented when the TLS peer requests one, supplied together with
  `tlsClientKeyFile`. `none` on both fields keeps the session's server-only behaviour; supplying
  only one of the pair is refused as `Tls.Error.setup` before the handshake. A client certificate
  or key that cannot be loaded is refused as `Tls.Error.clientCertificate` or
  `Tls.Error.clientKey`. Whether a peer requests and trusts the identity is the peer's decision,
  and the server certificate is verified under the unchanged trust rules either way. -/
  tlsClientCertFile : Option String := none
  /-- The PEM private key matching `tlsClientCertFile`, supplied together with it. A client
  certificate or key that cannot be loaded is refused as `Tls.Error.clientCertificate` or
  `Tls.Error.clientKey`, and a key that does not match its certificate is refused as
  `Tls.Error.clientKeyCheck`. -/
  tlsClientKeyFile : Option String := none
  /-- Whether the TLS session offers TLS 1.3 post-handshake authentication, passed unchanged to
  the shared session's `postHandshakeAuth`. The default `false` leaves the `post_handshake_auth`
  extension out of the ClientHello. With `true`, a TLS 1.3 peer may request the client identity
  after the handshake: a configured `tlsClientCertFile`/`tlsClientKeyFile` pair answers the
  request, and a request arriving with neither configured is reported as
  `Tls.Error.clientIdentityRequired`. The setting covers the request a peer makes only after it
  has received the application request data. A peer that requests the identity before those bytes
  are written is not promised: the write path feeds ciphertext without servicing the session's
  read, so that request may surface the existing `Error.sendFailed` outcome. An accepted identity
  is a TLS result, not an HTTP one — it implies no HTTP response, parsed body, or verified client
  subject — and this setting changes no send-failure handling, so a reset that leaves no readable
  alert still surfaces `Error.sendFailed`. The setting has no effect on TLS 1.2. -/
  tlsPostHandshakeAuth : Bool := false
  /-- The ALPN protocols an `https` exchange offers, in preference order; the offer is the
  caller's, unchanged. Empty offers no extension, which carries HTTP/1.1 by default. A one-shot
  `exchange` that negotiates `h2` carries the one-stream HTTP/2 exchange; `openExchange`, `connect`,
  and every route over a reused carrier carry only an `http/1.1` selection (or no selection), and
  any other selection is refused as `Error.alpnMismatch` before the request is written.
  `TransportStd.H2Carrier.connect` does not read this field: that route offers only `h2` and
  refuses any other selection as `H2Carrier.ConnectError.alpnMismatch`. -/
  tlsAlpn : Array String := #[]
  /-- The protocol preference consulted by `TransportStd.Negotiation`. `.negotiate` is the single
  adaptive HTTP/2 with HTTP/1.1 fallback ALPN handshake and never offers `h3`; `.http1` and
  `.http2` force one protocol; `.http3` is explicit-only and refused typed before any socket or
  carrier work. Existing routes (`exchange`, `openExchange`, `connect`, `H2Carrier.connect`) read
  only their existing fields and `tlsAlpn`; `TransportStd.Negotiation.configure` sets `tlsAlpn`
  from the plan. -/
  protocol : Http.Protocol.Preference := .negotiate

namespace Config

/-- The host the TLS session verifies and sends as SNI: the configured `tlsServerName` override
when present, otherwise the URL host. The connection address and `Host` header stay the URL
authority. -/
def tlsVerificationHost (config : Config) (urlHost : String) : String :=
  config.tlsServerName.getD urlHost

end Config

end TransportStd

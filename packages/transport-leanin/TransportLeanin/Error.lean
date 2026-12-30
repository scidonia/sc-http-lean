/-
  Why one exchange did not carry a response.

  The classes are the boundary's own: a URL this adapter cannot resolve or connect to, a failed
  carrier write or read, a TLS refusal, and the engine's typed protocol failure. A connect refused
  because the absolute exchange deadline had already passed is `.connectFailed`; a TLS handshake or
  response read that expires is `.protocolFailed .deadlineExpired`; a caller's stop stays
  `.protocolFailed .cancelled`. The engine's failure value is carried unchanged, so a
  caller distinguishes a cancellation from a deadline and from a wire refusal rather than reading
  prose. A TLS truncation is a TLS failure, not an HTTP end of input: only a clean plaintext end
  reaches the engine as `.endOfInput`.
-/
import Http.Engine
import Tls

namespace TransportLeanin

/-- Why one exchange did not carry a response. -/
inductive Error where
  /-- The URL's scheme is neither `http` nor `https`. -/
  | unsupportedScheme (scheme : String)
  /-- The URL cannot be handed to the carrier: an empty host, or a port outside 1..65535. -/
  | invalidUrl (detail : String)
  /-- The request's `Host` field does not match the fixed authority: absent, duplicated, or
  differently spelled. The transport never injects, rewrites, or canonicalizes `Host`. -/
  | invalidHost (detail : String)
  /-- Name resolution produced no address, or failed. -/
  | resolveFailed (detail : String)
  /-- No resolved address could be connected to, including a connect timeout or a connect refused
  because the absolute exchange deadline had already passed. -/
  | connectFailed (detail : String)
  /-- Writing request bytes or TLS output to the carrier failed. -/
  | sendFailed (detail : String)
  /-- Reading response bytes from the carrier failed. -/
  | receiveFailed (detail : String)
  /-- The TLS session refused the setup, the chain, the peer name, the protocol, or the stream:
  `.truncated` here means the transport ended without the peer's `close_notify`. -/
  | tlsFailed (error : Tls.Error)
  /-- The TLS peer selected an ALPN protocol this adapter does not carry. The exchange is refused
  before any HTTP request bytes are written. -/
  | unsupportedAlpn (protocol : String)
  /-- The TLS read geometry is unusable: a zero `recvChunkSize` cannot read any plaintext, so the
  configuration is refused before a connection is made. -/
  | invalidRecvChunkSize
  /-- The exchange engine refused the response or stopped on its own signal. `.cancelled` and
  `.deadlineExpired` are distinct engine failures, not an end of input; `.deadlineExpired` is also
  the TLS handshake or protocol-input expiry. -/
  | protocolFailed (failure : Http.Engine.Failure)
  /-- Releasing the carrier or the TLS session failed after the exchange. -/
  | cleanupFailed (detail : String)
deriving Repr, BEq

/-- The error as one line, naming its class and detail. -/
def Error.toString : Error → String
  | .unsupportedScheme scheme =>
      s!"unsupported scheme: {scheme} (this adapter carries http and https)"
  | .invalidUrl detail => s!"invalid URL: {detail}"
  | .invalidHost detail => s!"invalid host: {detail}"
  | .resolveFailed detail => s!"name resolution failed: {detail}"
  | .connectFailed detail => s!"connection failed: {detail}"
  | .sendFailed detail => s!"carrier write failed: {detail}"
  | .receiveFailed detail => s!"carrier read failed: {detail}"
  | .tlsFailed error => s!"TLS failure: {reprStr error}"
  | .unsupportedAlpn protocol => s!"unsupported ALPN selection: {protocol}"
  | .invalidRecvChunkSize =>
      "invalid TLS configuration: recvChunkSize must be greater than zero"
  | .protocolFailed failure => s!"protocol failure: {reprStr failure}"
  | .cleanupFailed detail => s!"cleanup failed: {detail}"

instance : ToString Error := ⟨Error.toString⟩

/-- Whether the exchange stopped because the caller's stop token was set. -/
def Error.isCancelled : Error → Bool
  | .protocolFailed .cancelled => true
  | _ => false

/-- Whether the exchange stopped because a response read or TLS protocol wait reached an expired
relative bound or the absolute exchange deadline. A connect refused because the absolute deadline
had already passed is `.connectFailed` and does not match. -/
def Error.isDeadlineExpired : Error → Bool
  | .protocolFailed .deadlineExpired => true
  | _ => false

/-- Whether the TLS transport ended without the peer's `close_notify`. -/
def Error.isTlsTruncated : Error → Bool
  | .tlsFailed .truncated => true
  | _ => false

end TransportLeanin

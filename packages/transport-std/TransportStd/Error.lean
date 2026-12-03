/-
  Why one exchange did not carry a response.

  The classes are the boundary's own: a URL this adapter cannot resolve or connect to, a failed
  socket write or read, a TLS session refusal, the deadline, cancellation, and the engine's typed
  protocol failure. A caller selects retry or fallback behaviour from the class rather than from
  prose.

  The deadline and cancellation variants are the adapter's reading of the engine's own
  `Failure.deadlineExpired` and `Failure.cancelled` when a response path is running. The signal
  travels through the engine (it is an `Http.Engine.Input`), and the class a caller sees is the
  engine's, not a second decision made here. `deadlineExpired` also reports a carrier setup that did
  not finish by `Config.connectTimeout` or the exchange deadline; that bound is decided before an
  `Exchange` exists, so no engine input is involved. A TLS refusal stays a `Tls.Error`, so
  truncation, an untrusted chain and a hostname mismatch are never folded into a string.
-/
import Http.Engine
import Tls.Config

namespace TransportStd

/-- Why one exchange did not carry a response. -/
inductive Error where
  /-- The URL's scheme is not one this adapter carries. `http` and `https` are carried; any other
  scheme is refused before a socket is made. -/
  | unsupportedScheme (scheme : String)
  /-- The URL cannot be handed to the socket layer: an empty host, or a port outside 1..65535. -/
  | invalidUrl (detail : String)
  /-- Name resolution produced no address, or failed. -/
  | resolveFailed (detail : String)
  /-- No resolved address could be connected to. -/
  | connectFailed (detail : String)
  /-- The request could not be completed because a socket write failed or the peer ended its TLS
  session before the write finished. -/
  | sendFailed (detail : String)
  /-- Reading from the socket, or moving bytes through the TLS session, failed. A TLS refusal is
  `tls`, not this. -/
  | receiveFailed (detail : String)
  /-- The shared TLS session refused a call: the handshake's verification, a record failure, or a
  stream that ended without the peer's `close_notify` (`truncated`). The `Tls.Error` is preserved
  unchanged. -/
  | tls (error : Tls.Error)
  /-- The peer selected an ALPN protocol this adapter does not speak. Only `http/1.1` is carried,
  so another selection is refused instead of sending HTTP/1.1 bytes under a different protocol. -/
  | alpnMismatch (protocol : String)
  /-- A deadline that applies to this operation expired before it completed. A response path that
  got as far as the engine observed the `.deadline` input and stopped, so the exchange is terminal;
  a carrier setup that did not finish by its bound is reported directly, before an `Exchange`
  exists. -/
  | deadlineExpired
  /-- The exchange's cancellation handle was signalled. The engine observed the `.cancel` input and
  stopped, so the exchange is terminal. -/
  | cancelled
  /-- The exchange engine refused the response or stopped on its own signal. A wire failure is
  reported here, because it is the decoder's decision rather than a transport signal. -/
  | protocolFailed (failure : Http.Engine.Failure)
deriving Repr, BEq

/-- The error as one line, naming its class and detail. -/
def Error.toString : Error → String
  | .unsupportedScheme scheme =>
      s!"unsupported scheme: {scheme} (this adapter carries http and https)"
  | .invalidUrl detail => s!"invalid URL: {detail}"
  | .resolveFailed detail => s!"name resolution failed: {detail}"
  | .connectFailed detail => s!"connection failed: {detail}"
  | .sendFailed detail => s!"request write failed: {detail}"
  | .receiveFailed detail => s!"response read failed: {detail}"
  | .tls error => s!"TLS failure: {reprStr error}"
  | .alpnMismatch protocol =>
      s!"the peer selected ALPN protocol {protocol}, but this adapter carries http/1.1"
  | .deadlineExpired => "a configured deadline expired"
  | .cancelled => "the exchange was cancelled"
  | .protocolFailed failure => s!"protocol failure: {reprStr failure}"

instance : ToString Error := ⟨Error.toString⟩

end TransportStd

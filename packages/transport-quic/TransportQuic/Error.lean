/-
  Typed failures reported by the `TransportQuic` client adapter.

  Every variant names a refusal class the adapter can surface to a caller. Driver and TLS
  refusals preserve the upstream typed values where the adapter cannot classify them more
  precisely; ALPN, certificate and handshake refusals map from the driver's TLS error, from a
  QUIC transport close alert, or from an application close code. Protocol refusals preserve the
  pure `Http.H3.Error.ProtocolError`. No variant carries credential bytes, private-key
  material, or any connection secret.
-/
import Quic
import QuicTls
import QuicDriver
import Tls
import Http.H3.Error

namespace TransportQuic

/-- Why a `TransportQuic` operation was refused or a request ended without a response. -/
inductive Error where
  /-- The configuration was refused before an endpoint or session was started: a blank host, a
  missing or empty credential file, or an out-of-range limit. -/
  | invalidConfiguration (detail : String)
  /-- A public owner-lane operation was invoked off the connection's owner lane (or with no lane
  identity). -/
  | wrongLane
  /-- A TLS refusal the adapter did not classify as ALPN, certificate or handshake: the upstream
  `QuicTls.Error` value is preserved. -/
  | tls (cause : QuicTls.Error)
  /-- The ALPN offer was refused: an ALPN mismatch or the TLS `no_application_protocol` alert. -/
  | alpnRefused (detail : String)
  /-- A certificate refusal: an untrusted chain, hostname mismatch, or client identity refusal. -/
  | certificateRefused (detail : String)
  /-- A TLS handshake refusal other than ALPN or certificate verification. -/
  | handshakeFailed (detail : String)
  /-- A driver or transport refusal preserved as the upstream `QuicDriver.DriverError`. -/
  | driver (cause : QuicDriver.DriverError)
  /-- A transport-layer refusal rendered as text (connection loss, endpoint failure). -/
  | transportFailed (detail : String)
  /-- An HTTP/3 or QPACK protocol refusal carrying the pure protocol error. -/
  | protocolError (error : Http.H3.Error.ProtocolError)
  /-- A request was refused by local validation (invalid pseudo-headers or fields, sending on an
  ended request stream, or too many pending requests). -/
  | requestRefused (detail : String)
  /-- The request carried a feature this first cut does not support, such as
  `Http.Request.bodySource`. -/
  | unsupportedRequest (detail : String)
  /-- The request was cancelled by the caller. -/
  | streamCancelled
  /-- The request's explicit deadline expired. -/
  | deadline
  /-- The peer's GOAWAY named a last stream identifier below this request's identifier, so the
  request was not processed. -/
  | goAway (lastStreamId : Nat)
  /-- The peer rejected the request (for example, a request submitted above a GOAWAY last
  stream identifier). -/
  | requestRejected
  /-- The connection closed with the named application or transport code and one-line detail. -/
  | connectionClosed (code : Nat) (detail : String)
  /-- The connection was lost (transport failure or abrupt close) while the request was active. -/
  | connectionLost (detail : String)
  /-- The negotiated QUIC idle timeout closed the connection. -/
  | idleTimeout
  /-- The connection or client was already closed, or the request was abandoned by close. -/
  | closed
  /-- A request or send exceeded the configured bound (the buffered response or send bound). -/
  | bodyTooLarge (limit : Nat)
  /-- The peer reset the request stream with this application error code. -/
  | streamReset (code : Nat)
  /-- The peer sent STOP_SENDING for the request stream with this application error code. -/
  | stopSending (code : Nat)
  deriving Repr, BEq

namespace Error

/-- A one-line, secret-free rendering of the failure. -/
def describe : Error → String
  | .invalidConfiguration detail => s!"invalid configuration: {detail}"
  | .wrongLane => "operation invoked off the connection owner lane"
  | .tls cause => s!"TLS failure: {reprStr cause}"
  | .alpnRefused detail => s!"ALPN refused: {detail}"
  | .certificateRefused detail => s!"certificate refused: {detail}"
  | .handshakeFailed detail => s!"TLS handshake failed: {detail}"
  | .driver cause => s!"driver failure: {reprStr cause}"
  | .transportFailed detail => s!"transport failure: {detail}"
  | .protocolError error => s!"HTTP/3 protocol error: {Http.H3.Error.ProtocolError.describe error}"
  | .requestRefused detail => s!"request refused: {detail}"
  | .unsupportedRequest detail => s!"unsupported request: {detail}"
  | .streamCancelled => "request cancelled"
  | .deadline => "request deadline expired"
  | .goAway lastStreamId => s!"request unprocessed after GOAWAY last stream {lastStreamId}"
  | .requestRejected => "request rejected by the peer"
  | .connectionClosed code detail => s!"connection closed (code {code}): {detail}"
  | .connectionLost detail => s!"connection lost: {detail}"
  | .idleTimeout => "connection closed by idle timeout"
  | .closed => "connection is closed"
  | .bodyTooLarge limit => s!"body exceeds the configured bound of {limit} octets"
  | .streamReset code => s!"stream reset with code {code}"
  | .stopSending code => s!"peer requested STOP_SENDING with code {code}"

/-- Whether a QUIC close code is a certificate-verification TLS alert. -/
def isCertificateAlertCode (code : Nat) : Bool :=
  (code ≥ 0x12a && code ≤ 0x12e)
    || (code ≥ 0x130 && code ≤ 0x134)
    || code == 0x174

/-- Map a QUIC connection close code to a typed adapter error. `0x178` is the TLS
`no_application_protocol` alert, certificate alert codes map to `certificateRefused`, HTTP/3 and
QPACK application codes map to `protocolError`, and other TLS alert codes map to
`handshakeFailed`. -/
def ofCloseCode (code : Nat) (detail : String) : Error :=
  match code with
  | 0x100 => .closed
  | 0x178 => .alpnRefused detail
  | _ =>
    if isCertificateAlertCode code then
      .certificateRefused s!"{detail} (close code {code})"
    else if code ≥ 0x101 && code ≤ 0x110 then
      .protocolError { code := Http.H3.Error.Code.ofNat code, detail := detail }
    else if code ≥ 0x200 && code ≤ 0x202 then
      .protocolError { code := Http.H3.Error.Code.ofNat code, detail := detail }
    else if code ≥ 0x101 && code ≤ 0x1ff then
      .handshakeFailed s!"{detail} (close code {code})"
    else
      .connectionClosed code detail

/-- Whether a TLS alert number is a certificate refusal alert (bad/unsupported/revoked/expired/
unknown certificate, unknown CA, access denied, decode/decrypt errors, certificate required). -/
def isCertificateAlertNumber (alert : Nat) : Bool :=
  (alert ≥ 42 && alert ≤ 46) || (alert ≥ 48 && alert ≤ 52) || alert == 116

/-- Classify an upstream `QuicTls.Error` into ALPN, certificate, configuration, handshake or
the preserved typed TLS failure. Native handshake refusals name the TLS cause directly; binding
refusals classify by close alert code and the pure `Quic.TlsError`. -/
def ofTlsError (cause : QuicTls.Error) : Error :=
  match cause with
  | .native native =>
      match native with
      | .refused tlsError alert =>
          match tlsError, alert with
          | _, some 0x78 => .alpnRefused "the peer refused the ALPN offer"
          | _, some code =>
              if isCertificateAlertNumber code.toNat then
                .certificateRefused s!"TLS certificate refusal (alert {code.toNat})"
              else
                .handshakeFailed s!"TLS handshake refused (alert {code.toNat}): {reprStr tlsError}"
          | .untrustedCa, none | .hostnameMismatch, none | .caFile, none
          | .clientCertificate, none | .clientKey, none | .clientKeyCheck, none
          | .clientIdentityRequired, none =>
              .certificateRefused (reprStr tlsError)
          | .setup, none =>
              .invalidConfiguration s!"TLS setup refused: {reprStr tlsError}"
          | _, none => .tls cause
      | .peerCertificateRequired alert =>
          match alert with
          | some 0x78 => .alpnRefused "the peer refused the ALPN offer"
          | _ => .certificateRefused "the peer required a client certificate"
      | .serverCertificate => .certificateRefused "the server certificate could not be loaded"
      | .serverKey => .certificateRefused "the server private key could not be loaded"
      | .serverKeyCheck => .certificateRefused "the server private key does not match the certificate"
      | .keyUpdate => .handshakeFailed "TLS key update refused"
  | .binding _ =>
      match cause.closeCode with
      | some 0x178 => .alpnRefused "the peer refused the ALPN offer"
      | some code =>
          if isCertificateAlertCode code then
            .certificateRefused s!"TLS certificate refusal (close code {code})"
          else if code == 0x100 then
            .closed
          else
            .handshakeFailed s!"TLS handshake refusal (close code {code})"
      | none =>
          match cause.toTlsError with
          | some .alpnNotNegotiated => .alpnRefused "ALPN was not negotiated"
          | some (.localTransportParametersInvalid _) =>
              .invalidConfiguration "local QUIC transport parameters are structurally invalid"
          | some .cipherSuiteNotAllowed =>
              .handshakeFailed "no offered cipher suite is allowed"
          | _ => .tls cause

/-- Classify a pure QUIC TLS refusal (as carried by `DriverError.engine (.tls …)`). -/
def ofQuicTlsError (cause : Quic.TlsError) : Error :=
  match cause with
  | .alpnNotNegotiated => .alpnRefused "ALPN was not negotiated"
  | .localTransportParametersInvalid _ =>
      .invalidConfiguration "local QUIC transport parameters are structurally invalid"
  | .cipherSuiteNotAllowed => .handshakeFailed "no offered cipher suite is allowed"
  | .handshake inner => .handshakeFailed (reprStr inner)
  | other => .handshakeFailed (reprStr other)

private def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

/-- A one-line description of a connection close record, carrying no connection secrets. -/
def closeDetail (info : Quic.Connection.Engine.CloseInfo) : String :=
  let reason := String.fromUTF8? (ByteArray.mk info.reason.toArray)
  let rendered := match reason with
    | some text => text
    | none => s!"<{info.reason.length} reason octets>"
  let source := match info.source with
    | .local => "local"
    | .peer => "peer"
    | .idleTimeout => "idle timeout"
    | .transportError => "transport error"
  if rendered.isEmpty then s!"{source} close, code {info.errorCode}"
  else s!"{source} close, code {info.errorCode}: {rendered}"

/-- Map a driver refusal to a typed adapter error, classifying TLS, ALPN, certificate, idle
timeout, cancellation, deadline and stream reset/stop codes. -/
def ofDriver (cause : QuicDriver.DriverError) : Error :=
  match cause with
  | .tls inner => ofTlsError inner
  | .engine (.tls inner) => ofQuicTlsError inner
  | .engine (.handshake inner) => .handshakeFailed (reprStr inner)
  | .engine .connectionClosed => .connectionClosed 0 "connection closed"
  | .transport inner => .transportFailed (netErrorText inner)
  | .handleClosed => .closed
  | .streamClosed => .closed
  | .streamReset code => .streamReset code
  | .streamStopped code => .stopSending code
  | .invalidConfiguration reason => .invalidConfiguration reason
  | .wrongLane => .wrongLane
  | .cancelled => .streamCancelled
  | .deadline => .deadline
  | .idleTimeout => .idleTimeout
  | other => .driver other

/-- Map a driver refusal while a connection close record is available: an engine close adopts
the close record's code mapping instead of the generic `connectionClosed`. -/
def ofDriverWithClose (cause : QuicDriver.DriverError)
    (closeInfo : Option Quic.Connection.Engine.CloseInfo) : Error :=
  match cause, closeInfo with
  | .engine .connectionClosed, some info =>
      if info.source == Quic.Connection.Engine.CloseSource.idleTimeout then .idleTimeout
      else ofCloseCode info.errorCode (closeDetail info)
  | _, _ => ofDriver cause

/-- Whether the error is a typed cancellation or deadline, useful to callers distinguishing the
two from a protocol refusal. -/
def isCancelled : Error → Bool
  | .streamCancelled => true
  | _ => false

/-- Whether the error is the caller's explicit per-request deadline. -/
def isDeadline : Error → Bool
  | .deadline => true
  | _ => false

end Error

instance : ToString Error := ⟨Error.describe⟩

end TransportQuic

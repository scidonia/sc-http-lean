/-
  Why one WebSocket operation did not complete.

  The classes are the layer's own. A failure below the frame layer keeps the transport's typed
  cause at `.transport`, so a caller can still distinguish a deadline, a cancellation, a
  receive failure, and a TLS refusal. A peer or handshake violation is `.protocol`, a message
  past the configured byte bound is `.messageLimit`, a fragmented message past the configured
  fragment count is `.fragmentLimit`, and a second concurrent receive is `.busy`.

  An operation that fails while releasing its carrier keeps both causes: `cleanupFailed` holds
  the failure that ended the operation and the transport's typed release failure. The class
  predicates read through it, so a protocol refusal whose release also failed still reports
  both `.isProtocol` and `.isTransport`.
-/
import TransportLeanin.Error

namespace WebSocketLeanin

/-- Why one WebSocket operation did not complete. -/
inductive Error where
  /-- The HTTP carrier below, with its own constructor intact. -/
  | transport (cause : TransportLeanin.Error)
  /-- The peer's bytes, or its handshake response, broke RFC 6455 or this client's rules. -/
  | protocol (message : String)
  /-- A message passed the configured bound; `bound` is that bound. -/
  | messageLimit (bound : Nat)
  /-- A fragmented message passed the configured fragment count; `bound` is that count. -/
  | fragmentLimit (bound : Nat)
  /-- A receive is already in progress. This is a local admission refusal: the running receive
  keeps the carrier, and the refused call does not touch it. -/
  | busy
  /-- The operation failed and releasing the carrier after it also failed. `operation` is the
  failure that ended the operation; `cleanup` is the release failure kept typed, so neither
  cause replaces the other. -/
  | cleanupFailed (operation : Error) (cleanup : TransportLeanin.Error)
deriving Repr, BEq

/-- The error as one line, keeping the transport's class visible. -/
def Error.toString : Error → String
  | .transport cause => "transport: " ++ TransportLeanin.Error.toString cause
  | .protocol message => "protocol: " ++ message
  | .messageLimit bound => s!"message limit: {bound}"
  | .fragmentLimit bound => s!"fragment limit: {bound}"
  | .busy => "busy: a receive is already in progress"
  | .cleanupFailed operation cleanup =>
      Error.toString operation ++ "; releasing the carrier failed: "
        ++ TransportLeanin.Error.toString cleanup

instance : ToString Error := ⟨Error.toString⟩

/-- Whether the failure is the local concurrent-receive refusal. -/
def Error.isBusy : Error → Bool
  | .busy => true
  | _ => false

/-- Whether the failure is a protocol or handshake refusal. -/
def Error.isProtocol : Error → Bool
  | .protocol _ => true
  | .cleanupFailed operation _ => operation.isProtocol
  | _ => false

/-- Whether the failure is the message-bound refusal. -/
def Error.isMessageLimit : Error → Bool
  | .messageLimit _ => true
  | .cleanupFailed operation _ => operation.isMessageLimit
  | _ => false

/-- Whether the failure is the fragmented-message fragment-count refusal. -/
def Error.isFragmentLimit : Error → Bool
  | .fragmentLimit _ => true
  | .cleanupFailed operation _ => operation.isFragmentLimit
  | _ => false

/-- Whether the failure came from the HTTP carrier below. A compound failure always does,
because its cleanup cause is a transport failure. -/
def Error.isTransport : Error → Bool
  | .transport _ => true
  | .cleanupFailed _ _ => true
  | _ => false

/-- Whether the carrier stopped because the caller's stop token was set. -/
def Error.isCancelled : Error → Bool
  | .transport cause => TransportLeanin.Error.isCancelled cause
  | .cleanupFailed operation cleanup =>
      operation.isCancelled || TransportLeanin.Error.isCancelled cleanup
  | _ => false

/-- Whether the carrier read's relative bound expired. -/
def Error.isDeadlineExpired : Error → Bool
  | .transport cause => TransportLeanin.Error.isDeadlineExpired cause
  | .cleanupFailed operation cleanup =>
      operation.isDeadlineExpired || TransportLeanin.Error.isDeadlineExpired cleanup
  | _ => false

end WebSocketLeanin

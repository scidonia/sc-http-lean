/-
  Why one WebSocket operation did not complete.

  The classes are the layer's own. A failure below the frame layer keeps the transport's typed
  cause at `.transport`, so a caller can still distinguish a deadline, a cancellation, a
  receive failure, a TLS refusal, and a connection or URL refusal. A peer or handshake violation
  is `.protocol`, a message past the configured byte bound is `.messageLimit`, a fragmented
  message past the configured fragment count is `.fragmentLimit`, and a conflicting local
  operation — another receive or application send in progress, or a committed close handshake —
  refuses a new receive, send, or close with `.busy`.

  An operation that fails while releasing its carrier keeps both causes: `cleanupFailed` holds
  the failure that ended the operation and the transport's typed release failure. The class
  predicates read through it, so a protocol refusal whose release also failed still reports both
  `.isProtocol` and `.isTransport`.
-/
import TransportStd.Error

namespace WebSocketStd

/-- Why one WebSocket operation did not complete. -/
inductive Error where
  /-- The HTTP carrier below, with its own constructor intact. -/
  | transport (cause : TransportStd.Error)
  /-- The peer's bytes, or its handshake response, broke RFC 6455 or this client's rules. -/
  | protocol (message : String)
  /-- A message passed the configured bound; `bound` is that bound. -/
  | messageLimit (bound : Nat)
  /-- A fragmented message passed the configured fragment count; `bound` is that count. -/
  | fragmentLimit (bound : Nat)
  /-- A conflicting local operation owns the client: another receive or application send is in
  progress, or the close handshake has committed. This is a local admission refusal: the refused
  call does not encode a frame, touch the carrier, or change the client's state. A receive or send
  refused because another such operation is in progress can be retried once that operation
  finishes; an application send refused because the close handshake has committed cannot proceed on
  this client. -/
  | busy
  /-- The operation failed and releasing the carrier after it also failed. `operation` is the
  failure that ended the operation; `cleanup` is the release failure kept typed, so neither
  cause replaces the other. -/
  | cleanupFailed (operation : Error) (cleanup : TransportStd.Error)
deriving Repr, BEq

/-- The error as one line, keeping the transport's class visible. -/
def Error.toString : Error → String
  | .transport cause => "transport: " ++ TransportStd.Error.toString cause
  | .protocol message => "protocol: " ++ message
  | .messageLimit bound => s!"message limit: {bound}"
  | .fragmentLimit bound => s!"fragment limit: {bound}"
  | .busy => "busy: a conflicting local operation is in progress"
  | .cleanupFailed operation cleanup =>
      Error.toString operation ++ "; releasing the carrier failed: "
        ++ TransportStd.Error.toString cleanup

instance : ToString Error := ⟨Error.toString⟩

/-- Whether a carrier failure is the caller's cancellation. -/
private def cancelled (cause : TransportStd.Error) : Bool :=
  match cause with
  | .cancelled => true
  | _ => false

/-- Whether a carrier failure is the exchange's expired deadline. -/
private def expired (cause : TransportStd.Error) : Bool :=
  match cause with
  | .deadlineExpired => true
  | _ => false

/-- Whether the failure is the local conflicting-operation refusal. -/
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

/-- Whether the carrier stopped because the caller's cancellation handle was signalled. -/
def Error.isCancelled : Error → Bool
  | .transport cause => cancelled cause
  | .cleanupFailed operation cleanup => operation.isCancelled || cancelled cleanup
  | _ => false

/-- Whether the carrier read's relative bound expired. -/
def Error.isDeadlineExpired : Error → Bool
  | .transport cause => expired cause
  | .cleanupFailed operation cleanup => operation.isDeadlineExpired || expired cleanup
  | _ => false

end WebSocketStd

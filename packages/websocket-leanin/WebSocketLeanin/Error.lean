/-
  Why one WebSocket operation did not complete.

  The classes are the layer's own. A failure below the frame layer keeps the transport's typed
  cause at `.transport`, so a caller can still distinguish a deadline, a cancellation, a
  receive failure, and a TLS refusal. A peer or handshake violation is `.protocol`, a message
  past the configured byte bound is `.messageLimit`, a fragmented message past the configured
  fragment count is `.fragmentLimit`, and a local admission refusal — a second concurrent
  receive, a close while a receive or application write is active or already committed, or an
  application send while this side's close is in flight — is `.busy`. An application send after
  the close has ended reports the existing closed transport error.

  An operation that fails while releasing its carrier keeps both causes: `cleanupFailed` holds
  the failure that ended the operation and the transport's typed release failure. The class
  predicates read through it, so a protocol refusal whose release also failed still reports
  both `.isProtocol` and `.isTransport`.
-/
import LeanIn.Net.Error
import TransportLeanin.Error

namespace WebSocketLeanin

/-- The byte-stream view's error channel, shaped on the ordinary carrier's `LeanIn.Net.Error`
with the seven `LeanIn.Net.Error` constructors kept verbatim and the WebSocket layer's four
typed variants added.

`.connect`, `.dns`, `.deadline`, `.cancelled`, `.busy`, `.closed` and `.io` carry the plain
carrier shape, so a consumer matching that channel keeps the same constructors. `dns` and `io`
are shape-parity constructors: the view does not produce them today, because every failure below
the frame layer keeps the `TransportLeanin.Error` cause at `.transport`. `StreamError.toNetError`
is the stated fold for consumers that need the plain `LeanIn.Net.Error` channel. -/
inductive StreamError where
  /-- A connection could not be established; the message is the carrier's description. This is
  the plain `LeanIn.Net.Error` shape; the view reports connection failures at `.transport`. -/
  | connect (message : String)
  /-- A name could not be resolved; the message is the resolver's description. This is a
  shape-parity constructor the view does not produce today. -/
  | dns (message : String)
  /-- A read or write deadline expired. -/
  | deadline
  /-- The caller explicitly cancelled the operation; this is not a deadline. -/
  | cancelled
  /-- A second reader or writer was refused, or the connection was already claimed. -/
  | busy
  /-- The connection, its read slot, or the carrier loop that owns it is closed. -/
  | closed
  /-- The carrier's I/O layer failed; the message is that layer's description. This is a
  shape-parity constructor the view does not produce today. -/
  | io (message : String)
  /-- The peer's bytes, or its handshake response, broke RFC 6455 or this client's rules. -/
  | protocol (message : String)
  /-- A message passed the configured bound; `bound` is that bound. -/
  | messageLimit (bound : Nat)
  /-- A fragmented message passed the configured fragment count; `bound` is that count. -/
  | fragmentLimit (bound : Nat)
  /-- The failure below the frame layer, with its `TransportLeanin.Error` cause intact. -/
  | transport (cause : TransportLeanin.Error)
deriving Repr, BEq

/-- The stream error as one line, naming its class and detail. -/
def StreamError.toString : StreamError → String
  | .connect message => "connect: " ++ message
  | .dns message => "dns: " ++ message
  | .deadline => "deadline: the operation's deadline expired"
  | .cancelled => "cancelled: the operation was cancelled"
  | .busy => "busy: a conflicting local operation is in progress"
  | .closed => "closed: the connection is closed"
  | .io message => "io: " ++ message
  | .protocol message => "protocol: " ++ message
  | .messageLimit bound => s!"message limit: {bound}"
  | .fragmentLimit bound => s!"fragment limit: {bound}"
  | .transport cause => "transport: " ++ TransportLeanin.Error.toString cause

instance : ToString StreamError := ⟨StreamError.toString⟩

/-- Fold a stream error onto the ordinary carrier's plain `LeanIn.Net.Error` channel for a
consumer that needs that shape. The plain `LeanIn.Net.Error` constructors — `.connect`, `.dns`,
`.deadline`, `.cancelled`, `.busy`, `.closed` and `.io` — pass through verbatim. The typed
WebSocket variants become `.io`: `.protocol message` carries the raw message; `.messageLimit
bound` carries `"message limit: <bound>"`; `.fragmentLimit bound` carries `"fragment limit:
<bound>"`; and `.transport cause` carries the rendered `TransportLeanin.Error.toString cause`. -/
def StreamError.toNetError : StreamError → LeanIn.Net.Error
  | .connect message => .connect message
  | .dns message => .dns message
  | .deadline => .deadline
  | .cancelled => .cancelled
  | .busy => .busy
  | .closed => .closed
  | .io message => .io message
  | .protocol message => .io message
  | .messageLimit bound => .io s!"message limit: {bound}"
  | .fragmentLimit bound => .io s!"fragment limit: {bound}"
  | .transport cause => .io (TransportLeanin.Error.toString cause)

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
  /-- A local admission refusal: an operation that cannot be admitted now. A second concurrent
  receive, a close while a receive or application write is active, and a close after this side's
  close already committed report this refusal without encoding, carrier I/O, or a failed state,
  leaving the carrier untouched; a second receive or a close refused while another operation is
  active is retryable after that operation ends. An application send while this side's close is in
  flight (committed but the client has not ended) reports local `.busy`; once the close has ended,
  a send reports the existing closed transport error. -/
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
  | .busy => "busy: a conflicting local operation is in progress"
  | .cleanupFailed operation cleanup =>
      Error.toString operation ++ "; releasing the carrier failed: "
        ++ TransportLeanin.Error.toString cleanup

instance : ToString Error := ⟨Error.toString⟩

/-- Map a message-level failure onto the byte-stream view's `StreamError` channel.

`.busy` stays `.busy`; `.protocol`, `.messageLimit` and `.fragmentLimit` pass through verbatim;
`.transport cause` becomes `.cancelled` when the transport cause is a cancellation and
`.deadline` when it is an expired deadline, and stays `.transport cause` for every other cause.
`.cleanupFailed operation cleanup` maps its `operation` cause alone: the release failure is
reported on the message-level channel, where `Error.cleanupFailed` keeps both causes. -/
def Error.toStreamError : Error → StreamError
  | .busy => .busy
  | .protocol message => .protocol message
  | .messageLimit bound => .messageLimit bound
  | .fragmentLimit bound => .fragmentLimit bound
  | .transport cause =>
      if cause.isCancelled then .cancelled
      else if cause.isDeadlineExpired then .deadline
      else .transport cause
  | .cleanupFailed operation _ => Error.toStreamError operation

/-- Whether the failure is the local admission refusal (receive, send, or close). -/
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

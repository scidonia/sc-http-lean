/-
  The RFC 6455 client over one taken-over `TransportLeanin` carrier.

  The upgrade is an ordinary HTTP exchange: the request carries `Upgrade: websocket`, the
  transport renders the generated `Connection: Upgrade`, and only a `101` whose accept, upgrade,
  and connection fields validate is accepted. `Stream.takeover?` then transfers the open carrier
  with the exact bytes already read after the head, which are this client's first frame input.

  Every read and write after the handoff is the `Takeover`'s, so `receive?` reads under the
  caller's captured `Controls`; the additive `receiveWith?` applies a `ReceiveControls` — a stop
  token and a relative budget measured at the receive's invocation — to one receive instead.
  The additive `receiveBatch?`/`receiveBatchWith?` drain already-buffered complete messages under
  one read admission, and `receiveView?`/`receiveViewWith?` deliver a borrowed `MessageView`.
  Outbound application sends fragment at `Config.outboundFragmentBytes` (zero keeps one frame),
  check `Config.maxOutboundMessageBytes` as a nonterminal refusal before encoding or writing, and
  write the encoded frames as one carrier write.
  Frames are decoded by the shared `Http.WebSocket` codec, and the pure message layer is
  `Http.WebSocket.Message`: input
  accumulation, fragmentation sequencing, the message and fragment bounds — the latter also
  bounding empty fragments — judged from each frame's header before its payload is decoded or
  even awaited, UTF-8 validation over the joined text, and the reassembly that completes a
  message. This module owns the carrier-facing part: ping-to-pong, the single-receiver admission,
  the serialized write admission every carrier frame passes through, the close handshake, and the
  transport and protocol error channel.

  The module also exposes test-only seams, which are not supported public API and which no
  production path may call: `WebSocketLeanin.InternalTesting.clientFromTakeover` builds a client
  over a supplied `Takeover` after the same initialization `connect` performs, and
  `WebSocketLeanin.InternalTesting.finalizeUpgradeFailure` reports an upgrade refusal through the
  same finalizer `connect` uses, for a supplied `Stream`. A check uses them to drive the frame
  layer over a carrier it built, and to drive the refusal path with a stream whose close fails.
-/
import Http.Value
import Http.WebSocket.Base64
import Http.WebSocket.ByteView
import Http.WebSocket.Frame
import Http.WebSocket.Handshake
import Http.WebSocket.Message
import Http.WebSocket.SendQueue
import Http.WebSocket.Session
import Std.Sync.Mutex
import TransportLeanin
import WebSocketLeanin.Config
import WebSocketLeanin.Error

namespace WebSocketLeanin

open Http

/-- This package's carved error channel. -/
abbrev EA := LeanIn.Task.EAsync Error

/-- One application message or close observation, from the shared pure message layer. A close's
`code` is the peer's wire code when it sent one. -/
abbrev Message := Http.WebSocket.Message

/-- The controls one `receiveWith?`/`receiveBatchWith?`/`Socket.readWithView?` call applies to its
receive.

`stop` is the caller's token for this receive: setting it ends a parked carrier read as a
cancellation, not as a peer close. `readDeadline` is the relative budget for the whole receive,
measured on the carrier's captured clock at the receive's invocation, before its admission and
before any prefetched or buffered frame is handled, and shared by every later read and frame
handoff, so an answered ping consumes the same budget rather than restarting it; a spent or
sub-millisecond remainder — even with the message already buffered — is the typed transport
deadline. `none` means the receive has no relative bound. Both outcomes release this receive's
admission and leave the client and carrier usable. -/
structure ReceiveControls where
  /-- The caller's stop token for this receive. -/
  stop : LeanIn.Task.Task Unit
  /-- The relative budget for this receive, or `none` for no relative bound. -/
  readDeadline : Option Std.Time.Millisecond.Offset := none

private structure State where
  /-- The canonical pure session state driving this client's decisions. -/
  session : Http.WebSocket.Session.State := {}
  /-- The join cell paired with each parked write waiter token, in admission order. -/
  waiterCells : List (Http.WebSocket.Session.WaiterToken × LeanIn.Task.Join Unit) := []

/-- A WebSocket client over one taken-over HTTP carrier. -/
structure Client where
  private mk ::
  private takeover : TransportLeanin.Takeover
  private state : Std.Mutex State
  /-- The message byte and fragment-count bounds. -/
  private bounds : Http.WebSocket.Message.Bounds
  /-- The total close-handshake wait budget, or `none` for an unbounded wait. -/
  private closeTimeout : Option Std.Time.Millisecond.Offset
  /-- The outbound queue configuration for the additive batch and mailbox send paths. -/
  private writeQueue : SendQueueConfig
  /-- The outbound application fragment payload bound; zero sends one frame. -/
  private outboundFragmentBytes : Nat
  /-- The outbound application message payload bound, or `none` when unbounded. -/
  private maxOutboundMessageBytes : Option Nat
  /-- The largest chunk `Socket.write` sends in one binary message. -/
  private writeChunkBytes : Nat

/-! ## Small lifts and state transitions -/

/-- Lift an `IO` action into this client's error channel.

Mapping note: the lift is the library `EAsync.ofAsync (Async.ofIO action)` form; it steps the `IO`
action in the caller's `Task.Ctx` verbatim and wraps its result in the channel's `ok`, with no
`awaitOp` context synthesized, so the step's cancellation token and routes stay the caller's own. An
`IO.Error` thrown by the action propagates out of the step as before, not into the typed `Error`
channel. -/
private def liftIO {α : Type} (action : IO α) : EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

/-- Run one carrier operation and keep its own typed constructor below `.transport`.

Mapping note: the hand-written CPS constructor
`⟨fun k ctx => action.step (fun result ctx' => k (match result with ...) ctx') ctx⟩` is replaced
by the library's `EAsync.ofAsync` lift and a do-block that maps the inner result: `ofAsync action`
steps the carrier action in the caller's `Task.Ctx` verbatim and wraps the
`Except TransportLeanin.Error α` as the outer value, and the match maps a `.error cause` onto
`.error (.transport cause)`. The library lift is used rather than a machine `awaitOp` because the
carrier operations may be owner-bound (`PinnedClient` steps compare the step's owner capability
and identity) and `awaitOp` synthesizes an ownerless context. -/
private def liftTransport {α : Type} (action : TransportLeanin.EA α) : EA α := do
  match ← LeanIn.Task.EAsync.ofAsync action with
  | .ok value => pure value
  | .error cause => throw (.transport cause)

private def sessionPolicy : Http.WebSocket.Session.Policy :=
  Http.WebSocket.Session.Policy.ordered

private def readSession (client : Client) : IO Http.WebSocket.Session.State :=
  client.state.atomically do
    return (← get).session

private def updateSession (client : Client)
    (change : Http.WebSocket.Session.State → Http.WebSocket.Session.State) : IO Unit :=
  client.state.atomically do
    let current ← get
    set { current with session := change current.session }

private def appendPending (client : Client) (bytes : ByteArray) : IO Unit :=
  updateSession client fun state => state.appendPending bytes

/-- Record a ping payload whose pong still has to be written. -/
private def recordDeferredPong (client : Client) (payload : ByteArray) : IO Unit :=
  updateSession client fun state => state.recordDeferredPong payload

/-- Clear the deferred pong after its frame has been written. -/
private def clearDeferredPong (client : Client) : IO Unit :=
  updateSession client fun state => state.clearDeferredPong

/-- When the pump-top budget check expires and the leading pending frame is already a complete
ping, record its payload as the deferred pong and consume that frame, so a later receive resumes
the pong instead of losing it. A frame that is not a complete ping is left pending. -/
private def deferPendingPing (client : Client) : IO Unit :=
  updateSession client (Http.WebSocket.Session.State.deferPendingPing sessionPolicy)

/-- Record that the frame layer ended: this side closed, the carrier ended, or a failure ended
the client. -/
private def markEnded (client : Client) (peer : Bool) : IO Unit :=
  client.state.atomically do
    let current ← get
    let result := Http.WebSocket.Session.markEnded sessionPolicy current.session peer
    set { current with session := result.state }

/-- Record that the carrier's release completed. -/
private def markClosed (client : Client) : IO Unit :=
  client.state.atomically do
    let current ← get
    let result := Http.WebSocket.Session.markClosed sessionPolicy current.session
    set { current with session := result.state }

private def markFailed (client : Client) : IO Unit :=
  client.state.atomically do
    let current ← get
    let result := Http.WebSocket.Session.markFailed sessionPolicy current.session
    set { current with session := result.state }

private def admitRead (client : Client) : IO (Except Error Bool) :=
  client.state.atomically do
    let current ← get
    match Http.WebSocket.Session.admitRead current.session with
    | .ended _ => return .ok false
    | .busy => return .error .busy
    | .admitted session =>
        set { current with session }
        return .ok true

private def releaseRead (client : Client) : IO Unit :=
  updateSession client Http.WebSocket.Session.releaseRead

/-- The error a send reports after the frame layer has ended. -/
private def closedError : Error :=
  .transport (.receiveFailed "the websocket client is closed")

/-- Map a session failure class onto this client's error channel. -/
private def failureError : Http.WebSocket.Session.Failure → Error
  | .protocol message => .protocol message
  | .messageLimit bound => .messageLimit bound
  | .fragmentLimit bound => .fragmentLimit bound
  | .busy => .busy
  | .closed => closedError
  | .cancelled => .transport (.protocolFailed .cancelled)
  | .deadlineExpired => .transport (.protocolFailed .deadlineExpired)
  | .transport message => .transport (.receiveFailed message)

/-- Reserve one application send: refuse after the frame layer ended with the existing closed error,
refuse after a close committed with the local `.busy` refusal, and otherwise count the pending send
so close admission stays refused until it finishes. -/
private def reserveApplicationWrite (client : Client) : IO (Except Error Unit) := do
  client.state.atomically do
    let current ← get
    match Http.WebSocket.Session.admitApplicationWrite sessionPolicy current.session with
    | .refused failure => return .error (failureError failure)
    | .admitted session =>
        set { current with session }
        return .ok ()

/-- Release the application-send reservation after the send's write completed or failed. -/
private def releaseApplicationWrite (client : Client) : IO Unit := do
  client.state.atomically do
    let current ← get
    let result :=
      Http.WebSocket.Session.releaseApplicationWrite sessionPolicy current.session
    set { current with session := result.state }

/-- What acquiring the carrier write slot did. -/
private inductive WriteAdmission where
  | acquired
  | ended
  | parked (token : Http.WebSocket.Session.WaiterToken)

/-- The current step's own route, for delivering a slot handover as an item on the firing worker's
queue. -/
private def currentPush : EA (LeanIn.Task.Item → BaseIO Unit) :=
  ⟨fun k ctx => k (.ok ctx.resume) ctx⟩

/-- Park on a join cell without blocking the carrier thread. -/
private def awaitJoinCell (cell : LeanIn.Task.Join Unit) : EA Unit :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx (fun () ctx' => k (.ok ()) ctx')⟩

/-- Take the join cell paired with a waiter token when the slot is handed over. -/
private def takeWaiterCell (client : Client)
    (token : Http.WebSocket.Session.WaiterToken) : IO (Option (LeanIn.Task.Join Unit)) :=
  client.state.atomically do
    let current ← get
    let found? := (current.waiterCells.find? (fun entry => entry.1 == token)).map (·.2)
    set { current with
      waiterCells := (current.waiterCells.filter (fun entry => entry.1 != token)) }
    return found?

/-- Resolve the join cell of the waiter token whose turn starts now, if any. -/
private def resolveWaiter (client : Client)
    (token? : Option Http.WebSocket.Session.WaiterToken) : EA Unit := do
  match token? with
  | none => pure ()
  | some token =>
      match ← liftIO (takeWaiterCell client token) with
      | none => pure ()
      | some cell =>
          let push ← currentPush
          liftIO (LeanIn.Task.Join.resolveFirst cell push ())

/-- Hand the write slot to the oldest waiting computation, or clear it when none waits. -/
private def releaseWriteSlot (client : Client) : EA Unit := do
  let next? ← liftIO (client.state.atomically do
    let current ← get
    let result := Http.WebSocket.Session.releaseWriteSlot current.session
    set { current with session := result.state }
    return result.nextWaiter)
  resolveWaiter client next?

/-- Acquire the one carrier write slot, waiting in admission order without blocking the carrier
thread. A slot acquired after the frame layer ended is released again and reported closed. -/
private def acquireWriteSlot (client : Client) : EA Unit := do
  let cell ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let outcome ← liftIO (client.state.atomically do
    let current ← get
    match Http.WebSocket.Session.acquireWriteSlot current.session with
    | .ended _ => return WriteAdmission.ended
    | .acquired session =>
        set { current with session }
        return WriteAdmission.acquired
    | .parked session token =>
        set { current with
          session := session,
          waiterCells := current.waiterCells ++ [(token, cell)] }
        return WriteAdmission.parked token)
  match outcome with
  | .acquired => pure ()
  | .ended => throw closedError
  | .parked _ =>
      awaitJoinCell cell
      let decision ← liftIO (client.state.atomically do
        let current ← get
        let decision := Http.WebSocket.Session.resumeParkedWrite current.session
        set { current with session := decision.state }
        return decision)
      match decision.admitted with
      | true => pure ()
      | false =>
          resolveWaiter client decision.releasedTo
          throw closedError

/-- Release the taken-over carrier, recording success. A release failure is returned as a value
so the caller can report it beside the failure that ended the operation; a transport failure
thrown by the release is returned the same way. The carrier's own close is retryable, so a
second `close` may reserve the release again. -/
private def releaseCarrier (client : Client) : EA (Option TransportLeanin.Error) := do
  let outcome ←
    try
      liftTransport (TransportLeanin.Takeover.close client.takeover)
    catch error =>
      pure (some (match error with
        | .transport cause => cause
        | other => .cleanupFailed (Error.toString other)))
  match outcome with
  | some cleanup => pure (some cleanup)
  | none => do
      liftIO (markClosed client)
      pure none

/-- The failure to report: `error` alone, or both causes when releasing the carrier also failed. -/
private def withCleanup (error : Error) (cleanup : Option TransportLeanin.Error) : Error :=
  match cleanup with
  | some cause => .cleanupFailed error cause
  | none => error

/-- Mark the client failed, release its carrier, and report the failure together with a failed
release rather than replacing either cause. -/
private def failWith {α : Type} (client : Client) (error : Error) : EA α := do
  liftIO (markFailed client)
  let cleanup ← releaseCarrier client
  throw (withCleanup error cleanup)

private def failProtocol {α : Type} (client : Client) (message : String) : EA α :=
  failWith client (.protocol message)

/-! ## Sending one client frame -/

private def describeFrameError : Http.WebSocket.FrameError → String
  | error => reprStr error

/-- Encode and write one frame over the carrier, converting a transport write failure to a value
until the caller has released the write slot. -/
private def encodeAndWrite (client : Client) (frame : Http.WebSocket.Frame) :
    EA (Except Error (Option TransportLeanin.Error)) := do
  let mask ← liftIO (IO.getRandomBytes 4)
  match Http.WebSocket.encode mask frame with
  | .error error => pure (.error (.protocol (describeFrameError error)))
  | .ok bytes =>
      try
        liftTransport (TransportLeanin.Takeover.write client.takeover bytes)
        pure (.ok none)
      catch error =>
        match error with
        | .transport cause => pure (.ok (some cause))
        | other => pure (.error other)

/-- Encode and write one frame while holding the carrier write slot, releasing the slot on every
success, refusal and failure. -/
private def writeFrameWithSlot (client : Client) (frame : Http.WebSocket.Frame) :
    EA (Except Error (Option TransportLeanin.Error)) := do
  acquireWriteSlot client
  let outcome ←
    try
      encodeAndWrite client frame
    catch error =>
      releaseWriteSlot client
      throw error
  releaseWriteSlot client
  pure outcome

/-- Apply the terminal treatment of a frame write: a protocol encoding refusal or a transport write
failure ends the client, releases the carrier, and keeps both causes when the release fails. -/
private def finishFrameWrite (client : Client)
    (outcome : Except Error (Option TransportLeanin.Error)) : EA Unit := do
  match outcome with
  | .ok none => pure ()
  | .ok (some cause) =>
      liftIO (markFailed client)
      let cleanup ← releaseCarrier client
      throw (withCleanup (.transport cause) cleanup)
  | .error error =>
      liftIO (markFailed client)
      let cleanup ← releaseCarrier client
      throw (withCleanup error cleanup)

/-- Encode one application message's frames with a fresh four-octet mask key per frame and batch
them into one owned buffer. Encoding a refusal is reported as a typed protocol error. -/
private def encodeApplicationFrames (frames : Array Http.WebSocket.Frame) :
    EA (Except Error ByteArray) := do
  let mut pairs : Array (ByteArray × Http.WebSocket.Frame) := #[]
  for frame in frames do
    let mask ← liftIO (IO.getRandomBytes 4)
    pairs := pairs.push (mask, frame)
  match Http.WebSocket.encodeBatch pairs with
  | .error error => pure (.error (.protocol (describeFrameError error)))
  | .ok bytes => pure (.ok bytes)

/-- Write already-encoded bytes over the carrier, converting a transport write failure to a value
until the caller has released the write slot. -/
private def writeBytesRaw (client : Client) (bytes : ByteArray) :
    EA (Except Error (Option TransportLeanin.Error)) := do
  try
    liftTransport (TransportLeanin.Takeover.write client.takeover bytes)
    pure (.ok none)
  catch error =>
    match error with
    | .transport cause => pure (.ok (some cause))
    | other => pure (.error other)

/-- Encode an application message's frames and write their concatenated bytes as one carrier
write while holding the carrier write slot, releasing the slot on every success, refusal and
failure. -/
private def writeApplicationFramesWithSlot (client : Client)
    (frames : Array Http.WebSocket.Frame) :
    EA (Except Error (Option TransportLeanin.Error)) := do
  acquireWriteSlot client
  let outcome ←
    try
      let encoded ← encodeApplicationFrames frames
      match encoded with
      | .error error => pure (.error error)
      | .ok bytes => writeBytesRaw client bytes
    catch error =>
      releaseWriteSlot client
      throw error
  releaseWriteSlot client
  pure outcome

/-- Refuse an outbound application message whose payload octets exceed the configured
`Config.maxOutboundMessageBytes`, before admission, encoding, or carrier write. The refusal is the
typed `Error.messageLimit bound` and leaves the client and carrier usable. -/
def checkOutboundMessageLimit (client : Client) (payloadBytes : Nat) : EA Unit := do
  match client.maxOutboundMessageBytes with
  | none => pure ()
  | some bound =>
      if payloadBytes > bound then
        throw (.messageLimit bound)
      else
        pure ()

/-- Write one application message through the serialized carrier write admission. The payload
limit is checked first as a nonterminal local refusal, then admission checks the closed and
local-close states atomically, the message is fragmented at the configured bound, each frame is
masked with a fresh key, and the encoded frames travel as one carrier write under the slot. -/
private def sendApplicationPayload (client : Client)
    (kind : Http.WebSocket.OutboundKind) (payload : ByteArray) : EA Unit := do
  checkOutboundMessageLimit client payload.size
  match ← liftIO (reserveApplicationWrite client) with
  | .error error => throw error
  | .ok () =>
      let frames := Http.WebSocket.fragmentOutbound kind payload client.outboundFragmentBytes
      let outcome? : Except Error (Except Error (Option TransportLeanin.Error)) ←
        try
          let outcome ← writeApplicationFramesWithSlot client frames
          pure (.ok outcome)
        catch error =>
          pure (.error error)
      liftIO (releaseApplicationWrite client)
      match outcome? with
      | .error error => throw error
      | .ok outcome => finishFrameWrite client outcome

/-- Write one control frame (pong, close, or peer-close echo) through the same serialized write
admission. -/
private def sendControlFrame (client : Client) (frame : Http.WebSocket.Frame) : EA Unit := do
  let outcome ← writeFrameWithSlot client frame
  finishFrameWrite client outcome

/-- Admit a close: a released carrier is a no-op, an ended client retries only its release, an
active read, pending application write or committed close is the local `.busy` refusal with no
mutation, and otherwise the close commits this side's local close and read admission atomically. -/
private def admitClose (client : Client) : IO Http.WebSocket.Session.CloseAdmission := do
  client.state.atomically do
    let current ← get
    let decision := Http.WebSocket.Session.admitClose sessionPolicy current.session
    match decision with
    | .admitted session => set { current with session }
    | _ => pure ()
    return decision

/-- Map the shared session's failure class onto this client's error channel and end the carrier.
A protocol refusal behaves like any other protocol failure; a bound refusal stays a terminal bound
failure rather than becoming a protocol one. -/
private def failFailure {α : Type} (client : Client)
    (failure : Http.WebSocket.Session.Failure) : EA α :=
  failWith client (failureError failure)

/-! ## Receiving and reassembly -/

/-- A receive's relative budget, fixed at the receive's invocation on the carrier's captured
clock. -/
private structure Budget where
  /-- The instant the receive began, in monotone nanoseconds on the carrier's captured clock. -/
  origin : Nat
  /-- The whole receive's relative bound. -/
  span : Std.Time.Millisecond.Offset

/-- What remains of `budget`, in whole milliseconds, or `none` when its instant is spent or less
than a millisecond remains. The remainder is floored, so neither a carrier read nor a frame
handoff is allowed past the receive's instant. -/
private def remaining? (client : Client) (budget : Budget) :
    EA (Option Std.Time.Millisecond.Offset) := do
  let now ← liftTransport (TransportLeanin.Takeover.readOrigin? client.takeover)
  let deadline := budget.origin + budget.span.toInt.toNat * 1000000
  if now < deadline then
    let left := (deadline - now) / 1000000
    if left = 0 then
      pure none
    else
      pure (some (Std.Time.Millisecond.Offset.ofNat left))
  else
    pure none

/-- Refuse a receive whose budget is spent or below a whole millisecond. The typed transport
deadline is thrown directly, so a controlled receive releases only its admission and leaves the
client and carrier usable. -/
private def ensureWithinBudget (client : Client) (budget : Option Budget) : EA Unit := do
  match budget with
  | none => pure ()
  | some budget => do
      match ← remaining? client budget with
      | some _ => pure ()
      | none => throw (.transport (.protocolFailed .deadlineExpired))

/-- One carrier read for a receive: the takeover's captured controls for `receive?`, or a
receive's caller controls under the remaining bound of its budget for `receiveWith?`. -/
private def readCarrier (client : Client) (controls : Option ReceiveControls)
    (readDeadline : Option Std.Time.Millisecond.Offset) : EA (Option ByteArray) :=
  match controls with
  | none => liftTransport (TransportLeanin.Takeover.read? client.takeover)
  | some controls =>
      liftTransport (TransportLeanin.Takeover.readWith? client.takeover controls.stop
        readDeadline)

/-- Whether `error` is one of the receive-scoped outcomes of the caller-controlled route. A stop
and an expired receive budget release the admission and leave the client usable; the
captured-controls route keeps its terminal treatment, and every other failure still ends the
client. -/
private def receiveScoped (controls : Option ReceiveControls) (error : Error) : Bool :=
  controls.isSome && (error.isCancelled || error.isDeadlineExpired)

/-- Whether the caller's stop token for this receive is set. The captured-controls route has no
caller controls, so it is never stopped here. -/
private def stopRequested (controls : Option ReceiveControls) : EA Bool :=
  match controls with
  | none => pure false
  | some controls =>
      liftIO (BaseIO.toIO (LeanIn.Task.Cancel.isSet controls.stop.token))

/-- Consume one complete frame and apply the session's receive-path step to it. -/
private def stepReceive (client : Client) (bytes : ByteArray) (frame : Http.WebSocket.Frame) :
    IO (Except Http.WebSocket.Session.Failure Http.WebSocket.Session.ReceiveFrameAction) :=
  client.state.atomically do
    let current ← get
    let consumed := current.session.consumePending bytes.size
    match Http.WebSocket.Session.stepReceiveFrame sessionPolicy client.bounds consumed frame with
    | .error failure =>
        set { current with session := consumed }
        return .error failure
    | .ok (session, action) =>
        set { current with session }
        return .ok action

mutual

/-- Read one complete frame's worth of input, or return the message it completes.

`controls` is `none` for `receive?`'s captured controls, or the caller's controls for
`receiveWith?`; `budget` is that receive's budget, fixed at its invocation, unused on the captured
path.

The budget is measured before any buffered input is handled, so a prefetched frame — a ping to
answer, a fragment in progress, or a message already complete — cannot be delivered after the
receive's budget has passed. A buffered ping is measured again before its pong is written and
again immediately after it, before the next read. On the caller-controlled route, a pong write —
a buffered ping's or the deferred pong resumed at the top of the pump — is gated on the receive's
controls being alive: a spent budget is the typed deadline and a set stop is the typed
cancellation, both leaving the payload recorded and the client usable. When input must come from
the carrier, the read measures what is left of the budget immediately before it starts, so no
processing between reads is granted to the next read. A frame that is handled has the budget
measured again before a completed message is returned.

The leading header is validated first and the announced data length and fragment count are
measured against what the message still allows — the configured message bound and frame count for
a new message, less what a fragmented message already holds — so an oversized or over-counted
frame is refused from its header, before the payload is decoded or even awaited. A frame that
breaks the message sequence stays a protocol failure rather than becoming a bound failure. -/
private partial def pump (client : Client) (controls : Option ReceiveControls)
    (budget : Option Budget) (bufferedOnly : Bool) : EA (Option Message) := do
  let state ← liftIO (readSession client)
  if state.ended then
    return none
  match state.deferredPong with
  | some payload => do
      ensureWithinBudget client budget
      if ← stopRequested controls then
        throw (.transport (.protocolFailed .cancelled))
      sendControlFrame client { fin := true, opcode := .pong, payload := payload }
      liftIO (clearDeferredPong client)
  | none => pure ()
  try
    ensureWithinBudget client budget
  catch error =>
    match error with
    | .transport (.protocolFailed .deadlineExpired) =>
        if !bufferedOnly then
          liftIO (deferPendingPing client)
        throw error
    | _ => throw error
  match Http.WebSocket.Session.checkLeadingHeader client.bounds state .receive with
  | some failure => failFailure client failure
  | none => pure ()
  match state.pending.readyFrame? with
  | none =>
      if bufferedOnly then
        pure none
      else
        readMore client controls budget
  | some bytes =>
      match Http.WebSocket.decode bytes with
      | .error error => failProtocol client (describeFrameError error)
      | .ok (.complete frame _) => do
          match ← liftIO (stepReceive client bytes frame) with
          | .error failure => failFailure client failure
          | .ok action =>
              let delivered ← handleFrame client controls budget bufferedOnly action
              match delivered with
              | some message => do
                  ensureWithinBudget client budget
                  pure (some message)
              | none => pure none
      | .ok .incomplete =>
          if bufferedOnly then
            pure none
          else
            readMore client controls budget

/-- One carrier read under the remaining bound measured immediately before it, so time spent
handling prefetched or buffered input is charged to the receive's budget rather than granted to
the read. A clean end with no partial frame and no fragmented message closes the carrier and
reports end of stream; an end inside either is a typed transport failure. On the caller-controlled
route, a stop and an expired receive budget are rethrown without ending the client, so the receive
can be retried. -/
private partial def readMore (client : Client) (controls : Option ReceiveControls)
    (budget : Option Budget) : EA (Option Message) := do
  let readDeadline ←
    match budget with
    | none => pure none
    | some budget => do
        match ← remaining? client budget with
        | some left => pure (some left)
        | none => throw (.transport (.protocolFailed .deadlineExpired))
  let observed ←
    try
      readCarrier client controls readDeadline
    catch error =>
      if receiveScoped controls error then
        throw error
      else do
        liftIO (markFailed client)
        let cleanup ← releaseCarrier client
        throw (withCleanup error cleanup)
  match observed with
  | some bytes => do
      liftIO (appendPending client bytes)
      pump client controls budget false
  | none => do
      let state ← liftIO (readSession client)
      if state.insideMessage then
        failWith client (.transport (.receiveFailed "the carrier ended inside a message"))
      else do
        liftIO (markEnded client false)
        match ← releaseCarrier client with
        | some cause => throw (.transport cause)
        | none => pure none

private partial def handleFrame (client : Client)
    (controls : Option ReceiveControls) (budget : Option Budget)
    (bufferedOnly : Bool)
    (action : Http.WebSocket.Session.ReceiveFrameAction) : EA (Option Message) := do
  match action with
  | .answerPing payload => do
      try
        ensureWithinBudget client budget
      catch error =>
        match error with
        | .transport (.protocolFailed .deadlineExpired) =>
            liftIO (recordDeferredPong client payload)
            throw error
        | _ => throw error
      if ← stopRequested controls then do
        liftIO (recordDeferredPong client payload)
        throw (.transport (.protocolFailed .cancelled))
      sendControlFrame client { fin := true, opcode := .pong, payload := payload }
      ensureWithinBudget client budget
      pump client controls budget bufferedOnly
  | .continue => pump client controls budget bufferedOnly
  | .deliver message => pure (some message)
  | .peerClose info => do
      let echo ← liftIO (client.state.atomically do
        let current ← get
        let (session, echo) := current.session.claimPeerCloseEcho
        set { current with session }
        return echo)
      -- Echo the close with no status: a received code such as 1010 is not a client-sendable
      -- wire code, and RFC 6455 accepts a close frame without a payload.
      ensureWithinBudget client budget
      if echo then
        sendControlFrame client { fin := true, opcode := .close, payload := ByteArray.empty }
      ensureWithinBudget client budget
      liftIO (markEnded client true)
      match ← releaseCarrier client with
      | some cause => throw (.transport cause)
      | none => pure (some (.close info.code info.reason))

end

/-! ## Closing -/

/-- A fresh stop token nobody sets, for the budgeted close wait's carrier reads. -/
private def neverSetStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← LeanIn.Task.Join.new
  let token ← LeanIn.Task.Cancel.new
  pure ⟨cell, token⟩

/-- Write a recorded deferred pong once through the serialized write admission, clearing the
recorded payload only after the frame is written. -/
private def flushDeferredPong (client : Client) : EA Unit := do
  let state ← liftIO (readSession client)
  match state.deferredPong with
  | none => pure ()
  | some payload => do
      sendControlFrame client { fin := true, opcode := .pong, payload := payload }
      liftIO (clearDeferredPong client)

/-- Consume one complete frame and apply the session's close-handshake step to it. -/
private def stepClosing (client : Client) (bytes : ByteArray) (frame : Http.WebSocket.Frame) :
    IO (Except Http.WebSocket.Session.Failure Http.WebSocket.Session.CloseFrameAction) :=
  client.state.atomically do
    let current ← get
    let consumed := current.session.consumePending bytes.size
    match Http.WebSocket.Session.stepCloseFrame sessionPolicy client.bounds consumed frame with
    | .error failure =>
        set { current with session := consumed }
        return .error failure
    | .ok (session, action) =>
        set { current with session }
        return .ok action

mutual

/-- Wait for the peer's answering close frame after this side has written its own. A data frame
that arrives while the connection is ending is not delivered, but it is validated as one received
normally — text is retained by fragment and its joined payload checked as UTF-8 — and still counts
against the same message and fragment bounds; a ping is still answered. Any malformed frame is a
protocol failure, and a missing close (end of carrier, transport failure, or expired bound) is
typed after the carrier is released. A frame's header is validated, and a data frame's announced
length and fragment count are measured against the accumulated message, before the payload is
decoded, so an over-counted or oversized frame is refused from its header rather than after a
copy, and a fragmented message's accounting resets once a completed message validates.
With a `closeTimeout` budget, the budget is checked at every entry before buffered or prefetched
input is handled, so a spent or sub-millisecond remainder ends the client with the typed deadline
even when the peer's close is already buffered, and ping or pong recursion rechecks the same
total budget. -/
private partial def awaitClose (client : Client) (budget : Option Budget) : EA Unit := do
  let state ← liftIO (readSession client)
  if state.ended then
    pure ()
  else do
    match budget with
    | none => pure ()
    | some budget => do
        let left? ←
          try
            remaining? client budget
          catch error =>
            liftIO (markFailed client)
            let cleanup ← releaseCarrier client
            throw (withCleanup error cleanup)
        match left? with
        | some _ => pure ()
        | none => failWith client (.transport (.protocolFailed .deadlineExpired))
    match Http.WebSocket.Session.checkLeadingHeader client.bounds state .closeHandshake with
    | some failure => failFailure client failure
    | none => pure ()
    match state.pending.readyFrame? with
    | none => readMoreClose client budget
    | some bytes =>
        match Http.WebSocket.decode bytes with
        | .error error => failProtocol client (describeFrameError error)
        | .ok (.complete frame _) => do
            match ← liftIO (stepClosing client bytes frame) with
            | .error failure => failFailure client failure
            | .ok action =>
                match action with
                | .peerClosed _ =>
                    liftIO (markEnded client true)
                    match ← releaseCarrier client with
                    | some cause => throw (.transport cause)
                    | none => pure ()
                | .answerPing payload => do
                    sendControlFrame client { fin := true, opcode := .pong, payload := payload }
                    awaitClose client budget
                | .continue => awaitClose client budget
        | .ok .incomplete => readMoreClose client budget

/-- One carrier read while waiting for the peer's close. End of carrier before the close frame is
a typed protocol failure, because the handshake the caller asked for did not complete. With a
`closeTimeout` budget, each read is bounded by the remaining whole milliseconds of the one budget
measured at close entry, under a fresh never-set stop token; a spent or sub-millisecond remainder
and a carrier deadline both end the client through the terminal failure treatment. With no
budget, the captured `Takeover.read?` path is unchanged. -/
private partial def readMoreClose (client : Client) (budget : Option Budget) : EA Unit := do
  let observed ←
    try
      match budget with
      | none => liftTransport (TransportLeanin.Takeover.read? client.takeover)
      | some budget => do
          match ← remaining? client budget with
          | some left => do
              let stop ← liftIO neverSetStop
              liftTransport (TransportLeanin.Takeover.readWith? client.takeover stop (some left))
          | none => throw (.transport (.protocolFailed .deadlineExpired))
    catch error =>
      liftIO (markFailed client)
      let cleanup ← releaseCarrier client
      throw (withCleanup error cleanup)
  match observed with
  | some bytes => do
      liftIO (appendPending client bytes)
      awaitClose client budget
  | none => failProtocol client "the carrier ended without the peer's close frame"

end

/-! ## The public client -/

private def describeHandshakeError : Http.WebSocket.Handshake.HandshakeError → String
  | error => reprStr error

private def transportUrl? (url : Url) : Except String Url :=
  match url.scheme.toLower with
  | "ws" => .ok { url with scheme := "http" }
  | "wss" => .ok { url with scheme := "https" }
  | other => .error s!"unsupported websocket scheme: {other}"

private def upgradeHeaders? (key : String) (protocol : Option String) :
    Except String (Array Header) := do
  let upgrade ←
    match Header.of? "Upgrade" "websocket" with
    | .ok header => pure header
    | .error error => throw s!"invalid Upgrade header: {reprStr error}"
  let connection ←
    match Header.of? "Sec-WebSocket-Key" key with
    | .ok header => pure header
    | .error error => throw s!"invalid Sec-WebSocket-Key header: {reprStr error}"
  let version ←
    match Header.of? "Sec-WebSocket-Version" "13" with
    | .ok header => pure header
    | .error error => throw s!"invalid Sec-WebSocket-Version header: {reprStr error}"
  let mut headers := #[upgrade, connection, version]
  match protocol with
  | some selected =>
      let header ←
        match Header.of? "Sec-WebSocket-Protocol" selected with
        | .ok header => pure header
        | .error error => throw s!"invalid Sec-WebSocket-Protocol header: {reprStr error}"
      headers := headers.push header
  | none => pure ()
  return headers

/-- Release a stream's carrier, returning a release failure as a value so it can be reported
beside the protocol failure that ended the upgrade. A transport failure thrown by the release is
returned the same way. -/
private def releaseStream (stream : TransportLeanin.Stream) :
    EA (Option TransportLeanin.Error) := do
  try
    liftTransport (TransportLeanin.Stream.close stream)
    pure none
  catch error =>
    pure (some (match error with
      | .transport cause => cause
      | other => .cleanupFailed (Error.toString other)))

/-- Release a stream that will not be handed over and report `error` beside any release failure,
keeping both causes. Every upgrade refusal after the stream exists ends here, so one release path
decides what a refusal reports. -/
private def failUpgrade {α : Type} (stream : TransportLeanin.Stream) (error : Error) : EA α := do
  let cleanup ← releaseStream stream
  throw (withCleanup error cleanup)

/-- Build a client over a taken-over carrier: its prefetched bytes are the initial pending input,
and the configured message and fragment limits apply. This is the one construction path `connect`
and the test seam share. -/
private def fromTakeover (takeover : TransportLeanin.Takeover) (config : Config) : EA Client := do
  let state ← liftIO (Std.Mutex.new
    ({ session := Http.WebSocket.Session.State.initial takeover.prefetched } : State))
  let bounds : Http.WebSocket.Message.Bounds :=
    { maxMessageBytes := config.maxMessageBytes,
      maxMessageFragments := config.maxMessageFragments }
  pure ⟨takeover, state, bounds, config.closeTimeout, config.writeQueue,
    config.outboundFragmentBytes, config.maxOutboundMessageBytes,
    config.socketWriteChunkBytes⟩

/-- Connect to `url`, complete a validated upgrade, and take over its carrier.

`url` must name `ws` or `wss`; those map to the carrier's `http` and verified `https`. The
handshake key is 16 random octets encoded with the shared base64; the caller's subprotocol, when
present, is offered and must be echoed exactly. A failed status or field validation, and a
response that does not hand over its carrier, release the carrier before the typed protocol error
is reported. -/
def connect (config : Config) (url : String) (controls : TransportLeanin.Controls) :
    EA Client := do
  let parsed ←
    match Url.parse? url with
    | some parsed => pure parsed
    | none => throw (.protocol s!"invalid websocket URL: {url}")
  let transportUrl ←
    match transportUrl? parsed with
    | .ok transportUrl => pure transportUrl
    | .error message => throw (.protocol message)
  let nonce ← liftIO (IO.getRandomBytes 16)
  let key := Http.WebSocket.Base64.encode nonce
  let headers ←
    match upgradeHeaders? key config.subprotocol with
    | .ok headers => pure headers
    | .error message => throw (.protocol message)
  let request : Request := { method := .get, url := transportUrl, headers }
  let stream ← liftTransport (TransportLeanin.openStream config.transport request controls)
  let response : Response := {
    version := stream.response.version,
    status := stream.response.status,
    headers := stream.response.headers }
  match Http.WebSocket.Handshake.validateResponse key config.subprotocol response with
  | .error error =>
      failUpgrade stream (.protocol (describeHandshakeError error))
  | .ok () => pure ()
  match ← liftTransport (TransportLeanin.Stream.takeover? stream) with
  | some takeover => fromTakeover takeover config
  | none =>
      failUpgrade stream (.protocol "the upgrade response did not hand over its carrier")

/-- Send one text message. With the default `Config.outboundFragmentBytes := 0` the message is one
masked text frame; a positive fragment bound splits the UTF-8 payload into masked data and
continuation frames sent in order as one carrier write. `Config.maxOutboundMessageBytes`, when
`some bound`, refuses a larger payload before encoding or writing with the typed
`Error.messageLimit bound` and leaves the client usable. Concurrent sends on one client are
serialized through the client's write admission; a send after a close committed is refused locally
with `.busy` before encoding, and a send after the frame layer ended reports the closed transport
error. -/
def sendText (client : Client) (value : String) : EA Unit :=
  sendApplicationPayload client .text value.toUTF8

/-- Send one binary message, byte for byte, under the same fragmentation, payload bound, write
admission, and close refusal as `sendText`. -/
def sendBinary (client : Client) (value : ByteArray) : EA Unit :=
  sendApplicationPayload client .binary value

/-- The configured carrier chunk bound `Socket.write` splits writes at. -/
def socketWriteChunkBytes (client : Client) : Nat :=
  client.writeChunkBytes

/-- Receive one message, answering a ping with a pong and sequencing fragments under the bound.

`none` means the carrier has ended or the client has already closed; a closed client does not
re-enter the admission. A second concurrent receive is `.busy` and leaves the carrier to the
first. A protocol, bound, or transport failure closes the carrier and is reported once. -/
def receive? (client : Client) : EA (Option Message) := do
  match ← liftIO (admitRead client) with
  | .error .busy => throw .busy
  | .error error => throw error
  | .ok false => pure none
  | .ok true =>
      try
        let message ← pump client none none false
        liftIO (releaseRead client)
        pure message
      catch error =>
        liftIO (releaseRead client)
        throw error

/-- Receive one message under a caller's per-receive controls, answering a ping with a pong and
sequencing fragments under the bound.

`controls.stop` governs this receive alone: setting it ends a parked carrier read as the typed
transport cancellation and no message is delivered. `controls.readDeadline` is the relative
budget for the whole receive, measured on the carrier's captured clock at this call's entry,
before its admission — before any prefetched or buffered frame is handled — and shared by every
later carrier read and frame handoff, so answering a ping does not restart it and a frame already
buffered cannot outlive it. Each read receives what is left of the budget, floored to a whole
millisecond; a spent or sub-millisecond remainder is the typed transport deadline even when the
frame that would complete the receive is already buffered. Both outcomes release this receive's
admission and leave the client and carrier usable, so a later receive can consume the message the
stopped or expired one did not.

`none` means the carrier has ended or the client has already closed; a second concurrent receive
is `.busy` and leaves the carrier to the first; any other failure closes the carrier and is
reported once, as in `receive?`. -/
def receiveWith? (client : Client) (controls : ReceiveControls) : EA (Option Message) := do
  let budget ←
    match controls.readDeadline with
    | none => pure none
    | some span => do
        let origin ← liftTransport (TransportLeanin.Takeover.readOrigin? client.takeover)
        pure (some ({ origin := origin, span := span } : Budget))
  match ← liftIO (admitRead client) with
  | .error .busy => throw .busy
  | .error error => throw error
  | .ok false => pure none
  | .ok true =>
      try
        let message ← pump client (some controls) budget false
        liftIO (releaseRead client)
        pure message
      catch error =>
        liftIO (releaseRead client)
        throw error

/-- Whether a receive's relative budget has any whole millisecond left; a spent or sub-millisecond
remainder reports `false` without ending the client. -/
private def budgetAvailable (client : Client) (budget : Option Budget) : EA Bool := do
  match budget with
  | none => pure true
  | some _ =>
      try
        ensureWithinBudget client budget
        pure true
      catch error =>
        match error with
        | .transport (.protocolFailed .deadlineExpired) => pure false
        | _ => throw error

/-- Drain up to `maxMessages` messages under one already-held read admission: the first blocks
exactly as `pump` does, and every later message comes only from already-buffered complete frames
without another carrier read. -/
private def receiveBatchLoop (client : Client) (controls : Option ReceiveControls)
    (budget : Option Budget) (maxMessages : Nat) : EA (Array Message) := do
  match ← pump client controls budget false with
  | none => pure #[]
  | some first => do
      let mut collected : Array Message := #[first]
      let mut finished := false
      while !finished && collected.size < maxMessages do
        if ← stopRequested controls then
          finished := true
        else if !(← budgetAvailable client budget) then
          finished := true
        else
          let next? ←
            try
              pure (some (← pump client controls budget true))
            catch error =>
              if receiveScoped controls error then
                pure none
              else
                throw error
          match next? with
          | none => finished := true
          | some none => finished := true
          | some (some message) => collected := collected.push message
      pure collected

/-- Receive up to `maxMessages` complete messages under one read admission.

`maxMessages = 0` returns `#[]` without taking admission or consuming input. Otherwise the first
message blocks exactly as `receive?` does, including the captured-controls stop and deadline
outcomes; subsequent messages are drained in order from already-buffered complete frames up to the
cap with no further carrier read, while pings, pongs, and close frames are handled as usual. When
the cap is reached, no complete frame remains, or the frame layer ended, the collected messages
are returned and any buffered remainder is left for the next receive. A closed or ended client
returns `#[]`. On a caller-controlled receive, a stop or spent budget between buffered
messages returns the collected prefix and leaves the remaining frames untouched. Every outcome
releases the read admission. -/
def receiveBatch? (client : Client) (maxMessages : Nat) : EA (Array Message) := do
  if maxMessages == 0 then
    return #[]
  match ← liftIO (admitRead client) with
  | .error .busy => throw .busy
  | .error error => throw error
  | .ok false => pure #[]
  | .ok true =>
      try
        let collected ← receiveBatchLoop client none none maxMessages
        liftIO (releaseRead client)
        pure collected
      catch error =>
        liftIO (releaseRead client)
        throw error

/-- Receive up to `maxMessages` complete messages under caller per-receive controls, measured once
at this call's entry before admission, with the same batching, cap-leftover, first-wake no-byte,
and between-buffered prefix semantics as `receiveBatch?`. -/
def receiveBatchWith? (client : Client) (controls : ReceiveControls)
    (maxMessages : Nat) : EA (Array Message) := do
  if maxMessages == 0 then
    return #[]
  let budget ←
    match controls.readDeadline with
    | none => pure none
    | some span => do
        let origin ← liftTransport (TransportLeanin.Takeover.readOrigin? client.takeover)
        pure (some ({ origin := origin, span := span } : Budget))
  match ← liftIO (admitRead client) with
  | .error .busy => throw .busy
  | .error error => throw error
  | .ok false => pure #[]
  | .ok true =>
      try
        let collected ← receiveBatchLoop client (some controls) budget maxMessages
        liftIO (releaseRead client)
        pure collected
      catch error =>
        liftIO (releaseRead client)
        throw error

/-- Receive one message as a `MessageView`: a binary payload borrows its backing array without
copying, while text and close messages are preserved. -/
def receiveView? (client : Client) : EA (Option Http.WebSocket.MessageView) := do
  match ← receive? client with
  | none => pure none
  | some message => pure (some (Http.WebSocket.MessageView.ofMessage message))

/-- Receive one message under caller per-receive controls as a `MessageView`, wrapping
`receiveWith?` with the same view representation as `receiveView?`. -/
def receiveViewWith? (client : Client) (controls : ReceiveControls) :
    EA (Option Http.WebSocket.MessageView) := do
  match ← receiveWith? client controls with
  | none => pure none
  | some message => pure (some (Http.WebSocket.MessageView.ofMessage message))

/-! ## Observable state -/

/-- Whether the frame layer has ended: this side has closed, the carrier has ended, or a failure
ended the client. -/
def ended? (client : Client) : BaseIO Bool :=
  client.state.atomically do
    return (← get).session.ended?

/-- Whether the carrier's release completed. -/
def closed? (client : Client) : BaseIO Bool :=
  client.state.atomically do
    return (← get).session.closed?

/-- Whether this side's `close` started the close handshake: the branch that admitted the read and
began writing the close frame. A peer-initiated close never sets it. -/
def localClose? (client : Client) : BaseIO Bool :=
  client.state.atomically do
    return (← get).session.localClose?

/-- Whether the peer's close frame was observed. -/
def peerClosed? (client : Client) : BaseIO Bool :=
  client.state.atomically do
    return (← get).session.peerClosed?

/-- The peer's successfully parsed close frame, with its code and reason, or `none` when no close
frame was observed. -/
def peerCloseInfo? (client : Client) : BaseIO (Option Http.WebSocket.CloseInfo) :=
  client.state.atomically do
    return (← get).session.peerCloseInfo?

/-- Close the client: send a close frame, await the peer's answering close frame under the
caller's controls, and release the carrier. Close admission is atomic: an active receive, a
pending application write, or a close already committed is refused locally as `.busy` with no
mutation, write, or release, and the caller may retry after the active operation finishes. A
recorded deferred pong is written once before the close frame, and the close frame and any
peer-close echo are written through the client's serialized write admission. With
`Config.closeTimeout := some span`, the total wait is bounded by one budget measured on the
carrier's captured clock at this close's entry: each peer-close read uses the remaining whole
milliseconds under a fresh never-set stop token, a ping answered during the wait draws on the same
budget, and a spent or sub-millisecond remainder is the typed transport deadline that ends the
client and releases the carrier; the close-frame write itself is not cancelable. With
`closeTimeout := none`, the wait is the ordinary cancelable captured-controls carrier read and a
set stop or expired relative bound is typed and releases the carrier. A peer that ends the
carrier without a close frame is a typed protocol failure. Idempotent once the carrier is
released, and a no-op after the peer's close frame has already released it; a peer-initiated close
is echoed exactly once by `receive?`, never again here. A failed carrier release is reported as a
typed transport failure and leaves the close retryable: the client stays non-resumable, and a
later `close` retries only the release. A reason without a code, a code outside the client-sendable
wire set, and a reason over the control-frame size are protocol refusals. -/
def close (client : Client) (code : Option Nat := some 1000) (reason : String := "") :
    EA Unit := do
  match ← liftIO (admitClose client) with
  | .alreadyClosed _ => pure ()
  | .retryRelease _ =>
      -- The handshake already ended and its release failed; retry only the release.
      match ← releaseCarrier client with
      | some cause => throw (.transport cause)
      | none => pure ()
  | .busy => throw .busy
  | .admitted _ =>
      try
        let budget ←
          match client.closeTimeout with
          | none => pure none
          | some span => do
              try
                let origin ← liftTransport (TransportLeanin.Takeover.readOrigin? client.takeover)
                pure (some ({ origin := origin, span := span } : Budget))
              catch error => failWith client error
        let frame ←
          match Http.WebSocket.closeFrame code reason with
          | .ok frame => pure frame
          | .error error =>
              failWith client (.protocol (describeFrameError error))
        flushDeferredPong client
        sendControlFrame client frame
        awaitClose client budget
        liftIO (releaseRead client)
      catch error =>
        liftIO (releaseRead client)
        throw error

/-! ## The injection seam -/

namespace InternalTesting

/-- Build a client over an already taken-over carrier. This is a test-only seam: it exists so a
check can drive the frame layer over a `Takeover` it built itself, it is not supported public API,
and no production path may call it. Initialization is exactly `connect`'s: the takeover's
prefetched bytes are the initial pending input, and the configured message and fragment limits
apply. -/
def clientFromTakeover (takeover : TransportLeanin.Takeover) (config : Config) : EA Client :=
  fromTakeover takeover config

/-- Report a refused upgrade through the same finalizer `connect` uses, releasing the supplied
stream and preserving both the primary refusal and any cleanup failure. This is a test-only seam:
it exists so a check can drive the refusal path with a `Stream` whose close fails, it is not
supported public API, and no production path may call it. It returns no client. -/
def finalizeUpgradeFailure (stream : TransportLeanin.Stream) (error : Error) : EA Unit :=
  failUpgrade stream error

end InternalTesting

end WebSocketLeanin

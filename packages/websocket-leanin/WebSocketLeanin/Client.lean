/-
  The RFC 6455 client over one taken-over `TransportLeanin` carrier.

  The upgrade is an ordinary HTTP exchange: the request carries `Upgrade: websocket`, the
  transport renders the generated `Connection: Upgrade`, and only a `101` whose accept, upgrade,
  and connection fields validate is accepted. `Stream.takeover?` then transfers the open carrier
  with the exact bytes already read after the head, which are this client's first frame input.

  Every read and write after the handoff is the `Takeover`'s, so `receive?` reads under the
  caller's captured `Controls`; the additive `receiveWith?` applies a `ReceiveControls` — a stop
  token and a relative budget measured at the receive's invocation — to one receive instead.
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
import Http.WebSocket.Frame
import Http.WebSocket.Handshake
import Http.WebSocket.Message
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

/-- The controls one `receiveWith?` call applies to its receive.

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
  /-- Bytes already read from the carrier that do not yet form one complete frame. -/
  pending : Http.WebSocket.Message.Pending := {}
  /-- A receive owns the admission bit. -/
  reading : Bool := false
  /-- An application send is pending: admitted, waiting for the write slot, or writing. Close
  admission is refused while one is pending. -/
  pendingApplicationWrites : Nat := 0
  /-- One carrier write owns the write slot. Every carrier write — application frames, pongs, the
  close frame and the peer-close echo — takes this slot, so no two writes overlap. -/
  writeActive : Bool := false
  /-- Computations waiting for the write slot, in admission order. Each cell is resolved when the
  slot is handed over. -/
  writeWaiters : List (LeanIn.Task.Join Unit) := []
  /-- The frame layer ended: this side has closed, the carrier has ended, or a failure ended the
  client. A failed carrier release still leaves this set, so no later read or write resumes
  protocol processing. -/
  ended : Bool := false
  /-- The carrier's release completed; a later `close` is a no-op. A failed release leaves this
  unset, so a later `close` retries it even though the frame layer has ended. -/
  closed : Bool := false
  /-- This side's `close` started the close handshake: the branch that admitted the read and began
  writing the close frame, not a no-op or release-retry branch. -/
  localClose : Bool := false
  /-- The peer's close frame was observed. -/
  peerClosed : Bool := false
  /-- The peer's successfully parsed close frame, with its code and reason, once observed. -/
  peerCloseInfo : Option Http.WebSocket.CloseInfo := none
  /-- The fragmented message being collected, if one is. -/
  reassembly : Http.WebSocket.Message.Reassembly := {}
  /-- A ping's payload whose pong could not be written before a spent receive budget. The pong is
  resumed at the start of a later receive, after that receive's budget is re-checked. -/
  deferredPong : Option ByteArray := none

/-- A WebSocket client over one taken-over HTTP carrier. -/
structure Client where
  private mk ::
  private takeover : TransportLeanin.Takeover
  private state : Std.Mutex State
  /-- The message byte and fragment-count bounds. -/
  private bounds : Http.WebSocket.Message.Bounds
  /-- The total close-handshake wait budget, or `none` for an unbounded wait. -/
  private closeTimeout : Option Std.Time.Millisecond.Offset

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

private def readState (client : Client) : IO State := client.state.atomically do
  return (← get)

/-- Consume exactly `count` octets of the leading frame from the pending queue. The queue's own
`consume` advances past them and compacts amortized, so consuming a frame never copies the
unconsumed tail. -/
private def consumePending (client : Client) (count : Nat) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with pending := state.pending.consume count }

private def appendPending (client : Client) (bytes : ByteArray) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with pending := state.pending.append bytes }

/-- Replace the fragmented-message state the shared message layer returned. -/
private def setReassembly (client : Client)
    (reassembly : Http.WebSocket.Message.Reassembly) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with reassembly }

/-- Record a ping payload whose pong still has to be written. -/
private def recordDeferredPong (client : Client) (payload : ByteArray) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with deferredPong := some payload }

/-- Clear the deferred pong after its frame has been written. -/
private def clearDeferredPong (client : Client) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with deferredPong := none }

/-- When the pump-top budget check expires and the leading pending frame is already a complete
ping, record its payload as the deferred pong and consume that frame, so a later receive resumes
the pong instead of losing it. A frame that is not a complete ping is left pending. -/
private def deferPendingPing (client : Client) (state : State) : IO Unit :=
  match state.pending.readyFrame? with
  | none => pure ()
  | some bytes =>
      match Http.WebSocket.decode bytes with
      | .ok (.complete frame _) =>
          match frame.opcode with
          | .ping => do
              recordDeferredPong client frame.payload
              consumePending client bytes.size
          | _ => pure ()
      | _ => pure ()

/-- Record that the frame layer ended: this side closed, the carrier ended, or a failure ended
the client. -/
private def markEnded (client : Client) (peer : Bool) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with ended := true, peerClosed := state.peerClosed || peer }

/-- Record the peer's successfully parsed close frame. -/
private def recordPeerCloseInfo (client : Client) (info : Http.WebSocket.CloseInfo) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with peerCloseInfo := some info }

/-- Record that the carrier's release completed. -/
private def markClosed (client : Client) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with ended := true, closed := true }

private def markFailed (client : Client) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with ended := true, reassembly := {} }

private def admitRead (client : Client) : IO (Except Error Bool) :=
  client.state.atomically do
    let state ← get
    if state.ended then
      return .ok false
    if state.reading then
      return .error .busy
    set { state with reading := true }
    return .ok true

private def releaseRead (client : Client) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with reading := false }

/-- The error a send reports after the frame layer has ended. -/
private def closedError : Error :=
  .transport (.receiveFailed "the websocket client is closed")

/-- Reserve one application send: refuse after the frame layer ended with the existing closed error,
refuse after a close committed with the local `.busy` refusal, and otherwise count the pending send
so close admission stays refused until it finishes. -/
private def reserveApplicationWrite (client : Client) : IO (Except Error Unit) := do
  client.state.atomically do
    let state ← get
    if state.ended then
      return .error closedError
    if state.localClose then
      return .error .busy
    set { state with pendingApplicationWrites := state.pendingApplicationWrites + 1 }
    return .ok ()

/-- Release the application-send reservation after the send's write completed or failed. -/
private def releaseApplicationWrite (client : Client) : IO Unit := do
  client.state.atomically do
    let state ← get
    set { state with
      pendingApplicationWrites :=
        if state.pendingApplicationWrites > 0 then state.pendingApplicationWrites - 1 else 0 }

/-- What acquiring the carrier write slot did. -/
private inductive WriteAdmission where
  | acquired
  | ended
  | parked

/-- The current step's own route, for delivering a slot handover as an item on the firing worker's
queue. -/
private def currentPush : EA (LeanIn.Task.Item → BaseIO Unit) :=
  ⟨fun k ctx => k (.ok ctx.resume) ctx⟩

/-- Park on a join cell without blocking the carrier thread. -/
private def awaitJoinCell (cell : LeanIn.Task.Join Unit) : EA Unit :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx (fun () ctx' => k (.ok ()) ctx')⟩

/-- Hand the write slot to the oldest waiting computation, or clear it when none waits. -/
private def releaseWriteSlot (client : Client) : EA Unit := do
  let next? ← liftIO (client.state.atomically do
    let state ← get
    match state.writeWaiters with
    | [] =>
        set { state with writeActive := false }
        return (none : Option (LeanIn.Task.Join Unit))
    | cell :: rest =>
        set { state with writeActive := true, writeWaiters := rest }
        return some cell)
  match next? with
  | none => pure ()
  | some cell =>
      let push ← currentPush
      liftIO (LeanIn.Task.Join.resolveFirst cell push ())

/-- Acquire the one carrier write slot, waiting in admission order without blocking the carrier
thread. A slot acquired after the frame layer ended is released again and reported closed. -/
private def acquireWriteSlot (client : Client) : EA Unit := do
  let cell ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let outcome ← liftIO (client.state.atomically do
    let state ← get
    if state.ended then
      return WriteAdmission.ended
    if !state.writeActive && state.writeWaiters.isEmpty then
      set { state with writeActive := true }
      return WriteAdmission.acquired
    else
      set { state with writeWaiters := state.writeWaiters ++ [cell] }
      return WriteAdmission.parked)
  match outcome with
  | .acquired => pure ()
  | .ended => throw closedError
  | .parked =>
      awaitJoinCell cell
      let state ← liftIO (readState client)
      if state.ended then
        releaseWriteSlot client
        throw closedError
      pure ()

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

/-- Write one application frame through the serialized carrier write admission. Admission checks
the closed and local-close states atomically before the frame is built, encodes one masked frame,
and holds the write slot across the carrier write. -/
private def sendApplicationFrame (client : Client)
    (makeFrame : Unit → Http.WebSocket.Frame) : EA Unit := do
  match ← liftIO (reserveApplicationWrite client) with
  | .error error => throw error
  | .ok () =>
      let outcome? : Except Error (Except Error (Option TransportLeanin.Error)) ←
        try
          let outcome ← writeFrameWithSlot client (makeFrame ())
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
private inductive CloseAdmission where
  | closed
  | retryRelease
  | busy
  | admitted

private def admitClose (client : Client) : IO CloseAdmission := do
  client.state.atomically do
    let state ← get
    if state.closed then
      return .closed
    if state.ended then
      return .retryRelease
    if state.reading || state.pendingApplicationWrites > 0 || state.localClose then
      return .busy
    set { state with reading := true, localClose := true }
    return .admitted

/-- Map the shared message layer's refusal onto this client's error channel. A protocol refusal
ends the carrier like any other protocol failure; a bound refusal stays a terminal bound failure
rather than becoming a protocol one. -/
private def failRefusal {α : Type} (client : Client)
    (refusal : Http.WebSocket.Message.Refusal) : EA α :=
  match refusal with
  | .protocol message => failProtocol client message
  | .messageLimit bound => failWith client (.messageLimit bound)
  | .fragmentLimit bound => failWith client (.fragmentLimit bound)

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
    (budget : Option Budget) : EA (Option Message) := do
  let state ← liftIO (readState client)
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
        liftIO (deferPendingPing client state)
        throw error
    | _ => throw error
  match state.pending.announcement? with
  | .error error => failProtocol client (describeFrameError error)
  | .ok (some header) => do
      match Http.WebSocket.Message.sequenceRefusal? state.reassembly header.opcode with
      | some message => failProtocol client message
      | none =>
          match Http.WebSocket.Message.boundRefusal? client.bounds state.reassembly header with
          | some refusal => failRefusal client refusal
          | none => pure ()
  | .ok none => pure ()
  match state.pending.readyFrame? with
  | none => readMore client controls budget
  | some bytes =>
      match Http.WebSocket.decode bytes with
      | .error error => failProtocol client (describeFrameError error)
      | .ok (.complete frame _) => do
          liftIO (consumePending client bytes.size)
          let delivered ← handleFrame client state controls budget frame
          match delivered with
          | some message => do
              ensureWithinBudget client budget
              pure (some message)
          | none => pure none
      | .ok .incomplete => readMore client controls budget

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
      pump client controls budget
  | none => do
      let state ← liftIO (readState client)
      if state.reassembly.fragmented.isSome || state.pending.bytes > 0 then
        failWith client (.transport (.receiveFailed "the carrier ended inside a message"))
      else do
        liftIO (markEnded client false)
        match ← releaseCarrier client with
        | some cause => throw (.transport cause)
        | none => pure none

private partial def handleFrame (client : Client) (state : State)
    (controls : Option ReceiveControls) (budget : Option Budget)
    (frame : Http.WebSocket.Frame) : EA (Option Message) := do
  match frame.opcode with
  | .ping => do
      try
        ensureWithinBudget client budget
      catch error =>
        match error with
        | .transport (.protocolFailed .deadlineExpired) =>
            liftIO (recordDeferredPong client frame.payload)
            throw error
        | _ => throw error
      if ← stopRequested controls then do
        liftIO (recordDeferredPong client frame.payload)
        throw (.transport (.protocolFailed .cancelled))
      sendControlFrame client { fin := true, opcode := .pong, payload := frame.payload }
      ensureWithinBudget client budget
      pump client controls budget
  | .pong => pump client controls budget
  | .close =>
      match Http.WebSocket.closeInfo frame with
      | .error error => failProtocol client (describeFrameError error)
      | .ok info => do
          liftIO (recordPeerCloseInfo client info)
          -- Echo the close with no status: a received code such as 1010 is not a client-sendable
          -- wire code, and RFC 6455 accepts a close frame without a payload.
          ensureWithinBudget client budget
          sendControlFrame client { fin := true, opcode := .close, payload := ByteArray.empty }
          ensureWithinBudget client budget
          liftIO (markEnded client true)
          match ← releaseCarrier client with
          | some cause => throw (.transport cause)
          | none => pure (some (.close info.code info.reason))
  | .text | .binary | .continuation =>
      match Http.WebSocket.Message.step client.bounds state.reassembly frame with
      | .error refusal => failRefusal client refusal
      | .ok (reassembly, message?) => do
          liftIO (setReassembly client reassembly)
          match message? with
          | some message => pure (some message)
          | none => pump client controls budget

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
  let state ← liftIO (readState client)
  match state.deferredPong with
  | none => pure ()
  | some payload => do
      sendControlFrame client { fin := true, opcode := .pong, payload := payload }
      liftIO (clearDeferredPong client)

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
  let state ← liftIO (readState client)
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
    match state.pending.announcement? with
    | .error error => failProtocol client (describeFrameError error)
    | .ok (some header) => do
        if !header.opcode.isControl then
          match Http.WebSocket.Message.sequenceRefusal? state.reassembly header.opcode with
          | some message => failProtocol client message
          | none =>
              match Http.WebSocket.Message.boundRefusal? client.bounds state.reassembly header with
              | some refusal => failRefusal client refusal
              | none => pure ()
        else pure ()
    | .ok none => pure ()
    match state.pending.readyFrame? with
    | none => readMoreClose client budget
    | some bytes =>
        match Http.WebSocket.decode bytes with
        | .error error => failProtocol client (describeFrameError error)
        | .ok (.complete frame _) => do
            liftIO (consumePending client bytes.size)
            match frame.opcode with
            | .close =>
                match Http.WebSocket.closeInfo frame with
                | .error error => failProtocol client (describeFrameError error)
                | .ok info => do
                    liftIO (recordPeerCloseInfo client info)
                    liftIO (markEnded client true)
                    match ← releaseCarrier client with
                    | some cause => throw (.transport cause)
                    | none => pure ()
            | .ping => do
                sendControlFrame client { fin := true, opcode := .pong, payload := frame.payload }
                awaitClose client budget
            | .pong => awaitClose client budget
            | .text | .binary | .continuation =>
                match Http.WebSocket.Message.advance client.bounds state.reassembly frame with
                | .error refusal => failRefusal client refusal
                | .ok reassembly => do
                    liftIO (setReassembly client reassembly)
                    awaitClose client budget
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
  let pending : Http.WebSocket.Message.Pending :=
    if takeover.prefetched.isEmpty then {}
    else
      { chunks := #[takeover.prefetched],
        bytes := takeover.prefetched.size }
  let state ← liftIO (Std.Mutex.new ({ pending } : State))
  let bounds : Http.WebSocket.Message.Bounds :=
    { maxMessageBytes := config.maxMessageBytes,
      maxMessageFragments := config.maxMessageFragments }
  pure ⟨takeover, state, bounds, config.closeTimeout⟩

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

/-- Send one text message as a single masked text frame. Concurrent sends on one client are
serialized through the client's write admission; a send after a close committed is refused locally
with `.busy` before encoding, and a send after the frame layer ended reports the closed transport
error. -/
def sendText (client : Client) (value : String) : EA Unit :=
  sendApplicationFrame client fun () => { fin := true, opcode := .text, payload := value.toUTF8 }

/-- Send one binary message as a single masked binary frame, byte for byte, under the same write
admission and close refusal as `sendText`. -/
def sendBinary (client : Client) (value : ByteArray) : EA Unit :=
  sendApplicationFrame client fun () => { fin := true, opcode := .binary, payload := value }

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
        let message ← pump client none none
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
        let message ← pump client (some controls) budget
        liftIO (releaseRead client)
        pure message
      catch error =>
        liftIO (releaseRead client)
        throw error

/-! ## Observable state -/

/-- Whether the frame layer has ended: this side has closed, the carrier has ended, or a failure
ended the client. -/
def ended? (client : Client) : BaseIO Bool :=
  client.state.atomically do
    return (← get).ended

/-- Whether the carrier's release completed. -/
def closed? (client : Client) : BaseIO Bool :=
  client.state.atomically do
    return (← get).closed

/-- Whether this side's `close` started the close handshake: the branch that admitted the read and
began writing the close frame. A peer-initiated close never sets it. -/
def localClose? (client : Client) : BaseIO Bool :=
  client.state.atomically do
    return (← get).localClose

/-- Whether the peer's close frame was observed. -/
def peerClosed? (client : Client) : BaseIO Bool :=
  client.state.atomically do
    return (← get).peerClosed

/-- The peer's successfully parsed close frame, with its code and reason, or `none` when no close
frame was observed. -/
def peerCloseInfo? (client : Client) : BaseIO (Option Http.WebSocket.CloseInfo) :=
  client.state.atomically do
    return (← get).peerCloseInfo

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
  | .closed => pure ()
  | .retryRelease =>
      -- The handshake already ended and its release failed; retry only the release.
      match ← releaseCarrier client with
      | some cause => throw (.transport cause)
      | none => pure ()
  | .busy => throw .busy
  | .admitted =>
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

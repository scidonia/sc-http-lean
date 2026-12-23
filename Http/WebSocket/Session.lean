/-
  The pure WebSocket client session shared by the carrier adapters.

  This module is pure: no `IO`, no `Task`, no `Mutex`, no `Promise`, and no carrier or runtime
  types. It owns the client state and the decisions both carriers otherwise repeat: pending input
  accumulation, header validation before a payload is awaited, framing and reassembly handoff,
  ping-to-pong and deferred-pong ordering, read admission, application and control write
  admission, close admission and commit, peer-close observation and echo-once bookkeeping,
  ended/closed/peer-close flags, and the neutral failure algebra.

  The two client carriers differ in a few deliberate ways rather than by accident. `Policy`
  names those differences explicitly — ordered serialized carrier writes versus one exclusive
  application writer, close budgets measured relatively or as an absolute instant, deferred
  pongs, per-call receive controls versus a per-read deadline, and whether peer-close info is
  recorded — instead of unifying them behind one compromise behavior.

  `CarrierOp` and the outcome types describe what an adapter interpreter executes around the
  pure transitions: read the carrier under a class, write a frame with its kind, release the
  carrier, report a transport failure, observe a peer close, flush a deferred pong, and wait for
  or resolve an abstract waiter token. Timing, synchronization, carrier errors and runtime
  promises stay in the adapter; waiter tokens and failure classes cross the seam.
-/
import Http.WebSocket.Frame
import Http.WebSocket.Message

namespace Http.WebSocket
namespace Session

/-! ## Policy -/

/-- How application and carrier writes are admitted.

`orderedSerialized` admits every concurrent application writer and serializes every carrier write
through one FIFO write slot. `exclusiveApplication` admits one application writer at a time and
lets a control write queue behind the active application writer. -/
inductive WriteAdmissionPolicy where
  | orderedSerialized
  | exclusiveApplication
deriving Repr, BEq, DecidableEq

/-- How the close handshake's wait budget is measured.

`unbounded` has no configured close budget. `relativeOnCapturedClock` measures a relative span
from close entry on the carrier's captured clock. `absoluteInstant` measures one absolute
instant at close entry and shares it across the close frame, pong writes, close reads and carrier
teardown. -/
inductive CloseBudgetPolicy where
  | unbounded
  | relativeOnCapturedClock
  | absoluteInstant
deriving Repr, BEq, DecidableEq

/-- Whether a ping that could not be answered within a receive budget is recorded for a later
receive to answer. -/
inductive DeferredPongPolicy where
  | enabled
  | disabled
deriving Repr, BEq, DecidableEq

/-- Where a receive's time bound comes from. `perCallControls` takes a caller's stop token and
relative budget per receive; `perReadDeadline` applies the client's configured read deadline to
each carrier read. -/
inductive ReadDeadlinePolicy where
  | perCallControls
  | perReadDeadline
deriving Repr, BEq, DecidableEq

/-- The explicit behavioral policy of one client carrier. Timing and runtime synchronization are
the adapter's; this record selects the decisions the pure session makes. -/
structure Policy where
  /-- Application and carrier write admission behavior. -/
  writeAdmission : WriteAdmissionPolicy
  /-- How the close handshake's wait budget is measured. -/
  closeBudget : CloseBudgetPolicy
  /-- Whether a ping can be deferred past a spent receive budget. -/
  deferredPong : DeferredPongPolicy
  /-- Where a receive's time bound comes from. -/
  readDeadline : ReadDeadlinePolicy
  /-- Whether the peer's parsed close frame is retained as peer-close info. -/
  recordPeerCloseInfo : Bool := true
deriving Repr, BEq

/-- The policy of a client with ordered serialized carrier writes, a relative close budget on the
carrier's captured clock, a deferred-pong slot, per-call receive controls, and recorded
peer-close info. -/
def Policy.ordered : Policy := {
  writeAdmission := .orderedSerialized
  closeBudget := .relativeOnCapturedClock
  deferredPong := .enabled
  readDeadline := .perCallControls
  recordPeerCloseInfo := true
}

/-- The policy of a client with one exclusive application writer, control waiters behind it, an
absolute close budget, no deferred-pong slot, a per-read deadline, and no retained peer-close
info. -/
def Policy.exclusive : Policy := {
  writeAdmission := .exclusiveApplication
  closeBudget := .absoluteInstant
  deferredPong := .disabled
  readDeadline := .perReadDeadline
  recordPeerCloseInfo := false
}

/-! ## Neutral failure algebra -/

/-- Why a pure session decision refused an operation, before an adapter maps it onto its own
error channel. The transport payload is deliberately absent: each adapter supplies its own
transport cause while preserving the class. -/
inductive Failure where
  /-- A protocol violation, including a malformed frame or a malformed close payload. -/
  | protocol (message : String)
  /-- A message passed the configured byte bound. -/
  | messageLimit (bound : Nat)
  /-- A fragmented message passed the configured fragment-count bound. -/
  | fragmentLimit (bound : Nat)
  /-- The client is busy with an active operation that refuses this one. -/
  | busy
  /-- The frame layer has ended; the client is closed. -/
  | closed
  /-- The caller's stop token ended the operation. -/
  | cancelled
  /-- The operation's time budget expired. -/
  | deadlineExpired
  /-- A neutral transport-shaped failure whose cause stays in the adapter. -/
  | transport (message : String)
deriving Repr, BEq, DecidableEq

/-- Map a message-layer refusal onto the neutral failure algebra. -/
def Failure.ofMessageRefusal : Message.Refusal → Failure
  | .protocol message => .protocol message
  | .messageLimit bound => .messageLimit bound
  | .fragmentLimit bound => .fragmentLimit bound

/-- Map a frame-codec error onto a neutral protocol failure. -/
def Failure.ofFrameError (error : FrameError) : Failure :=
  .protocol (reprStr error)

/-! ## Abstract waiter tokens -/

/-- A handle naming one parked write admission. The adapter maps this token to its own join cell
or promise and resolves the same token when the session hands the admission over or abandons it. -/
structure WaiterToken where
  /-- The token's allocation number, unique within one client session. -/
  id : Nat
deriving Repr, BEq, DecidableEq

/-! ## State -/

/-- The pure client session state. -/
structure State where
  /-- Bytes already read from the carrier that do not yet form one complete frame. -/
  pending : Message.Pending := {}
  /-- The fragmented message being collected, if one is. -/
  reassembly : Message.Reassembly := {}
  /-- A receive owns the read admission. -/
  reading : Bool := false
  /-- Application sends admitted and not yet finished. -/
  pendingApplicationWrites : Nat := 0
  /-- One carrier write slot is held. -/
  writeActive : Bool := false
  /-- Computations waiting for the write slot, in admission order. -/
  writeWaiters : List WaiterToken := []
  /-- The next waiter token number to allocate. -/
  nextWaiter : Nat := 0
  /-- This side's close committed the close handshake. -/
  localClose : Bool := false
  /-- The frame layer ended: this side closed, the carrier ended, or a failure ended the client. -/
  ended : Bool := false
  /-- The carrier's release completed; a later close is a no-op. -/
  closed : Bool := false
  /-- The peer's close frame was observed. -/
  peerClosed : Bool := false
  /-- The peer's parsed close frame, when the policy records it. -/
  peerCloseInfo : Option CloseInfo := none
  /-- Whether the one empty close reply to a peer close has been claimed. -/
  peerCloseEchoed : Bool := false
  /-- A ping payload whose pong waits for a later receive. -/
  deferredPong : Option ByteArray := none
deriving BEq

namespace State

/-- The empty session state. -/
def empty : State := {}

/-- The initial session state after a carrier takeover: any prefetched bytes the carrier already
read after the upgrade head become the first pending input, and an empty prefetch starts empty. -/
def initial (prefetched : ByteArray) : State :=
  if prefetched.isEmpty then {}
  else { pending := { chunks := #[prefetched], bytes := prefetched.size } }

/-- Whether the frame layer has ended. -/
def ended? (state : State) : Bool := state.ended

/-- Whether the carrier's release completed. -/
def closed? (state : State) : Bool := state.closed

/-- Whether this side's close committed the close handshake. -/
def localClose? (state : State) : Bool := state.localClose

/-- Whether the peer's close frame was observed. -/
def peerClosed? (state : State) : Bool := state.peerClosed

/-- The peer's parsed close frame, when one was observed and recorded. -/
def peerCloseInfo? (state : State) : Option CloseInfo := state.peerCloseInfo

/-- Whether buffered input is a partial frame or a fragmented message still in progress. -/
def insideMessage (state : State) : Bool :=
  state.reassembly.fragmented.isSome || state.pending.bytes > 0

/-- Append one carrier read's bytes to the pending input. -/
def appendPending (state : State) (bytes : ByteArray) : State :=
  if bytes.isEmpty then state
  else { state with pending := state.pending.append bytes }

/-- Consume exactly `count` octets from the front of the pending input. -/
def consumePending (state : State) (count : Nat) : State :=
  { state with pending := state.pending.consume count }

/-- Replace the fragmented-message state by the reassembly the message layer returned. -/
def setReassembly (state : State) (reassembly : Message.Reassembly) : State :=
  { state with reassembly := reassembly }

/-- Record a ping payload whose pong still has to be written. -/
def recordDeferredPong (state : State) (payload : ByteArray) : State :=
  { state with deferredPong := some payload }

/-- Clear the deferred pong after its frame has been written. -/
def clearDeferredPong (state : State) : State :=
  { state with deferredPong := none }

/-- Record the peer's parsed close frame. -/
def recordPeerCloseInfo (state : State) (info : CloseInfo) : State :=
  { state with peerCloseInfo := some info }

/-- Claim the one empty close reply to a peer close. The first claim returns `true` and records
the echo; a later claim returns `false` without changing the state. -/
def claimPeerCloseEcho (state : State) : State × Bool :=
  if state.peerCloseEchoed then
    (state, false)
  else
    ({ state with peerCloseEchoed := true }, true)

/-- While a spent receive budget keeps a leading complete ping from being answered, record its
payload as the deferred pong and consume that frame when the policy enables a deferred-pong slot.
A frame that is not a complete ping is left pending. -/
def deferPendingPing (policy : Policy) (state : State) : State :=
  match policy.deferredPong with
  | .disabled => state
  | .enabled =>
      match state.pending.readyFrame? with
      | none => state
      | some bytes =>
          match Http.WebSocket.decode bytes with
          | .ok (.complete frame _) =>
              match frame.opcode with
              | .ping =>
                  { state with
                    pending := state.pending.consume bytes.size
                    deferredPong := some frame.payload }
              | _ => state
          | _ => state

end State

/-! ## End and release bookkeeping -/

/-- The result of ending or closing the frame layer: the next state and any parked waiter tokens
the adapter must resolve with a refusal in that same policy's style. -/
structure EndResult where
  /-- The updated session state. -/
  state : State
  /-- Parked waiter tokens abandoned by this transition, if any. -/
  abandonedWaiters : List WaiterToken := []
deriving BEq

/-- Clear parked waiters for an exclusive-application policy, returning them for refusal; an
ordered-serialized policy keeps its queue so each waiter wakes in turn and re-checks `ended`. -/
private def endWaiters (policy : Policy) (state : State) : State × List WaiterToken :=
  match policy.writeAdmission with
  | .orderedSerialized => (state, [])
  | .exclusiveApplication =>
      ({ state with writeWaiters := [] }, state.writeWaiters)

/-- Record that the frame layer ended: this side closed, the carrier ended, or a failure ended
the client; `peer` also records that the peer's close frame was observed. -/
def markEnded (policy : Policy) (state : State) (peer : Bool) : EndResult :=
  let state := { state with ended := true, peerClosed := state.peerClosed || peer }
  let (state, abandoned) := endWaiters policy state
  { state, abandonedWaiters := abandoned }

/-- Record that the carrier's release completed. -/
def markClosed (policy : Policy) (state : State) : EndResult :=
  let state := { state with ended := true, closed := true }
  let (state, abandoned) := endWaiters policy state
  { state, abandonedWaiters := abandoned }

/-- Record that a failure ended the frame layer and reset the in-progress reassembly. -/
def markFailed (policy : Policy) (state : State) : EndResult :=
  let state := { state with ended := true, reassembly := {} }
  let (state, abandoned) := endWaiters policy state
  { state, abandonedWaiters := abandoned }

/-! ## Read admission -/

/-- The decision to admit one receive. -/
inductive ReadAdmission where
  /-- The receive now holds the read admission. -/
  | admitted (state : State)
  /-- The frame layer already ended; a receive returns no message. -/
  | ended (state : State)
  /-- Another receive or a committed close already owns the read admission. -/
  | busy
deriving BEq

/-- Admit one receive atomically, or report ended or busy. -/
def admitRead (state : State) : ReadAdmission :=
  if state.ended then .ended state
  else if state.reading || state.localClose then .busy
  else .admitted { state with reading := true }

/-- Release the read admission. -/
def releaseRead (state : State) : State :=
  { state with reading := false }

/-! ## Write admission and the write slot -/

/-- The decision to admit one application send. -/
inductive ApplicationWriteAdmission where
  /-- The send is admitted; the state carries its reservation or write admission. -/
  | admitted (state : State)
  /-- The send is refused with its neutral failure class. -/
  | refused (failure : Failure)
deriving BEq

/-- Reserve one application send. The ordered-serialized policy admits every concurrent writer
until a close commits; the exclusive-application policy admits one writer and refuses a second or
any writer after a close commits. In both policies an ended client reports the closed refusal,
with the exclusive policy checking its active close and writer first so those stay busy. -/
def admitApplicationWrite (policy : Policy) (state : State) :
    ApplicationWriteAdmission :=
  match policy.writeAdmission with
  | .orderedSerialized =>
      if state.ended then .refused .closed
      else if state.localClose then .refused .busy
      else
        .admitted { state with
          pendingApplicationWrites := state.pendingApplicationWrites + 1 }
  | .exclusiveApplication =>
      if state.localClose || state.writeActive then .refused .busy
      else if state.ended then .refused .closed
      else
        .admitted { state with
          writeActive := true
          pendingApplicationWrites := state.pendingApplicationWrites + 1 }

/-- The result of releasing one write turn: the next state and the waiter token whose turn
starts now, if any. -/
structure WriteSlotRelease where
  /-- The state after the release. -/
  state : State
  /-- The waiter whose turn begins, or `none` when no write waits. -/
  nextWaiter : Option WaiterToken := none
deriving BEq

/-- Release the one write slot to the oldest waiting computation, or clear it when none waits.
The slot stays held when a waiter takes it so no later writer can slip in before that waiter
observes its turn. -/
def releaseWriteSlot (state : State) : WriteSlotRelease :=
  match state.writeWaiters with
  | [] => { state := { state with writeActive := false } }
  | waiter :: rest =>
      { state := { state with writeWaiters := rest }, nextWaiter := some waiter }

/-- Release one application send's reservation. The exclusive-application policy also releases
its write admission, handing it to a waiting control write when one is queued; the
ordered-serialized policy keeps the carrier write slot independent of the reservation. -/
def releaseApplicationWrite (policy : Policy) (state : State) : WriteSlotRelease :=
  let count :=
    if state.pendingApplicationWrites > 0 then state.pendingApplicationWrites - 1 else 0
  let state := { state with pendingApplicationWrites := count }
  match policy.writeAdmission with
  | .orderedSerialized => { state := state }
  | .exclusiveApplication => releaseWriteSlot state

/-- The decision to acquire the one write slot used by a serialized carrier write or a queued
control write. -/
inductive WriteSlotAdmission where
  /-- The slot is now held by this write. -/
  | acquired (state : State)
  /-- The frame layer already ended. -/
  | ended (state : State)
  /-- This write is parked behind the active writer; the token names its waiter. -/
  | parked (state : State) (token : WaiterToken)
deriving BEq

/-- Acquire the one write slot, or park in admission order when it is held. -/
def acquireWriteSlot (state : State) : WriteSlotAdmission :=
  if state.ended then .ended state
  else if !state.writeActive && state.writeWaiters.isEmpty then
    .acquired { state with writeActive := true }
  else
    let token : WaiterToken := { id := state.nextWaiter }
    .parked
      { state with
        nextWaiter := state.nextWaiter + 1
        writeWaiters := state.writeWaiters ++ [token] }
      token

/-- The decision after a parked write's waiter token is resolved. -/
structure ParkedWriteDecision where
  /-- The state after the decision. -/
  state : State
  /-- Whether this write now owns the slot. -/
  admitted : Bool := true
  /-- A later waiter whose turn begins when an ended write releases the slot again. -/
  releasedTo : Option WaiterToken := none
deriving BEq

/-- Decide a parked write once its waiter token resolves: an ended client releases the slot again
and reports the closed refusal; otherwise the write owns the slot. -/
def resumeParkedWrite (state : State) : ParkedWriteDecision :=
  if state.ended then
    let release := releaseWriteSlot state
    { state := release.state
      admitted := false
      releasedTo := release.nextWaiter }
  else
    { state := state }

/-! ## Close admission -/

/-- The decision to admit one close request. -/
inductive CloseAdmission where
  /-- The carrier was already released; there is nothing to do. -/
  | alreadyClosed (state : State)
  /-- The frame layer already ended; only the carrier release remains, retryable for an ordered
  carrier and awaited through the carrier's stored teardown note for an exclusive one. -/
  | retryRelease (state : State)
  /-- An active receive, write, or committed close already holds the admission. -/
  | busy
  /-- This call now owns the close handshake and takes the read admission. -/
  | admitted (state : State)
deriving BEq

/-- Whether an active write refuses close admission under this policy. -/
def writeBusyForClose (policy : Policy) (state : State) : Bool :=
  match policy.writeAdmission with
  | .orderedSerialized => state.pendingApplicationWrites > 0
  | .exclusiveApplication => state.writeActive

/-- Admit a close atomically: an already released carrier is a no-op, an ended frame layer
retries only the release, an active read or application write or committed close is busy with no
state change, and otherwise this close commits and takes the read admission. -/
def admitClose (policy : Policy) (state : State) : CloseAdmission :=
  if state.closed then .alreadyClosed state
  else if state.ended then .retryRelease state
  else if state.reading || state.localClose || writeBusyForClose policy state then .busy
  else .admitted { state with reading := true, localClose := true }

/-! ## Header validation -/

/-- Whether a leading header is being validated for a normal receive or for the close-handshake
wait, where control frames bypass the data-frame sequence and bound checks. -/
inductive HeaderMode where
  | receive
  | closeHandshake
deriving Repr, BEq, DecidableEq

/-- Validate the leading frame's header before its payload is awaited: malformed header octets
first, then the sequence check, then the byte and fragment bounds. A header that is not complete
yet passes without a refusal. Control frames pass the data checks unchanged during a close
handshake and are ordinary frames on a receive. -/
def checkLeadingHeader (bounds : Message.Bounds) (state : State) (mode : HeaderMode) :
    Option Failure :=
  match state.pending.announcement? with
  | .error error => some (Failure.ofFrameError error)
  | .ok none => none
  | .ok (some header) =>
      let checkData :=
        match mode with
        | .receive => true
        | .closeHandshake => !header.opcode.isControl
      if !checkData then none
      else
        match Message.sequenceRefusal? state.reassembly header.opcode with
        | some message => some (.protocol message)
        | none =>
            match Message.boundRefusal? bounds state.reassembly header with
            | some refusal => some (Failure.ofMessageRefusal refusal)
            | none => none

/-! ## Frame stepping -/

/-- What a completed frame asks the adapter to do next on the receive path. -/
inductive ReceiveFrameAction where
  /-- Answer a ping with a pong carrying this payload, then continue receiving. -/
  | answerPing (payload : ByteArray)
  /-- A pong or an incomplete data message; continue receiving. -/
  | continue
  /-- The peer's close frame was observed; echo it once, end the frame layer, release the carrier,
  and deliver the close observation. -/
  | peerClose (info : CloseInfo)
  /-- A complete application message was reassembled and is delivered. -/
  | deliver (message : Message)
deriving BEq

/-- Apply one decoded complete frame on the receive path: answer pings, ignore pongs, record the
peer close, or step the data reassembly and report a completed message. -/
def stepReceiveFrame (policy : Policy) (bounds : Message.Bounds) (state : State)
    (frame : Frame) : Except Failure (State × ReceiveFrameAction) :=
  match frame.opcode with
  | .ping => pure (state, .answerPing frame.payload)
  | .pong => pure (state, .continue)
  | .close =>
      match closeInfo frame with
      | .error error => throw (Failure.ofFrameError error)
      | .ok info =>
          let state :=
            if policy.recordPeerCloseInfo then state.recordPeerCloseInfo info else state
          pure (state, .peerClose info)
  | .text | .binary | .continuation =>
      match Message.step bounds state.reassembly frame with
      | .error refusal => throw (Failure.ofMessageRefusal refusal)
      | .ok (reassembly, message?) =>
          let state := state.setReassembly reassembly
          match message? with
          | some message => pure (state, .deliver message)
          | none => pure (state, .continue)

/-- What a completed frame asks the adapter to do next while waiting for the peer's close. -/
inductive CloseFrameAction where
  /-- The peer's close frame was observed; end the frame layer and release the carrier. -/
  | peerClosed (info : CloseInfo)
  /-- Answer a ping with a pong carrying this payload, then continue waiting. -/
  | answerPing (payload : ByteArray)
  /-- A pong or a data frame advanced the reassembly; continue waiting. -/
  | continue
deriving BEq

/-- Apply one decoded complete frame while waiting for the peer's close: the close frame ends the
handshake, a ping is answered, a pong advances, and a data frame advances the reassembly without
being delivered. -/
def stepCloseFrame (policy : Policy) (bounds : Message.Bounds) (state : State)
    (frame : Frame) : Except Failure (State × CloseFrameAction) :=
  match frame.opcode with
  | .close =>
      match closeInfo frame with
      | .error error => throw (Failure.ofFrameError error)
      | .ok info =>
          let state :=
            if policy.recordPeerCloseInfo then state.recordPeerCloseInfo info else state
          pure (state, .peerClosed info)
  | .ping => pure (state, .answerPing frame.payload)
  | .pong => pure (state, .continue)
  | .text | .binary | .continuation =>
      match Message.advance bounds state.reassembly frame with
      | .error refusal => throw (Failure.ofMessageRefusal refusal)
      | .ok reassembly => pure (state.setReassembly reassembly, .continue)

/-! ## Carrier seam -/

/-- The specific role of one frame write, so an adapter can apply its own admission and timing
treatment and callers can observe the kind of write. -/
inductive FrameWriteKind where
  /-- An application text message. -/
  | applicationText
  /-- An application binary message. -/
  | applicationBinary
  /-- A pong answering a ping or a deferred ping. -/
  | pong
  /-- This side's close frame. -/
  | close
  /-- The empty close reply echoing the peer's close frame. -/
  | closeEcho
deriving Repr, BEq, DecidableEq

/-- Whether a frame write belongs to the application or to control. -/
inductive FrameWriteClass where
  | application
  | control
deriving Repr, BEq, DecidableEq

/-- The class of a frame write: application frames versus control frames. -/
def FrameWriteKind.writeClass : FrameWriteKind → FrameWriteClass
  | .applicationText | .applicationBinary => .application
  | .pong | .close | .closeEcho => .control

/-- The role of one carrier read, so an adapter attaches the right controls, deadline and
cancellation handle. -/
inductive CarrierReadClass where
  /-- A receive under the carrier's captured controls or per-read deadline. -/
  | receive
  /-- A receive under one call's receive controls. -/
  | receiveControlled
  /-- A read waiting for the peer's close frame. -/
  | closeWait
deriving Repr, BEq, DecidableEq

/-- One carrier operation an adapter interpreter executes for a transition. Timing, cancellation,
carrier errors and runtime synchronization stay with the adapter; waiter tokens cross the pure
seam so the session can hand the next turn to an abstract waiter. -/
inductive CarrierOp where
  /-- Read the carrier under this read class. -/
  | readCarrier (readClass : CarrierReadClass)
  /-- Write one complete frame and its write kind. -/
  | writeFrame (frame : Frame) (kind : FrameWriteKind)
  /-- Release the carrier. -/
  | releaseCarrier
  /-- Report a transport failure, ending the frame layer and releasing the carrier. -/
  | reportTransportFailure
  /-- Record an observed peer close frame. -/
  | observePeerClose (info : CloseInfo)
  /-- Flush a recorded deferred pong payload. -/
  | flushDeferredPong (payload : ByteArray)
  /-- Wait for a parked write's waiter token to resolve. -/
  | awaitTurn (token : WaiterToken)
  /-- Resolve a waiter token, admitting or refusing the parked write. -/
  | resolveTurn (token : WaiterToken) (admitted : Bool)
deriving BEq

/-- The result of one carrier read, without a transport cause type. -/
inductive ReadResult where
  /-- The carrier read returned bytes. -/
  | bytes (data : ByteArray)
  /-- The carrier ended cleanly. -/
  | endOfInput
  /-- The carrier read failed. -/
  | failed
deriving BEq

/-- The result of one frame write, without a transport cause type. -/
inductive WriteResult where
  | written
  | failed
deriving Repr, BEq

/-- The result of releasing the carrier, without a transport cause type. -/
inductive ReleaseResult where
  | released
  | failed
deriving Repr, BEq

/-- The result of waiting for a write turn. -/
inductive TurnResult where
  | admitted
  | refused
deriving Repr, BEq

/-- What an adapter interpreter reports back to the pure session for one carrier operation. -/
inductive CarrierOutcome where
  /-- A carrier read completed with bytes, a clean end, or a failure. -/
  | read (result : ReadResult)
  /-- A frame write completed or failed. -/
  | write (result : WriteResult)
  /-- A carrier release completed or failed. -/
  | release (result : ReleaseResult)
  /-- A write-turn wait resolved admitted or refused. -/
  | turn (result : TurnResult)
  /-- A transport failure ended the operation. -/
  | transportFailed
  /-- A peer close was observed with its parsed status. -/
  | peerCloseObserved (info : CloseInfo)
  /-- A deferred pong payload was flushed. -/
  | deferredPongFlushed (payload : ByteArray)
deriving BEq

namespace SocketView

/-- The requested read size: zero asks for at most 65,536 octets; a nonzero size is taken as
written. -/
def readSize (size : UInt64) : Nat :=
  if size == 0 then 65536 else size.toNat

/-- Split `bytes` at `count`, returning the leading `count` octets and the retained suffix. A
request that covers the whole buffer returns it without copying. -/
def splitBytes (bytes : ByteArray) (count : Nat) : ByteArray × ByteArray :=
  let n := min count bytes.size
  if n == bytes.size then
    (bytes, ByteArray.empty)
  else
    (bytes.extract 0 n, bytes.extract n bytes.size)

end SocketView

end Session
end Http.WebSocket

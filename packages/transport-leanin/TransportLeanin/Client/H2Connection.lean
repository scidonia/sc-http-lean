/-
  Per-worker HTTP/2 owner-lane connection actor for cleartext h2c prior knowledge.

  The `Client` facade and the worker-bound `Standalone` host exactly one HTTP/2 connection per
  worker per destination on demand. The connection episode runs on the owner worker's pinned
  lane inside public `LeanIn.Runtime.connectPinned`; the lane owns the socket, the pure
  `Http.H2.Multiplexer` connection state, HPACK, flow control, GOAWAY and frame scheduling. User
  tasks submit stream operations through a bounded shared command queue and observe typed
  outcomes through one-shot latches.

  Flow control is driven by the pure core. Request DATA is only framed under the peer's stream and
  connection send windows, and a streamed request body offers one piece at a time, pulling the
  next piece only after the previous piece has been written. Response DATA frames are intercepted
  per stream and fed to the pure core only as the consumer reads: an await consumes the response,
  a duplex or subscription handle pulls one piece per `next?`, and the core's `WINDOW_UPDATE`
  actions are written at that point. A `.streaming` response is instead fed to the pure core as
  each frame arrives, so its receive-window updates, frame budget and retirement stay current
  while the final response head, DATA pieces, trailers and end are queued as handle events for
  `nextEvent`. Control frames (SETTINGS, PING, WINDOW_UPDATE, RST_STREAM) process immediately.

  GOAWAY is intercepted before the pure step (which refuses it as a connection error). The peer's
  last stream identifier is read from the frame: streams above it, and queued submissions that
  were never written, fail typed `Error.goAwayUnprocessed lastStreamId` without writing any
  further frame for them; streams at or below it drain to completion. New work queues in a
  bounded FIFO until the old connection has drained and closed, or until the injected-clock drain
  deadline expires and leftovers fail typed `Error.drainDeadline`. A replacement connection is
  opened lazily only after the old episode has returned and its socket has closed, so two
  connections for one worker and destination never overlap.
-/
import Http.H2
import Http.H2.Stream
import Http.Session
import Http.Session.Transport
import Http.Value
import Http.Wire.Types
import LeanIn.Async
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.Client.Error
import TransportLeanin.Client.Connection
import TransportLeanin.Client.Runtime

namespace TransportLeanin.Client.Internal

open Http
open LeanIn.Runtime

/-- The terminal outcome of one HTTP/2 stream, below the policy failure vocabulary. -/
inductive H2StreamResult where
  /-- The pure core completed the stream with this response. -/
  | response (response : Response)
  /-- The caller cancelled the handle. -/
  | cancelled
  /-- The caller delivered the deadline signal to the handle. -/
  | deadline
  /-- The stream failed with a typed client error. -/
  | failure (error : Error)

private def resultToResponse (result : Http.H2.Result) : Response :=
  { version := { major := 2, minor := none }
    status := result.status
    headers := result.headers
    body := result.body
    trailers := result.trailers }

private def errorOfStreamOutcome : Http.H2.StreamError → Error
  | .transport .closed => .connectionLost "the HTTP/2 connection closed"
  | .transport (.readFailed detail) => .connectionLost detail
  | .transport (.writeFailed detail) =>
      .connectionLost s!"writing to the HTTP/2 connection failed: {detail}"
  | .protocol error =>
      .transport (.receiveFailed s!"HTTP/2 protocol refusal: {reprStr error}")
  | .hpack error =>
      .transport (.receiveFailed s!"HTTP/2 header-compression refusal: {reprStr error}")
  | .unsupportedRequest detail =>
      .transport (.protocolFailed (.invalidRequestBody detail))
  | .cancelled => .connectionLost "the stream was cancelled"
  | .deadline => .connectionLost "the stream reached its deadline"

private def streamResultOfOutcome :
    Except Http.H2.StreamError Http.H2.Result → H2StreamResult
  | .ok result => .response (resultToResponse result)
  | .error .cancelled => .cancelled
  | .error .deadline => .deadline
  | .error error => .failure (errorOfStreamOutcome error)

private def errorOfExchange : Http.H2.ExchangeError → Error
  | .transport .closed => .connectionLost "the HTTP/2 connection closed"
  | .transport (.readFailed detail) => .connectionLost detail
  | .transport (.writeFailed detail) =>
      .connectionLost s!"writing to the HTTP/2 connection failed: {detail}"
  | .protocol error =>
      .transport (.receiveFailed s!"HTTP/2 protocol refusal: {reprStr error}")
  | .hpack error =>
      .transport (.receiveFailed s!"HTTP/2 header-compression refusal: {reprStr error}")
  | .unsupportedRequest detail =>
      .transport (.protocolFailed (.invalidRequestBody detail))

private def connectionErrorOfStreamError (error : Http.H2.StreamError) : Error :=
  match error with
  | .transport e =>
      match e with
      | .closed => .connectionLost "the HTTP/2 connection closed"
      | .readFailed detail => .connectionLost detail
      | .writeFailed detail =>
          .connectionLost s!"writing to the HTTP/2 connection failed: {detail}"
  | .protocol e => .connectionLost s!"HTTP/2 protocol refusal: {reprStr e}"
  | .hpack e => .connectionLost s!"HTTP/2 header-compression refusal: {reprStr e}"
  | .unsupportedRequest detail => .connectionLost detail
  | .cancelled => .connectionLost "the stream was cancelled"
  | .deadline => .connectionLost "the stream reached its deadline"

/-! ## Body pull gate -/

private structure BodyGateState where
  admitted : Bool := false
  finished : Bool := false
  offered : Nat := 0
  written : Nat := 0

private structure BodyGate where
  state : Std.Mutex BodyGateState
  ready : Std.Condvar

namespace BodyGate

private def new : IO BodyGate := do
  pure { state := ← Std.Mutex.new ({} : BodyGateState), ready := ← Std.Condvar.new }

private def admit (gate : BodyGate) : IO Unit := do
  gate.state.atomically do
    let st ← get
    if !st.finished && !st.admitted then
      set { st with admitted := true }
  gate.ready.notifyAll

private def finish (gate : BodyGate) : IO Unit := do
  gate.state.atomically do
    let st ← get
    if !st.finished then
      set { st with finished := true }
  gate.ready.notifyAll

private def isFinished (gate : BodyGate) : IO Bool :=
  gate.state.atomically do pure (← get).finished

private def noteWritten (gate : BodyGate) (octets : Nat) : IO Unit := do
  gate.state.atomically do
    let st ← get
    if !st.finished then
      set { st with written := st.written + octets }
  gate.ready.notifyAll

private def noteOffered (gate : BodyGate) (octets : Nat) : IO Unit :=
  gate.state.atomically do
    let st ← get
    set { st with offered := st.offered + octets }

private def waitReady (gate : BodyGate) : IO Bool :=
  gate.state.atomicallyOnce gate.ready
    (pred := do
      let st ← get
      return st.finished || (st.admitted && st.written >= st.offered))
    (k := do
      let st ← get
      return !st.finished)

end BodyGate

/-! ## Shared state -/

/-- The generation-safe token naming one live stream handle slot. A slot is only addressed when
its current generation matches the token, so a stale token cannot reach a reused slot. -/
private structure H2HandleToken where
  index : Nat
  generation : Nat
deriving DecidableEq, BEq

/-- The owner-visible state cell of one stream handle, carrying the stream identifier assigned by
the lane, the first terminal outcome delivered for the handle, and the queued streaming events
for a `.streaming` handle. Events are consumed from `eventsOffset`; the cell is cleared when the
last event is taken and the handle's terminal outcome is observed. -/
private structure H2HandleState where
  streamId? : Option UInt32 := none
  result? : Option H2StreamResult := none
  events : Array Http.Session.StreamEvent := #[]
  eventsOffset : Nat := 0
  eventWaiters : Array (Latch Unit) := #[]

/-- Append one streaming event to a handle's event queue, restarting the storage once the queue
has drained so a long-lived stream does not retain consumed events. -/
private def appendHandleEvent (hs : H2HandleState)
    (event : Http.Session.StreamEvent) : H2HandleState :=
  if hs.eventsOffset >= hs.events.size then
    { hs with events := #[event], eventsOffset := 0 }
  else if hs.eventsOffset == 0 then
    { hs with events := hs.events.push event }
  else if hs.eventsOffset * 2 >= hs.events.size then
    { hs with
        events := (hs.events.extract hs.eventsOffset hs.events.size).push event,
        eventsOffset := 0 }
  else
    { hs with events := hs.events.push event }

private structure H2HandleImpl where
  token : H2HandleToken
  state : Std.Mutex H2HandleState

private structure H2HandleSpec where
  ty : Type
  ofImpl : H2HandleImpl → ty
  toImpl : ty → H2HandleImpl

private def h2HandleSpecImpl : H2HandleSpec where
  ty := H2HandleImpl
  ofImpl := id
  toImpl := id

private opaque h2HandleSpec : H2HandleSpec := h2HandleSpecImpl

/-- An opaque reference to one registered HTTP/2 stream handle: a generation-safe slot token and
its owner-visible state cell. No public constructor or field exposes either. -/
def H2Handle : Type := h2HandleSpec.ty

private def H2Handle.ofImpl (impl : H2HandleImpl) : H2Handle :=
  h2HandleSpec.ofImpl impl

private def H2Handle.toImpl (handle : H2Handle) : H2HandleImpl :=
  h2HandleSpec.toImpl handle

private def handleToken (handle : H2Handle) : H2HandleToken :=
  (H2Handle.toImpl handle).token

private def handleStateCell (handle : H2Handle) : Std.Mutex H2HandleState :=
  (H2Handle.toImpl handle).state

private structure H2HandleEntry where
  kind : Http.Session.StreamKind
  limit : Nat
  stateCell? : Option (Std.Mutex H2HandleState)
  streamId? : Option UInt32 := none
  result? : Option H2StreamResult := none
  awaitWaiters : Array (Latch H2StreamResult) := #[]

private structure H2HandleSlot where
  generation : Nat := 0
  entry? : Option H2HandleEntry := none

private structure OpenReq where
  handle : H2HandleToken
  stateCell? : Option (Std.Mutex H2HandleState)
  kind : Http.Session.StreamKind
  block : ByteArray
  endStream : Bool
  body : ByteArray
  declared : Option Nat
  source : Option Http.BodySource
  latch? : Option (Latch (Option UInt32)) := none
  autoConsume : Bool := false

private inductive H2Command where
  | pull (handle : H2HandleToken) (latch : Latch (Option ByteArray))
  | wakeAwait (handle : H2HandleToken)
  | cancel (handle : H2HandleToken) (latch : Latch Unit)
  | deadline (handle : H2HandleToken) (latch : Latch Unit)
  | complete (handle : H2HandleToken) (latch : Latch Unit)
  | bodyChunk (handle : H2HandleToken) (piece : ByteArray)
  | bodyEnd (handle : H2HandleToken)
  | bodyFailed (handle : H2HandleToken) (detail : String)

private structure SharedState where
  handles : Array H2HandleSlot := #[]
  freeSlots : Array Nat := #[]
  newOpens : Array OpenReq := #[]
  deferredOpens : Array OpenReq := #[]
  commands : Array H2Command := #[]
  wakePending : Bool := false
  readStop? : Option LeanIn.Task.Cancel := none
  managerCell? : Option (LeanIn.Task.Join Unit) := none
  managerPending : Bool := false
  closeRequested : Bool := false
  closeWaiters : Array (Latch (Option Error)) := #[]
  closed : Bool := false
  closeError? : Option Error := none
  drainExpired : Bool := false
  episodeEstablished : Bool := false
  episodeError? : Option Error := none

private structure H2Shared where
  state : Std.Mutex SharedState
  push : LeanIn.Task.Item → BaseIO Unit
  worker : Nat
  host : String
  port : Nat
  resolver : LeanIn.Net.Resolver
  connectTimeoutMs : UInt32
  pendingLimit : Nat
  drainDeadlineMs : Nat
  maxBodyBytes : Nat
  controls : IO TransportLeanin.Controls

private structure H2ConnectionImpl where
  shared : H2Shared

private structure H2ConnectionSpec where
  ty : Type
  ofImpl : H2ConnectionImpl → ty
  toImpl : ty → H2ConnectionImpl

private def h2ConnectionSpecImpl : H2ConnectionSpec where
  ty := H2ConnectionImpl
  ofImpl := id
  toImpl := id

private opaque h2ConnectionSpec : H2ConnectionSpec := h2ConnectionSpecImpl

/-- An opaque per-worker HTTP/2 connection actor. -/
def H2Connection : Type := h2ConnectionSpec.ty

private def H2Connection.ofImpl (impl : H2ConnectionImpl) : H2Connection :=
  h2ConnectionSpec.ofImpl impl

private def H2Connection.toImpl (conn : H2Connection) : H2ConnectionImpl :=
  h2ConnectionSpec.toImpl conn

private def H2Connection.shared (conn : H2Connection) : H2Shared :=
  (H2Connection.toImpl conn).shared

/-! ## Pinned connection helpers -/

private instance : Inhabited (LeanIn.Runtime.Pinned α) :=
  ⟨LeanIn.Runtime.Pinned.fail default⟩

private def ownerIO {α : Type} (pc : LeanIn.Runtime.PinnedConn) (action : IO α) :
    LeanIn.Runtime.Pinned α := do
  let result ← LeanIn.Runtime.PinnedConn.awaitLeaf pc fun resume => do
    let outcome : Except IO.Error α ←
      try pure (.ok (← action)) catch error => pure (.error error)
    resume (match outcome with
      | .ok value => .value value
      | .error error => .error error)
  match result with
  | .value value => pure value
  | .error error => throw error
  | .abort error => throw error

private def pinnedSend (pc : LeanIn.Runtime.PinnedConn) (bytes : ByteArray) :
    LeanIn.Runtime.Pinned (Except IO.Error Unit) :=
  LeanIn.Runtime.Pinned.handle
    (show LeanIn.Runtime.Pinned (Except IO.Error Unit) from do
      LeanIn.Runtime.PinnedConn.send pc bytes
      pure (.ok ()))
    (fun error => pure (.error error))

/-- Shut the write side down as an awaited pinned operation, so the peer observes FIN/EOF while
the owner lane still drives its native loop instead of leaving the close as a queued submission
behind a parked owner. -/
private def pinnedShutdown (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit :=
  LeanIn.Runtime.Pinned.handle
    (show LeanIn.Runtime.Pinned Unit from LeanIn.Runtime.PinnedConn.shutdown pc)
    (fun _ => pure ())

private def ownerPush (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Task.Item → BaseIO Unit :=
  fun item => do
    let _ ← (LeanIn.Runtime.PinnedConn.route pc).admissionPush item
    pure ()

private def runPinnedMachine {α : Type} (pc : LeanIn.Runtime.PinnedConn)
    (start : LeanIn.Runtime.PinnedConn → LeanIn.Async.CompletionOf IO.Error α →
      LeanIn.Async.AbortDestination → IO Unit) :
    LeanIn.Runtime.Pinned (Except IO.Error α) := do
  let route := LeanIn.Runtime.PinnedConn.route pc
  let body : LeanIn.Runtime.PinnedConn → LeanIn.Task.EAsync IO.Error α :=
    fun pc' =>
      ⟨fun k ctx => do
        start pc'
          ({ done := fun value => k (.ok value) ctx,
             fail := fun error => k (.error error) ctx } :
            LeanIn.Async.CompletionOf IO.Error α)
          (fun _ => pure ())
      ⟩
  route.run body

private async def recvWithMachine (pc : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) :
    Except LeanIn.Net.Error (Option (Option ByteArray)) := do
  let outcome : Except LeanIn.Net.Error (Option (Option ByteArray)) :=
    await (LeanIn.Async.awaitOp push
      (LeanIn.Runtime.PinnedConn.recvWith? pc clock controls))
  return outcome

private def pinnedRecvWith? (pc : LeanIn.Runtime.PinnedConn)
    (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) :
    LeanIn.Runtime.Pinned (Except LeanIn.Net.Error (Option (Option ByteArray))) := do
  match ← runPinnedMachine pc (fun pc' done abort =>
      recvWithMachine.runWithAbort pc' (ownerPush pc') clock controls done abort) with
  | .ok outcome => pure outcome
  | .error routeError =>
      if toString routeError ==
          toString (LeanIn.Runtime.PinnedConn.route pc).closedError then
        pure (.error .closed)
      else
        pure (.error (.io (toString routeError)))

private def causeText (error : IO.Error) : String := toString error

/-! ## Connection lane state -/

private structure ActiveStream where
  handle : H2HandleToken
  streamId : UInt32
  kind : Http.Session.StreamKind
  stateCell? : Option (Std.Mutex H2HandleState) := none
  autoConsume : Bool := false
  rawData : Array Http.H2.Codec.Frame := #[]
  rawDataOffset : Nat := 0
  pullWaiters : Array (Latch (Option ByteArray)) := #[]
  gate? : Option BodyGate := none
  sourceDone : Bool := false

private structure LaneState where
  core : Http.H2.Multiplexer.State
  buffer : ByteArray := ByteArray.empty
  bufferOffset : Nat := 0
  active : Array ActiveStream := #[]
  draining : Bool := false
  lastStreamId : UInt32 := 0
  closing : Bool := false
  drainDeadlineAt : Option Nat := none
  timerCancel? : Option LeanIn.Task.Cancel := none
  suppressed : Array UInt32 := #[]

/-- Append to a buffered response-frame queue, restarting the storage once the queue is drained so
a long-lived stream never retains consumed frames. -/
private def activeRawPush (item : ActiveStream) (frame : Http.H2.Codec.Frame) : ActiveStream :=
  if item.rawDataOffset >= item.rawData.size then
    { item with rawData := #[frame], rawDataOffset := 0 }
  else
    let (queue, offset) :=
      if item.rawDataOffset > 0 && item.rawDataOffset * 2 >= item.rawData.size then
        (item.rawData.extract item.rawDataOffset item.rawData.size, 0)
      else
        (item.rawData, item.rawDataOffset)
    { item with rawData := queue.push frame, rawDataOffset := offset }

/-- Take the head of a buffered response-frame queue, clearing the storage when it drains. -/
private def activeRawTake? (item : ActiveStream) :
    Option (Http.H2.Codec.Frame × ActiveStream) :=
  match item.rawData[item.rawDataOffset]? with
  | none => none
  | some frame =>
      let next := item.rawDataOffset + 1
      let rest :=
        if next >= item.rawData.size then
          { item with rawData := #[], rawDataOffset := 0 }
        else
          { item with rawDataOffset := next }
      some (frame, rest)

/-- Take the first waiting pull latch, avoiding a copy when it is the only waiter. -/
private def popPullWaiter? (waiters : Array (Latch (Option ByteArray))) :
    Option (Latch (Option ByteArray) × Array (Latch (Option ByteArray))) :=
  match waiters[0]? with
  | none => none
  | some waiter =>
      let rest :=
        if waiters.size == 1 then #[] else waiters.extract 1 waiters.size
      some (waiter, rest)

/-- Append received octets to a partially consumed frame buffer, compacting first when a
prefix has already been processed. -/
private def appendLaneBuffer (lane : LaneState) (bytes : ByteArray) : LaneState :=
  if lane.bufferOffset >= lane.buffer.size then
    { lane with buffer := bytes, bufferOffset := 0 }
  else if lane.bufferOffset == 0 then
    { lane with buffer := lane.buffer ++ bytes }
  else
    { lane with
        buffer := (lane.buffer.extract lane.bufferOffset lane.buffer.size) ++ bytes,
        bufferOffset := 0 }

private def findActiveByHandle (active : Array ActiveStream) (handle : H2HandleToken) :
    Option (Nat × ActiveStream) :=
  let rec go (i fuel : Nat) : Option (Nat × ActiveStream) :=
    match fuel with
    | 0 => none
    | fuel + 1 =>
        match active[i]? with
        | none => none
        | some item =>
            if item.handle == handle then some (i, item) else go (i + 1) fuel
  go 0 active.size

private def findActiveByStream (active : Array ActiveStream) (streamId : UInt32) :
    Option (Nat × ActiveStream) :=
  let rec go (i fuel : Nat) : Option (Nat × ActiveStream) :=
    match fuel with
    | 0 => none
    | fuel + 1 =>
        match active[i]? with
        | none => none
        | some item =>
            if item.streamId == streamId then some (i, item) else go (i + 1) fuel
  go 0 active.size

private def replaceActive (active : Array ActiveStream) (index : Nat)
    (stream : ActiveStream) : Array ActiveStream :=
  active.modify index (fun _ => stream)

private def removeActive (active : Array ActiveStream) (index : Nat) : Array ActiveStream :=
  active.eraseIdxIfInBounds index

private def resolvePullWaiters (shared : H2Shared) (waiters : Array (Latch (Option ByteArray))) :
    IO Unit := do
  for waiter in waiters do
    Latch.resolve waiter shared.push (.ok none)

private def validEntry? (st : SharedState) (token : H2HandleToken) :
    Option H2HandleEntry :=
  match st.handles[token.index]? with
  | some slot =>
      if slot.generation == token.generation then slot.entry? else none
  | none => none

private def putEntry (st : SharedState) (token : H2HandleToken)
    (entry : H2HandleEntry) : SharedState :=
  match st.handles[token.index]? with
  | some slot =>
      if slot.generation == token.generation then
        let nextSlot := { slot with entry? := some entry }
        { st with handles := st.handles.set! token.index nextSlot }
      else st
  | none => st

private def appendHandleSlot (st : SharedState) (stateCell? : Option (Std.Mutex H2HandleState))
    (kind : Http.Session.StreamKind) (limit : Nat)
    (waiters : Array (Latch H2StreamResult)) : SharedState × H2HandleToken :=
  let index := st.handles.size
  let token : H2HandleToken := { index := index, generation := 0 }
  let entry : H2HandleEntry :=
    { kind := kind, limit := limit, stateCell? := stateCell?, awaitWaiters := waiters }
  let initial : H2HandleSlot := { generation := 0, entry? := some entry }
  ({ st with handles := st.handles.push initial }, token)

private def allocateHandle (st : SharedState)
    (stateCell? : Option (Std.Mutex H2HandleState))
    (kind : Http.Session.StreamKind) (limit : Nat)
    (waiters : Array (Latch H2StreamResult) := #[]) :
    SharedState × H2HandleToken :=
  match st.freeSlots[st.freeSlots.size - 1]? with
  | some index =>
      match st.handles[index]? with
      | some slot =>
          if slot.entry?.isNone then
            let token : H2HandleToken := { index := index, generation := slot.generation }
            let entry : H2HandleEntry :=
              { kind := kind, limit := limit, stateCell? := stateCell?,
                awaitWaiters := waiters }
            let nextSlot := { slot with entry? := some entry }
            ({ st with
                handles := st.handles.set! index nextSlot,
                freeSlots := st.freeSlots.extract 0 (st.freeSlots.size - 1) }, token)
          else appendHandleSlot st stateCell? kind limit waiters
      | none => appendHandleSlot st stateCell? kind limit waiters
  | none => appendHandleSlot st stateCell? kind limit waiters

/-- Record the first terminal outcome for a handle, resolve its waiters once, and return the slot
to the free list. The state cell is written before the slot is cleared so an owner observing a
missing token always finds the terminal outcome. -/
private def completeHandle (shared : H2Shared) (token : H2HandleToken)
    (result : H2StreamResult) : IO Unit := do
  let taken : Option (Http.Session.StreamKind × Option (Std.Mutex H2HandleState) ×
      Array (Latch H2StreamResult)) ←
    shared.state.atomically do
      let st ← get
      match validEntry? st token with
      | some entry =>
          if entry.result?.isSome then
            pure none
          else
            let updated :=
              { entry with result? := some result, awaitWaiters := #[] }
            set (putEntry st token updated)
            pure (some (entry.kind, entry.stateCell?, entry.awaitWaiters))
      | none => pure none
  match taken with
  | none => pure ()
  | some (kind, cell?, waiters) => do
      let mut eventWaiters : Array (Latch Unit) := #[]
      match cell? with
      | some cell =>
          let wake ← cell.atomically do
            let hs ← get
            if hs.result?.isSome then
              let ws := hs.eventWaiters
              set { hs with eventWaiters := #[] }
              pure ws
            else
              let hs' :=
                match kind with
                | .streaming =>
                    match result with
                    | .response response =>
                        let withTrailers :=
                          if response.trailers.isEmpty then hs
                          else appendHandleEvent hs (.trailers response.trailers)
                        let withEnd := appendHandleEvent withTrailers .end
                        { withEnd with result? := some result }
                    | _ => { hs with result? := some result }
                | _ => { hs with result? := some result }
              let ws := hs'.eventWaiters
              set { hs' with eventWaiters := #[] }
              pure ws
          eventWaiters := wake
      | none => pure ()
      for waiter in eventWaiters do
        Latch.resolve waiter shared.push (.ok ())
      for waiter in waiters do
        Latch.resolve waiter shared.push (.ok result)
      shared.state.atomically do
        let st ← get
        match st.handles[token.index]? with
        | some slot =>
            if slot.generation == token.generation then
              match slot.entry? with
              | some entry =>
                  if entry.result?.isSome then
                    let freed : H2HandleSlot :=
                      { generation := slot.generation + 1, entry? := none }
                    set { st with
                      handles := st.handles.set! token.index freed,
                      freeSlots := st.freeSlots.push token.index }
              | none => pure ()
            else pure ()
        | none => pure ()

private def setStreamId (shared : H2Shared) (token : H2HandleToken)
    (cell? : Option (Std.Mutex H2HandleState)) (streamId : UInt32) : IO Unit := do
  shared.state.atomically do
    let st ← get
    match validEntry? st token with
    | some entry =>
        set (putEntry st token { entry with streamId? := some streamId })
    | none => pure ()
  match cell? with
  | some cell =>
      cell.atomically do
        let hs ← get
        if hs.streamId?.isNone then
          set { hs with streamId? := some streamId }
  | none => pure ()

private structure WakeActions where
  stopToken? : Option LeanIn.Task.Cancel := none
  managerCell? : Option (LeanIn.Task.Join Unit) := none

/-- State transition shared by every lane submission: mark work pending, take the armed read-stop
token and parked manager cell, and remember to wake the manager. The caller performs the state
mutation under the shared-state mutex and fires the returned cancellation/join outside it. -/
private def notifyWorkState (st : SharedState) : SharedState × WakeActions :=
  let cell := st.managerCell?
  ({ st with
      wakePending := true
      readStop? := none
      managerCell? := none
      managerPending := st.managerPending || cell.isNone },
   { stopToken? := st.readStop?, managerCell? := cell })

/-- Cancel the taken read-stop token, then resolve the parked manager cell, outside the lock. -/
private def fireWake (shared : H2Shared) (wake : WakeActions) : IO Unit := do
  match wake.stopToken? with
  | some token => LeanIn.Task.Cancel.cancel token
  | none => pure ()
  match wake.managerCell? with
  | some cell =>
      let _ ← LeanIn.Task.Join.resolveFirst? cell shared.push ()
      pure ()
  | none => pure ()

private def takeLaneInputs (shared : H2Shared) : IO (Array OpenReq × Array H2Command × Bool × Bool) :=
  shared.state.atomically do
    let st ← get
    let opens := st.newOpens
    let commands := st.commands
    let closeReq := st.closeRequested
    let drainExp := st.drainExpired
    set { st with
      newOpens := #[]
      commands := #[]
      wakePending := false
      managerPending := false }
    pure (opens, commands, closeReq, drainExp)

private def takeDeferredOpens (shared : H2Shared) : IO (Array OpenReq) :=
  shared.state.atomically do
    let st ← get
    let opens := st.deferredOpens
    set { st with deferredOpens := #[] }
    pure opens

private def deferOpen (shared : H2Shared) (req : OpenReq) : IO Bool :=
  shared.state.atomically do
    let st ← get
    if st.deferredOpens.size < shared.pendingLimit then
      set { st with deferredOpens := st.deferredOpens.push req }
      pure true
    else
      pure false

private def rejectOpen (shared : H2Shared) (req : OpenReq) (error : Error) : IO Unit := do
  completeHandle shared req.handle (.failure error)
  match req.latch? with
  | some latch => Latch.resolve latch shared.push (.error error)
  | none => pure ()

private def failAllOpens (shared : H2Shared) (error : Error) : IO Unit := do
  let opens ← shared.state.atomically do
    let st ← get
    let opens := st.newOpens ++ st.deferredOpens
    set { st with newOpens := #[], deferredOpens := #[] }
    pure opens
  for req in opens do
    rejectOpen shared req error

private def failQueuedActive (shared : H2Shared) (laneRef : IO.Ref LaneState) (error : Error) :
    Pinned Unit := do
  pinnedIO do
    let lane ← laneRef.get
    let core := lane.core
    let mut remaining : Array ActiveStream := #[]
    let mut queued : Array ActiveStream := #[]
    for item in lane.active do
      if Http.H2.Multiplexer.State.streamQueued core item.streamId then
        queued := queued.push item
      else
        remaining := remaining.push item
    for item in queued do
      resolvePullWaiters shared item.pullWaiters
      match item.gate? with
      | some gate => gate.finish
      | none => pure ()
      completeHandle shared item.handle (.failure error)
    laneRef.set { lane with active := remaining }

private def failLaneActive (shared : H2Shared) (laneRef : IO.Ref LaneState)
    (error : Error) : Pinned Unit := do
  pinnedIO do
    let lane ← laneRef.get
    for item in lane.active do
      resolvePullWaiters shared item.pullWaiters
      match item.gate? with
      | some gate => gate.finish
      | none => pure ()
      completeHandle shared item.handle (.failure error)
    laneRef.set { lane with active := #[] }

private def admitGates (laneRef : IO.Ref LaneState) : Pinned Unit := do
  pinnedIO do
    let lane ← laneRef.get
    for item in lane.active do
      match item.gate? with
      | some gate =>
          if Http.H2.Multiplexer.State.streamActive lane.core item.streamId then
            gate.admit
      | none => pure ()

/-! ## Core step and actions -/

private def flushFrameBatch (pc : LeanIn.Runtime.PinnedConn)
    (laneRef : IO.Ref LaneState) (bytes : ByteArray)
    (dataFrames : Array (UInt32 × Nat)) : Pinned (Except Error Unit) := do
  if bytes.isEmpty then
    pure (.ok ())
  else
    match ← pinnedSend pc bytes with
    | .error ioError =>
        pure (.error (.connectionLost s!"carrier write failed: {causeText ioError}"))
    | .ok () =>
        if dataFrames.isEmpty then
          pure (.ok ())
        else
          pinnedIO do
            let lane ← laneRef.get
            for entry in dataFrames do
              match findActiveByStream lane.active entry.1 with
              | some (_, item) =>
                  match item.gate? with
                  | some gate => gate.noteWritten entry.2
                  | none => pure ()
              | none => pure ()
          pure (.ok ())

private partial def performActionsListFrom (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (suppressed : Array UInt32) (maxFrameSize : Nat)
    (actions : Array Http.H2.Multiplexer.Action) (index : Nat) (pending : ByteArray)
    (dataFrames : Array (UInt32 × Nat)) : Pinned (Except Error Unit) := do
  if h : index < actions.size then
    match actions[index] with
    | .publish streamId outcome =>
        match ← flushFrameBatch pc laneRef pending dataFrames with
        | .error error => pure (.error error)
        | .ok () =>
            pinnedIO do
              let lane ← laneRef.get
              match findActiveByStream lane.active streamId with
              | none => pure ()
              | some (activeIndex, item) =>
                  let active := removeActive lane.active activeIndex
                  laneRef.set { lane with active := active }
                  resolvePullWaiters shared item.pullWaiters
                  match item.gate? with
                  | some gate => gate.finish
                  | none => pure ()
                  completeHandle shared item.handle (streamResultOfOutcome outcome)
            performActionsListFrom pc shared laneRef suppressed maxFrameSize
              actions (index + 1) ByteArray.empty #[]
    | .writeFrame frame =>
        if frame.streamId != 0 && suppressed.any fun id => id == frame.streamId then
          performActionsListFrom pc shared laneRef suppressed maxFrameSize
            actions (index + 1) pending dataFrames
        else
          match Http.H2.Codec.encode frame maxFrameSize with
          | .error error =>
              match ← flushFrameBatch pc laneRef pending dataFrames with
              | .error flushError => pure (.error flushError)
              | .ok () =>
                  pure (.error (.connectionLost
                    s!"the HTTP/2 connection could not frame its own bytes: {reprStr error}"))
          | .ok bytes =>
              let pending' :=
                if pending.isEmpty then bytes else pending ++ bytes
              let dataFrames' :=
                if frame.frameType == .data then
                  dataFrames.push (frame.streamId, frame.payload.size)
                else dataFrames
              performActionsListFrom pc shared laneRef suppressed maxFrameSize
                actions (index + 1) pending' dataFrames'
  else
    match ← flushFrameBatch pc laneRef pending dataFrames with
    | .error error => pure (.error error)
    | .ok () => do
        admitGates laneRef
        pure (.ok ())

private def performActionsList (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (maxFrameSize : Nat)
    (actions : Array Http.H2.Multiplexer.Action) : Pinned (Except Error Unit) := do
  let suppressed ← pinnedIO do pure (← laneRef.get).suppressed
  performActionsListFrom pc shared laneRef suppressed maxFrameSize actions 0
    ByteArray.empty #[]

/-- The event-state cell of the active `.streaming` stream named by `streamId`, if any. -/
private def findStreamingCell? (lane : LaneState) (streamId : UInt32) :
    Option (Std.Mutex H2HandleState) :=
  match findActiveByStream lane.active streamId with
  | some (_, item) => if item.kind == .streaming then item.stateCell? else none
  | none => none

/-- Queue one streaming event on the active stream's handle cell and wake any pending
`nextEvent` waiters through the shared owner-lane push. -/
private def enqueueStreamEvent (shared : H2Shared) (laneRef : IO.Ref LaneState)
    (streamId : UInt32) (event : Http.Session.StreamEvent) : IO Unit := do
  let cell? ← do
    let lane ← laneRef.get
    pure (findStreamingCell? lane streamId)
  match cell? with
  | none => pure ()
  | some cell =>
      let waiters ← cell.atomically do
        let hs ← get
        let next := appendHandleEvent hs event
        let ws := hs.eventWaiters
        set { next with eventWaiters := #[] }
        pure ws
      for waiter in waiters do
        Latch.resolve waiter shared.push (.ok ())

private def applyEvent (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (event : Http.H2.Multiplexer.Event)
    (dataEvent? : Option (UInt32 × ByteArray) := none) :
    Pinned (Except Error Unit) := do
  let stepped : Except Http.H2.StreamError
      (Nat × Array Http.H2.Multiplexer.Action × Array Http.H2.Multiplexer.Observation) ←
    pinnedIO do
      let lane ← laneRef.get
      match Http.H2.Multiplexer.stepObserved lane.core event with
      | .error error => pure (Except.error error)
      | .ok (next, actions, observations) =>
          laneRef.set { lane with core := next }
          pure (Except.ok
            (Http.H2.Multiplexer.State.maxFrameSize next, actions, observations))
  match stepped with
  | .error error => pure (.error (connectionErrorOfStreamError error))
  | .ok (maxFrameSize, actions, observations) =>
      pinnedIO do
        for observation in observations do
          match observation with
          | .responseHead streamId response =>
              enqueueStreamEvent shared laneRef streamId (.head response)
        match dataEvent? with
        | some (streamId, payload) =>
            if !payload.isEmpty then
              enqueueStreamEvent shared laneRef streamId (.data payload)
        | none => pure ()
      performActionsList pc shared laneRef maxFrameSize actions

/-! ## Stream commands -/

private partial def bodyWorker (shared : H2Shared) (gate : BodyGate) (handle : H2HandleToken)
    (source : Http.BodySource) : IO Unit := do
  let offerBody (command : H2Command) : IO Bool := do
    if ← gate.isFinished then
      pure false
    else do
      let wake ← shared.state.atomically do
        let st ← get
        let (st', wake) := notifyWorkState
          { st with commands := st.commands.push command }
        set st'
        pure wake
      fireWake shared wake
      pure true
  let rec pull (reader : Http.BodyReader) : IO Unit := do
    if ← gate.waitReady then
      let observation ← reader.next
      match observation with
      | .piece bytes =>
          if bytes.isEmpty then
            pull reader
          else
            if ← offerBody (.bodyChunk handle bytes) then
              gate.noteOffered bytes.size
              pull reader
            else
              pure ()
      | .end =>
          let _ ← offerBody (.bodyEnd handle)
          pure ()
      | .error detail =>
          let _ ← offerBody (.bodyFailed handle
            s!"the request body source failed: {detail}")
          pure ()
  try
    if ← gate.waitReady then
      let reader ← source.openReader
      pull reader
  catch error => do
    let _ ← offerBody (.bodyFailed handle
      s!"the request body source failed: {toString error}")
    pure ()

private partial def submitOpen (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (req : OpenReq) : Pinned (Except Error Unit) := do
  let lane ← pinnedIO laneRef.get
  let core := lane.core
  let streamId := UInt32.ofNat (Http.H2.Multiplexer.State.nextClientStreamId core)
  match Http.H2.Multiplexer.submitRefusal? core req.block with
  | some error =>
      pinnedIO (rejectOpen shared req (errorOfExchange error))
      pure (.ok ())
  | none =>
      let gate? ← pinnedIO do
        match req.source with
        | some _ => pure (some (← BodyGate.new))
        | none => pure (none : Option BodyGate)
      let active : ActiveStream :=
        { handle := req.handle
          streamId := streamId
          kind := req.kind
          stateCell? := req.stateCell?
          autoConsume := req.autoConsume
          gate? := gate? }
      pinnedIO (laneRef.modify fun l => { l with active := l.active.push active })
      match ← applyEvent pc shared laneRef
          (.submit req.block req.endStream req.body req.declared) with
      | .error error =>
          pinnedIO do
            let lane ← laneRef.get
            laneRef.set { lane with
              active := lane.active.filter fun item =>
                !(item.handle == req.handle) }
            completeHandle shared req.handle (.failure error)
            match req.latch? with
            | some latch => Latch.resolve latch shared.push (.error error)
            | none => pure ()
            match gate? with
            | some gate => gate.finish
            | none => pure ()
          pure (.error error)
      | .ok () =>
          pinnedIO do
            setStreamId shared req.handle req.stateCell? streamId
            match req.latch? with
            | some latch => Latch.resolve latch shared.push (.ok (some streamId))
            | none => pure ()
            match req.source, gate? with
            | some source, some gate =>
                let _ ← IO.asTask (bodyWorker shared gate req.handle source)
                  _root_.Task.Priority.dedicated
                pure ()
            | _, _ => pure ()
          pure (.ok ())

private inductive PullFound where
  | frame (frame : Http.H2.Codec.Frame)
  | waiting
  | missing

private partial def pullNext (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (handle : H2HandleToken)
    (latch : Latch (Option ByteArray)) :
    Pinned (Except Error Unit) := do
  let found : PullFound ← pinnedIO do
    let lane ← laneRef.get
    match findActiveByHandle lane.active handle with
    | none => pure .missing
    | some (index, item) =>
        match activeRawTake? item with
        | some (frame, rest) =>
            laneRef.set { lane with
              active := replaceActive lane.active index rest }
            pure (.frame frame)
        | none =>
            if item.autoConsume then
              pure .missing
            else
              let updated := { item with pullWaiters := item.pullWaiters.push latch }
              laneRef.set { lane with
                active := replaceActive lane.active index updated }
              pure .waiting
  match found with
  | .frame frame =>
      let payload :=
        match Http.H2.Codec.applicationPayload? frame with
        | .ok bytes => bytes
        | .error _ => ByteArray.empty
      match ← applyEvent pc shared laneRef (.frame frame) with
      | .error error =>
          pinnedIO (Latch.resolve latch shared.push (.error error))
          pure (.error error)
      | .ok () =>
          if !payload.isEmpty then
            pinnedIO (Latch.resolve latch shared.push (.ok (some payload)))
            pure (.ok ())
          else
            pullNext pc shared laneRef handle latch
  | .waiting => pure (.ok ())
  | .missing =>
      pinnedIO (Latch.resolve latch shared.push (.ok none))
      pure (.ok ())

private def feedBufferedForHandle (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (handle : H2HandleToken) :
    Pinned (Except Error Unit) := do
  let frames ← pinnedIO do
    let lane ← laneRef.get
    match findActiveByHandle lane.active handle with
    | none => pure (#[] : Array Http.H2.Codec.Frame)
    | some (index, item) =>
        let frames :=
          if item.rawDataOffset == 0 then
            item.rawData
          else if item.rawDataOffset >= item.rawData.size then
            #[]
          else
            item.rawData.extract item.rawDataOffset item.rawData.size
        laneRef.set { lane with
          active := replaceActive lane.active index
            { item with autoConsume := true, rawData := #[], rawDataOffset := 0 } }
        pure frames
  let mut outcome : Except Error Unit := .ok ()
  let mut stopped := false
  for frame in frames do
    if !stopped then
      match ← applyEvent pc shared laneRef (.frame frame) with
      | .error error =>
          outcome := .error error
          stopped := true
      | .ok () => pure ()
  pure outcome

private def processPullCommand (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (handle : H2HandleToken)
    (latch : Latch (Option ByteArray)) :
    Pinned (Except Error Unit) := do
  pullNext pc shared laneRef handle latch

private def processAwaitWake (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (handle : H2HandleToken) :
    Pinned (Except Error Unit) := do
  feedBufferedForHandle pc shared laneRef handle

private def processSignal (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (handle : H2HandleToken) (latch : Latch Unit)
    (isDeadline : Bool) : Pinned (Except Error Unit) := do
  let streamId? ← pinnedIO do
    let lane ← laneRef.get
    pure (match findActiveByHandle lane.active handle with
      | some (_, item) => some item.streamId
      | none => none)
  match streamId? with
  | none => do
      pinnedIO (Latch.resolve latch shared.push (.ok ()))
      pure (.ok ())
  | some streamId =>
      let event : Http.H2.Multiplexer.Event :=
        if isDeadline then .deadline streamId else .cancel streamId
      match ← applyEvent pc shared laneRef event with
      | .error error => pure (.error error)
      | .ok () =>
          pinnedIO (Latch.resolve latch shared.push (.ok ()))
          pure (.ok ())

private def processComplete (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (handle : H2HandleToken) (latch : Latch Unit) :
    Pinned (Except Error Unit) := do
  let result? ← pinnedIO do
    let lane ← laneRef.get
    match findActiveByHandle lane.active handle with
    | none => pure (none)
    | some (index, item) =>
        if item.sourceDone then
          pure (none)
        else
          laneRef.set { lane with
            active := replaceActive lane.active index { item with sourceDone := true } }
          match item.gate? with
          | some gate => gate.finish
          | none => pure ()
          pure (some item.streamId)
  match result? with
  | none => do
      pinnedIO (Latch.resolve latch shared.push (.ok ()))
      pure (.ok ())
  | some streamId =>
      match ← applyEvent pc shared laneRef (.bodyEnd streamId) with
      | .error error => pure (.error error)
      | .ok () =>
          pinnedIO (Latch.resolve latch shared.push (.ok ()))
          pure (.ok ())

private def processBodyCommand (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (handle : H2HandleToken)
    (eventFor : UInt32 → Http.H2.Multiplexer.Event) : Pinned (Except Error Unit) := do
  let streamId? ← pinnedIO do
    let lane ← laneRef.get
    pure (match findActiveByHandle lane.active handle with
      | some (_, item) =>
          if Http.H2.Multiplexer.State.streamActive lane.core item.streamId then
            some item.streamId
          else none
      | none => none)
  match streamId? with
  | none => pure (.ok ())
  | some streamId => applyEvent pc shared laneRef (eventFor streamId)

private def processCommand (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (command : H2Command) : Pinned (Except Error Unit) :=
  match command with
  | .pull handle latch => processPullCommand pc shared laneRef handle latch
  | .wakeAwait handle => processAwaitWake pc shared laneRef handle
  | .cancel handle latch => processSignal pc shared laneRef handle latch false
  | .deadline handle latch => processSignal pc shared laneRef handle latch true
  | .complete handle latch => processComplete pc shared laneRef handle latch
  | .bodyChunk handle piece =>
      processBodyCommand pc shared laneRef handle (fun id => .bodyChunk id piece false)
  | .bodyEnd handle =>
      processBodyCommand pc shared laneRef handle (fun id => .bodyEnd id)
  | .bodyFailed handle detail =>
      processBodyCommand pc shared laneRef handle (fun id => .bodyFailed id detail)

private partial def processCommandsAt (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (commands : Array H2Command) (index : Nat) :
    Pinned (Except Error Unit) := do
  if h : index < commands.size then
    match ← processCommand pc shared laneRef commands[index] with
    | .error error => pure (.error error)
    | .ok () => processCommandsAt pc shared laneRef commands (index + 1)
  else
    pure (.ok ())

private def processOpen (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (req : OpenReq) : Pinned (Except Error Unit) := do
  let lane ← pinnedIO laneRef.get
  if lane.closing then
    pinnedIO (rejectOpen shared req .closing)
    pure (.ok ())
  else if lane.draining then
    let accepted ← pinnedIO (deferOpen shared req)
    if !accepted then
      pinnedIO (rejectOpen shared req (.busy "the pending queue is full"))
    pure (.ok ())
  else
    let core := lane.core
    let mut activeCount := 0
    let mut queuedCount := 0
    for item in lane.active do
      if Http.H2.Multiplexer.State.streamActive core item.streamId then
        activeCount := activeCount + 1
      if Http.H2.Multiplexer.State.streamQueued core item.streamId then
        queuedCount := queuedCount + 1
    let atCapacity : Bool :=
      queuedCount > 0 ||
        match Http.H2.Multiplexer.State.maxConcurrentStreams? core with
        | some limit => activeCount >= limit
        | none => false
    if atCapacity && queuedCount >= shared.pendingLimit then
      pinnedIO (rejectOpen shared req (.busy "the pending queue is full"))
      pure (.ok ())
    else
      submitOpen pc shared laneRef req

private partial def processOpensAt (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (opens : Array OpenReq) (index : Nat) :
    Pinned (Except Error Unit) := do
  if h : index < opens.size then
    match ← processOpen pc shared laneRef opens[index] with
    | .error error => do
        pinnedIO do
          for j in [:opens.size] do
            if j > index then
              match opens[j]? with
              | some req => rejectOpen shared req error
              | none => pure ()
        pure (.error error)
    | .ok () => processOpensAt pc shared laneRef opens (index + 1)
  else
    pure (.ok ())

/-! ## Frame processing -/

private inductive FrameScan where
  | needMore
  | malformed (error : Http.H2.Codec.FrameError)
  | frame (frame : Http.H2.Codec.Frame) (rest : ByteArray)

private def scanFrame (buffer : ByteArray) : FrameScan :=
  match Http.H2.Codec.decode buffer 0 Http.H2.Codec.defaultMaxFrameSize with
  | .ok (frame, consumed) => .frame frame (buffer.extract consumed buffer.size)
  | .error (.incompleteHeader) => .needMore
  | .error (.incompletePayload _ _) => .needMore
  | .error error => .malformed error

private def armDrainDeadline (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) (laneRef : IO.Ref LaneState) : Pinned Unit := do
  pinnedIO do
    let lane ← laneRef.get
    match lane.timerCancel? with
    | some token => LeanIn.Task.Cancel.cancel token
    | none => pure ()
    let now ← ctrl.clock.now
    let deadlineAt := now + shared.drainDeadlineMs * 1000000
    if shared.drainDeadlineMs == 0 then
      shared.state.atomically do
        let st ← get
        set { st with drainExpired := true, wakePending := true }
    -- The read wait caps its own deadline at the remaining drain time, so the injected clock
    -- decides expiry through the read's timer without arming a second live timer on the loop.
    laneRef.modify fun l =>
      { l with drainDeadlineAt := some deadlineAt, timerCancel? := none, draining := true }

private def cancelDrainTimer (laneRef : IO.Ref LaneState) : Pinned Unit := do
  pinnedIO do
    let lane ← laneRef.get
    match lane.timerCancel? with
    | some token => LeanIn.Task.Cancel.cancel token
    | none => pure ()
    laneRef.modify fun l => { l with timerCancel? := none }

private def handleGoAway (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) (laneRef : IO.Ref LaneState)
    (frame : Http.H2.Codec.Frame) : Pinned (Except Error Unit) := do
  let lastStreamId? :=
    match Http.H2.goAwayRefusal frame with
    | .goAway _ lastStreamId => some lastStreamId
    | _ => none
  match lastStreamId? with
  | none =>
      pure (.error (.connectionLost "the HTTP/2 peer sent a malformed GOAWAY frame"))
  | some lastStreamId =>
      let lane ← pinnedIO laneRef.get
      if lane.draining || lane.closing then
        pure (.ok ())
      else
        -- Fail streams above lastStreamId and queued submissions that were never written.
        let failedIds ← pinnedIO do
          let lane ← laneRef.get
          let mut kept : Array ActiveStream := #[]
          let mut failed : Array (ActiveStream × UInt32) := #[]
          for item in lane.active do
            let queued := Http.H2.Multiplexer.State.streamQueued lane.core item.streamId
            if item.streamId > lastStreamId || queued then
              failed := failed.push (item, item.streamId)
            else
              kept := kept.push item
          laneRef.set { lane with active := kept }
          for entry in failed do
            let item := entry.1
            resolvePullWaiters shared item.pullWaiters
            match item.gate? with
            | some gate => gate.finish
            | none => pure ()
            completeHandle shared item.handle
              (.failure (.goAwayUnprocessed lastStreamId))
          pure failed
        let ids := failedIds.map fun entry => entry.2
        pinnedIO do
          laneRef.modify fun l =>
            { l with
                draining := true
                lastStreamId := lastStreamId
                suppressed := l.suppressed ++ ids }
        -- Remove the failed streams from the pure core while suppressing their wire writes.
        let mut outcome : Except Error Unit := .ok ()
        for id in ids do
          match ← applyEvent pc shared laneRef (.cancel id) with
          | .error error =>
              outcome := .error error
          | .ok () => pure ()
        match outcome with
        | .error error => pure (.error error)
        | .ok () =>
            armDrainDeadline shared ctrl laneRef
            pure (.ok ())

private inductive DataEntry where
  | foreign
  | auto
  | streaming
  | pull (index : Nat) (item : ActiveStream) (waiter : Latch (Option ByteArray))
  | buffered

private def handleDataFrame (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (frame : Http.H2.Codec.Frame) : Pinned (Except Error Unit) := do
  let entry : DataEntry ← pinnedIO do
    let lane ← laneRef.get
    match findActiveByStream lane.active frame.streamId with
    | none => pure .foreign
    | some (index, item) =>
        if item.kind == .streaming then
          pure .streaming
        else if item.autoConsume then
          pure .auto
        else
          match popPullWaiter? item.pullWaiters with
          | some (waiter, rest) =>
              laneRef.set { lane with
                active := replaceActive lane.active index
                  { item with pullWaiters := rest } }
              pure (.pull index item waiter)
          | none =>
              let updated := activeRawPush item frame
              laneRef.set { lane with
                active := replaceActive lane.active index updated }
              pure .buffered
  match entry with
  | .buffered => pure (.ok ())
  | .foreign => applyEvent pc shared laneRef (.frame frame)
  | .auto => applyEvent pc shared laneRef (.frame frame)
  | .streaming =>
      let payload :=
        match Http.H2.Codec.applicationPayload? frame with
        | .ok bytes => bytes
        | .error _ => ByteArray.empty
      applyEvent pc shared laneRef (.frame frame)
        (if payload.isEmpty then none else some (frame.streamId, payload))
  | .pull index item waiter =>
      let payload :=
        match Http.H2.Codec.applicationPayload? frame with
        | .ok bytes => bytes
        | .error _ => ByteArray.empty
      match ← applyEvent pc shared laneRef (.frame frame) with
      | .error error =>
          pinnedIO (Latch.resolve waiter shared.push (.error error))
          pure (.error error)
      | .ok () =>
          if !payload.isEmpty then
            pinnedIO (Latch.resolve waiter shared.push (.ok (some payload)))
            pure (.ok ())
          else
            pinnedIO do
              let lane ← laneRef.get
              match findActiveByHandle lane.active item.handle with
              | some (idx, current) =>
                  laneRef.set { lane with
                    active := replaceActive lane.active idx
                      { current with pullWaiters := current.pullWaiters.push waiter } }
              | none =>
                  Latch.resolve waiter shared.push (.ok none)
            pure (.ok ())

private partial def decodeBufferFrames (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) (laneRef : IO.Ref LaneState)
    (buffer : ByteArray) (offset : Nat) : Pinned (Except Error Nat) := do
  match Http.H2.Codec.decode buffer offset Http.H2.Codec.defaultMaxFrameSize with
  | .error (.incompleteHeader) => pure (.ok offset)
  | .error (.incompletePayload _ _) => pure (.ok offset)
  | .error error =>
      pure (.error (.connectionLost
        s!"the HTTP/2 frame could not be decoded: {reprStr error}"))
  | .ok (frame, nextOffset) =>
      let outcome ←
        if frame.frameType == .goAway then
          handleGoAway pc shared ctrl laneRef frame
        else if frame.frameType == .data then
          handleDataFrame pc shared laneRef frame
        else
          applyEvent pc shared laneRef (.frame frame)
      match outcome with
      | .error error => pure (.error error)
      | .ok () =>
          if nextOffset >= buffer.size then
            pure (.ok nextOffset)
          else
            decodeBufferFrames pc shared ctrl laneRef buffer nextOffset

private def processBufferFrames (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) (laneRef : IO.Ref LaneState) :
    Pinned (Except Error Unit) := do
  let (buffer, offset) ← pinnedIO do
    let lane ← laneRef.get
    pure (lane.buffer, lane.bufferOffset)
  if buffer.size == 0 && offset == 0 then
    pure (.ok ())
  else if offset >= buffer.size then do
    pinnedIO <| laneRef.modify fun l =>
      { l with buffer := ByteArray.empty, bufferOffset := 0 }
    pure (.ok ())
  else
    match ← decodeBufferFrames pc shared ctrl laneRef buffer offset with
    | .error error => pure (.error error)
    | .ok remaining =>
        if remaining == offset then
          pure (.ok ())
        else if remaining >= buffer.size then do
          pinnedIO <| laneRef.modify fun l =>
            { l with buffer := ByteArray.empty, bufferOffset := 0 }
          pure (.ok ())
        else do
          pinnedIO <| laneRef.modify fun l =>
            { l with buffer := buffer, bufferOffset := remaining }
          pure (.ok ())

/-! ## Read waiting -/

private inductive WaitBound where
  | block (deadline : Option Std.Time.Millisecond.Offset)
  | skip
  | failure (error : Error)

private def optionMin (a b : Option Nat) : Option Nat :=
  match a, b with
  | none, x => x
  | x, none => x
  | some x, some y => some (min x y)

private def computeWaitBound (ctrl : TransportLeanin.Controls) (lane : LaneState) :
    IO WaitBound := do
  let now ← ctrl.clock.now
  let callerRel? : Option Nat :=
    match ctrl.readDeadline with
    | some d => if d.toInt <= 0 then some 0 else some d.toInt.toNat
    | none => none
  let callerAbs? : Option Nat :=
    match ctrl.deadlineAt with
    | some inst => some (if now >= inst then 0 else (inst - now) / 1000000)
    | none => none
  let drainMs? : Option Nat :=
    if lane.draining || lane.closing then
      match lane.drainDeadlineAt with
      | some inst => some (if now >= inst then 0 else (inst - now) / 1000000)
      | none => none
    else none
  let callerMs? := optionMin callerRel? callerAbs?
  let allMs? := optionMin callerMs? drainMs?
  match drainMs?, allMs? with
  | some 0, _ => pure .skip
  | _, some 0 =>
      pure (.failure (.connectionLost "the HTTP/2 connection read reached its deadline"))
  | _, some ms => pure (.block (some (Std.Time.Millisecond.Offset.ofNat ms)))
  | _, none => pure (.block none)

private partial def waitRead (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) (laneRef : IO.Ref LaneState) :
    Pinned (Except Error (Option ByteArray)) := do
  let bound ← pinnedIO do
    let lane ← laneRef.get
    computeWaitBound ctrl lane
  match bound with
  | .failure error => pure (.error error)
  | .skip => do
      pinnedIO (shared.state.atomically do
        let st ← get
        set { st with drainExpired := true })
      pure (.ok none)
  | .block deadline =>
      let armed ← pinnedIO do
        shared.state.atomically do
          let st ← get
          if st.wakePending then
            set { st with wakePending := false }
            pure (none)
          else
            let cell ← LeanIn.Task.Join.new (α := Unit)
            let token ← LeanIn.Task.Cancel.new
            set { st with readStop? := some token }
            pure (some (LeanIn.Task.Task.mk cell token))
      match armed with
      | none => pure (.ok none)
      | some stopTask => do
          let result ← pinnedRecvWith? pc ctrl.clock
            { size := 65536, deadline := deadline, stop := some stopTask }
          pinnedIO do
            shared.state.atomically do
              let st ← get
              set { st with readStop? := none }
          match result with
          | .ok (some (some bytes)) => pure (.ok (some bytes))
          | .ok (some none) =>
              pure (.error (.connectionLost "the HTTP/2 peer closed the connection"))
          | .ok none => do
              -- A read deadline or drain read bound expired.
              let lane ← pinnedIO laneRef.get
              let now ← pinnedIO ctrl.clock.now
              match lane.drainDeadlineAt with
              | some inst =>
                  if now >= inst then
                    pinnedIO do
                      shared.state.atomically do
                        let st ← get
                        set { st with drainExpired := true }
                    pure (.ok none)
                  else
                    pure (.error (.connectionLost
                      "the HTTP/2 connection read reached its deadline"))
              | none =>
                  pure (.error (.connectionLost
                    "the HTTP/2 connection read reached its deadline"))
          | .error .cancelled => pure (.ok none)
          | .error .closed =>
              pure (.error (.connectionLost "the HTTP/2 connection closed"))
          | .error .deadline => do
              let lane ← pinnedIO laneRef.get
              let now ← pinnedIO ctrl.clock.now
              match lane.drainDeadlineAt with
              | some inst =>
                  if now >= inst then
                    pure (.ok none)
                  else
                    pure (.error (.connectionLost
                      "the HTTP/2 connection read reached its deadline"))
              | none =>
                  pure (.error (.connectionLost
                    "the HTTP/2 connection read reached its deadline"))
          | .error (.io message) =>
              pure (.error (.connectionLost
                s!"reading from the HTTP/2 connection failed: {message}"))
          | .error (.busy) =>
              pure (.error (.connectionLost "the HTTP/2 connection read was refused as busy"))
          | .error (.connect message) =>
              pure (.error (.connectionLost
                s!"reading from the HTTP/2 connection failed: {message}"))
          | .error (.dns message) =>
              pure (.error (.connectionLost
                s!"reading from the HTTP/2 connection failed: {message}"))

/-! ## Handshake and lane loop -/

private def sendPreface (pc : LeanIn.Runtime.PinnedConn) :
    Pinned (Except Error Unit) := do
  match Http.H2.Codec.Settings.frame Http.H2.clientSettings with
  | .error error =>
      pure (.error (.connectionLost s!"the client SETTINGS are malformed: {reprStr error}"))
  | .ok settingsFrame =>
      match Http.H2.Codec.encode settingsFrame Http.H2.Codec.defaultMaxFrameSize with
      | .error error =>
          pure (.error (.connectionLost
            s!"the client SETTINGS could not be encoded: {reprStr error}"))
      | .ok settingsBytes =>
          match ← pinnedSend pc (Http.H2.connectionPreface ++ settingsBytes) with
          | .error ioError =>
              pure (.error (.connectionLost
                s!"carrier write failed: {causeText ioError}"))
          | .ok () => pure (.ok ())

private partial def readServerSettings (pc : LeanIn.Runtime.PinnedConn)
    (shared : H2Shared) (ctrl : TransportLeanin.Controls) (buffer : ByteArray) :
    Pinned (Except Error (Http.H2.ServerSettings × ByteArray)) := do
  match scanFrame buffer with
  | .needMore =>
      let bound ← pinnedIO do
        computeWaitBound ctrl { core := Http.H2.Multiplexer.initialState {} }
      match bound with
      | .failure error => pure (.error error)
      | .skip =>
          pure (.error (.connectionLost
            "the HTTP/2 server SETTINGS read reached its deadline"))
      | .block deadline =>
          match ← pinnedRecvWith? pc ctrl.clock
              { size := 65536, deadline := deadline, stop := none } with
          | .ok (some (some bytes)) => readServerSettings pc shared ctrl (buffer ++ bytes)
          | .ok (some none) =>
              pure (.error (.connectionLost
                "the HTTP/2 connection closed before the server's initial SETTINGS"))
          | .ok none =>
              pure (.error (.connectionLost
                "the HTTP/2 server SETTINGS read reached its deadline"))
          | .error .closed =>
              pure (.error (.connectionLost
                "the HTTP/2 connection closed before the server's initial SETTINGS"))
          | .error .deadline =>
              pure (.error (.connectionLost
                "the HTTP/2 server SETTINGS read reached its deadline"))
          | .error .cancelled =>
              pure (.error (.connectionLost
                "the HTTP/2 server SETTINGS read was stopped"))
          | .error (.io message) =>
              pure (.error (.connectionLost
                s!"reading the HTTP/2 server SETTINGS failed: {message}"))
          | .error (.busy) =>
              pure (.error (.connectionLost
                "the HTTP/2 server SETTINGS read was refused as busy"))
          | .error (.connect message) =>
              pure (.error (.connectionLost
                s!"reading the HTTP/2 server SETTINGS failed: {message}"))
          | .error (.dns message) =>
              pure (.error (.connectionLost
                s!"reading the HTTP/2 server SETTINGS failed: {message}"))
  | .malformed error =>
      pure (.error (.connectionLost
        s!"the HTTP/2 server frame could not be decoded: {reprStr error}"))
  | .frame frame rest =>
      if frame.frameType == .goAway then
        pure (.error (.connectionLost
          s!"the HTTP/2 server sent GOAWAY during the handshake: {reprStr (Http.H2.goAwayRefusal frame)}"))
      else if frame.frameType != .settings then
        pure (.error (.connectionLost
          s!"the HTTP/2 server's first frame was {reprStr frame.frameType}, not SETTINGS"))
      else if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        pure (.error (.connectionLost
          "the HTTP/2 server's first SETTINGS frame was an acknowledgement"))
      else
        match Http.H2.Codec.Settings.decode frame with
        | .error error =>
            pure (.error (.connectionLost
              s!"the HTTP/2 server SETTINGS were malformed: {reprStr error}"))
        | .ok settings =>
            match Http.H2.forbiddenSetting? settings with
            | some error =>
                pure (.error (.connectionLost
                  s!"the HTTP/2 server SETTINGS carried a forbidden setting: {reprStr error}"))
            | none =>
                match Http.H2.Codec.encode Http.H2.Codec.Settings.ackFrame
                    Http.H2.Codec.defaultMaxFrameSize with
                | .error error =>
                    pure (.error (.connectionLost
                      s!"the SETTINGS acknowledgement could not be encoded: {reprStr error}"))
                | .ok ackBytes =>
                    match ← pinnedSend pc ackBytes with
                    | .error ioError =>
                        pure (.error (.connectionLost
                          s!"carrier write failed: {causeText ioError}"))
                    | .ok () =>
                        pure (.ok
                          ({ maxFrameSize := Http.H2.maxFrameSizeOf settings
                             initialWindowSize := Http.H2.initialWindowSizeOf settings
                             maxConcurrentStreams := Http.H2.maxConcurrentStreamsOf settings },
                           rest))

private def handshake (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) :
    Pinned (Except Error (Http.H2.ServerSettings × ByteArray)) := do
  match ← sendPreface pc with
  | .error error => pure (.error error)
  | .ok () => readServerSettings pc shared ctrl ByteArray.empty

private def handleCloseInLane (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) (laneRef : IO.Ref LaneState) : Pinned (Except Error Unit) := do
  let already ← pinnedIO do
    let lane ← laneRef.get
    pure lane.closing
  if already then
    pure (.ok ())
  else do
    pinnedIO (laneRef.modify fun l => { l with closing := true })
    -- Reject pending opens and queued submissions; active admitted streams drain to completion.
    pinnedIO do
      let st ← shared.state.atomically do
        let st ← get
        let opens := st.newOpens ++ st.deferredOpens
        set { st with newOpens := #[], deferredOpens := #[] }
        pure opens
      for req in st do
        rejectOpen shared req .closing
    -- Fail queued submissions typed `closing` and remove them from the pure core, suppressing
    -- their wire writes; admitted streams drain to completion.
    let queuedIds ← pinnedIO do
      let lane ← laneRef.get
      let core := lane.core
      let mut kept : Array ActiveStream := #[]
      let mut ids : Array UInt32 := #[]
      for item in lane.active do
        if Http.H2.Multiplexer.State.streamQueued core item.streamId then
          ids := ids.push item.streamId
          resolvePullWaiters shared item.pullWaiters
          match item.gate? with
          | some gate => gate.finish
          | none => pure ()
          completeHandle shared item.handle (.failure .closing)
        else
          kept := kept.push item
      laneRef.set { lane with active := kept, suppressed := lane.suppressed ++ ids }
      pure ids
    let mut outcome : Except Error Unit := .ok ()
    for id in queuedIds do
      match ← applyEvent pc shared laneRef (.cancel id) with
      | .error error => outcome := Except.error error
      | .ok () => pure ()
    match outcome with
    | .error error => pure (.error error)
    | .ok () =>
        armDrainDeadline shared ctrl laneRef
        pure (.ok ())

private partial def laneLoopWork (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) (laneRef : IO.Ref LaneState) :
    Pinned (Except Error Unit) := do
  let (opens, commands, closeReq, drainExp) ← pinnedIO (takeLaneInputs shared)
  -- Close request handling.
  let closeOutcome ←
    if closeReq then
      let already ← pinnedIO do let lane ← laneRef.get; pure lane.closing
      if !already then
        handleCloseInLane pc shared ctrl laneRef
      else pure (.ok ())
    else pure (.ok ())
  match closeOutcome with
  | .error error => do
      failLaneActive shared laneRef error
      cancelDrainTimer laneRef
      pure (.error error)
  | .ok () =>
    -- Process newly arrived opens.
    let openOutcome ← processOpensAt pc shared laneRef opens 0
    match openOutcome with
    | .error error => do
        failLaneActive shared laneRef error
        cancelDrainTimer laneRef
        pure (.error error)
    | .ok () =>
      let cmdOutcome ← processCommandsAt pc shared laneRef commands 0
      match cmdOutcome with
      | .error error => do
          failLaneActive shared laneRef error
          cancelDrainTimer laneRef
          pure (.error error)
      | .ok () =>
        let frameOutcome ← processBufferFrames pc shared ctrl laneRef
        match frameOutcome with
        | .error error => do
            failLaneActive shared laneRef error
            cancelDrainTimer laneRef
            pure (.error error)
        | .ok () => do
            let lane ← pinnedIO laneRef.get
            if lane.closing || lane.draining then
              -- Refresh the expired flag from shared state.
              let expired ← pinnedIO do
                shared.state.atomically do
                  let st ← get
                  pure (st.drainExpired || drainExp)
              if expired then do
                failLaneActive shared laneRef .drainDeadline
                cancelDrainTimer laneRef
                pure (.ok ())
              else if lane.active.isEmpty then do
                cancelDrainTimer laneRef
                pure (.ok ())
              else do
                let readOutcome ← waitRead pc shared ctrl laneRef
                match readOutcome with
                | .error error => do
                    failLaneActive shared laneRef error
                    cancelDrainTimer laneRef
                    pure (.error error)
                | .ok none => laneLoopWork pc shared ctrl laneRef
                | .ok (some bytes) => do
                    pinnedIO (laneRef.modify fun l => appendLaneBuffer l bytes)
                    laneLoopWork pc shared ctrl laneRef
            else
              let readOutcome ← waitRead pc shared ctrl laneRef
              match readOutcome with
              | .error error => do
                  failLaneActive shared laneRef error
                  cancelDrainTimer laneRef
                  pure (.error error)
              | .ok none => laneLoopWork pc shared ctrl laneRef
              | .ok (some bytes) => do
                  pinnedIO (laneRef.modify fun l => appendLaneBuffer l bytes)
                  laneLoopWork pc shared ctrl laneRef

private partial def laneLoop (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) (laneRef : IO.Ref LaneState) (first : Bool) :
    Pinned (Except Error Unit) := do
  let firstErr : Option Error ←
    if first then
      let deferred ← pinnedIO (takeDeferredOpens shared)
      match ← processOpensAt pc shared laneRef deferred 0 with
      | .error error => pure (some error)
      | .ok () => pure none
    else pure none
  match firstErr with
  | some error => do
      failLaneActive shared laneRef error
      pure (.error error)
  | none => laneLoopWork pc shared ctrl laneRef

private def laneBody (pc : LeanIn.Runtime.PinnedConn) (shared : H2Shared) :
    Pinned (Except IO.Error Unit) := do
  let ctrl ← pinnedIO shared.controls
  match ← handshake pc shared ctrl with
  | .error error =>
      pinnedShutdown pc
      pinnedIO do
        shared.state.atomically do
          let st ← get
          set { st with episodeError? := some error }
      pure (.error (.userError (Error.toString error)))
  | .ok (settings, leftover) =>
      pinnedIO do
        shared.state.atomically do
          let st ← get
          set { st with episodeEstablished := true, episodeError? := none }
      let laneRef ← pinnedIO (IO.mkRef ({
        core := Http.H2.Multiplexer.initialState settings
        buffer := leftover } : LaneState))
      match ← laneLoop pc shared ctrl laneRef true with
      | .ok () =>
          -- Make the close observable to the peer before the episode returns; the awaited
          -- shutdown drives the native loop while the caller is still parked.
          pinnedShutdown pc
          pure (.ok ())
      | .error error =>
          pinnedShutdown pc
          pure (.error (.userError (Error.toString error)))

/-! ## Manager actor -/

private def drainIdleCommands (shared : H2Shared) : IO Unit := do
  let commands ← shared.state.atomically do
    let st ← get
    let commands := st.commands
    set { st with commands := #[] }
    pure commands
  for command in commands do
    match command with
    | .pull _ latch => Latch.resolve latch shared.push (.ok none)
    | .cancel _ latch => Latch.resolve latch shared.push (.ok ())
    | .deadline _ latch => Latch.resolve latch shared.push (.ok ())
    | .complete _ latch => Latch.resolve latch shared.push (.ok ())
    | .wakeAwait handle =>
        completeHandle shared handle (.failure .closed)
    | .bodyChunk _ _ => pure ()
    | .bodyEnd _ => pure ()
    | .bodyFailed _ _ => pure ()

private def finishClose (shared : H2Shared) (error? : Option Error) : IO Unit := do
  let waiters ← shared.state.atomically do
    let st ← get
    if st.closed then
      pure (#[] : Array (Latch (Option Error)))
    else
      set { st with
        closed := true
        closeRequested := true
        closeError? := error?
        closeWaiters := #[] }
      pure st.closeWaiters
  for waiter in waiters do
    Latch.resolve waiter shared.push (.ok error?)
  -- Fail every still-registered handle with the close error and clear its slot.
  let closeError := error?.getD .closed
  let live : Array H2HandleToken ← shared.state.atomically do
    let st ← get
    let mut out : Array H2HandleToken := #[]
    for i in [:st.handles.size] do
      match st.handles[i]? with
      | some slot =>
          match slot.entry? with
          | some _ =>
              let token : H2HandleToken :=
                { index := i, generation := slot.generation }
              out := out.push token
          | none => pure ()
      | none => pure ()
    pure out
  for token in live do
    completeHandle shared token (.failure closeError)
  -- Reclaim any slot whose terminal state was already recorded.
  shared.state.atomically do
    let st ← get
    let mut handles := st.handles
    let mut free := st.freeSlots
    for i in [:handles.size] do
      match handles[i]? with
      | some slot =>
          if slot.entry?.isSome then
            let freed : H2HandleSlot :=
              { generation := slot.generation + 1, entry? := none }
            handles := handles.set! i freed
            free := free.push i
      | none => pure ()
    set { st with handles := handles, freeSlots := free }

private def managerWait (shared : H2Shared) : Pinned Unit := do
  let cell? ← pinnedIO do
    shared.state.atomically do
      let st ← get
      if st.managerPending || !st.newOpens.isEmpty || !st.deferredOpens.isEmpty ||
          st.closeRequested || !st.commands.isEmpty then
        set { st with managerPending := false }
        pure (none)
      else
        let cell ← LeanIn.Task.Join.new (α := Unit)
        set { st with managerCell? := some cell }
        pure (some cell)
  match cell? with
  | none => pure ()
  | some cell => pinnedAsync (awaitJoin cell)

private def resolveAddresses {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (shared : H2Shared) :
    Pinned (Except String (Array LeanIn.Net.Resolved)) := do
  let resolution : LeanIn.Task.Async (Except String (Array LeanIn.Net.Resolved)) := do
    match ← shared.resolver.resolve shared.host shared.port with
    | .ok records => pure (.ok records)
    | .error (.failed message) => pure (.error s!"name resolution failed: {message}")
    | .error (.local message) => pure (.error s!"name resolution failed: {message}")
  pinnedAsync (Internal.runPinnedOn e shared.worker resolution)

private def timeoutMillis (timeout : Std.Time.Millisecond.Offset) : UInt32 :=
  let requested := timeout.toInt
  if requested <= 0 then 0 else UInt32.ofNat (requested.toNat.min 0xFFFFFFFF)

private partial def managerLoop {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (shared : H2Shared) : Pinned Unit := do
  -- Close with no active episode is handled here.
  let closeNow ← pinnedIO do
    shared.state.atomically do
      let st ← get
      pure (st.closeRequested && !st.closed)
  if closeNow then
    pinnedIO do
      failAllOpens shared .closing
      drainIdleCommands shared
      finishClose shared none
    pure ()
  else do
    let closed ← pinnedIO do
      shared.state.atomically do pure (← get).closed
    if closed then
      pure ()
    else do
      let hasWork ← pinnedIO do
        shared.state.atomically do
          let st ← get
          if st.commands.isEmpty then
            pure (!st.newOpens.isEmpty || !st.deferredOpens.isEmpty)
          else
            pure false
      if !hasWork then
        pinnedIO (drainIdleCommands shared)
        managerWait shared
        managerLoop e shared
      else do
        -- One episode: resolve the host, try resolved addresses in order, and run connectPinned.
        let resolution ← resolveAddresses e shared
        match resolution with
        | .error detail => do
            pinnedIO do
              shared.state.atomically do
                let st ← get
                set { st with episodeError? := some (.connectionLost detail) }
              failAllOpens shared (.connectionLost detail)
            managerLoop e shared
        | .ok records =>
            if records.isEmpty then
              let detail := s!"the resolver returned no addresses for {shared.host}"
              pinnedIO do
                shared.state.atomically do
                  let st ← get
                  set { st with episodeError? := some (.connectionLost detail) }
                failAllOpens shared (.connectionLost detail)
              managerLoop e shared
            else do
              let mut remaining := records.toList
              let mut lastError : Option Error := none
              let mut attempted := false
              let mut stop := false
              let mut established := false
              while !stop do
                match remaining with
                | [] => stop := true
                | address :: rest =>
                    remaining := rest
                    attempted := true
                    pinnedIO do
                      shared.state.atomically do
                        let st ← get
                        set { st with
                          episodeEstablished := false,
                          episodeError? := none }
                    let body : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned (Except IO.Error Unit) :=
                      fun pc => laneBody pc shared
                    let program :
                        LeanIn.Task.Async
                          (Except LeanIn.Runtime.Io.ConnectFailure
                            (LeanIn.Runtime.PinnedBodyExit Unit)) :=
                      LeanIn.Runtime.connectPinned (α := Unit) e address.address
                        shared.connectTimeoutMs body
                    let outcome ← pinnedAsync (Internal.runPinnedOn e shared.worker program)
                    let epEstablished ← pinnedIO do
                      shared.state.atomically do pure (← get).episodeEstablished
                    let epError? ← pinnedIO do
                      shared.state.atomically do pure (← get).episodeError?
                    match outcome with
                    | .error failure =>
                        let detail :=
                          match failure with
                          | .timedOut => "the HTTP/2 connect timed out"
                          | .failed message => s!"the HTTP/2 connect failed: {message}"
                          | .local message => s!"the HTTP/2 connect failed: {message}"
                        lastError := some (.connectionLost detail)
                        if epEstablished then
                          established := true
                          stop := true
                    | .ok (.done ()) =>
                        established := epEstablished
                        stop := true
                    | .ok (.lost cause) =>
                        let detail := causeText cause
                        lastError := some (epError?.getD (.connectionLost detail))
                        if epEstablished then
                          established := true
                          stop := true
              -- Re-check whether a close arrived during connect.
              let closeReq ← pinnedIO do
                shared.state.atomically do
                  let st ← get
                  pure (st.closeRequested && !st.closed)
              if closeReq then do
                pinnedIO do
                  failAllOpens shared .closing
                  drainIdleCommands shared
                  finishClose shared none
                pure ()
              else if !established then do
                -- Connect or handshake failed: fail waiting opens with the typed failed-open error.
                let error ← pinnedIO do
                  shared.state.atomically do
                    let st ← get
                    pure (st.episodeError?.getD (lastError.getD
                      (.connectionLost "the HTTP/2 connection could not be established")))
                pinnedIO do
                  failAllOpens shared error
                  drainIdleCommands shared
                managerLoop e shared
              else
                managerLoop e shared

/-! ## Public internal operations -/

private def H2Connection.createImpl {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (worker : Nat) (host : String) (port : Nat) (resolver : LeanIn.Net.Resolver)
    (connectTimeout : Std.Time.Millisecond.Offset) (pendingLimit drainDeadlineMs maxBodyBytes : Nat)
    (controls : IO TransportLeanin.Controls) : IO H2Connection := do
  let state ← Std.Mutex.new ({} : SharedState)
  pure (H2Connection.ofImpl { shared := {
    state := state
    push := LeanIn.Runtime.sharedPush e
    worker := worker
    host := host
    port := port
    resolver := resolver
    connectTimeoutMs := timeoutMillis connectTimeout
    pendingLimit := pendingLimit
    drainDeadlineMs := drainDeadlineMs
    maxBodyBytes := maxBodyBytes
    controls := controls } })

/-- Construct the per-worker HTTP/2 connection actor for a destination. No socket is opened
until the first stream is submitted. The caller starts `H2Connection.actorLoop` on the owner
worker's pinned lane and retains its `PinnedEntry`. -/
def H2Connection.create {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (worker : Nat) (host : String) (port : Nat) (resolver : LeanIn.Net.Resolver)
    (connectTimeout : Std.Time.Millisecond.Offset) (pendingLimit drainDeadlineMs maxBodyBytes : Nat)
    (controls : IO TransportLeanin.Controls) : IO H2Connection :=
  H2Connection.createImpl e worker host port resolver connectTimeout pendingLimit drainDeadlineMs
    maxBodyBytes controls

/-- The manager actor body for one HTTP/2 connection. Runs on the owner worker's pinned lane and
opens connection episodes lazily on demand. -/
def H2Connection.actorLoop {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (conn : H2Connection) : LeanIn.Runtime.Pinned Unit :=
  managerLoop e (H2Connection.shared conn)

private structure EncodedOpen where
  block : ByteArray
  endStream : Bool
  body : ByteArray
  declared : Option Nat
  source : Option Http.BodySource

private def encodeOpen (request : Request) : Except Error EncodedOpen :=
  match request.bodyConflict? with
  | some detail =>
      .error (.transport (.protocolFailed (.invalidRequestBody detail)))
  | none =>
      match Http.H2.validateRequestTarget request with
      | .error error => .error (errorOfExchange error)
      | .ok () =>
          let hasSource := request.bodySource.isSome
          let endStream := !hasSource && request.body.isEmpty
          let body := if hasSource then ByteArray.empty else request.body
          let declared :=
            match request.bodySource with
            | some source => source.length
            | none => none
          let fields := Http.H2.requestFields request
          let fields :=
            match declared with
            | some length =>
                if fields.any (fun field => field.name == "content-length".toUTF8) then
                  fields
                else
                  fields.push ⟨"content-length".toUTF8, (toString length).toUTF8⟩
            | none => fields
          let block :=
            (Http.H2.Codec.Hpack.encodeHeaderList fields
              Http.H2.Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
          .ok { block := block, endStream := endStream, body := body,
                declared := declared, source := request.bodySource }

private def openRequest (conn : H2Connection) (request : Request)
    (kind : Http.Session.StreamKind) (limit : Nat) :
    LeanIn.Task.Async (Except Error H2Handle) := do
  let shared := H2Connection.shared conn
  match encodeOpen request with
  | .error error => pure (.error error)
  | .ok encoded =>
      let registered : Except Error
          (H2Handle × Latch (Option UInt32) × WakeActions) ←
        LeanIn.Task.Async.ofIO do
          shared.state.atomically do
            let st ← get
            if st.closed then
              pure (Except.error .closed)
            else if st.closeRequested then
              pure (Except.error .closing)
            else
              let latch ← Latch.new (α := Option UInt32)
              let cell ← Std.Mutex.new ({} : H2HandleState)
              let (st', token) := allocateHandle st (some cell) kind limit
              let req : OpenReq :=
                { handle := token, stateCell? := some cell, kind := kind,
                  block := encoded.block,
                  endStream := encoded.endStream, body := encoded.body,
                  declared := encoded.declared, source := encoded.source,
                  latch? := some latch }
              let (st'', wake) := notifyWorkState
                { st' with newOpens := st'.newOpens.push req }
              set st''
              let handle := H2Handle.ofImpl { token := token, state := cell }
              pure (Except.ok (handle, latch, wake))
      match registered with
      | .error error => pure (.error error)
      | .ok (handle, latch, wake) => do
          let _ ← LeanIn.Task.Async.ofIO (fireWake shared wake)
          match ← latch.await with
          | .ok (some _) => pure (.ok handle)
          | .ok none => do
              let _ ← LeanIn.Task.Async.ofIO
                (completeHandle shared (handleToken handle) (.failure .closed))
              pure (.error .closed)
          | .error error => pure (.error error)

/-- Open one stream of `kind` on the connection actor. The caller has already checked the owner
lane. The request is validated and encoded before it reaches the lane; the returned handle is
registered only after the lane submitted it (or queued it under the server's stream limit). -/
def H2Connection.openStream (conn : H2Connection) (request : Request)
    (kind : Http.Session.StreamKind) (limit : Nat) :
    LeanIn.Task.Async (Except Error H2Handle) :=
  openRequest conn request kind limit

/-- Report the wire stream identifier once the lane has allocated it, or `none` for a stream that
has not been submitted. -/
def H2Connection.streamId? (conn : H2Connection) (handle : H2Handle) :
    LeanIn.Task.Async (Except Error (Option UInt32)) := do
  let _ := conn
  let hs ← LeanIn.Task.Async.ofIO do
    (handleStateCell handle).atomically do pure (← get)
  pure (Except.ok hs.streamId?)

/-- Pull the next response body piece for a duplex or subscription stream, feeding one raw DATA
frame to the pure core (emitting its receive-window updates) per pull. -/
def H2Connection.nextPiece (conn : H2Connection) (handle : H2Handle) :
    LeanIn.Task.Async (Except Error (Option ByteArray)) := do
  let shared := H2Connection.shared conn
  let cached ← LeanIn.Task.Async.ofIO do
    (handleStateCell handle).atomically do pure (← get).result?
  match cached with
  | some _ => pure (.ok none)
  | none =>
      let outcome : Except Error
          (Option (Latch (Option ByteArray)) × WakeActions) ←
        LeanIn.Task.Async.ofIO do
          shared.state.atomically do
            let st ← get
            match validEntry? st (handleToken handle) with
            | some entry =>
                match entry.result? with
                | some _ => pure (Except.ok (none, {}))
                | none =>
                    if st.closed then
                      pure (Except.error .closed)
                    else
                      let latch ← Latch.new (α := Option ByteArray)
                      let (st', wake) := notifyWorkState
                        { st with
                            commands := st.commands.push (.pull (handleToken handle) latch) }
                      set st'
                      pure (Except.ok (some latch, wake))
            | none => pure (Except.error .closed)
      match outcome with
      | .error error => do
          let now ← LeanIn.Task.Async.ofIO do
            (handleStateCell handle).atomically do pure (← get).result?
          match now with
          | some _ => pure (.ok none)
          | none => pure (.error error)
      | .ok (latch?, wake) => do
          let _ ← LeanIn.Task.Async.ofIO (fireWake shared wake)
          match latch? with
          | none => pure (.ok none)
          | some latch => latch.await

/-- One wait/pop iteration over a `.streaming` handle's event queue, parking on a fresh latch
in the handle cell when the queue is empty and no terminal outcome is recorded yet. -/
private partial def nextEventLoop (cell : Std.Mutex H2HandleState) :
    LeanIn.Task.Async (Except Error (Option Http.Session.StreamEvent)) := do
  let poll : Except Error (Option (Option Http.Session.StreamEvent)) ×
      Option (Latch Unit) ←
    LeanIn.Task.Async.ofIO do
      cell.atomically do
        let hs ← get
        match hs.events[hs.eventsOffset]? with
        | some event =>
            let next := hs.eventsOffset + 1
            if next >= hs.events.size then
              set { hs with events := #[], eventsOffset := 0 }
            else
              set { hs with eventsOffset := next }
            pure (Except.ok (some (some event)), none)
        | none =>
            match hs.result? with
            | some (.response _) =>
                pure (Except.ok (some none), none)
            | some .cancelled =>
                pure (Except.error (.transport (.protocolFailed .cancelled)), none)
            | some .deadline =>
                pure (Except.error (.transport (.protocolFailed .deadlineExpired)), none)
            | some (.failure error) =>
                pure (Except.error error, none)
            | none =>
                let latch ← Latch.new (α := Unit)
                set { hs with eventWaiters := hs.eventWaiters.push latch }
                pure (Except.ok none, some latch)
  match poll with
  | (.error error, _) => pure (.error error)
  | (.ok (some event), _) =>
      match event with
      | some value => pure (.ok (some value))
      | none => pure (.ok none)
  | (.ok none, some latch) =>
      match ← latch.await with
      | .ok () => nextEventLoop cell
      | .error error => pure (.error error)
  | (.ok none, none) => pure (.ok none)

/-- Pull the next incremental event of a `.streaming` stream: the final response head before any
DATA, each non-empty DATA payload in wire order, an optional non-empty trailers event, then one
`.end` on normal completion, and `none` after that. On a typed failure, cancellation, deadline,
reset, GOAWAY or close no synthetic `.end` or trailers is emitted; once queued events are drained
the lane's terminal failure is reported through `Error` (cancellation and deadline carry the
adapter's `protocolFailed .cancelled` / `.deadlineExpired` values), and every later call returns
that same terminal failure. The owner-visible state cell carries the queue and waiters, so the
handle table's bounded slot array and generation tokens are untouched. -/
def H2Connection.nextEvent (conn : H2Connection) (handle : H2Handle) :
    LeanIn.Task.Async (Except Error (Option Http.Session.StreamEvent)) := do
  let _ := conn
  nextEventLoop (handleStateCell handle)

private inductive AwaitWait where
  | resolved (result : H2StreamResult)
  | stale
  | waiting (latch : Latch H2StreamResult)

/-- Wait for the stream's terminal response. For await-only streams this starts consuming;
for duplex and subscription streams it drains remaining buffered response data and then waits.
For a `.streaming` stream the terminal response carries the assembled body and trailers. -/
def H2Connection.awaitResponse (conn : H2Connection) (handle : H2Handle) :
    LeanIn.Task.Async (Except Error H2StreamResult) := do
  let shared := H2Connection.shared conn
  let cached ← LeanIn.Task.Async.ofIO do
    (handleStateCell handle).atomically do pure (← get).result?
  match cached with
  | some result => pure (.ok result)
  | none =>
      let outcome : Except Error (AwaitWait × WakeActions) ←
        LeanIn.Task.Async.ofIO do
          shared.state.atomically do
            let st ← get
            match validEntry? st (handleToken handle) with
            | some entry =>
                match entry.result? with
                | some result =>
                    pure (Except.ok (AwaitWait.resolved result, {}))
                | none =>
                    if st.closed then
                      pure (Except.ok (AwaitWait.resolved (.failure .closed), {}))
                    else
                      let latch ← Latch.new (α := H2StreamResult)
                      let updated :=
                        { entry with awaitWaiters := entry.awaitWaiters.push latch }
                      let st' := putEntry st (handleToken handle) updated
                      let (st'', wake) := notifyWorkState
                        { st' with
                            commands :=
                              st'.commands.push (.wakeAwait (handleToken handle)) }
                      set st''
                      pure (Except.ok (AwaitWait.waiting latch, wake))
            | none => pure (Except.ok (AwaitWait.stale, {}))
      match outcome with
      | .error error => pure (.error error)
      | .ok (wait, wake) => do
          let _ ← LeanIn.Task.Async.ofIO (fireWake shared wake)
          match wait with
          | .resolved result => pure (.ok result)
          | .waiting latch => latch.await
          | .stale =>
              let now ← LeanIn.Task.Async.ofIO do
                (handleStateCell handle).atomically do pure (← get).result?
              match now with
              | some result => pure (.ok result)
              | none => pure (.ok (.failure .closed))

/-- Send a cancel signal for one handle. The lane routes it to the pure core, which emits one
`RST_STREAM` for an active stream or retires a queued stream before any wire write. -/
private def enqueueSignal (shared : H2Shared) (handle : H2Handle)
    (make : Latch Unit → H2Command) : LeanIn.Task.Async (Except Error Unit) := do
  let setup : Except Error (Option (Latch Unit × WakeActions)) ←
    LeanIn.Task.Async.ofIO do
      shared.state.atomically do
        let st ← get
        if st.closed then
          pure (Except.error .closed)
        else
          match validEntry? st (handleToken handle) with
          | some entry =>
              if entry.result?.isSome then
                pure (Except.ok none)
              else
                let latch ← Latch.new (α := Unit)
                let (st', wake) := notifyWorkState
                  { st with commands := st.commands.push (make latch) }
                set st'
                pure (Except.ok (some (latch, wake)))
          | none => pure (Except.ok none)
  match setup with
  | .error error => pure (.error error)
  | .ok none => pure (.ok ())
  | .ok (some (latch, wake)) => do
      let _ ← LeanIn.Task.Async.ofIO (fireWake shared wake)
      latch.await

def H2Connection.cancelStream (conn : H2Connection) (handle : H2Handle) :
    LeanIn.Task.Async (Except Error Unit) :=
  enqueueSignal (H2Connection.shared conn) handle
    (fun latch => .cancel (handleToken handle) latch)

/-- Deliver the caller's deadline signal to one handle. -/
def H2Connection.deadlineStream (conn : H2Connection) (handle : H2Handle) :
    LeanIn.Task.Async (Except Error Unit) :=
  enqueueSignal (H2Connection.shared conn) handle
    (fun latch => .deadline (handleToken handle) latch)

/-- Complete the client side of a stream (for a subscription with a request body source). -/
def H2Connection.completeStream (conn : H2Connection) (handle : H2Handle) :
    LeanIn.Task.Async (Except Error Unit) :=
  enqueueSignal (H2Connection.shared conn) handle
    (fun latch => .complete (handleToken handle) latch)

private def bufferedStreamOutcome : H2StreamResult → Except Error Response
  | .response response => .ok response
  | .cancelled => .error (.connectionLost "the stream was cancelled")
  | .deadline => .error (.connectionLost "the stream reached its deadline")
  | .failure error => .error error

/-- Submit a buffered no-source request and await its terminal response in one lane operation:
one shared-state lock registers the handle, the open request, and one result latch with
auto-consuming enabled from submission, so response DATA reaches the pure core directly. -/
private def runBufferedRequest (conn : H2Connection) (request : Request) (limit : Nat) :
    LeanIn.Task.Async (Except Error Response) := do
  let shared := H2Connection.shared conn
  match encodeOpen request with
  | .error error => pure (.error error)
  | .ok encoded =>
      let registered : Except Error (Latch H2StreamResult × WakeActions) ←
        LeanIn.Task.Async.ofIO do
          shared.state.atomically do
            let st ← get
            if st.closed then
              pure (Except.error .closed)
            else if st.closeRequested then
              pure (Except.error .closing)
            else
              let latch ← Latch.new (α := H2StreamResult)
              let (st', token) :=
                allocateHandle st none .awaitOnly limit #[latch]
              let req : OpenReq :=
                { handle := token, stateCell? := none, kind := .awaitOnly,
                  block := encoded.block,
                  endStream := encoded.endStream, body := encoded.body,
                  declared := encoded.declared, source := encoded.source,
                  latch? := none, autoConsume := true }
              let (st'', wake) := notifyWorkState
                { st' with newOpens := st'.newOpens.push req }
              set st''
              pure (Except.ok (latch, wake))
      match registered with
      | .error error => pure (.error error)
      | .ok (latch, wake) => do
          let _ ← LeanIn.Task.Async.ofIO (fireWake shared wake)
          match ← latch.await with
          | .error error => pure (.error error)
          | .ok result => pure (bufferedStreamOutcome result)

/-- Carry one whole request over the connection and return its response. Requests without a
body source take the combined buffered path; requests with a body source keep the stream/handle
open and await path. -/
def H2Connection.runBuffered (conn : H2Connection) (request : Request) (limit : Nat) :
    LeanIn.Task.Async (Except Error Response) := do
  match request.bodySource with
  | none => runBufferedRequest conn request limit
  | some _ =>
      match ← H2Connection.openStream conn request .awaitOnly limit with
      | .error error => pure (.error error)
      | .ok handle =>
          match ← H2Connection.awaitResponse conn handle with
          | .error error => pure (.error error)
          | .ok result => pure (bufferedStreamOutcome result)

/-- Close the connection actor: refuse new and queued work typed `closing`, drain admitted
active streams up to the configured drain deadline, then close the socket. Idempotent; a second
call after the close completes observes `none`. -/
def H2Connection.close (conn : H2Connection) :
    LeanIn.Task.Async (Except Error (Option Error)) := do
  let shared := H2Connection.shared conn
  let outcome : Except Error
      (Option (Option Error) × Option (Latch (Option Error)) × WakeActions) ←
    LeanIn.Task.Async.ofIO do
      shared.state.atomically do
        let st ← get
        if st.closed then
          pure (Except.ok (some st.closeError?, none, {}))
        else
          let latch ← Latch.new (α := Option Error)
          let (st', wake) := notifyWorkState
            { st with
                closeRequested := true
                closeWaiters := st.closeWaiters.push latch }
          set st'
          pure (Except.ok (none, some latch, wake))
  match outcome with
  | .error error => pure (.error error)
  | .ok (closedWith?, latch?, wake) => do
      let _ ← LeanIn.Task.Async.ofIO (fireWake shared wake)
      match closedWith? with
      | some error? =>
          match error? with
          | some error => pure (.error error)
          | none => pure (.ok none)
      | none =>
          match latch? with
          | some latch => latch.await
          | none => pure (.ok none)

end TransportLeanin.Client.Internal

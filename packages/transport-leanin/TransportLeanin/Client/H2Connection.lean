/-
  Per-worker HTTP/2 owner-lane connection actor for cleartext h2c prior knowledge and verified
  TLS HTTP/2 with ALPN h2.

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

  A `.streaming` handle opened with `retainBody := true` (the default) is retaining: the pure core
  accumulates the response body, the handle queues each non-empty DATA payload as it arrives, and
  `await` returns the terminal response with that assembled body and its trailers. The handle
  counts the cumulative response DATA application payload octets received on the lane (padding
  excluded) against `maxBodyBytes` before each non-empty frame reaches the pure core: the exact
  bound is accepted, and the frame that would cross it records a sticky `.refusal
  (.bodyTooLarge limit)`, drops queued events, completes the handle refused, resets only that
  stream with one `RST_STREAM` CANCEL, and is fed to the pure core only after retirement so its
  connection credit is restored without storing payload or counting the frame budget. Both `next?`
  and `await` return that sticky refusal. With
  `retainBody := false` the stream is submitted through `.submitNonRetaining`: the pure core stores
  no response body, emits `Observation.responseData` for each non-empty DATA application payload,
  restores connection credit in the same step, and withholds stream receive credit until
  `.ackResponseData`. The handle queues each such payload as a `.data` event carrying its wire
  credit internally; popping that event for `nextEvent` or draining it for `await` sends one
  `.ackResponseData` command to the lane, so stream credit returns exactly once per consumed piece.
  Unconsumed response data on one non-retaining stream is bounded by that stream's receive window
  (65,535 octets by default, or the connection's configured HTTP/2 receive window, and a
  peer-compliant sender stops at zero), while the shared connection credit is already restored
  so siblings and short calls on the connection proceed. DATA frames of
  a non-retaining response are not counted against the 1,024-frame response budget; HEADERS,
  TRAILERS and CONTINUATION frames keep that header-block bound. Non-retaining `await` drains any
  unread events without retaining their bytes, acknowledges their data pieces, counts the
  cumulative response DATA application payload octets (padding excluded) already delivered by
  `next?` plus those drained against the handle's body limit, and returns the cached terminal
  response with its metadata and trailers and an empty body; repeated `await` returns the same
  response. Crossing that limit records a sticky `.refusal (.bodyTooLarge limit)` on the handle,
  resets only that stream with `RST_STREAM` CANCEL, and keeps the connection and siblings usable;
  the same sticky refusal is returned by both `next?` and `await`. Retaining streams keep the
  existing 1,024-frame total cap and per-frame data events for responses within their body bound.

  A `.streaming` handle opened with `StreamOptions.coalesceChunkSize := some n` (`n > 0`) also
  coalesces at pop time: `nextEvent` and the non-retaining `await` drain consume the queue head
  plus only immediately consecutive queued `.data` events while the running application payload
  total is below `n`, including the next event only when the total is zero or the sum does not
  exceed `n`. A lone first piece larger than `n` is delivered unchanged, a partial queued batch
  flushes immediately without waiting for more network data, timers or tasks, and `head`,
  `trailers`, `end` or any other event stops the merge. The merged `.data` event preserves exact
  byte order, sums its sources' wire credit (padding included) so one stream credit
  acknowledgement restores the summed credit on consumption, and counts its application payload
  octets once against `maxBodyBytes`. Empty or padding-only DATA never enters the queue and does
  not break a consecutive data sequence. Coalescing adds no persistent buffer, task or wire
  frame; unconsumed non-retaining data remains bounded by the stream receive window (65,535
  octets by default, or the connection's configured HTTP/2 receive window). `none` and `some 0`
  keep per-piece delivery unchanged, and non-`.streaming`
  handles ignore the option.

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
import LeanIn.Runtime.VM
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex
import Tls
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.Client.Error
import TransportLeanin.Client.Connection
import TransportLeanin.Client.Runtime
import TransportLeanin.Exchange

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
  /-- A retaining or non-retaining stream crossed its response-body bound and was reset with a
  sticky refusal. -/
  | refused (refusal : Http.Session.StreamRefusal)

private def resultToResponse (result : Http.H2.Result) : Response :=
  { version := { major := 2, minor := none }
    status := result.status
    headers := result.headers
    body := result.body
    trailers := result.trailers }

/-- The typed client error for a protocol refusal that has its own vocabulary, if any. Every other
peer protocol refusal keeps its whole typed cause as `Error.streamProtocol`. -/
private def budgetErrorOfProtocol? (error : Http.H2.ProtocolError) : Option Error :=
  match error with
  | .tooManyFrames limit => some (.h2ResponseFrameBudgetExceeded limit)
  | _ => none

private def errorOfStreamOutcome : Http.H2.StreamError → Error
  | .transport .closed => .connectionLost "the HTTP/2 connection closed"
  | .transport (.readFailed detail) => .connectionLost detail
  | .transport (.writeFailed detail) =>
      .connectionLost s!"writing to the HTTP/2 connection failed: {detail}"
  | .protocol error =>
      match budgetErrorOfProtocol? error with
      | some mapped => mapped
      | none => .streamProtocol error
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
      match budgetErrorOfProtocol? error with
      | some mapped => mapped
      | none => .streamProtocol error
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
  | .protocol e =>
      match budgetErrorOfProtocol? e with
      | some mapped => mapped
      | none => .streamProtocol e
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

/-- One queued streaming event with the wire receive credit to acknowledge when a DATA piece is
consumed. Retaining and non-DATA events carry zero credit. -/
private structure H2QueuedEvent where
  event : Http.Session.StreamEvent
  credit : Nat := 0

/-- The owner-visible state cell of one stream handle, carrying the stream identifier assigned by
the lane, the first terminal outcome delivered for the handle, and the queued streaming events
for a `.streaming` handle. Events are consumed from `eventsOffset`; the cell is cleared when the
last event is taken and the handle's terminal outcome is observed. -/
private structure H2HandleState where
  streamId? : Option UInt32 := none
  result? : Option H2StreamResult := none
  events : Array H2QueuedEvent := #[]
  eventsOffset : Nat := 0
  eventWaiters : Array (Latch Unit) := #[]
  /-- Whether this stream retains its response body (default) or streams it incrementally. -/
  retainBody : Bool := true
  /-- The handle's response-body octet bound, applied incrementally to retaining lane arrivals and
  to non-retaining delivery and draining. -/
  limit : Nat := 0
  /-- Cumulative response DATA application payload octets received on the lane for a retaining
  stream, checked against `limit` as each non-empty frame arrives. -/
  receivedBytes : Nat := 0
  /-- Cumulative response DATA application payload octets delivered by `next?` or drained by
  `await` on a non-retaining stream. -/
  deliveredBytes : Nat := 0
  /-- The sticky `maxBodyBytes` refusal once a retaining stream crosses its body bound on arrival
  or a non-retaining stream crosses its bound while delivering or draining. -/
  refusal? : Option Http.Session.StreamRefusal := none
  /-- The normalized pop-time DATA coalescing target in application payload octets; `0` keeps
  per-piece delivery. -/
  coalesceTarget : Nat := 0

/-- Pop the head queued event of a handle cell, compacting the storage when the queue drains. -/
private def popHandleEvent? (hs : H2HandleState) :
    Option (H2QueuedEvent × H2HandleState) :=
  match hs.events[hs.eventsOffset]? with
  | none => none
  | some queued =>
      let next := hs.eventsOffset + 1
      if next >= hs.events.size then
        some (queued, { hs with events := #[], eventsOffset := 0 })
      else
        some (queued, { hs with eventsOffset := next })

/-- Advance a handle's event queue by consuming up to `nextOffset`, applying the same drain
compaction as `popHandleEvent?`. -/
private def advanceHandleQueue (hs : H2HandleState) (nextOffset : Nat) : H2HandleState :=
  if nextOffset >= hs.events.size then
    { hs with events := #[], eventsOffset := 0 }
  else
    { hs with eventsOffset := nextOffset }

/-- Scan immediately consecutive queued `.data` events after `start`, returning the stop index,
the accumulated application payload octets and the accumulated wire credit. The next event is
included only while the running total is below `target` and either the total is zero or the sum
with the next payload does not exceed `target`. -/
private def coalesceDataTail (events : Array H2QueuedEvent) (start target firstBytes
    firstCredit : Nat) : Nat × Nat × Nat :=
  Id.run do
    let mut idx := start
    let mut total := firstBytes
    let mut credit := firstCredit
    let mut running := true
    while running do
      if total >= target then
        running := false
      else
        match events[idx]? with
        | none => running := false
        | some next =>
            match next.event with
            | .data bytes =>
                if total == 0 || total + bytes.size <= target then
                  idx := idx + 1
                  total := total + bytes.size
                  credit := credit + next.credit
                else
                  running := false
            | _ => running := false
    return (idx, total, credit)

/-- Concatenate the `.data` payloads of queued events from `start` to `stop` into one buffer of
exact capacity, preserving wire order. -/
private def concatQueuedData (events : Array H2QueuedEvent) (start stop totalBytes : Nat) :
    ByteArray :=
  Id.run do
    let mut out := ByteArray.emptyWithCapacity totalBytes
    for idx in [start:stop] do
      match events[idx]? with
      | some queued =>
          match queued.event with
          | .data bytes => out := bytes.copySlice 0 out out.size bytes.size false
          | _ => pure ()
      | none => pure ()
    return out

/-- Pop the head queued event of a handle cell, coalescing immediately consecutive queued `.data`
events up to `hs.coalesceTarget` application payload octets when the head is `.data` and the
target is positive. A lone head (including one larger than the target), a non-`.data` head and a
zero target take the existing per-event pop path unchanged; merged events sum source wire credit
and are queued as one `.data` event, and consumed events are compacted away with the same drain
rules as `popHandleEvent?`. -/
private def popCoalescedData? (hs : H2HandleState) :
    Option (H2QueuedEvent × H2HandleState) :=
  match hs.events[hs.eventsOffset]? with
  | none => none
  | some head =>
      match head.event with
      | .data firstBytes =>
          if hs.coalesceTarget == 0 then
            popHandleEvent? hs
          else
            let (stop, totalBytes, totalCredit) :=
              coalesceDataTail hs.events (hs.eventsOffset + 1) hs.coalesceTarget
                firstBytes.size head.credit
            let merged : H2QueuedEvent :=
              if stop == hs.eventsOffset + 1 then
                head
              else
                { event := .data (concatQueuedData hs.events hs.eventsOffset stop totalBytes),
                  credit := totalCredit }
            some (merged, advanceHandleQueue hs stop)
      | _ => popHandleEvent? hs

/-- Append one streaming event (with optional DATA wire credit) to a handle's event queue,
restarting the storage once the queue has drained so a long-lived stream does not retain consumed
events. -/
private def appendHandleEvent (hs : H2HandleState)
    (event : Http.Session.StreamEvent) (credit : Nat) : H2HandleState :=
  let queued : H2QueuedEvent := { event := event, credit := credit }
  if hs.eventsOffset >= hs.events.size then
    { hs with events := #[queued], eventsOffset := 0 }
  else if hs.eventsOffset == 0 then
    { hs with events := hs.events.push queued }
  else if hs.eventsOffset * 2 >= hs.events.size then
    { hs with
        events := (hs.events.extract hs.eventsOffset hs.events.size).push queued,
        eventsOffset := 0 }
  else
    { hs with events := hs.events.push queued }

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
  retainBody : Bool := true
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
  retainBody : Bool := true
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
  | ackData (streamId : UInt32) (octets : Nat)
  | bodyChunk (handle : H2HandleToken) (piece : ByteArray)
  | bodyEnd (handle : H2HandleToken)
  | bodyFailed (handle : H2HandleToken) (detail : String)

private abbrev ReadOutcome := Except LeanIn.Net.Error (Option (Option ByteArray))

private structure SharedState where
  handles : Array H2HandleSlot := #[]
  freeSlots : Array Nat := #[]
  newOpens : Array OpenReq := #[]
  deferredOpens : Array OpenReq := #[]
  commands : Array H2Command := #[]
  wakePending : Bool := false
  readOutcome? : Option ReadOutcome := none
  readInFlight : Bool := false
  managerCell? : Option (LeanIn.Task.Join Unit) := none
  managerPending : Bool := false
  closeRequested : Bool := false
  closeWaiters : Array (Latch (Option Error)) := #[]
  closed : Bool := false
  closeError? : Option Error := none
  drainExpired : Bool := false
  episodeEstablished : Bool := false
  episodeError? : Option Error := none
  episodeCloseNote? : Option Error := none
  seed : Option TransportLeanin.Internal.AdaptiveTlsSeed := none

/-- The TLS inputs one HTTP/2 connection episode is configured with: the same CA anchor, optional
client identity pair, server-name override, ALPN offer and plaintext read geometry the one-shot
https route uses, plus whether the negotiated protocol must be `h2`. -/
private structure TlsSetup where
  caFile : Option String := none
  clientCertFile : Option String := none
  clientKeyFile : Option String := none
  serverName : Option String := none
  alpn : Array String := #[]
  recvChunkSize : Nat := 0
  requireH2Alpn : Bool := true

/-- A non-blocking lane lock serializing every `Tls.Session` call and its ciphertext output. The
read arm and the write path share one session; the native handle is not thread-safe, and taking
output and sending it in one critical section keeps ciphertext in the session's order. Waiters
park on a join cell instead of blocking an OS thread, so a task awaiting a network send under the
lock never stalls the owner lane from resuming the other task. -/
private structure TlsLockState where
  held : Bool := false
  waiters : Array (LeanIn.Task.Join Unit) := #[]

private structure TlsLock where
  state : Std.Mutex TlsLockState

private def TlsLock.new : IO TlsLock := do
  pure { state := ← Std.Mutex.new ({} : TlsLockState) }

private def TlsLock.acquire (lock : TlsLock) : LeanIn.Runtime.Pinned Unit := do
  let cell? ← pinnedLift do
    lock.state.atomically do
      let st ← get
      if !st.held then
        set { st with held := true }
        pure (none : Option (LeanIn.Task.Join Unit))
      else
        let cell ← LeanIn.Task.Join.new (α := Unit)
        set { st with waiters := st.waiters.push cell }
        pure (some cell)
  match cell? with
  | none => pure ()
  | some cell => pinnedAsync (awaitJoin cell)

private def TlsLock.release (lock : TlsLock)
    (push : LeanIn.Task.Item → BaseIO Unit) : LeanIn.Runtime.Pinned Unit := do
  let waiter? ← pinnedLift do
    lock.state.atomically do
      let st ← get
      match st.waiters[0]? with
      | some cell =>
          set { st with waiters := st.waiters.extract 1 st.waiters.size }
          pure (some cell)
      | none =>
          set { st with held := false }
          pure none
  match waiter? with
  | some cell => pinnedIO (resolveJoin cell push ())
  | none => pure ()

/-- One live TLS session and the lane lock guarding it for the current connection episode. -/
private structure TlsLane where
  session : Tls.Session
  lock : TlsLock
  push : LeanIn.Task.Item → BaseIO Unit
  recvChunkSize : Nat
  ended : IO.Ref Bool

private def withTlsLock {α : Type} (tls : TlsLane)
    (act : LeanIn.Runtime.Pinned α) : LeanIn.Runtime.Pinned α := do
  TlsLock.acquire tls.lock
  let result ← try
      let value ← act
      pure (Except.ok value : Except IO.Error α)
    catch error => pure (Except.error error)
  TlsLock.release tls.lock tls.push
  match result with
  | .ok value => pure value
  | .error error => throw error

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
  receiveWindow : Http.H2.ReceiveWindowSettings := {}
  tlsSetup? : Option TlsSetup
  tlsCell : IO.Ref (Option TlsLane)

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

/-- The byte carrier one HTTP/2 connection episode runs over: send, write-side shutdown, one
controlled ciphertext read and terminal close. A raw `Runtime.PinnedConn` episode lets its
`connectPinned` route close the socket; an adopted verified `Tcp.PinnedClient` closes through its
owner-lane close and treats shutdown as a no-op because the episode exit closes the client. -/
private structure Carrier where
  send : ByteArray → Pinned (Except IO.Error Unit)
  shutdown : Pinned Unit
  recvWith : LeanIn.Runtime.Clock → LeanIn.Runtime.PinnedRecvControls →
    Pinned (Except LeanIn.Net.Error (Option (Option ByteArray)))
  close : Pinned Unit

private def causeText (error : IO.Error) : String := toString error

private def netErrorText : LeanIn.Net.Error → String
  | .connect message => message
  | .dns message => message
  | .deadline => "the carrier deadline expired"
  | .cancelled => "the carrier operation was cancelled"
  | .busy => "the carrier is already busy with another operation"
  | .closed => "the carrier is closed"
  | .io message => message

private def rawCarrier (raw : LeanIn.Runtime.PinnedConn) : Carrier :=
  { send := fun bytes =>
      LeanIn.Runtime.Pinned.handle
        (show Pinned (Except IO.Error Unit) from do
          LeanIn.Runtime.PinnedConn.send raw bytes
          pure (.ok ()))
        (fun error => pure (.error error))
    shutdown :=
      LeanIn.Runtime.Pinned.handle
        (show Pinned Unit from LeanIn.Runtime.PinnedConn.shutdown raw)
        (fun _ => pure ())
    recvWith := fun clock controls =>
      LeanIn.Runtime.PinnedConn.recvWithPinned raw clock controls
    close := LeanIn.Runtime.PinnedConn.close raw }

/-- The owner-lane carrier over an already-verified `Tcp.PinnedClient`. Sends use `sendAll`, reads
use `recv?` with the caller's hooks, clock, stop and deadline, and close releases the handle through
the pinned client's own close. -/
private def pinnedClientCarrier (client : LeanIn.Net.Tcp.PinnedClient)
    (hooks : LeanIn.Runtime.Hooks) : Pinned Carrier := do
  let neverStop ← pinnedLift newStopTask
  pure
    { send := fun bytes => do
        match ← pinnedAsync (LeanIn.Net.Tcp.PinnedClient.sendAll client #[bytes]) with
        | .ok () => pure (.ok ())
        | .error error => pure (.error (.userError (netErrorText error)))
      shutdown := pure ()
      recvWith := fun clock controls => do
        let stop := controls.stop.getD neverStop
        pinnedAsync
          (LeanIn.Net.Tcp.PinnedClient.recv? client hooks clock stop controls.deadline)
      close := do
        match ← pinnedAsync (LeanIn.Net.Tcp.PinnedClient.close client) with
        | .ok () => pure ()
        | .error error => throw (.userError (netErrorText error)) }

private def pinnedSend (pc : Carrier) (bytes : ByteArray) :
    Pinned (Except IO.Error Unit) :=
  pc.send bytes

/-- Shut the write side down as an awaited pinned operation, so the peer observes FIN/EOF while
the owner lane still drives its native loop instead of leaving the close as a queued submission
behind a parked owner. -/
private def pinnedShutdown (pc : Carrier) : Pinned Unit :=
  pc.shutdown

private def pinnedRecvWith? (pc : Carrier)
    (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) :
    Pinned (Except LeanIn.Net.Error (Option (Option ByteArray))) :=
  pc.recvWith clock controls

/-! ## TLS lane helpers -/

private def currentTls (shared : H2Shared) : IO (Option TlsLane) :=
  shared.tlsCell.get

/-- The detail text naming a TLS transport failure. No session handle or identity appears in it. -/
private def tlsTransportDetail (error : TransportLeanin.Error) : String :=
  match error with
  | .tlsFailed tlsError => s!"TLS failure: {reprStr tlsError}"
  | other => other.toString

/-- Map a mid-connection TLS read, write or session failure onto the connection-loss class, naming
the TLS failure rather than any session state. -/
private def connectionLostOfTls (error : TransportLeanin.Error) : Error :=
  match error with
  | .tlsFailed tlsError => .connectionLost s!"TLS failure on the HTTP/2 connection: {reprStr tlsError}"
  | .sendFailed detail =>
      .connectionLost s!"writing to the HTTP/2 connection failed: {detail}"
  | .receiveFailed detail =>
      .connectionLost s!"reading from the HTTP/2 connection failed: {detail}"
  | .protocolFailed failure =>
      .connectionLost s!"the HTTP/2 connection TLS wait failed: {reprStr failure}"
  | other => .connectionLost s!"the HTTP/2 connection TLS transport failed: {other.toString}"

/-- The relative bound on one controlled read: the caller's `readDeadline` reduced to the whole
milliseconds left before the absolute `deadlineAt`, whichever ends sooner, with no bound when
neither is set. An instant already reached yields zero, so the carrier reports the expiry rather
than parking. -/
private def effectiveReadDeadline (ctrl : TransportLeanin.Controls) :
    IO (Option Std.Time.Millisecond.Offset) := do
  let now ← ctrl.clock.now
  let rel? : Option Nat :=
    match ctrl.readDeadline with
    | some d => some (if d.toInt <= 0 then 0 else d.toInt.toNat)
    | none => none
  let abs? : Option Nat :=
    match ctrl.deadlineAt with
    | some instant => some (if now >= instant then 0 else (instant - now) / 1000000)
    | none => none
  let bound? : Option Nat :=
    match rel?, abs? with
    | none, x => x
    | x, none => x
    | some x, some y => some (min x y)
  match bound? with
  | none => pure none
  | some ms => pure (some (Std.Time.Millisecond.Offset.ofNat ms))

/-- Refuse a TLS protocol step whose caller absolute deadline has already passed, reporting an
already-set stop as the cancellation it is. -/
private def requireBeforeTlsDeadline (ctrl : TransportLeanin.Controls) :
    IO (Except TransportLeanin.Error Unit) := do
  match ctrl.deadlineAt with
  | none => pure (.ok ())
  | some instant =>
      let now ← ctrl.clock.now
      if now < instant then
        pure (.ok ())
      else
        let stopped ← BaseIO.toIO (LeanIn.Task.Cancel.isSet ctrl.stop.token)
        pure (.error (if stopped then .protocolFailed .cancelled
          else .protocolFailed .deadlineExpired))

/-- Drain the TLS session's queued ciphertext to the carrier, one taken chunk per send, while
the lane lock is held so output order matches the session's queue. -/
private partial def tlsDrainHeld (pc : Carrier) (tls : TlsLane)
    (fuel : Nat) : LeanIn.Runtime.Pinned (Except TransportLeanin.Error Unit) := do
  if fuel == 0 then
    pure (.error (.sendFailed "the TLS session kept producing ciphertext"))
  else do
    let chunk ← pinnedLift (Tls.Session.takeOutput tls.session)
    if chunk.isEmpty then
      pure (.ok ())
    else
      match ← pinnedSend pc chunk with
      | .error ioError =>
          pure (.error (.sendFailed s!"writing TLS output failed: {causeText ioError}"))
      | .ok () => tlsDrainHeld pc tls (fuel - 1)

/-- Feed received ciphertext to the session and drain the output it queues. -/
private def tlsFeedHeld (pc : Carrier) (tls : TlsLane)
    (ciphertext : ByteArray) : LeanIn.Runtime.Pinned (Except TransportLeanin.Error Unit) := do
  match ← pinnedLift (Tls.Session.feed tls.session ciphertext) with
  | .error error => pure (.error (.tlsFailed error))
  | .ok () => tlsDrainHeld pc tls 1048576

/-- Report the transport's end to the session once, after every received byte was fed. -/
private def tlsInputEofHeld (pc : Carrier) (tls : TlsLane) :
    LeanIn.Runtime.Pinned (Except TransportLeanin.Error Unit) := do
  let ended ← pinnedLift (tls.ended.get)
  if !ended then
    pinnedLift do
      tls.ended.set true
      Tls.Session.inputEof tls.session
  tlsDrainHeld pc tls 1048576

private inductive TlsReadStep where
  | data (bytes : ByteArray)
  | eof
  | wantInput

/-- One plaintext read step on the session, with the session's output drained after every call. -/
private partial def tlsReadStepHeld (pc : Carrier) (tls : TlsLane)
    (fuel : Nat) : LeanIn.Runtime.Pinned (Except TransportLeanin.Error TlsReadStep) := do
  if fuel == 0 then
    pure (.error (.receiveFailed
      "the TLS session kept asking for input without producing plaintext"))
  else
    match ← pinnedLift (Tls.Session.read tls.session tls.recvChunkSize) with
    | .error error => pure (.error (.tlsFailed error))
    | .ok (.data bytes) =>
        match ← tlsDrainHeld pc tls 1048576 with
        | .error error => pure (.error error)
        | .ok () => pure (.ok (.data bytes))
    | .ok .eof =>
        match ← tlsDrainHeld pc tls 1048576 with
        | .error error => pure (.error error)
        | .ok () => pure (.ok .eof)
    | .ok .wantRead =>
        match ← tlsDrainHeld pc tls 1048576 with
        | .error error => pure (.error error)
        | .ok () => pure (.ok .wantInput)
    | .ok .wantWrite =>
        match ← tlsDrainHeld pc tls 1048576 with
        | .error error => pure (.error error)
        | .ok () => tlsReadStepHeld pc tls (fuel - 1)

/-- Write plaintext through the session from the accepted offset, draining output after every
step and refusing an accepted count of zero. A `.wantRead` answer has no safe socket reader while
the connection's read arm owns the carrier, so it is reported as a typed send failure. -/
private partial def tlsWriteHeld (pc : Carrier) (tls : TlsLane)
    (plaintext : ByteArray) (offset : Nat) (fuel : Nat) :
    LeanIn.Runtime.Pinned (Except TransportLeanin.Error Unit) := do
  if offset >= plaintext.size then
    tlsDrainHeld pc tls 1048576
  else if fuel == 0 then
    pure (.error (.sendFailed "the TLS session kept refusing the payload"))
  else
    match ← pinnedLift
        (Tls.Session.write tls.session plaintext (USize.ofNat offset)) with
    | .error error => pure (.error (.tlsFailed error))
    | .ok (.written count) =>
        match ← tlsDrainHeld pc tls 1048576 with
        | .error error => pure (.error error)
        | .ok () =>
            let accepted := count.toNat
            if accepted == 0 then
              pure (.error (.sendFailed "the TLS session accepted no payload byte"))
            else
              tlsWriteHeld pc tls plaintext (offset + accepted) (fuel - 1)
    | .ok .wantWrite =>
        match ← tlsDrainHeld pc tls 1048576 with
        | .error error => pure (.error error)
        | .ok () => tlsWriteHeld pc tls plaintext offset (fuel - 1)
    | .ok .wantRead =>
        pure (.error (.sendFailed "the TLS session asked for input during a write"))

private inductive RecvCipher where
  | data (bytes : ByteArray)
  | eof
  | stopped
  | deadline
  | failed (detail : String)

/-- One controlled ciphertext receive under the caller's clock and deadline and the supplied
stop token. A successful read is re-measured against the absolute deadline, so buffered bytes
arriving at or after it are reported as the deadline instead of delivered. -/
private def recvCipher (pc : Carrier)
    (ctrl : TransportLeanin.Controls)
    (stop : Option (LeanIn.Task.Task Unit)) : LeanIn.Runtime.Pinned RecvCipher := do
  let deadline ← pinnedIO (effectiveReadDeadline ctrl)
  match ← pinnedRecvWith? pc ctrl.clock
      { size := 65536, deadline := deadline, stop := stop } with
  | .ok (some (some bytes)) =>
      let reached ← pinnedIO do
        match ctrl.deadlineAt with
        | none => pure false
        | some instant => pure ((← ctrl.clock.now) >= instant)
      if reached then
        let stopped ← pinnedIO (BaseIO.toIO (LeanIn.Task.Cancel.isSet ctrl.stop.token))
        pure (if stopped then .stopped else .deadline)
      else
        pure (.data bytes)
  | .ok (some none) => pure .eof
  | .ok none => pure .stopped
  | .error .deadline => pure .deadline
  | .error .cancelled => pure .stopped
  | .error .closed => pure (.failed "the carrier is closed")
  | .error .busy => pure (.failed "the carrier is already busy with another operation")
  | .error (.io message) => pure (.failed message)
  | .error (.connect message) => pure (.failed message)
  | .error (.dns message) => pure (.failed message)

private inductive PlainRead where
  | data (bytes : ByteArray)
  | eof
  | stopped
  | deadline
  | failed (error : TransportLeanin.Error)

/-- Read plaintext through the session, feeding ciphertext on `.wantRead` until the session
produces plaintext, its clean `close_notify`, or a typed failure. `.eof` is only the peer's
`close_notify`; a raw transport end is passed to `Tls.Session.inputEof` first, so a truncation is
reported as a TLS failure. -/
private partial def tlsPlainRead (pc : Carrier) (tls : TlsLane)
    (ctrl : TransportLeanin.Controls) (stop : Option (LeanIn.Task.Task Unit))
    (fuel : Nat) : LeanIn.Runtime.Pinned PlainRead := do
  if fuel == 0 then
    pure (.failed (.receiveFailed
      "the TLS session kept asking for input without producing plaintext"))
  else
    match ← withTlsLock tls (tlsReadStepHeld pc tls 1048576) with
    | .error error => pure (.failed error)
    | .ok (.data bytes) => pure (.data bytes)
    | .ok .eof => pure .eof
    | .ok .wantInput =>
        match ← recvCipher pc ctrl stop with
        | .data bytes =>
            match ← withTlsLock tls (tlsFeedHeld pc tls bytes) with
            | .error error => pure (.failed error)
            | .ok () => tlsPlainRead pc tls ctrl stop (fuel - 1)
        | .eof =>
            match ← withTlsLock tls (tlsInputEofHeld pc tls) with
            | .error error => pure (.failed error)
            | .ok () => tlsPlainRead pc tls ctrl stop (fuel - 1)
        | .stopped => pure .stopped
        | .deadline => pure .deadline
        | .failed detail => pure (.failed (.receiveFailed detail))

/-- Advance the TLS handshake: each step drains the session's output, a `.wantInput` feeds one
controlled ciphertext read, and a raw end goes to `Tls.Session.inputEof` so the session classifies
the result. Deadline and stop are checked at every boundary. -/
private partial def tlsHandshakeLoop (pc : Carrier) (tls : TlsLane)
    (ctrl : TransportLeanin.Controls) (fuel : Nat) :
    LeanIn.Runtime.Pinned (Except TransportLeanin.Error Unit) := do
  if fuel == 0 then
    pure (.error (.tlsFailed .handshake))
  else
    match ← pinnedIO (requireBeforeTlsDeadline ctrl) with
    | .error error => pure (.error error)
    | .ok () =>
        let step : Except TransportLeanin.Error Tls.HandshakeStep ← withTlsLock tls do
          match ← pinnedLift (Tls.Session.handshake tls.session) with
          | .error error => pure (.error (.tlsFailed error))
          | .ok step =>
              match ← tlsDrainHeld pc tls 1048576 with
              | .error error => pure (.error error)
              | .ok () => pure (.ok step)
        match step with
        | .error error => pure (.error error)
        | .ok .complete => pure (.ok ())
        | .ok .wantOutput => tlsHandshakeLoop pc tls ctrl (fuel - 1)
        | .ok .wantInput =>
            match ← recvCipher pc ctrl (some ctrl.stop) with
            | .data bytes =>
                match ← withTlsLock tls (tlsFeedHeld pc tls bytes) with
                | .error error => pure (.error error)
                | .ok () => tlsHandshakeLoop pc tls ctrl (fuel - 1)
            | .eof =>
                match ← withTlsLock tls (tlsInputEofHeld pc tls) with
                | .error error => pure (.error error)
                | .ok () => tlsHandshakeLoop pc tls ctrl (fuel - 1)
            | .stopped => pure (.error (.protocolFailed .cancelled))
            | .deadline => pure (.error (.protocolFailed .deadlineExpired))
            | .failed detail => pure (.error (.receiveFailed detail))

/-- Send one buffer through the episode's carrier: raw when cleartext, encrypted through the
session when TLS. A TLS write failure is a typed connection loss naming the TLS failure. -/
private def carrierSend (pc : Carrier) (shared : H2Shared)
    (bytes : ByteArray) : LeanIn.Runtime.Pinned (Except Error Unit) := do
  if bytes.isEmpty then
    pure (.ok ())
  else
    match ← pinnedLift (currentTls shared) with
    | none =>
        match ← pinnedSend pc bytes with
        | .error ioError =>
            pure (.error (.connectionLost s!"carrier write failed: {causeText ioError}"))
        | .ok () => pure (.ok ())
    | some tls =>
        match ← withTlsLock tls (tlsWriteHeld pc tls bytes 0 1048576) with
        | .ok () => pure (.ok ())
        | .error error => pure (.error (connectionLostOfTls error))

/-- Release any live TLS session for the current episode without a close notice; used after a
failed handshake or a mid-connection failure, once the read arm has settled. -/
private def freeEpisodeTls (shared : H2Shared) : LeanIn.Runtime.Pinned Unit := do
  match ← pinnedLift (currentTls shared) with
  | none => pure ()
  | some tls =>
      withTlsLock tls (pinnedLift (Tls.Session.free tls.session))
      pinnedIO (shared.tlsCell.set none)

/-- Best-effort orderly TLS close for the current episode: start `close_notify`, drain its
output, free the session, and return the close note (first close failure or none). A refused
shutdown has queued no alert, so it is recorded as a TLS record failure rather than a clean close. -/
private def shutdownEpisodeTls (pc : Carrier) (shared : H2Shared) :
    LeanIn.Runtime.Pinned (Option Error) := do
  match ← pinnedLift (currentTls shared) with
  | none => pure none
  | some tls =>
      let note : Option Error ← withTlsLock tls do
        let started : Except TransportLeanin.Error Tls.ShutdownOutcome ← pinnedLift do
          try
            let outcome ← Tls.Session.shutdown tls.session
            pure (.ok outcome)
          catch error =>
            pure (Except.error (.sendFailed s!"starting the TLS close: {error}"))
        match started with
        | .error error => pure (some (.transport error))
        | .ok .refused => pure (some (.transport (.tlsFailed .record)))
        | .ok .queued | .ok .wantRead | .ok .wantWrite =>
            match ← tlsDrainHeld pc tls 1048576 with
            | .error error => pure (some (.transport error))
            | .ok () => pure none
      withTlsLock tls (pinnedLift (Tls.Session.free tls.session))
      pinnedIO (shared.tlsCell.set none)
      pure note

/-! ## Connection lane state -/

private structure ActiveStream where
  handle : H2HandleToken
  streamId : UInt32
  kind : Http.Session.StreamKind
  retainBody : Bool := true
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
  suppressed : Array UInt32 := #[]
  readStopTask? : Option (LeanIn.Task.Task Unit) := none
  readChild? : Option (LeanIn.Runtime.PinnedTask Unit) := none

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
    (kind : Http.Session.StreamKind) (limit : Nat) (retainBody : Bool)
    (waiters : Array (Latch H2StreamResult)) : SharedState × H2HandleToken :=
  let index := st.handles.size
  let token : H2HandleToken := { index := index, generation := 0 }
  let entry : H2HandleEntry :=
    { kind := kind, limit := limit, retainBody := retainBody, stateCell? := stateCell?,
      awaitWaiters := waiters }
  let initial : H2HandleSlot := { generation := 0, entry? := some entry }
  ({ st with handles := st.handles.push initial }, token)

private def allocateHandle (st : SharedState)
    (stateCell? : Option (Std.Mutex H2HandleState))
    (kind : Http.Session.StreamKind) (limit : Nat) (retainBody : Bool := true)
    (waiters : Array (Latch H2StreamResult) := #[]) :
    SharedState × H2HandleToken :=
  match st.freeSlots[st.freeSlots.size - 1]? with
  | some index =>
      match st.handles[index]? with
      | some slot =>
          if slot.entry?.isNone then
            let token : H2HandleToken := { index := index, generation := slot.generation }
            let entry : H2HandleEntry :=
              { kind := kind, limit := limit, retainBody := retainBody,
                stateCell? := stateCell?, awaitWaiters := waiters }
            let nextSlot := { slot with entry? := some entry }
            ({ st with
                handles := st.handles.set! index nextSlot,
                freeSlots := st.freeSlots.extract 0 (st.freeSlots.size - 1) }, token)
          else appendHandleSlot st stateCell? kind limit retainBody waiters
      | none => appendHandleSlot st stateCell? kind limit retainBody waiters
  | none => appendHandleSlot st stateCell? kind limit retainBody waiters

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
                          else appendHandleEvent hs (.trailers response.trailers) 0
                        let withEnd := appendHandleEvent withTrailers .end 0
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
  managerCell? : Option (LeanIn.Task.Join Unit) := none

/-- State transition shared by every lane submission: mark work pending, take the parked lane wait
cell, and remember to wake the lane. Ordinary submissions never cancel an in-flight read arm. The
caller performs the state mutation under the shared-state mutex and fires the returned join
outside it. -/
private def notifyWorkState (st : SharedState) : SharedState × WakeActions :=
  let cell := st.managerCell?
  ({ st with
      wakePending := true
      managerCell? := none
      managerPending := st.managerPending || cell.isNone },
   { managerCell? := cell })

/-- Resolve the parked lane wait cell, outside the lock. -/
private def fireWake (shared : H2Shared) (wake : WakeActions) : IO Unit := do
  match wake.managerCell? with
  | some cell =>
      let _ ← LeanIn.Task.Join.resolveFirst? cell shared.push ()
      pure ()
  | none => pure ()

private structure LaneIntake where
  opens : Array OpenReq := #[]
  commands : Array H2Command := #[]
  closeReq : Bool := false
  drainExp : Bool := false
  readOutcome? : Option ReadOutcome := none

private def takeLaneInputs (shared : H2Shared) : IO LaneIntake :=
  shared.state.atomically do
    let st ← get
    set { st with
      newOpens := #[]
      commands := #[]
      wakePending := false
      managerPending := false
      drainExpired := false
      readOutcome? := none }
    pure { opens := st.newOpens
           commands := st.commands
           closeReq := st.closeRequested
           drainExp := st.drainExpired
           readOutcome? := st.readOutcome? }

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

private def flushFrameBatch (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (bytes : ByteArray)
    (dataFrames : Array (UInt32 × Nat)) : Pinned (Except Error Unit) := do
  if bytes.isEmpty then
    pure (.ok ())
  else
    match ← carrierSend pc shared bytes with
    | .error error =>
        pure (.error error)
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

private partial def performActionsListFrom (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (suppressed : Array UInt32) (maxFrameSize : Nat)
    (actions : Array Http.H2.Multiplexer.Action) (index : Nat) (pending : ByteArray)
    (dataFrames : Array (UInt32 × Nat)) : Pinned (Except Error Unit) := do
  if h : index < actions.size then
    match actions[index] with
    | .publish streamId outcome =>
        match ← flushFrameBatch pc shared laneRef pending dataFrames with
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
              match ← flushFrameBatch pc shared laneRef pending dataFrames with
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
    match ← flushFrameBatch pc shared laneRef pending dataFrames with
    | .error error => pure (.error error)
    | .ok () => do
        admitGates laneRef
        pure (.ok ())

private def performActionsList (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (maxFrameSize : Nat)
    (actions : Array Http.H2.Multiplexer.Action) : Pinned (Except Error Unit) := do
  let suppressed ← pinnedLift do pure (← laneRef.get).suppressed
  performActionsListFrom pc shared laneRef suppressed maxFrameSize actions 0
    ByteArray.empty #[]

/-- The event-state cell of the active `.streaming` stream named by `streamId`, if any. -/
private def findStreamingCell? (lane : LaneState) (streamId : UInt32) :
    Option (Std.Mutex H2HandleState) :=
  match findActiveByStream lane.active streamId with
  | some (_, item) => if item.kind == .streaming then item.stateCell? else none
  | none => none

/-- Queue one streaming event (with optional DATA wire credit) on the active stream's handle cell
and wake any pending `nextEvent` waiters through the shared owner-lane push. -/
private def enqueueStreamEvent (shared : H2Shared) (laneRef : IO.Ref LaneState)
    (streamId : UInt32) (event : Http.Session.StreamEvent) (credit : Nat := 0) : IO Unit := do
  let cell? ← do
    let lane ← laneRef.get
    pure (findStreamingCell? lane streamId)
  match cell? with
  | none => pure ()
  | some cell =>
      let waiters ← cell.atomically do
        let hs ← get
        let next := appendHandleEvent hs event credit
        let ws := hs.eventWaiters
        set { next with eventWaiters := #[] }
        pure ws
      for waiter in waiters do
        Latch.resolve waiter shared.push (.ok ())

private def applyEvent (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (event : Http.H2.Multiplexer.Event)
    (dataEvent? : Option (UInt32 × ByteArray) := none) :
    Pinned (Except Error Unit) := do
  let stepped : Except Http.H2.StreamError
      (Nat × Array Http.H2.Multiplexer.Action × Array Http.H2.Multiplexer.Observation) ←
    pinnedLift do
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
          | .responseData streamId payload credit =>
              if !payload.isEmpty then
                enqueueStreamEvent shared laneRef streamId (.data payload) credit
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

private partial def submitOpen (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (req : OpenReq) : Pinned (Except Error Unit) := do
  let lane ← pinnedLift laneRef.get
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
          retainBody := req.retainBody
          stateCell? := req.stateCell?
          autoConsume := req.autoConsume
          gate? := gate? }
      pinnedLift (laneRef.modify fun l => { l with active := l.active.push active })
      let submitEvent : Http.H2.Multiplexer.Event :=
        if req.retainBody then
          .submit req.block req.endStream req.body req.declared
        else
          .submitNonRetaining req.block req.endStream req.body req.declared
      match ← applyEvent pc shared laneRef submitEvent with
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

private partial def pullNext (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (handle : H2HandleToken)
    (latch : Latch (Option ByteArray)) :
    Pinned (Except Error Unit) := do
  let found : PullFound ← pinnedLift do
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

private def feedBufferedForHandle (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (handle : H2HandleToken) :
    Pinned (Except Error Unit) := do
  let frames ← pinnedLift do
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

private def processPullCommand (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (handle : H2HandleToken)
    (latch : Latch (Option ByteArray)) :
    Pinned (Except Error Unit) := do
  pullNext pc shared laneRef handle latch

private def processAwaitWake (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (handle : H2HandleToken) :
    Pinned (Except Error Unit) := do
  feedBufferedForHandle pc shared laneRef handle

private def processSignal (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (handle : H2HandleToken) (latch : Latch Unit)
    (isDeadline : Bool) : Pinned (Except Error Unit) := do
  let streamId? ← pinnedLift do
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

private def processComplete (pc : Carrier) (shared : H2Shared)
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

private def processBodyCommand (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (handle : H2HandleToken)
    (eventFor : UInt32 → Http.H2.Multiplexer.Event) : Pinned (Except Error Unit) := do
  let streamId? ← pinnedLift do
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

private def processCommand (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (command : H2Command) : Pinned (Except Error Unit) :=
  match command with
  | .pull handle latch => processPullCommand pc shared laneRef handle latch
  | .wakeAwait handle => processAwaitWake pc shared laneRef handle
  | .cancel handle latch => processSignal pc shared laneRef handle latch false
  | .deadline handle latch => processSignal pc shared laneRef handle latch true
  | .complete handle latch => processComplete pc shared laneRef handle latch
  | .ackData streamId octets =>
      applyEvent pc shared laneRef (.ackResponseData streamId octets)
  | .bodyChunk handle piece =>
      processBodyCommand pc shared laneRef handle (fun id => .bodyChunk id piece false)
  | .bodyEnd handle =>
      processBodyCommand pc shared laneRef handle (fun id => .bodyEnd id)
  | .bodyFailed handle detail =>
      processBodyCommand pc shared laneRef handle (fun id => .bodyFailed id detail)

private partial def processCommandsAt (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (commands : Array H2Command) (index : Nat) :
    Pinned (Except Error Unit) := do
  if h : index < commands.size then
    match ← processCommand pc shared laneRef commands[index] with
    | .error error => pure (.error error)
    | .ok () => processCommandsAt pc shared laneRef commands (index + 1)
  else
    pure (.ok ())

private def processOpen (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (req : OpenReq) : Pinned (Except Error Unit) := do
  let lane ← pinnedLift laneRef.get
  if lane.closing then
    pinnedIO (rejectOpen shared req .closing)
    pure (.ok ())
  else if lane.draining then
    let accepted ← pinnedLift (deferOpen shared req)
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

private partial def processOpensAt (pc : Carrier) (shared : H2Shared)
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
    let now ← ctrl.clock.now
    let deadlineAt := now + shared.drainDeadlineMs * 1000000
    if shared.drainDeadlineMs == 0 then
      shared.state.atomically do
        let st ← get
        set { st with drainExpired := true, wakePending := true }
    -- The lane wait caps its injected-clock bound at the remaining drain time, so deadline expiry
    -- is observed on the lane without cancelling a live read.
    laneRef.modify fun l =>
      { l with drainDeadlineAt := some deadlineAt, draining := true }

private def handleGoAway (pc : Carrier) (shared : H2Shared)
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
      let lane ← pinnedLift laneRef.get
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
        pinnedLift do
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
  | streaming (retainBody : Bool) (handle : H2HandleToken)
      (stateCell? : Option (Std.Mutex H2HandleState))
  | pull (index : Nat) (item : ActiveStream) (waiter : Latch (Option ByteArray))
  | buffered

private def handleDataFrame (pc : Carrier) (shared : H2Shared)
    (laneRef : IO.Ref LaneState) (frame : Http.H2.Codec.Frame) : Pinned (Except Error Unit) := do
  let entry : DataEntry ← pinnedLift do
    let lane ← laneRef.get
    match findActiveByStream lane.active frame.streamId with
    | none => pure .foreign
    | some (index, item) =>
        if item.kind == .streaming then
          pure (.streaming item.retainBody item.handle item.stateCell?)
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
  | .streaming retainBody handle cell? =>
      if retainBody then
        let payload :=
          match Http.H2.Codec.applicationPayload? frame with
          | .ok bytes => bytes
          | .error _ => ByteArray.empty
        if payload.isEmpty then
          applyEvent pc shared laneRef (.frame frame)
        else
          match cell? with
          | none =>
              applyEvent pc shared laneRef (.frame frame)
                (some (frame.streamId, payload))
          | some cell =>
              let decision : Except
                  (Http.Session.StreamRefusal × Array (Latch Unit)) Unit ←
                pinnedLift do
                  cell.atomically do
                    let hs ← get
                    let total := hs.receivedBytes + payload.size
                    if total > hs.limit then
                      let refusal := Http.Session.StreamRefusal.bodyTooLarge hs.limit
                      let waiters := hs.eventWaiters
                      set { hs with refusal? := some refusal, events := #[], eventsOffset := 0,
                                     eventWaiters := #[] }
                      pure (.error (refusal, waiters))
                    else
                      set { hs with receivedBytes := total }
                      pure (.ok ())
              match decision with
              | .ok () =>
                  applyEvent pc shared laneRef (.frame frame)
                    (some (frame.streamId, payload))
              | .error (refusal, waiters) =>
                  pinnedIO do
                    for waiter in waiters do
                      Latch.resolve waiter shared.push (.ok ())
                    completeHandle shared handle (.refused refusal)
                  match ← applyEvent pc shared laneRef (.cancel frame.streamId) with
                  | .error error => pure (.error error)
                  | .ok () => applyEvent pc shared laneRef (.frame frame)
      else
        -- Non-retaining DATA reaches the pure core only; its `responseData` observation queues the
        -- handle event with the frame's wire credit, without a second `dataEvent?` copy.
        applyEvent pc shared laneRef (.frame frame)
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

private partial def decodeBufferFrames (pc : Carrier) (shared : H2Shared)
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

private def processBufferFrames (pc : Carrier) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) (laneRef : IO.Ref LaneState) :
    Pinned (Except Error Unit) := do
  let (buffer, offset) ← pinnedLift do
    let lane ← laneRef.get
    pure (lane.buffer, lane.bufferOffset)
  if buffer.size == 0 && offset == 0 then
    pure (.ok ())
  else if offset >= buffer.size then do
    pinnedLift <| laneRef.modify fun l =>
      { l with buffer := ByteArray.empty, bufferOffset := 0 }
    pure (.ok ())
  else
    match ← decodeBufferFrames pc shared ctrl laneRef buffer offset with
    | .error error => pure (.error error)
    | .ok remaining =>
        if remaining == offset then
          pure (.ok ())
        else if remaining >= buffer.size then do
          pinnedLift <| laneRef.modify fun l =>
            { l with buffer := ByteArray.empty, bufferOffset := 0 }
          pure (.ok ())
        else do
          pinnedLift <| laneRef.modify fun l =>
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

/-- Deposit one read arm's typed outcome and wake the lane wait cell. At most one arm is ever
outstanding, so an outcome is never overwritten. -/
private def depositReadOutcome (shared : H2Shared) (outcome : ReadOutcome) : IO Unit := do
  let cell? ← shared.state.atomically do
    let st ← get
    if st.readOutcome?.isSome then
      pure (none : Option (LeanIn.Task.Join Unit))
    else
      let cell := st.managerCell?
      set { st with
        readOutcome? := some outcome
        readInFlight := false
        managerCell? := none
        managerPending := st.managerPending || cell.isNone }
      pure cell
  match cell? with
  | some cell =>
      let _ ← LeanIn.Task.Join.resolveFirst? cell shared.push ()
      pure ()
  | none => pure ()

/-- One TLS read arm step: read plaintext through the session and deposit the same outcome shape
the plain carrier's receive produces, so a clean `close_notify` or a truncation is classified as
connection loss and never a clean HTTP/2 end of input. -/
private partial def readTlsPlainArm (pc : Carrier) (tls : TlsLane)
    (ctrl : TransportLeanin.Controls) (stop : LeanIn.Task.Task Unit) :
    Pinned ReadOutcome := do
  match ← tlsPlainRead pc tls ctrl (some stop) 1048576 with
  | .data bytes => pure (.ok (some (some bytes)))
  | .eof => pure (.ok (some none))
  | .stopped => pure (.ok none)
  | .deadline => pure (.error .deadline)
  | .failed error => pure (.error (.io (tlsTransportDetail error)))

/-- One read arm's producer: perform one controlled plaintext receive (directly for cleartext,
through the session for TLS) under the lane's stop arm, offer the typed outcome to the
lane-owned cell, and return. The stop arm is cancelled only at terminal teardown, so an accepted
native completion is never discarded while the connection continues. -/
private def readChild (pc : Carrier) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls)
    (deadline : Option Std.Time.Millisecond.Offset)
    (stop : LeanIn.Task.Task Unit) : Pinned Unit := do
  match ← pinnedLift (currentTls shared) with
  | some tls =>
      let outcome ← readTlsPlainArm pc tls ctrl stop
      pinnedIO (depositReadOutcome shared outcome)
  | none =>
      let outcome : ReadOutcome ←
        LeanIn.Runtime.Pinned.handle
          (show LeanIn.Runtime.Pinned ReadOutcome from
            pinnedRecvWith? pc ctrl.clock
              { size := 65536, deadline := deadline, stop := some stop })
          (fun error => pure (.error (.io (causeText error))))
      pinnedIO (depositReadOutcome shared outcome)

/-- Spawn at most one read arm when none is in flight and no outcome is pending. -/
private def spawnReadArm (pc : Carrier) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) (laneRef : IO.Ref LaneState)
    (deadline : Option Std.Time.Millisecond.Offset) :
    Pinned (Except Error Unit) := do
  let stopTask ← pinnedLift do
    let lane ← laneRef.get
    match lane.readStopTask? with
    | some task =>
        let reusable ← stopTaskReusable task
        if reusable then pure task else newStopTask
    | none => newStopTask
  let armed ← pinnedLift (α := Bool) do
    shared.state.atomically do
      let st ← get
      if st.readInFlight || st.readOutcome?.isSome then
        pure false
      else
        set { st with readInFlight := true }
        pure true
  if !armed then
    pure (.ok ())
  else
    let spawned? ← LeanIn.Runtime.Pinned.handle
      (show LeanIn.Runtime.Pinned (Option (LeanIn.Runtime.PinnedTask Unit)) from do
        let child ← LeanIn.Runtime.Pinned.spawn
          (readChild pc shared ctrl deadline stopTask)
        pure (some child))
      (fun _ => pure none)
    match spawned? with
    | none =>
        pinnedLift do
          shared.state.atomically do
            let st ← get
            set { st with readInFlight := false }
        pure (.error (.connectionLost "the HTTP/2 connection read could not be started"))
    | some child =>
        pinnedLift do
          laneRef.modify fun l =>
            { l with readStopTask? := some stopTask, readChild? := some child }
        pure (.ok ())

/-- Take and await a completed read arm's child task, whose outcome was already deposited. -/
private def drainReadChild (laneRef : IO.Ref LaneState) : Pinned Unit := do
  let child? ← pinnedLift do
    let lane ← laneRef.get
    laneRef.set { lane with readChild? := none }
    pure lane.readChild?
  match child? with
  | none => pure ()
  | some child =>
      let _ ← LeanIn.Runtime.Pinned.handle
        (show LeanIn.Runtime.Pinned Unit from do
          let _ ← LeanIn.Runtime.Pinned.await child
          pure ())
        (fun _ => pure ())
      pure ()

/-- Terminal teardown of the outstanding read arm: cancel its stop arm only here, where the
connection is ending and losing an accepted read is safe, drain the child, and clear any
deposited outcome so a later episode starts clean. -/
private def stopReadArm (shared : H2Shared) (laneRef : IO.Ref LaneState) : Pinned Unit := do
  let (stop?, child?) ← pinnedLift do
    let lane ← laneRef.get
    laneRef.set { lane with readStopTask? := none, readChild? := none }
    pure (lane.readStopTask?, lane.readChild?)
  match stop? with
  | some task => pinnedIO (LeanIn.Task.Task.cancel task shared.push ())
  | none => pure ()
  match child? with
  | some child =>
      let _ ← LeanIn.Runtime.Pinned.handle
        (show LeanIn.Runtime.Pinned Unit from do
          let _ ← LeanIn.Runtime.Pinned.await child
          pure ())
        (fun _ => pure ())
      pure ()
  | none => pure ()
  pinnedLift do
    shared.state.atomically do
      let st ← get
      set { st with readOutcome? := none, readInFlight := false }

/-- Classify one taken read outcome into received octets, a non-terminal step (a read deadline
whose injected-clock drain has expired), or a typed terminal loss. -/
private def applyReadOutcome (shared : H2Shared) (ctrl : TransportLeanin.Controls)
    (laneRef : IO.Ref LaneState) (outcome : ReadOutcome) :
    IO (Except Error (Option ByteArray)) := do
  match outcome with
  | .ok (some (some bytes)) => pure (.ok (some bytes))
  | .ok (some none) =>
      pure (.error (.connectionLost "the HTTP/2 peer closed the connection"))
  | .ok none => do
      let lane ← laneRef.get
      let now ← ctrl.clock.now
      match lane.drainDeadlineAt with
      | some inst =>
          if now >= inst then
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
  | .error .cancelled =>
      pure (.error (.connectionLost "the HTTP/2 connection closed"))
  | .error .closed =>
      pure (.error (.connectionLost "the HTTP/2 connection closed"))
  | .error .deadline => do
      let lane ← laneRef.get
      let now ← ctrl.clock.now
      match lane.drainDeadlineAt with
      | some inst =>
          if now >= inst then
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

private inductive LaneWaitOutcome where
  | wake
  | timer

/-- Park the lane until ordinary work, a read-arm outcome, or the computed injected-clock bound. -/
private def waitLane (shared : H2Shared) (ctrl : TransportLeanin.Controls)
    (bound : Option Std.Time.Millisecond.Offset) : Pinned LaneWaitOutcome := do
  let cell? ← pinnedLift do
    shared.state.atomically do
      let st ← get
      if st.wakePending || st.managerPending || !st.newOpens.isEmpty ||
          st.drainExpired ||
          !st.commands.isEmpty || st.readOutcome?.isSome then
        pure (none : Option (LeanIn.Task.Join Unit))
      else
        let cell ← LeanIn.Task.Join.new (α := Unit)
        set { st with managerCell? := some cell, managerPending := false }
        pure (some cell)
  match cell? with
  | none => pure .wake
  | some cell =>
      let primary : LeanIn.Runtime.SelectArm LaneWaitOutcome :=
        .cell cell (fun _ => .wake)
      let arms : List (LeanIn.Runtime.SelectArm LaneWaitOutcome) :=
        match bound with
        | some deadline =>
            [.timer ctrl.clock deadline .timer]
        | none => []
      let selected ← LeanIn.Runtime.Pinned.awaitTask
        (LeanIn.Runtime.selectOwner primary arms)
      pinnedLift do
        shared.state.atomically do
          let st ← get
          if st.managerCell?.isSome then
            set { st with managerCell? := none }
      match selected with
      | .error refusal =>
          throw (.userError
            s!"the HTTP/2 connection lane wait was refused: {reprStr refusal}")
      | .ok outcome => pure outcome

/-! ## Handshake and lane loop -/

private def sendPreface (pc : Carrier) (shared : H2Shared) :
    Pinned (Except Error Unit) := do
  match shared.receiveWindow.validate with
  | .error detail =>
      pure (.error (.connectionLost
        s!"invalid HTTP/2 receive window settings: {detail}"))
  | .ok () =>
    match Http.H2.Codec.Settings.frame (Http.H2.clientSettingsFor shared.receiveWindow) with
    | .error error =>
        pure (.error (.connectionLost s!"the client SETTINGS are malformed: {reprStr error}"))
    | .ok settingsFrame =>
        match Http.H2.Codec.encode settingsFrame Http.H2.Codec.defaultMaxFrameSize with
        | .error error =>
            pure (.error (.connectionLost
              s!"the client SETTINGS could not be encoded: {reprStr error}"))
        | .ok settingsBytes =>
          match Http.H2.initialConnectionWindowUpdate? shared.receiveWindow with
          | none => carrierSend pc shared (Http.H2.connectionPreface ++ settingsBytes)
          | some frame =>
              match Http.H2.Codec.encode frame Http.H2.Codec.defaultMaxFrameSize with
              | .error error =>
                  pure (.error (.connectionLost
                    s!"the connection WINDOW_UPDATE could not be encoded: {reprStr error}"))
              | .ok updateBytes =>
                  carrierSend pc shared
                    (Http.H2.connectionPreface ++ settingsBytes ++ updateBytes)

private partial def readServerSettings (pc : Carrier)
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
          match ← pinnedLift (currentTls shared) with
          | some tls =>
              match ← tlsPlainRead pc tls ctrl (some ctrl.stop) 1048576 with
              | .data bytes => readServerSettings pc shared ctrl (buffer ++ bytes)
              | .eof =>
                  pure (.error (.connectionLost
                    "the HTTP/2 connection closed before the server's initial SETTINGS"))
              | .stopped =>
                  pure (.error (.connectionLost
                    "the HTTP/2 server SETTINGS read was stopped"))
              | .deadline =>
                  pure (.error (.connectionLost
                    "the HTTP/2 server SETTINGS read reached its deadline"))
              | .failed error =>
                  pure (.error (connectionLostOfTls error))
          | none =>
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
                    match ← carrierSend pc shared ackBytes with
                    | .error error =>
                        pure (.error error)
                    | .ok () =>
                        pure (.ok
                          ({ maxFrameSize := Http.H2.maxFrameSizeOf settings
                             initialWindowSize := Http.H2.initialWindowSizeOf settings
                             maxConcurrentStreams := Http.H2.maxConcurrentStreamsOf settings },
                           rest))

private def handshake (pc : Carrier) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) :
    Pinned (Except Error (Http.H2.ServerSettings × ByteArray)) := do
  match ← sendPreface pc shared with
  | .error error => pure (.error error)
  | .ok () => readServerSettings pc shared ctrl ByteArray.empty

private def handleCloseInLane (pc : Carrier) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) (laneRef : IO.Ref LaneState) : Pinned (Except Error Unit) := do
  let already ← pinnedLift do
    let lane ← laneRef.get
    pure lane.closing
  if already then
    pure (.ok ())
  else do
    pinnedLift (laneRef.modify fun l => { l with closing := true })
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

private def failLaneWith (shared : H2Shared) (laneRef : IO.Ref LaneState)
    (error : Error) : Pinned (Except Error Unit) := do
  failLaneActive shared laneRef error
  stopReadArm shared laneRef
  pure (.error error)

private def finishLane (shared : H2Shared) (laneRef : IO.Ref LaneState) :
    Pinned (Except Error Unit) := do
  stopReadArm shared laneRef
  pure (.ok ())

private def failDrainDeadline (shared : H2Shared) (laneRef : IO.Ref LaneState) :
    Pinned (Except Error Unit) := do
  failLaneActive shared laneRef .drainDeadline
  finishLane shared laneRef

private partial def laneLoopWork (pc : Carrier) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) (laneRef : IO.Ref LaneState) :
    Pinned (Except Error Unit) := do
  let intake ← pinnedLift (takeLaneInputs shared)
  -- Close request handling.
  let closeOutcome ←
    if intake.closeReq then
      let already ← pinnedLift do let lane ← laneRef.get; pure lane.closing
      if !already then
        handleCloseInLane pc shared ctrl laneRef
      else pure (.ok ())
    else pure (.ok ())
  match closeOutcome with
  | .error error => failLaneWith shared laneRef error
  | .ok () =>
    -- Process newly arrived opens.
    match ← processOpensAt pc shared laneRef intake.opens 0 with
    | .error error => failLaneWith shared laneRef error
    | .ok () =>
      match ← processCommandsAt pc shared laneRef intake.commands 0 with
      | .error error => failLaneWith shared laneRef error
      | .ok () =>
        -- Consume at most one deposited read outcome.
        let readResult ←
          match intake.readOutcome? with
          | some outcome => do
              drainReadChild laneRef
              pinnedIO (applyReadOutcome shared ctrl laneRef outcome)
          | none => pure (.ok none)
        match readResult with
        | .error error => failLaneWith shared laneRef error
        | .ok bytes? =>
          let _ ←
            match bytes? with
            | some bytes =>
                pinnedLift (laneRef.modify fun l => appendLaneBuffer l bytes)
            | none => pure ()
          match ← processBufferFrames pc shared ctrl laneRef with
          | .error error => failLaneWith shared laneRef error
          | .ok () =>
            let lane ← pinnedLift laneRef.get
            let terminal ←
              if lane.closing || lane.draining then
                -- Refresh the expired flag from shared state.
                let expired ← pinnedLift do
                  shared.state.atomically do
                    let st ← get
                    pure (st.drainExpired || intake.drainExp)
                if expired then
                  let outcome ← failDrainDeadline shared laneRef
                  pure (some outcome)
                else if lane.active.isEmpty then
                  let outcome ← finishLane shared laneRef
                  pure (some outcome)
                else pure (none : Option (Except Error Unit))
              else pure none
            match terminal with
            | some outcome => pure outcome
            | none =>
              let lane ← pinnedLift laneRef.get
              match ← pinnedIO (computeWaitBound ctrl lane) with
              | .failure error => failLaneWith shared laneRef error
              | .skip => do
                  pinnedLift do
                    shared.state.atomically do
                      let st ← get
                      set { st with drainExpired := true }
                  laneLoopWork pc shared ctrl laneRef
              | .block deadline =>
                  let pending ← pinnedLift do
                    shared.state.atomically do
                      let st ← get
                      pure (st.wakePending || st.managerPending ||
                        !st.newOpens.isEmpty ||
                        !st.commands.isEmpty ||
                        st.drainExpired || st.readOutcome?.isSome)
                  if pending then
                    laneLoopWork pc shared ctrl laneRef
                  else
                    let needArm ← pinnedLift do
                      shared.state.atomically do
                        let st ← get
                        pure (!st.readInFlight && st.readOutcome?.isNone)
                    let armed ←
                      if needArm then
                        spawnReadArm pc shared ctrl laneRef deadline
                      else pure (.ok ())
                    match armed with
                    | .error error => failLaneWith shared laneRef error
                    | .ok () =>
                        match ← waitLane shared ctrl deadline with
                        | .wake => laneLoopWork pc shared ctrl laneRef
                        | .timer =>
                            let lane ← pinnedLift laneRef.get
                            let now ← pinnedIO ctrl.clock.now
                            match lane.drainDeadlineAt with
                            | some inst =>
                                if now >= inst then
                                  pinnedLift do
                                    shared.state.atomically do
                                      let st ← get
                                      set { st with drainExpired := true }
                                  laneLoopWork pc shared ctrl laneRef
                                else
                                  failLaneWith shared laneRef (.connectionLost
                                    "the HTTP/2 connection read reached its deadline")
                            | none =>
                                failLaneWith shared laneRef (.connectionLost
                                  "the HTTP/2 connection read reached its deadline")

private partial def laneLoop (pc : Carrier) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) (laneRef : IO.Ref LaneState) (first : Bool) :
    Pinned (Except Error Unit) := do
  let firstErr : Option Error ←
    if first then
      let deferred ← pinnedLift (takeDeferredOpens shared)
      match ← processOpensAt pc shared laneRef deferred 0 with
      | .error error => pure (some error)
      | .ok () => pure none
    else pure none
  match firstErr with
  | some error => failLaneWith shared laneRef error
  | none => laneLoopWork pc shared ctrl laneRef

private def episodeAfterTls (pc : Carrier) (shared : H2Shared)
    (ctrl : TransportLeanin.Controls) : Pinned (Except IO.Error Unit) := do
  match ← handshake pc shared ctrl with
  | .error error =>
      freeEpisodeTls shared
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
        core := Http.H2.Multiplexer.initialStateWith shared.receiveWindow settings
        buffer := leftover } : LaneState))
      match ← laneLoop pc shared ctrl laneRef true with
      | .ok () =>
          -- Orderly close: best-effort TLS close_notify and output drain, then the socket
          -- shutdown that makes the close observable to the peer while the caller is parked.
          let note ← shutdownEpisodeTls pc shared
          pinnedShutdown pc
          pinnedIO do
            shared.state.atomically do
              let st ← get
              set { st with episodeCloseNote? := note }
          pure (.ok ())
      | .error error =>
          freeEpisodeTls shared
          pinnedShutdown pc
          pure (.error (.userError (Error.toString error)))

private def laneBody (pc : Carrier) (shared : H2Shared) :
    Pinned (Except IO.Error Unit) := do
  let ctrl ← pinnedIO shared.controls
  -- Establish the verified TLS session, if configured, before any HTTP/2 byte is written: a
  -- refused chain, name, or ALPN selection fails the waiting opens with the typed transport
  -- error and no preface.
  let setupOutcome : Except Error Unit ←
    match shared.tlsSetup? with
    | none => pure (.ok ())
    | some setup =>
        match ← pinnedIO (Tls.Session.new {
            host := setup.serverName.getD shared.host
            caFile := setup.caFile
            clientCertFile := setup.clientCertFile
            clientKeyFile := setup.clientKeyFile
            alpn := setup.alpn }) with
        | .error error =>
            pure (.error (.transport (.tlsFailed error)))
        | .ok session => do
            let lock ← pinnedIO TlsLock.new
            let ended ← pinnedIO (IO.mkRef false)
            let tls : TlsLane :=
              { session := session, lock := lock, push := shared.push,
                recvChunkSize := setup.recvChunkSize, ended := ended }
            pinnedIO (shared.tlsCell.set (some tls))
            match ← tlsHandshakeLoop pc tls ctrl 1048576 with
            | .error error => pure (.error (.transport error))
            | .ok () =>
                let selected ← pinnedIO (Tls.Session.negotiatedAlpn session)
                let alpnOk :=
                  if setup.requireH2Alpn then selected == some "h2" else true
                if alpnOk then
                  pure (.ok ())
                else
                  pure (.error (.transport
                    (.unsupportedAlpn (selected.getD "none"))))
  match setupOutcome with
  | .error error =>
      freeEpisodeTls shared
      pinnedShutdown pc
      pinnedIO do
        shared.state.atomically do
          let st ← get
          set { st with episodeError? := some error }
      pure (.error (.userError (Error.toString error)))
  | .ok () =>
      episodeAfterTls pc shared ctrl

/-- Run the first connection episode over an already-verified H2 seed: install its session in the
episode TLS cell, skip session setup, handshake and ALPN check, and enter at the HTTP/2
preface/SETTINGS handshake and lane loop over the seed's pinned client. The pinned client is
closed on every exit path. -/
private def adoptedLane (seed : TransportLeanin.Internal.AdaptiveTlsSeed) (shared : H2Shared) :
    Pinned (Except IO.Error Unit) := do
  let ctrl ← pinnedIO shared.controls
  let pc ← pinnedClientCarrier seed.client ctrl.hooks
  let lock ← pinnedIO TlsLock.new
  let tls : TlsLane :=
    { session := seed.session, lock := lock, push := shared.push,
      recvChunkSize := seed.recvChunkSize, ended := seed.ended }
  pinnedIO (shared.tlsCell.set (some tls))
  let outcome : Except IO.Error Unit ← Pinned.handle (episodeAfterTls pc shared ctrl)
    (fun error => pure (.error error))
  freeEpisodeTls shared
  let closeOutcome : Except IO.Error Unit ← Pinned.handle
    (show Pinned (Except IO.Error Unit) from do pc.close; pure (.ok ()))
    (fun error => pure (.error error))
  match outcome, closeOutcome with
  | .ok (), .ok () => pure (.ok ())
  | .ok (), .error closeError => pure (.error closeError)
  | .error bodyError, .ok () => pure (.error bodyError)
  | .error bodyError, .error closeError =>
      pure (.error (.userError
        s!"{bodyError}; closing the connection also failed: {closeError}"))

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
    | .ackData _ _ => pure ()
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
  let cell? ← pinnedLift do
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
  let closeNow ← pinnedLift do
    shared.state.atomically do
      let st ← get
      pure (st.closeRequested && !st.closed)
  if closeNow then
    let note? ← pinnedLift do
      shared.state.atomically do
        let st ← get
        set { st with episodeCloseNote? := none }
        pure st.episodeCloseNote?
    pinnedIO do
      failAllOpens shared .closing
      drainIdleCommands shared
      finishClose shared note?
    pure ()
  else do
    let closed ← pinnedLift do
      shared.state.atomically do pure (← get).closed
    if closed then
      pure ()
    else do
      let hasWork ← pinnedLift do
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
        let seed? ← pinnedLift do
          shared.state.atomically do
            let st ← get
            match st.seed with
            | some seed =>
                set { st with seed := none }
                pure (some seed)
            | none => pure none
        match seed? with
        | some seed => do
            -- First episode over an already-verified H2 seed: no dial, no second handshake.
            pinnedLift do
              shared.state.atomically do
                let st ← get
                set { st with
                  episodeEstablished := false,
                  episodeError? := none,
                  episodeCloseNote? := none }
            let outcome ← Pinned.handle (adoptedLane seed shared)
              (fun error => pure (.error error))
            let epEstablished ← pinnedLift do
              shared.state.atomically do pure (← get).episodeEstablished
            let epError? ← pinnedLift do
              shared.state.atomically do pure (← get).episodeError?
            let established := epEstablished
            let lastError : Option Error :=
              match outcome with
              | .error cause => some (epError?.getD (.connectionLost (causeText cause)))
              | .ok () => none
            let closeReq ← pinnedLift do
              shared.state.atomically do
                let st ← get
                pure (st.closeRequested && !st.closed)
            if closeReq then do
              let note? ← pinnedLift do
                shared.state.atomically do
                  let st ← get
                  set { st with episodeCloseNote? := none }
                  pure st.episodeCloseNote?
              pinnedIO do
                failAllOpens shared .closing
                drainIdleCommands shared
                finishClose shared note?
              pure ()
            else if !established then do
              let error ← pinnedLift do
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
        | none => do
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
                      pinnedLift do
                        shared.state.atomically do
                          let st ← get
                          set { st with
                            episodeEstablished := false,
                            episodeError? := none,
                            episodeCloseNote? := none }
                      let body : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned (Except IO.Error Unit) :=
                        fun pc => laneBody (rawCarrier pc) shared
                      let program :
                          LeanIn.Task.Async
                            (Except LeanIn.Runtime.Io.ConnectFailure
                              (LeanIn.Runtime.PinnedBodyExit Unit)) :=
                        LeanIn.Runtime.connectPinned (α := Unit) e address.address
                          shared.connectTimeoutMs body
                      let outcome ← pinnedAsync (Internal.runPinnedOn e shared.worker program)
                      let epEstablished ← pinnedLift do
                        shared.state.atomically do pure (← get).episodeEstablished
                      let epError? ← pinnedLift do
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
                let closeReq ← pinnedLift do
                  shared.state.atomically do
                    let st ← get
                    pure (st.closeRequested && !st.closed)
                if closeReq then do
                  let note? ← pinnedLift do
                    shared.state.atomically do
                      let st ← get
                      set { st with episodeCloseNote? := none }
                      pure st.episodeCloseNote?
                  pinnedIO do
                    failAllOpens shared .closing
                    drainIdleCommands shared
                    finishClose shared note?
                  pure ()
                else if !established then do
                  -- Connect or handshake failed: fail waiting opens with the typed failed-open error.
                  let error ← pinnedLift do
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
    (controls : IO TransportLeanin.Controls)
    (tlsAlpn? : Option (Array String)) (caFile : Option String)
    (clientCertFile : Option String) (clientKeyFile : Option String)
    (recvChunkSize : Nat) (requireH2Alpn : Bool)
    (seed : Option TransportLeanin.Internal.AdaptiveTlsSeed := none)
    (tlsServerName : Option String := none)
    (receiveWindow : Http.H2.ReceiveWindowSettings := {}) : IO H2Connection := do
  let state ← Std.Mutex.new ({ seed := seed } : SharedState)
  let tlsCell ← IO.mkRef (none : Option TlsLane)
  let tlsSetup? :=
    match tlsAlpn? with
    | none => none
    | some alpn => some { caFile := caFile
                          clientCertFile := clientCertFile
                          clientKeyFile := clientKeyFile
                          serverName := tlsServerName
                          alpn := alpn
                          recvChunkSize := recvChunkSize
                          requireH2Alpn := requireH2Alpn }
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
    controls := controls
    receiveWindow := receiveWindow
    tlsSetup? := tlsSetup?
    tlsCell := tlsCell } })

/-- Construct the per-worker HTTP/2 connection actor for a destination. No socket is opened
until the first stream is submitted. `tlsAlpn?` selects a verified TLS lane offering those ALPN
protocols in order; `none` keeps the cleartext h2c prior-knowledge carrier. `tlsServerName`
overrides the TLS verification and SNI host while `host` remains the resolver and connect
address. The caller starts `H2Connection.actorLoop` on the owner worker's pinned lane and
retains its `PinnedEntry`. -/
def H2Connection.create {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (worker : Nat) (host : String) (port : Nat) (resolver : LeanIn.Net.Resolver)
    (connectTimeout : Std.Time.Millisecond.Offset) (pendingLimit drainDeadlineMs maxBodyBytes : Nat)
    (controls : IO TransportLeanin.Controls)
    (tlsAlpn? : Option (Array String) := none)
    (caFile : Option String := none) (clientCertFile : Option String := none)
    (clientKeyFile : Option String := none) (recvChunkSize : Nat := 0)
    (requireH2Alpn : Bool := true)
    (tlsServerName : Option String := none)
    (receiveWindow : Http.H2.ReceiveWindowSettings := {}) : IO H2Connection :=
  H2Connection.createImpl e worker host port resolver connectTimeout pendingLimit drainDeadlineMs
    maxBodyBytes controls tlsAlpn? caFile clientCertFile clientKeyFile recvChunkSize
    requireH2Alpn (tlsServerName := tlsServerName) (receiveWindow := receiveWindow)

/-- Construct the per-worker HTTP/2 connection actor from an already-verified TLS handshake seed:
the first episode adopts the live pinned client and session without a second handshake, and later
replacement episodes offer ALPN `["h2"]` only with `requireH2Alpn := true` and keep
`tlsServerName` for their own TLS setup. No socket is opened at construction; the caller starts
`H2Connection.actorLoop` on the owner worker's pinned lane. -/
def H2Connection.createAdopted {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (worker : Nat) (host : String) (port : Nat) (resolver : LeanIn.Net.Resolver)
    (connectTimeout : Std.Time.Millisecond.Offset) (pendingLimit drainDeadlineMs maxBodyBytes : Nat)
    (controls : IO TransportLeanin.Controls)
    (caFile : Option String) (clientCertFile : Option String) (clientKeyFile : Option String)
    (seed : TransportLeanin.Internal.AdaptiveTlsSeed)
    (tlsServerName : Option String := none)
    (receiveWindow : Http.H2.ReceiveWindowSettings := {}) : IO H2Connection :=
  H2Connection.createImpl e worker host port resolver connectTimeout pendingLimit drainDeadlineMs
    maxBodyBytes controls (some #["h2"]) caFile clientCertFile clientKeyFile
    seed.recvChunkSize true (some seed) tlsServerName (receiveWindow := receiveWindow)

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
    (kind : Http.Session.StreamKind) (limit : Nat) (retainBody : Bool := true)
    (coalesceChunkSize : Option Nat := none) :
    LeanIn.Task.Async (Except Error H2Handle) := do
  let shared := H2Connection.shared conn
  -- Only `.streaming` streams have a non-retaining mode; other kinds stay retaining.
  let effectiveRetain := retainBody || kind != .streaming
  -- Coalescing is an HTTP/2 `.streaming` handle policy; other kinds ignore the option.
  let coalesceTarget := if kind == .streaming then coalesceChunkSize.getD 0 else 0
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
              let cell ← Std.Mutex.new
                ({ retainBody := effectiveRetain, limit := limit,
                   coalesceTarget := coalesceTarget } : H2HandleState)
              let (st', token) := allocateHandle st (some cell) kind limit effectiveRetain
              let req : OpenReq :=
                { handle := token, stateCell? := some cell, kind := kind,
                  retainBody := effectiveRetain,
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
registered only after the lane submitted it (or queued it under the server's stream limit). A
`.streaming` stream with `retainBody := false` is submitted non-retaining; other kinds and the
default `retainBody := true` retain the assembled response body. On a `.streaming` stream,
`coalesceChunkSize := some n` with `n > 0` enables pop-time coalescing of already-queued
consecutive DATA events up to `n` application payload octets; `none` and `some 0` keep
per-piece delivery, and non-`.streaming` kinds ignore the option. -/
def H2Connection.openStream (conn : H2Connection) (request : Request)
    (kind : Http.Session.StreamKind) (limit : Nat) (retainBody : Bool := true)
    (coalesceChunkSize : Option Nat := none) :
    LeanIn.Task.Async (Except Error H2Handle) :=
  openRequest conn request kind limit retainBody coalesceChunkSize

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

/-- The outcome of one `nextEvent` step: an event (or `none` after normal end), a sticky
response-body refusal, or a typed stream failure. Internal to the client implementation. -/
inductive H2EventOutcome where
  | event? (event? : Option Http.Session.StreamEvent)
  | refusal (refusal : Http.Session.StreamRefusal)
  | failure (error : Error)

private inductive NextPoll where
  | immediate (outcome : H2EventOutcome)
  | event (event : Http.Session.StreamEvent) (ack : Option (UInt32 × Nat))
  | crossing (refusal : Http.Session.StreamRefusal) (waiters : Array (Latch Unit))
  | wait (latch : Latch Unit)

private inductive AwaitPoll where
  | outcome (result : H2StreamResult)
  | consumed (ack : Option (UInt32 × Nat))
  | crossing (refusal : Http.Session.StreamRefusal) (waiters : Array (Latch Unit))
  | wait (latch : Latch Unit)

/-- Enqueue one non-blocking acknowledgement for consumed response DATA on the connection lane.
The lane applies `Event.ackResponseData`, which returns the withheld stream receive credit with
one stream `WINDOW_UPDATE`; the caller never blocks on the acknowledgement. -/
private def sendAckData (shared : H2Shared) (streamId : UInt32) (octets : Nat) : IO Unit := do
  if octets == 0 then
    pure ()
  else
    let wake? ← shared.state.atomically do
      let st ← get
      if st.closed then
        pure (none : Option WakeActions)
      else
        let (st', wake) := notifyWorkState
          { st with commands := st.commands.push (.ackData streamId octets) }
        set st'
        pure (some wake)
    match wake? with
    | some wake => fireWake shared wake
    | none => pure ()

private def sendAck? (shared : H2Shared) (ack : Option (UInt32 × Nat)) : IO Unit := do
  match ack with
  | some (streamId, octets) => sendAckData shared streamId octets
  | none => pure ()

/-- Send one stream cancel to the connection lane for an active handle; a retired handle or
closed connection needs no wire reset. -/
private def cancelActiveStream (shared : H2Shared) (handle : H2Handle) :
    LeanIn.Task.Async (Except Error Unit) := do
  let setup : Except Error (Option (Latch Unit × WakeActions)) ←
    LeanIn.Task.Async.ofIO do
      shared.state.atomically do
        let st ← get
        if st.closed then
          pure (Except.ok none)
        else
          match validEntry? st (handleToken handle) with
          | some entry =>
              if entry.result?.isSome then
                pure (Except.ok none)
              else
                let latch ← Latch.new (α := Unit)
                let (st', wake) := notifyWorkState
                  { st with
                      commands := st.commands.push (.cancel (handleToken handle) latch) }
                set st'
                pure (Except.ok (some (latch, wake)))
          | none => pure (Except.ok none)
  match setup with
  | .error error => pure (.error error)
  | .ok none => pure (.ok ())
  | .ok (some (latch, wake)) => do
      let _ ← LeanIn.Task.Async.ofIO (fireWake shared wake)
      latch.await

/-- Record the crossing of a non-retaining stream's body bound: wake any pending handle waiters
and reset only that stream with `RST_STREAM` CANCEL through the pure core's cancel event. The
connection failure of a racing teardown is already recorded on the handle/connection, while the
refusal itself stays the sticky outcome. -/
private def crossBodyBound (shared : H2Shared) (handle : H2Handle)
    (waiters : Array (Latch Unit)) : LeanIn.Task.Async Unit := do
  for waiter in waiters do
    let _ ← LeanIn.Task.Async.ofIO (Latch.resolve waiter shared.push (.ok ()))
    pure ()
  match ← cancelActiveStream shared handle with
  | .error _ => pure ()
  | .ok () => pure ()

/-- One wait/pop iteration over a `.streaming` handle's event queue. Retaining streams pop each
queued event unchanged; their body bound is enforced incrementally as DATA arrives, and a sticky
refusal precedes queued events. Non-retaining streams count DATA payload octets cumulatively
against the handle's body limit, send one acknowledgement for each delivered piece, and record a
sticky body-bound refusal whose crossing resets the stream instead of delivering the piece. -/
private partial def nextEventLoop (shared : H2Shared) (handle : H2Handle) :
    LeanIn.Task.Async H2EventOutcome := do
  let cell := handleStateCell handle
  let poll : NextPoll ← LeanIn.Task.Async.ofIO do
    cell.atomically do
      let hs ← get
      match hs.refusal? with
      | some refusal => pure (.immediate (.refusal refusal))
      | none =>
          match popCoalescedData? hs with
          | some (queued, popped) =>
              match queued.event with
              | .data bytes =>
                  if hs.retainBody then
                    set popped
                    pure (.event queued.event none)
                  else
                    let total := hs.deliveredBytes + bytes.size
                    if total > hs.limit then
                      let refusal := Http.Session.StreamRefusal.bodyTooLarge hs.limit
                      let waiters := hs.eventWaiters
                      set { hs with refusal? := some refusal, events := #[], eventsOffset := 0,
                                     eventWaiters := #[] }
                      pure (.crossing refusal waiters)
                    else
                      set { popped with deliveredBytes := total }
                      let ack :=
                        match popped.streamId? with
                        | some streamId => some (streamId, queued.credit)
                        | none => none
                      pure (.event queued.event ack)
              | _ =>
                  set popped
                  pure (.event queued.event none)
          | none =>
              match hs.result? with
              | some (.response _) => pure (.immediate (.event? none))
              | some .cancelled =>
                  pure (.immediate (.failure (.transport (.protocolFailed .cancelled))))
              | some .deadline =>
                  pure (.immediate (.failure (.transport (.protocolFailed .deadlineExpired))))
              | some (.failure error) => pure (.immediate (.failure error))
              | some (.refused refusal) => pure (.immediate (.refusal refusal))
              | none =>
                  let latch ← Latch.new (α := Unit)
                  set { hs with eventWaiters := hs.eventWaiters.push latch }
                  pure (.wait latch)
  match poll with
  | .immediate outcome => pure outcome
  | .event event ack => do
      let _ ← LeanIn.Task.Async.ofIO (sendAck? shared ack)
      pure (.event? (some event))
  | .crossing refusal waiters => do
      let _ ← crossBodyBound shared handle waiters
      pure (.refusal refusal)
  | .wait latch =>
      match ← latch.await with
      | .ok () => nextEventLoop shared handle
      | .error error => pure (.failure error)

/-- Pull the next incremental event of a `.streaming` stream: the final response head before any
DATA, each non-empty DATA payload in wire order, an optional non-empty trailers event, then one
`.end` on normal completion, and `none` after that. On a typed failure, cancellation, deadline,
reset, GOAWAY or close no synthetic `.end` or trailers is emitted; once queued events are drained
the lane's terminal failure is reported through `Error` (cancellation and deadline carry the
adapter's `protocolFailed .cancelled` / `.deadlineExpired` values), and every later call returns
that same terminal failure. A non-retaining stream additionally acknowledges each consumed DATA
piece, counts its application payload octets cumulatively against the handle's body limit, and
reports a sticky `.refusal` when that bound is crossed. The owner-visible state cell carries the
queue and waiters, so the handle table's bounded slot array and generation tokens are untouched. -/
def H2Connection.nextEvent (conn : H2Connection) (handle : H2Handle) :
    LeanIn.Task.Async H2EventOutcome := do
  nextEventLoop (H2Connection.shared conn) handle

/-- Drain unread non-retaining streaming events without retaining their bytes: acknowledge each
data piece, count payload octets against the handle's limit, wait for the terminal outcome while
continuing to drain, and return the cached response with metadata, trailers and an empty body.
A body-bound crossing records a sticky refusal and resets only that stream. -/
private partial def awaitNonRetainingLoop (shared : H2Shared) (handle : H2Handle) :
    LeanIn.Task.Async (Except Error H2StreamResult) := do
  let cell := handleStateCell handle
  let poll : AwaitPoll ← LeanIn.Task.Async.ofIO do
    cell.atomically do
      let hs ← get
      match hs.refusal? with
      | some refusal => pure (.outcome (.refused refusal))
      | none =>
          let terminal : Option H2StreamResult :=
            match hs.result? with
            | some (.response _) => none
            | other => other
          match terminal with
          | some result => pure (.outcome result)
          | none =>
              match popCoalescedData? hs with
              | some (queued, popped) =>
                  match queued.event with
                  | .data bytes =>
                      let total := hs.deliveredBytes + bytes.size
                      if total > hs.limit then
                        let refusal := Http.Session.StreamRefusal.bodyTooLarge hs.limit
                        let waiters := hs.eventWaiters
                        set { hs with refusal? := some refusal, events := #[], eventsOffset := 0,
                                       eventWaiters := #[] }
                        pure (.crossing refusal waiters)
                      else
                        set { popped with deliveredBytes := total }
                        let ack :=
                          match popped.streamId? with
                          | some streamId => some (streamId, queued.credit)
                          | none => none
                        pure (.consumed ack)
                  | _ =>
                      set popped
                      pure (.consumed none)
              | none =>
                  match hs.result? with
                  | some (.response response) =>
                      pure (.outcome (.response { response with body := ByteArray.empty }))
                  | _ =>
                      let latch ← Latch.new (α := Unit)
                      set { hs with eventWaiters := hs.eventWaiters.push latch }
                      pure (.wait latch)
  match poll with
  | .outcome result => pure (.ok result)
  | .consumed ack => do
      let _ ← LeanIn.Task.Async.ofIO (sendAck? shared ack)
      awaitNonRetainingLoop shared handle
  | .crossing refusal waiters => do
      let _ ← crossBodyBound shared handle waiters
      pure (.ok (.refused refusal))
  | .wait latch =>
      match ← latch.await with
      | .ok () => awaitNonRetainingLoop shared handle
      | .error error => pure (.error error)

private inductive AwaitWait where
  | resolved (result : H2StreamResult)
  | stale
  | waiting (latch : Latch H2StreamResult)

/-- Wait for the stream's terminal response. For await-only streams this starts consuming;
for duplex and subscription streams it drains remaining buffered response data and then waits.
For a retaining `.streaming` stream the terminal response carries the assembled body and
trailers, or the sticky body-bound refusal when the bound was crossed on arrival. For a
non-retaining `.streaming` stream any unread events are drained without
retention, data pieces are acknowledged and counted against the handle's body limit, and the
cached response carries metadata and trailers with an empty body; a repeated `await` returns
that same response, and a body-bound crossing returns the sticky refusal after resetting only
this stream. -/
def H2Connection.awaitResponse (conn : H2Connection) (handle : H2Handle) :
    LeanIn.Task.Async (Except Error H2StreamResult) := do
  let shared := H2Connection.shared conn
  let hs ← LeanIn.Task.Async.ofIO do
    (handleStateCell handle).atomically do pure (← get)
  if !hs.retainBody then
    awaitNonRetainingLoop shared handle
  else
    match hs.refusal? with
    | some refusal => pure (.ok (.refused refusal))
    | none =>
        match hs.result? with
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
                      (handleStateCell handle).atomically do
                        let hs ← get
                        pure (hs.refusal?, hs.result?)
                    match now with
                    | (some refusal, _) => pure (.ok (.refused refusal))
                    | (none, some result) => pure (.ok result)
                    | (none, none) => pure (.ok (.failure .closed))

/-- Cumulative response DATA application payload octets delivered by `next?` or drained by
`await` for a non-retaining handle; zero for a retaining handle. Read-only observation. -/
def H2Connection.deliveredResponseBytes (conn : H2Connection) (handle : H2Handle) :
    IO Nat := do
  let _ := conn
  (handleStateCell handle).atomically do pure (← get).deliveredBytes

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
  | .refused refusal =>
      match refusal with
      | .bodyTooLarge limit =>
          .error (.transport (.protocolFailed (.wire (.bodyTooLarge limit))))
      | _ => .error (.connectionLost "the HTTP/2 stream was refused")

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
                allocateHandle st none .awaitOnly limit true #[latch]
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
      let result ←
        match closedWith? with
        | some error? =>
            match error? with
            | some error => pure (.error error)
            | none => pure (.ok none)
        | none =>
            match latch? with
            | some latch => latch.await
            | none => pure (.ok none)
      -- Close and free an unconsumed first-episode seed when no stream ever adopted it.
      let seed? ← LeanIn.Task.Async.ofIO do
        shared.state.atomically do
          let st ← get
          match st.seed with
          | some seed =>
              set { st with seed := none }
              pure (some seed)
          | none => pure none
      match seed? with
      | none => pure result
      | some seed =>
          let closeOutcome ← LeanIn.Net.Tcp.PinnedClient.close seed.client
          LeanIn.Task.Async.ofIO (Tls.Session.free seed.session)
          match closeOutcome with
          | .ok () => pure result
          | .error error =>
              match result with
              | .error err => pure (.error err)
              | .ok _ =>
                  pure (.error (.connectionLost
                    s!"closing the unconsumed HTTP/2 seed failed: {netErrorText error}"))

end TransportLeanin.Client.Internal

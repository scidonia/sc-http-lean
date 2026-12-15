/-
  The outbound HTTP/2 dispatcher over one long-lived pinned connection.

  This module adds a client-side dispatcher beside the owner-lane routes in
  `TransportLeanin.H2.Carrier` and `TransportLeanin.H2.Pool`. One pinned connection is opened
  with `LeanIn.Runtime.connectPinned`; the connect is issued on the carrier loop the caller owns
  from `LeanIn.Runtime.withCarrierLoop`, on the lane that drives that loop, as `connectPinned`
  requires. The connection's body is the session's lifetime loop: it performs the h2c
  prior-knowledge handshake, sends and receives HTTP/2 frames through the pure `Http.H2` core, and
  returns only when the session is closed or the connection is lost, closing the connection when
  it returns.

  ## Dispatcher lane, wake path and loop

  The lane loop runs inside `connectPinned`'s body, on the verified owner lane of the caller's
  executor worker 0. When it has no buffered complete frame and no queued command it parks on
  `LeanIn.Runtime.Pinned.race2` racing the connection read arm against a wake arm:

  * the read arm admits at most one `PinnedConn.recv` at a time. Its outcome is stashed in a
    `Join` cell before the arm returns (`race2ReadArm`), so a wake-win never discards a completed
    read's bytes. Across iterations the lane retains the outstanding read's cell and races an
    await of that same cell until the read resolves; no second read is admitted while one is
    outstanding, so a parked losing read is never reticketed and no bytes are dropped;
  * the wake arm awaits the mailbox's current wake cell, which a cross-thread `openStream`
    resolves after enqueuing its command. A wake cell is replaced only after the lane drains the
    commands it signals, so a parked wake arm cannot consume a command meant for the lane.

  `Session.openStream` is callable from any thread. It validates and HPACK-encodes the request
  (`withoutIndexing`, so no connection-wide dynamic-table state is touched before the lane), adds
  the stream's completion latch to the session's live set, and offers the command to the bounded
  mailbox without blocking: a full or closed mailbox returns a typed refusal. It returns a
  per-stream `StreamHandle`; `StreamHandle.await` yields the stream's own typed outcome.

  ## Driver discipline

  The lane is a task on the caller's executor worker 0, progressed whenever the owning thread
  drives the carrier loop through `LeanIn.Runtime.runOn`. `Outbound.connect`, `StreamHandle.await`
  and `Session.close` drive the loop themselves when called from the loop's owning thread (the
  thread inside `Runtime.withCarrierLoop`). On any other thread `StreamHandle.await` waits on the
  handle's completion and `Session.close` waits on the session's exit; the owning thread must be
  driving the loop concurrently (for example by awaiting another handle or closing the session),
  and `Session.openStream` only enqueues and never needs the lane to be running.

  ## Credit bounds and stream outcomes

  Request DATA is framed and debited by the pure `Http.H2.Multiplexer` core: buffered body bytes
  beyond the peer's granted connection and stream send credit stay in the core and are framed only
  when `WINDOW_UPDATE` or a SETTINGS change grants credit, so the dispatcher never writes DATA
  beyond granted credit. Response DATA is accumulated by the core and its receive credit returned
  as the core consumes it.

  This route's public surface is one request to one response per stream: a request carries buffered
  body bytes only, and the handle's `await` returns the assembled `Http.Response` (version major 2,
  trailers not represented) or a typed `StreamFailure`. A connection loss fails every live stream
  with `StreamFailure.connectionLost` and ends the connection through the `connectPinned` `.lost`
  arm. The per-stream request/body plumbing stays package-internal so a later full-duplex surface
  can extend this module without changing these public types.

  This module is imported directly (`import TransportLeanin.H2.Outbound`); the package facade does
  not re-export it.
-/
import Http.H2
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error

namespace TransportLeanin.H2.Outbound

open Http

/-! ## Failure vocabulary -/

/-- Why a dispatcher stream produced no response. -/
inductive StreamFailure where
  /-- A carrier or HTTP/2 failure for this stream, carried on the adapter's error channel. -/
  | transport (error : Error)
  /-- The dispatcher's connection ended before this stream produced a response. -/
  | connectionLost (detail : String)
  /-- The stream was cancelled by its handle. -/
  | cancelled
  /-- The stream reached its deadline. -/
  | deadline
  /-- The stream was refused locally before it was submitted. -/
  | refused (detail : String)
  deriving Repr, BEq

/-- The text of a thrown `IO.Error`. -/
private def causeText : IO.Error → String
  | .userError message => message
  | other => toString other

/-- Map one connect refusal onto the adapter's error channel. -/
private def connectFailureError : LeanIn.Runtime.Io.ConnectFailure → Error
  | .timedOut => .connectFailed "connect: the deadline expired"
  | .failed message => .connectFailed message
  | .local message => .connectFailed s!"connect: {message}"

/-- The adapter class for one HTTP/2 carrier failure. -/
private def transportErrorToError : Http.H2.TransportError → Error
  | .writeFailed detail => .sendFailed detail
  | .readFailed detail => .receiveFailed detail
  | .closed => .receiveFailed "the HTTP/2 connection closed"

/-- Map one HTTP/2 exchange refusal onto the stream-failure vocabulary. -/
private def streamFailureOfExchangeError : Http.H2.ExchangeError → StreamFailure
  | .transport error =>
      match error with
      | .closed => .connectionLost "the HTTP/2 connection closed"
      | other => .transport (transportErrorToError other)
  | .protocol error => .transport (.receiveFailed s!"HTTP/2 protocol refusal: {reprStr error}")
  | .hpack error => .transport (.receiveFailed s!"HTTP/2 header-compression refusal: {reprStr error}")
  | .unsupportedRequest detail => .refused detail

/-- Map one terminal HTTP/2 stream failure onto the stream-failure vocabulary. -/
private def streamFailureOfStreamError : Http.H2.StreamError → StreamFailure
  | .transport error =>
      match error with
      | .closed => .connectionLost "the HTTP/2 connection closed"
      | .readFailed detail => .connectionLost detail
      | other => .transport (transportErrorToError other)
  | .protocol error => .transport (.receiveFailed s!"HTTP/2 protocol refusal: {reprStr error}")
  | .hpack error => .transport (.receiveFailed s!"HTTP/2 header-compression refusal: {reprStr error}")
  | .unsupportedRequest detail => .refused detail
  | .cancelled => .cancelled
  | .deadline => .deadline

/-- The one-line detail a connection-ending stream error carries. -/
private def streamErrorText : Http.H2.StreamError → String
  | .transport error =>
      match error with
      | .writeFailed detail => s!"writing to the HTTP/2 connection failed: {detail}"
      | .readFailed detail => detail
      | .closed => "the HTTP/2 connection closed"
  | .protocol error => s!"HTTP/2 protocol refusal: {reprStr error}"
  | .hpack error => s!"HTTP/2 header-compression refusal: {reprStr error}"
  | .unsupportedRequest detail => detail
  | .cancelled => "the stream was cancelled"
  | .deadline => "the stream reached its deadline"

/-- Assemble the whole response a handle reports from a completed HTTP/2 result.
`Http.Response` has no trailer field, so `result.trailers` are not represented. -/
private def resultToResponse (result : Http.H2.Result) : Response :=
  { version := { major := 2, minor := none }
    status := result.status
    headers := result.headers
    body := result.body }

/-! ## Completion latch -/

/-- One one-shot outcome cell with both a `Join` for the lane driver and a condvar for a waiting
non-owner thread. -/
private structure Latch (α : Type) where
  state : Std.Mutex (Option α)
  ready : Std.Condvar
  cell : LeanIn.Task.Join α
  token : LeanIn.Task.Cancel
  push : LeanIn.Task.Item → BaseIO Unit

namespace Latch

private def new {α : Type} (push : LeanIn.Task.Item → BaseIO Unit) : IO (Latch α) := do
  pure { state := ← Std.Mutex.new (none : Option α)
         ready := ← Std.Condvar.new
         cell := ← LeanIn.Task.Join.new
         token := ← LeanIn.Task.Cancel.new
         push }

/-- Publish the first outcome; a later publication is ignored. -/
private def publish {α : Type} (latch : Latch α) (value : α) : IO Unit := do
  let first ← latch.state.atomically do
    match ← get with
    | some _ => pure false
    | none =>
        set (some value)
        pure true
  if first then
    let _ ← LeanIn.Task.Join.resolveFirst? latch.cell latch.push value
    latch.ready.notifyAll

private def peek {α : Type} (latch : Latch α) : IO (Option α) :=
  latch.state.atomically do pure (← get)

private def awaitBlocking {α : Type} (latch : Latch α) : IO α :=
  latch.state.atomicallyOnce latch.ready
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some value => pure value
      | none => throw (IO.userError
          "TransportLeanin.H2.Outbound: a completion latch woke with no outcome published"))

private def awaitAsync {α : Type} (latch : Latch α) : LeanIn.Task.Async α :=
  LeanIn.Task.Async.await (⟨latch.cell, latch.token⟩ : LeanIn.Task.Task α)

end Latch

/-! ## Pinned helpers -/

/-- A `partial` definition needs an inhabitant for its nonterminating fallback; a failed pinned
computation inhabits every pinned type. -/
private instance : Inhabited (LeanIn.Runtime.Pinned α) :=
  ⟨LeanIn.Runtime.Pinned.fail default⟩

/-- Run one `IO` action on the connection's owner lane and resume the pinned step there. -/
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

/-- Send bytes on the pinned connection and keep a failure as a value. -/
private def pinnedSend (pc : LeanIn.Runtime.PinnedConn) (bytes : ByteArray) :
    LeanIn.Runtime.Pinned (Except IO.Error Unit) :=
  LeanIn.Runtime.Pinned.handle
    (show LeanIn.Runtime.Pinned (Except IO.Error Unit) from do
      LeanIn.Runtime.PinnedConn.send pc bytes
      pure (.ok ()))
    (fun error => pure (.error error))

/-- Receive up to `size` bytes on the pinned connection and keep a failure as a value. -/
private def pinnedRecv (pc : LeanIn.Runtime.PinnedConn) (size : UInt64 := 65536) :
    LeanIn.Runtime.Pinned (Except IO.Error (Option ByteArray)) :=
  LeanIn.Runtime.Pinned.handle
    (show LeanIn.Runtime.Pinned (Except IO.Error (Option ByteArray)) from do
      let bytes ← LeanIn.Runtime.PinnedConn.recv pc size
      pure (.ok bytes))
    (fun error => pure (.error error))

/-- Await a `Join` cell from inside a pinned computation. The task token is not consulted by
`Task.Async.await`; one token per session is reused for this read-only wait handle. -/
private def awaitJoinPinned {α : Type} (token : LeanIn.Task.Cancel)
    (cell : LeanIn.Task.Join α) : LeanIn.Runtime.Pinned α := do
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync
        (LeanIn.Task.Async.await (⟨cell, token⟩ : LeanIn.Task.Task α))))

/-! ## Command mailbox -/

/-- One command a cross-thread `openStream` hands to the lane. The request header block is already
HPACK-encoded and the handle's completion is registered in the session's live set by its id. -/
private inductive Command where
  | open (handleId : Nat) (block : ByteArray) (endStream : Bool) (body : ByteArray)

private inductive OfferResult where
  | sent
  | full
  | closed

private structure MailboxState where
  front : List Command := []
  back : List Command := []
  count : Nat := 0
  closed : Bool := false
  wake : LeanIn.Task.Join Unit

private structure CommandMailbox where
  state : Std.Mutex MailboxState

private def commandMailboxCapacity : Nat := 64

namespace CommandMailbox

private def new : IO CommandMailbox := do
  let wake ← LeanIn.Task.Join.new
  let state ← Std.Mutex.new ({ wake := wake } : MailboxState)
  pure { state }

/-- Offer one command without blocking. A full or closed mailbox refuses the command. -/
private def offer (mailbox : CommandMailbox) (command : Command)
    (push : LeanIn.Task.Item → BaseIO Unit) : IO OfferResult := do
  let result : Except OfferResult (LeanIn.Task.Join Unit) ←
    mailbox.state.atomically do
      let st ← get
      if st.closed then
        pure (.error .closed)
      else if st.count >= commandMailboxCapacity then
        pure (.error .full)
      else
        set { st with back := command :: st.back, count := st.count + 1 }
        pure (.ok st.wake)
  match result with
  | .error outcome => pure outcome
  | .ok wake =>
      let _ ← LeanIn.Task.Join.resolveFirst? wake push ()
      pure .sent

/-- Take every queued command in FIFO order and report whether the mailbox is closed. The wake
cell is replaced only when commands were taken, so a parked wake arm stays on the cell a later
offer resolves. -/
private def drain (mailbox : CommandMailbox) : IO (List Command × Bool) :=
  mailbox.state.atomically do
    let st ← get
    if st.count == 0 then
      pure ([], st.closed)
    else
      let commands := st.front ++ st.back.reverse
      let fresh ← LeanIn.Task.Join.new
      set ({ front := [], back := [], count := 0, closed := st.closed, wake := fresh } :
        MailboxState)
      pure (commands, st.closed)

/-- The wake cell the lane's wake arm awaits. -/
private def currentWake (mailbox : CommandMailbox) : IO (LeanIn.Task.Join Unit) :=
  mailbox.state.atomically do pure (← get).wake

/-- Close the mailbox and wake the parked wake arm. Idempotent. -/
private def close (mailbox : CommandMailbox)
    (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  let wake? ← mailbox.state.atomically do
    let st ← get
    if st.closed then
      pure none
    else
      set { st with closed := true }
      pure (some st.wake)
  match wake? with
  | none => pure ()
  | some wake =>
      let _ ← LeanIn.Task.Join.resolveFirst? wake push ()
      pure ()

end CommandMailbox

/-! ## Session core state -/

/-- The shared session resources: the bounded command mailbox, the live stream latches keyed by
handle id, and the owner-lane push and await token. -/
private structure Core where
  mailbox : CommandMailbox
  live : Std.Mutex (List (Nat × Latch (Except StreamFailure Response)))
  nextId : IO.Ref Nat
  push : LeanIn.Task.Item → BaseIO Unit
  cancelToken : LeanIn.Task.Cancel

private def removeLiveEntry
    (live : Std.Mutex (List (Nat × Latch (Except StreamFailure Response))))
    (handleId : Nat) : IO Unit :=
  live.atomically do
    modify fun entries => entries.filter fun entry => entry.1 != handleId

namespace Core

private def takeLive (core : Core) (handleId : Nat) :
    IO (Option (Latch (Except StreamFailure Response))) :=
  core.live.atomically do
    let entries ← get
    match entries.findSome? (fun entry => if entry.1 == handleId then some entry.2 else none) with
    | none => pure none
    | some latch =>
        set (entries.filter fun entry => entry.1 != handleId)
        pure (some latch)

/-- Fail every live stream not already retired by a per-stream outcome. -/
private def failLive (core : Core) (failure : StreamFailure) : IO Unit := do
  let entries ← core.live.atomically do
    let entries ← get
    set ([] : List (Nat × Latch (Except StreamFailure Response)))
    pure entries
  for entry in entries do
    entry.2.publish (.error failure)

end Core

/-! ## Frame scanning and the pure-core driver helpers -/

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

/-- Publish one core stream outcome to the latch registered for `streamId`, removing the stream
from the active map and the session's live set. -/
private def publishToken (core : Core) (activeRef : IO.Ref (List (UInt32 × Nat)))
    (streamId : UInt32) (outcome : Except Http.H2.StreamError Http.H2.Result) : IO Unit := do
  let active ← activeRef.get
  match active.findSome? (fun entry => if entry.1 == streamId then some entry.2 else none) with
  | none => pure ()
  | some handleId =>
      activeRef.set (active.filter fun entry => entry.1 != streamId)
      match ← core.takeLive handleId with
      | some latch =>
          latch.publish
            (match outcome with
             | .ok result => .ok (resultToResponse result)
             | .error error => .error (streamFailureOfStreamError error))
      | none => pure ()

/-- Apply the pure core's `failAll` to a connection-level failure, publish every retired token's
outcome and fail any remaining stream latches. -/
private def failConnectionState (core : Core) (activeRef : IO.Ref (List (UInt32 × Nat)))
    (state : Http.H2.Multiplexer.State) (error : Http.H2.StreamError) : IO Unit := do
  let (_, tokens) := Http.H2.Multiplexer.failAll state error
  for entry in tokens do
    publishToken core activeRef entry.1 entry.2
  core.failLive (.connectionLost (streamErrorText error))

/-! ## Handshake and lane loop -/

/-- Send the client connection preface and initial SETTINGS. -/
private def sendPreface (pc : LeanIn.Runtime.PinnedConn) :
    LeanIn.Runtime.Pinned (Except Error Unit) := do
  match Http.H2.Codec.Settings.frame Http.H2.clientSettings with
  | .error error =>
      pure (.error (.receiveFailed s!"the client SETTINGS are malformed: {reprStr error}"))
  | .ok settingsFrame =>
      match Http.H2.Codec.encode settingsFrame Http.H2.Codec.defaultMaxFrameSize with
      | .error error =>
          pure (.error (.receiveFailed s!"the client SETTINGS could not be encoded: {reprStr error}"))
      | .ok settingsBytes =>
          match ← pinnedSend pc (Http.H2.connectionPreface ++ settingsBytes) with
          | .error ioError => pure (.error (.sendFailed (causeText ioError)))
          | .ok () => pure (.ok ())

/-- Read the server's initial SETTINGS, validate and acknowledge it, and return the derived
settings beside any octets already read past it. -/
private partial def readServerSettings (pc : LeanIn.Runtime.PinnedConn) (buffer : ByteArray) :
    LeanIn.Runtime.Pinned (Except Error (Http.H2.ServerSettings × ByteArray)) := do
  match scanFrame buffer with
  | .needMore =>
      match ← pinnedRecv pc 65536 with
      | .error ioError =>
          pure (.error (.receiveFailed
            s!"reading the HTTP/2 server SETTINGS failed: {causeText ioError}"))
      | .ok none =>
          pure (.error (.receiveFailed
            "the HTTP/2 connection closed before the server's initial SETTINGS"))
      | .ok (some bytes) => readServerSettings pc (buffer ++ bytes)
  | .malformed error =>
      pure (.error (.receiveFailed
        s!"the HTTP/2 server frame could not be decoded: {reprStr error}"))
  | .frame frame rest =>
      if frame.frameType == .goAway then
        pure (.error (.receiveFailed
          s!"the HTTP/2 server sent GOAWAY during the handshake: {reprStr (Http.H2.goAwayRefusal frame)}"))
      else if frame.frameType != .settings then
        pure (.error (.receiveFailed
          s!"the HTTP/2 server's first frame was {reprStr frame.frameType}, not SETTINGS"))
      else if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        pure (.error (.receiveFailed
          "the HTTP/2 server's first SETTINGS frame was an acknowledgement"))
      else
        match Http.H2.Codec.Settings.decode frame with
        | .error error =>
            pure (.error (.receiveFailed
              s!"the HTTP/2 server SETTINGS were malformed: {reprStr error}"))
        | .ok settings =>
            match Http.H2.forbiddenSetting? settings with
            | some error =>
                pure (.error (.receiveFailed
                  s!"the HTTP/2 server SETTINGS carried a forbidden setting: {reprStr error}"))
            | none =>
                match Http.H2.Codec.encode Http.H2.Codec.Settings.ackFrame
                    Http.H2.Codec.defaultMaxFrameSize with
                | .error error =>
                    pure (.error (.receiveFailed
                      s!"the SETTINGS acknowledgement could not be encoded: {reprStr error}"))
                | .ok ackBytes =>
                    match ← pinnedSend pc ackBytes with
                    | .error ioError => pure (.error (.sendFailed (causeText ioError)))
                    | .ok () =>
                        pure (.ok
                          ({ maxFrameSize := Http.H2.maxFrameSizeOf settings
                             initialWindowSize := Http.H2.initialWindowSizeOf settings
                             maxConcurrentStreams := Http.H2.maxConcurrentStreamsOf settings },
                           rest))

/-- Perform the h2c prior-knowledge handshake: write the preface and client SETTINGS, read and
acknowledge the server SETTINGS, and return the server's settings with the leftover bytes. -/
private def handshake (pc : LeanIn.Runtime.PinnedConn) :
    LeanIn.Runtime.Pinned (Except Error (Http.H2.ServerSettings × ByteArray)) := do
  match ← sendPreface pc with
  | .error error => pure (.error error)
  | .ok () => readServerSettings pc ByteArray.empty

/-- Read one chunk as the read arm's outcome, recording the outcome in the read cell before the
arm returns so a wake-win cannot drop bytes that arrived with the race's completion. -/
private def race2ReadArm (pc : LeanIn.Runtime.PinnedConn)
    (resolve : Except IO.Error (Option ByteArray) → LeanIn.Runtime.Pinned Unit) :
    LeanIn.Runtime.Pinned (Except IO.Error (Option ByteArray)) := do
  let readOutcome : LeanIn.Runtime.Pinned (Except IO.Error (Option ByteArray)) := do
    let bytes ← LeanIn.Runtime.PinnedConn.recv pc (65536 : UInt64)
    pure (.ok bytes)
  let outcome ← LeanIn.Runtime.Pinned.handle readOutcome
    (fun error => pure (.error error))
  resolve outcome
  pure outcome

/-- Encode and send one core frame action. -/
private def writeFrame (pc : LeanIn.Runtime.PinnedConn)
    (state : Http.H2.Multiplexer.State) (frame : Http.H2.Codec.Frame) :
    LeanIn.Runtime.Pinned (Except Http.H2.StreamError Unit) := do
  match Http.H2.Codec.encode frame (Http.H2.Multiplexer.State.maxFrameSize state) with
  | .error error => pure (.error (.protocol (.malformedFrame error)))
  | .ok bytes =>
      match ← pinnedSend pc bytes with
      | .error ioError => pure (.error (.transport (.writeFailed (causeText ioError))))
      | .ok () => pure (.ok ())

/-- Perform the core's actions in order: publish stream outcomes and write frames. -/
private partial def performActionsList (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (activeRef : IO.Ref (List (UInt32 × Nat)))
    (state : Http.H2.Multiplexer.State) (actions : List Http.H2.Multiplexer.Action) :
    LeanIn.Runtime.Pinned (Except Http.H2.StreamError Unit) := do
  match actions with
  | [] => pure (.ok ())
  | action :: rest =>
      match action with
      | .publish streamId outcome =>
          let _ ← ownerIO pc (publishToken core activeRef streamId outcome)
          performActionsList pc core activeRef state rest
      | .writeFrame frame =>
          match ← writeFrame pc state frame with
          | .error error => pure (.error error)
          | .ok () => performActionsList pc core activeRef state rest

private def performActions (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (activeRef : IO.Ref (List (UInt32 × Nat)))
    (state : Http.H2.Multiplexer.State) (actions : Array Http.H2.Multiplexer.Action) :
    LeanIn.Runtime.Pinned (Except Http.H2.StreamError Unit) :=
  performActionsList pc core activeRef state actions.toList

/-- Process every complete frame in `buffer` in wire order through the pure core. -/
private partial def processFrames (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (activeRef : IO.Ref (List (UInt32 × Nat))) (state : Http.H2.Multiplexer.State)
    (buffer : ByteArray) :
    LeanIn.Runtime.Pinned (Except Http.H2.StreamError (Http.H2.Multiplexer.State × ByteArray)) := do
  match scanFrame buffer with
  | .needMore => pure (.ok (state, buffer))
  | .malformed error =>
      let streamError : Http.H2.StreamError := .protocol (.malformedFrame error)
      let _ ← ownerIO pc (failConnectionState core activeRef state streamError)
      pure (.error streamError)
  | .frame frame rest =>
      match Http.H2.Multiplexer.step state (.frame frame) with
      | .error error =>
          let _ ← ownerIO pc (failConnectionState core activeRef state error)
          pure (.error error)
      | .ok (next, actions) =>
          match ← performActions pc core activeRef next actions with
          | .error error =>
              let _ ← ownerIO pc (failConnectionState core activeRef next error)
              pure (.error error)
          | .ok () => processFrames pc core activeRef next rest

/-- Submit one opened stream into the pure core and write its initial actions. -/
private def processOpen (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (activeRef : IO.Ref (List (UInt32 × Nat))) (state : Http.H2.Multiplexer.State)
    (handleId : Nat) (block : ByteArray) (endStream : Bool) (body : ByteArray) :
    LeanIn.Runtime.Pinned (Except Http.H2.StreamError Http.H2.Multiplexer.State) := do
  match Http.H2.Multiplexer.submitRefusal? state block with
  | some exchangeError =>
      let _ ← ownerIO pc do
        match ← core.takeLive handleId with
        | some latch => latch.publish (.error (streamFailureOfExchangeError exchangeError))
        | none => pure ()
      pure (.ok state)
  | none =>
      let streamId := UInt32.ofNat (Http.H2.Multiplexer.State.nextClientStreamId state)
      match Http.H2.Multiplexer.step state (.submit block endStream body none) with
      | .error error =>
          let _ ← ownerIO pc do
            match ← core.takeLive handleId with
            | some latch => latch.publish (.error (streamFailureOfStreamError error))
            | none => pure ()
          -- A submission refusal is stream-local; the connection state is unchanged.
          pure (.ok state)
      | .ok (next, actions) =>
          let _ ← ownerIO pc
            (activeRef.modify fun entries => entries ++ [(streamId, handleId)])
          match ← performActions pc core activeRef next actions with
          | .ok () => pure (.ok next)
          | .error error =>
              let _ ← ownerIO pc (failConnectionState core activeRef next error)
              pure (.error error)

/-- Process queued open commands in FIFO order. -/
private partial def processCommands (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (activeRef : IO.Ref (List (UInt32 × Nat))) (state : Http.H2.Multiplexer.State)
    (commands : List Command) :
    LeanIn.Runtime.Pinned (Except Http.H2.StreamError Http.H2.Multiplexer.State) := do
  match commands with
  | [] => pure (.ok state)
  | .open handleId block endStream body :: rest =>
      match ← processOpen pc core activeRef state handleId block endStream body with
      | .error error => pure (.error error)
      | .ok next => processCommands pc core activeRef next rest

/-- End the body after a connection loss: close the mailbox so later opens refuse typed, fail
every remaining live stream, and return a body error so `connectPinned` reports `.lost`. -/
private def connectionLostEnd (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (detail : String) : LeanIn.Runtime.Pinned (Except IO.Error Unit) := do
  let _ ← ownerIO pc do
    CommandMailbox.close core.mailbox core.push
    core.failLive (.connectionLost detail)
  pure (.error (.userError detail))

/-- The lane's lifetime loop: drain commands, process complete frames through the pure core, and
otherwise park on `Pinned.race2` racing the single outstanding read against the wake cell. -/
private partial def laneLoop (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (activeRef : IO.Ref (List (UInt32 × Nat))) (state : Http.H2.Multiplexer.State)
    (buffer : ByteArray)
    (outstandingRead? : Option (LeanIn.Task.Join (Except IO.Error (Option ByteArray)))) :
    LeanIn.Runtime.Pinned (Except IO.Error Unit) := do
  let (commands, mailboxClosed) ← ownerIO pc core.mailbox.drain
  if mailboxClosed then
    let _ ← ownerIO pc
      (core.failLive (.connectionLost
        "the outbound HTTP/2 session was closed before the stream completed"))
    pure (.ok ())
  else
    match ← processCommands pc core activeRef state commands with
    | .error error =>
        let detail := streamErrorText error
        let _ ← ownerIO pc do
          CommandMailbox.close core.mailbox core.push
          core.failLive (.connectionLost detail)
        pure (.error (.userError detail))
    | .ok stateAfterCommands =>
        match ← processFrames pc core activeRef stateAfterCommands buffer with
        | .error error =>
            let detail := streamErrorText error
            let _ ← ownerIO pc do
              CommandMailbox.close core.mailbox core.push
              core.failLive (.connectionLost detail)
            pure (.error (.userError detail))
        | .ok (state', buffer') =>
            let wakeCell ← ownerIO pc core.mailbox.currentWake
            match outstandingRead? with
            | some readCell =>
                let readArm : LeanIn.Runtime.Pinned (Except IO.Error (Option ByteArray)) :=
                  awaitJoinPinned core.cancelToken readCell
                let wakeArm : LeanIn.Runtime.Pinned Unit :=
                  awaitJoinPinned core.cancelToken wakeCell
                match ← LeanIn.Runtime.Pinned.race2 readArm wakeArm with
                | .inl readOutcome =>
                    match readOutcome with
                    | .ok (some bytes) =>
                        laneLoop pc core activeRef state' (buffer' ++ bytes) none
                    | .ok none =>
                        connectionLostEnd pc core
                          "the HTTP/2 peer closed the connection"
                    | .error ioError =>
                        connectionLostEnd pc core
                          s!"reading from the HTTP/2 connection failed: {causeText ioError}"
                | .inr () =>
                    laneLoop pc core activeRef state' buffer' (some readCell)
            | none =>
                let readCell ← ownerIO pc
                  (LeanIn.Task.Join.new : IO (LeanIn.Task.Join (Except IO.Error (Option ByteArray))))
                let resolveCell : Except IO.Error (Option ByteArray) → LeanIn.Runtime.Pinned Unit :=
                  fun outcome => ownerIO pc do
                    let _ ← LeanIn.Task.Join.resolveFirst? readCell core.push outcome
                    pure ()
                let readArm : LeanIn.Runtime.Pinned (Except IO.Error (Option ByteArray)) :=
                  race2ReadArm pc resolveCell
                let wakeArm : LeanIn.Runtime.Pinned Unit :=
                  awaitJoinPinned core.cancelToken wakeCell
                match ← LeanIn.Runtime.Pinned.race2 readArm wakeArm with
                | .inl readOutcome =>
                    match readOutcome with
                    | .ok (some bytes) =>
                        laneLoop pc core activeRef state' (buffer' ++ bytes) none
                    | .ok none =>
                        connectionLostEnd pc core
                          "the HTTP/2 peer closed the connection"
                    | .error ioError =>
                        connectionLostEnd pc core
                          s!"reading from the HTTP/2 connection failed: {causeText ioError}"
                | .inr () =>
                    laneLoop pc core activeRef state' buffer' (some readCell)

/-- The connection body: handshake, publish readiness, then run the lane loop for the
connection's lifetime. A connection loss is returned as a body error so `connectPinned` reports
its `.lost` arm; a session close returns normally. -/
private def sessionBody (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (setup : Latch (Except Error Unit)) :
    LeanIn.Runtime.Pinned (Except IO.Error Unit) := do
  match ← handshake pc with
  | .error error =>
      let _ ← ownerIO pc (setup.publish (.error error))
      pure (.error (.userError (Error.toString error)))
  | .ok (server, rest) =>
      let _ ← ownerIO pc (setup.publish (.ok ()))
      let activeRef ← ownerIO pc (IO.mkRef ([] : List (UInt32 × Nat)))
      let initial := Http.H2.Multiplexer.initialState server
      laneLoop pc core activeRef initial rest none

/-! ## Typed public handles -/

private structure StreamHandleImpl where
  completion : Latch (Except StreamFailure Response)
  isOwner : IO Bool
  awaitOnOwner : IO (Except StreamFailure Response)

namespace StreamHandle

/-- The operations behind a stream handle, kept in a private spec so the public type has no public
eliminator. -/
private structure Spec where
  ty : Type
  ofImpl : StreamHandleImpl → ty
  toImpl : ty → StreamHandleImpl

private def specImpl : Spec where
  ty := StreamHandleImpl
  ofImpl := id
  toImpl := id

private opaque spec : Spec := specImpl

end StreamHandle

/-- **One outbound HTTP/2 stream.** A token rather than a record: the completion latch and the
driver closures are the private spec's, so a caller observes the stream through `await` and cannot
reach the latch. `await` reports the stream's own response or its typed failure, and repeated
awaits return the same terminal outcome. -/
def StreamHandle : Type := (StreamHandle.spec).ty

namespace StreamHandle

private def ofImpl (impl : StreamHandleImpl) : StreamHandle := (StreamHandle.spec).ofImpl impl

private def toImpl (handle : StreamHandle) : StreamHandleImpl :=
  (StreamHandle.spec).toImpl handle

/-- Wait for this stream's terminal response or typed failure. Called from the carrier loop's
owning thread, this drives the loop until the outcome is published; called from any other thread,
it waits for the lane while the owning thread keeps the loop driven. -/
def await (handle : StreamHandle) : IO (Except StreamFailure Response) := do
  let impl := toImpl handle
  match ← impl.completion.peek with
  | some outcome => pure outcome
  | none =>
      if ← impl.isOwner then
        impl.awaitOnOwner
      else
        Latch.awaitBlocking impl.completion

end StreamHandle

/-! ## Session -/

private structure CloseState where
  started : Bool := false
  done : Bool := false
  note : Option Error := none

private inductive CloseDecision where
  | owner
  | waiter
  | done (note : Option Error)

private structure SessionImpl where
  mailbox : CommandMailbox
  live : Std.Mutex (List (Nat × Latch (Except StreamFailure Response)))
  nextId : IO.Ref Nat
  push : LeanIn.Task.Item → BaseIO Unit
  isOwner : IO Bool
  awaitOnOwner : Latch (Except StreamFailure Response) → IO (Except StreamFailure Response)
  closeLane : IO (Option Error)

namespace Session

/-- The operations behind a session, kept in a private spec so the public type has no public
eliminator: no `casesOn` can reach the connection lane, the command mailbox or the live set. -/
private structure Spec where
  ty : Type
  ofImpl : SessionImpl → ty
  toImpl : ty → SessionImpl

private def specImpl : Spec where
  ty := SessionImpl
  ofImpl := id
  toImpl := id

private opaque spec : Spec := specImpl

end Session

/-- **One outbound HTTP/2 dispatcher session over a single long-lived pinned connection.** A token
rather than a record: the connection lane, its bounded command mailbox and the live stream set are
the private spec's. Callers open streams from any thread through `Session.openStream`, await each
handle through `StreamHandle.await`, and end the session through `Session.close`. -/
def Session : Type := (Session.spec).ty

namespace Session

private def ofImpl (impl : SessionImpl) : Session := (Session.spec).ofImpl impl

private def toImpl (session : Session) : SessionImpl := (Session.spec).toImpl session

/-- Open one stream from any thread. The request is validated and its header block encoded on the
calling thread, then the command is offered non-blockingly to the lane's bounded mailbox; a full
or closed mailbox returns a typed refusal. The returned handle's `await` yields this stream's own
response or typed failure. A request carrying a `bodySource` is refused: this one-request to
one-response surface carries buffered request bodies only. -/
def openStream (session : Session) (request : Request) :
    IO (Except StreamFailure StreamHandle) := do
  let impl := toImpl session
  match request.bodyConflict? with
  | some detail => pure (.error (.refused detail))
  | none =>
      match Http.H2.validateRequestTarget request with
      | .error error => pure (.error (streamFailureOfExchangeError error))
      | .ok () =>
          match request.bodySource with
          | some _ =>
              pure (.error (.refused
                "the outbound HTTP/2 dispatcher carries a buffered request body only; a bodySource is outside the one-request/one-response surface"))
          | none =>
              let block :=
                (Http.H2.Codec.Hpack.encodeHeaderList (Http.H2.requestFields request)
                  Http.H2.Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
              let endStream := request.body.isEmpty
              let latch ← Latch.new (α := Except StreamFailure Response) impl.push
              let handleId ← impl.nextId.modifyGet fun n => (n, n + 1)
              impl.live.atomically do
                modify fun entries => entries ++ [(handleId, latch)]
              match ← impl.mailbox.offer
                  (.open handleId block endStream request.body) impl.push with
              | .sent =>
                  let handleImpl : StreamHandleImpl :=
                    { completion := latch
                      isOwner := impl.isOwner
                      awaitOnOwner := impl.awaitOnOwner latch }
                  pure (.ok (StreamHandle.ofImpl handleImpl))
              | .full =>
                  removeLiveEntry impl.live handleId
                  pure (.error (.refused
                    "the outbound HTTP/2 dispatcher command mailbox is full"))
              | .closed =>
                  removeLiveEntry impl.live handleId
                  pure (.error (.connectionLost
                    "the outbound HTTP/2 session is closed"))

/-- Close the session. The first caller closes the command mailbox, which wakes the lane, waits
for the connection body to return and the connection to close, and reports `none` for a clean
close or `some error` for the first typed failure observed (a lost connection or teardown
failure). Later callers observe the same result. Called on the loop's owning thread, it drives
the loop while waiting; called from another thread, it waits while the owning thread keeps the
loop driven. -/
def close (session : Session) : IO (Option Error) :=
  (toImpl session).closeLane

end Session

/-! ## Connect -/

/-- Reduce the configured connect timeout to the remaining absolute deadline, refusing before the
connect when the deadline has already passed. -/
private def connectTimeout (config : Config) (controls : Controls) :
    IO (Except Error Std.Time.Millisecond.Offset) := do
  match controls.deadlineAt with
  | none => pure (.ok config.connectTimeout)
  | some instant =>
      let now ← controls.clock.now
      if now >= instant then
        pure (.error (.connectFailed "connect: the deadline expired"))
      else
        let remaining := (instant - now) / 1000000
        if config.connectTimeout.toInt ≤ (remaining : Int) then
          pure (.ok config.connectTimeout)
        else
          pure (.ok (Std.Time.Millisecond.Offset.ofNat remaining))

/-- A millisecond offset as the `connectPinned` budget, clamped at zero and the `UInt32` range. -/
private def timeoutMillis (timeout : Std.Time.Millisecond.Offset) : UInt32 :=
  let requested := timeout.toInt
  if requested <= 0 then 0 else UInt32.ofNat (requested.toNat.min 0xFFFFFFFF)

/-- Connect one outbound HTTP/2 dispatcher session over a single long-lived pinned connection to
`addr` (cleartext h2c prior-knowledge only). The caller must invoke this on the carrier loop's
owning thread inside `LeanIn.Runtime.withCarrierLoop`: `connectPinned` verifies that the connect
step fires on the supplied executor's owner lane and refuses a foreign or cross-executor call.
The connect body runs the handshake and then the dispatcher's lifetime loop on that lane as a
background task; the call returns once the handshake has completed, leaving the connection and
lane alive until `Session.close` or connection loss. -/
def connect {cap : Nat} (config : Config) (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (controls : IO Controls)
    (addr : Std.Net.SocketAddress) : IO (Except Error Session) := do
  if config.clientKind != .pinned then
    return .error (.connectFailed
      "the outbound HTTP/2 dispatcher requires Config.clientKind .pinned")
  let ctrlOutcome : Except IO.Error Controls ←
    try pure (.ok (← controls))
    catch error => pure (.error error)
  match ctrlOutcome with
  | .error error =>
      pure (.error (.connectFailed s!"preparing the outbound HTTP/2 dispatcher controls: {error}"))
  | .ok ctrl => do
      let timeoutOutcome : Except IO.Error (Except Error Std.Time.Millisecond.Offset) ←
        try pure (.ok (← connectTimeout config ctrl))
        catch error => pure (.error error)
      match timeoutOutcome with
      | .error error =>
          pure (.error (.connectFailed s!"reading the connect deadline: {error}"))
      | .ok (.error error) => pure (.error error)
      | .ok (.ok timeout) => do
          let isOwner : IO Bool := do
            let tid := (← IO.getTID).toNat
            match ← lp.ownerTid? with
            | some owner => pure (owner == tid && (← LeanIn.Runtime.Io.ownsCarrierLoop))
            | none => pure false
          if !(← isOwner) then
            return .error (.connectFailed
              "the outbound HTTP/2 dispatcher connect must be issued on the carrier loop's owning thread inside Runtime.withCarrierLoop")
          let mailbox ← CommandMailbox.new
          let live ← Std.Mutex.new ([] : List (Nat × Latch (Except StreamFailure Response)))
          let nextId ← IO.mkRef (0 : Nat)
          let push : LeanIn.Task.Item → BaseIO Unit :=
            fun item => LeanIn.Sched.Executor.pushPinnedRaw executor 0 item
          let cancelToken ← LeanIn.Task.Cancel.new
          let core : Core :=
            { mailbox := mailbox, live := live, nextId := nextId, push := push,
              cancelToken := cancelToken }
          let setup ← Latch.new (α := Except Error Unit) push
          let exit ← Latch.new (α := Except Error Unit) push
          let body : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned (Except IO.Error Unit) :=
            fun pc => sessionBody pc core setup
          let program :
              LeanIn.Task.Async
                (Except LeanIn.Runtime.Io.ConnectFailure (LeanIn.Runtime.PinnedBodyExit Unit)) :=
            LeanIn.Runtime.connectPinned (α := Unit) executor addr (timeoutMillis timeout) body
          let wrapped : LeanIn.Task.Async Unit := ⟨fun k ctx =>
            program.step (fun outcome ctx' => do
              match outcome with
              | .ok (.done ()) =>
                  CommandMailbox.close mailbox push
                  core.failLive (.connectionLost
                    "the outbound HTTP/2 session was closed before the stream completed")
                  exit.publish (.ok ())
              | .ok (.lost cause) =>
                  let detail := causeText cause
                  CommandMailbox.close mailbox push
                  core.failLive (.connectionLost detail)
                  setup.publish (.error (.receiveFailed detail))
                  exit.publish (.error (.receiveFailed detail))
              | .error failure =>
                  let failureError := connectFailureError failure
                  let detail := Error.toString failureError
                  CommandMailbox.close mailbox push
                  core.failLive (.connectionLost detail)
                  setup.publish (.error failureError)
                  exit.publish (.error failureError)
              k () ctx') ctx⟩
          let _ ← LeanIn.Runtime.spawnCallerLane executor wrapped
          let setupOutcome ← LeanIn.Runtime.runOn lp executor (Latch.awaitAsync setup)
          match setupOutcome with
          | .error error =>
              let _ ← LeanIn.Runtime.runOn lp executor (Latch.awaitAsync exit)
              pure (.error error)
          | .ok () =>
              let awaitOnOwnerLatch :
                  Latch (Except StreamFailure Response) → IO (Except StreamFailure Response) :=
                fun latch => LeanIn.Runtime.runOn lp executor (Latch.awaitAsync latch)
              let closeState ← Std.Mutex.new ({} : CloseState)
              let closeReady ← Std.Condvar.new
              let closeLane : IO (Option Error) := do
                let decision ← closeState.atomically do
                  let st ← get
                  if st.done then
                    return CloseDecision.done st.note
                  else if st.started then
                    return CloseDecision.waiter
                  else
                    set { st with started := true }
                    return CloseDecision.owner
                match decision with
                | .done note => pure note
                | .waiter =>
                    closeState.atomicallyOnce closeReady
                      (pred := do return (← get).done)
                      (k := do return (← get).note)
                | .owner =>
                    let note ←
                      try do
                        CommandMailbox.close mailbox push
                        let outcome ←
                          if ← isOwner then
                            LeanIn.Runtime.runOn lp executor (Latch.awaitAsync exit)
                          else
                            Latch.awaitBlocking exit
                        match outcome with
                        | .ok () => pure (none : Option Error)
                        | .error error => pure (some error)
                      catch error =>
                        pure (some (.cleanupFailed
                          s!"closing the outbound HTTP/2 session: {error}"))
                    closeState.atomically do
                      set { (← get) with done := true, note := note }
                    closeReady.notifyAll
                    pure note
              let sessionImpl : SessionImpl :=
                { mailbox := mailbox, live := live, nextId := nextId, push := push,
                  isOwner := isOwner, awaitOnOwner := awaitOnOwnerLatch,
                  closeLane := closeLane }
              pure (.ok (Session.ofImpl sessionImpl))

end TransportLeanin.H2.Outbound

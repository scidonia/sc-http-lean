/-
  The RFC 6455 client over the `transport-std` HTTP carrier.

  This client owns the TCP connection and the shared TLS session through `TransportStd`: it
  resolves and connects, establishes a verified `wss` session when the URL names one, writes the
  upgrade request, validates the `101` response, and takes over the still-open carrier with the
  bytes already read after the head. `ws` maps to the transport's `http` and `wss` to its verified
  `https`; this package opens no socket and drives no TLS session of its own. The carrier is never
  returned to a pool.

  Frames are decoded by `Http.WebSocket.Frame` and the pure message layer is
  `Http.WebSocket.Message`: input accumulation, fragmentation sequencing, the message and fragment
  bounds judged from each frame's header before its payload is decoded or even awaited, UTF-8
  validation over the joined text, and the reassembly that completes a message. This module owns
  the carrier-facing part: masking and writing frames, ping-to-pong, the one-read admission, the
  atomic admission that lets one application send proceed and commits the close handshake, the
  close handshake itself, and the error channel that keeps a carrier failure, a protocol failure, a
  clean end of input and a peer close apart.

  The upgrade opens the carrier through the transport and then uses `Connection.start` and
  `Exchange.takeover?`. A clean end of input before any close is `receive?`'s `.ok none`; the
  peer's close frame is the `.close` message. Each read after the takeover is bounded by
  `Config.readDeadline` and cancelled by `Config.transport.cancel`, through `Takeover.readWith?`.
  The close handshake measures one
  absolute `Config.closeTimeout` instant at `close`'s entry and passes that same instant to every
  read and every close or pong write, through `Takeover.readWith?` and `Takeover.writeWith?`, so
  time spent validating a frame, encoding a write, or waiting to be scheduled draws on the one
  budget.
  A read is also bounded by the shorter per-read `readDeadline`. When a bounded close or pong write
  outlasts that instant, the frame layer ends without releasing the carrier: the native write may still
  be running in the background, and releasing the carrier would free its TLS session under that
  writer. No writer is cancelled, and a later `close` is refused with the carrier's typed deferred
  note until that writer returns rather than starting a second write. An application send is
  admitted only while no other application send holds the write admission and no close has
  committed; a send refused by either active admission returns `Error.busy` before encoding or any
  carrier I/O and leaves the client unchanged, while a client whose frame layer already ended
  keeps the typed closed transport refusal. The close handshake commits its intent in that same
  atomic state
  before its first close-frame write, but only when no application write or read is active;
  otherwise `close` returns `Error.busy` without writing or reserving anything, so the caller can
  retry. After that commit the close frame and any pong the handshake writes remain allowed. Every
  frame write still takes the carrier's one write reservation, so a write that reaches the carrier
  while another write is outstanding is refused with the transport's typed `sendFailed` before any
  carrier I/O rather than interleaving. The final
  carrier teardown — the TLS `close_notify` and the socket release — is waited for under that same
  instant: a teardown that does not finish by it keeps running on its own and the close reports the
  typed deadline, so the carrier may be retained briefly past the deadline result until that
  teardown returns. The client frame layer ends then too, and a later `close` awaits that same
  teardown under its own budget instead of racing or restarting it.
-/
import Http.Value
import Http.WebSocket.Frame
import Http.WebSocket.Handshake
import Http.WebSocket.Message
import Std.Async
import Std.Sync.Mutex
import TransportStd
import WebSocketStd.Config
import WebSocketStd.Error

namespace WebSocketStd

open Http
open Std.Async

/-- One application message or close observation, from the shared pure message layer. A close's
`code` is the peer's wire code when it sent one. -/
abbrev Message := Http.WebSocket.Message

private structure State where
  /-- Bytes already read from the carrier that do not yet form one complete frame. -/
  pending : Http.WebSocket.Message.Pending := {}
  /-- A receive owns the admission bit. -/
  reading : Bool := false
  /-- An application send owns the write admission. A second application send is refused, and the
  close handshake cannot commit while it is held. -/
  writing : Bool := false
  /-- Control writes (a pong, or the peer-close echo) that arrived while an application send held
  the write admission. Each waits for the admission to be handed over by the writer in front of
  it; a `false` result means the client ended before its turn. -/
  controlWaiters : List (IO.Promise Bool) := []
  /-- The close handshake is committed. The close frame is about to be written or has been, so an
  application send is refused locally before it encodes anything. This is not `ended`: the close
  frame and the pong the handshake writes are still allowed. -/
  closing : Bool := false
  /-- The frame layer ended: this side has closed, the carrier has ended, or a failure ended the
  client. A failed carrier release still leaves this set, so no later read or write resumes
  protocol processing. -/
  ended : Bool := false
  /-- The carrier's release completed; a later `close` is a no-op. A failed release also leaves
  this unset, because the carrier reserved and recorded the close before its teardown: the frame
  layer stays ended and a later `close` waits for that reserved teardown and reports the carrier's
  stored typed close note instead of retrying it. -/
  closed : Bool := false
  /-- The peer's close frame was observed. -/
  peerClosed : Bool := false
  /-- The fragmented message being collected, if one is. -/
  reassembly : Http.WebSocket.Message.Reassembly := {}

namespace Client

/-- The private implementation one `Client` capability dispatches over. -/
private structure Impl where
  /-- The taken-over carrier this client drives. -/
  takeover : TransportStd.Takeover
  /-- The client's message and admission state, guarded by this mutex. -/
  state : Std.Mutex State
  /-- The message byte and fragment-count bounds. -/
  bounds : Http.WebSocket.Message.Bounds
  /-- The relative bound on each post-upgrade read. -/
  readDeadline : Option Std.Time.Millisecond.Offset
  /-- The total bound on the close handshake, measured once as an absolute instant when it
  starts. -/
  closeTimeout : Option Std.Time.Millisecond.Offset
  /-- The carrier's cancellation handle, passed to each post-upgrade read. -/
  cancel : Option TransportStd.Cancel

/-- The observation and carrier controls a caller has attached to this client. All fields are
`none` in production; the documented test seams set them. -/
private structure Hooks where
  /-- An internal observation hook run with each encoded frame immediately before it is written to
  the carrier; `none` unless `InternalTesting.withWriteObserver` attaches one. It observes only and
  never replaces, delays, or alters a write. -/
  writeObserver : Option (ByteArray → IO Unit) := none
  /-- An internal observation hook run when a control write is registered behind an application
  writer that holds the write admission; `none` unless
  `InternalTesting.withControlWriteQueuedObserver` attaches one. It reports the control frame's
  opcode after the registration and before the control write waits. -/
  controlQueuedObserver : Option (Http.WebSocket.Opcode → IO Unit) := none
  /-- An internal observation hook run with the UTF-8 bytes of every text payload this client
  converts for an admitted send; `none` unless `InternalTesting.withTextConversionObserver`
  attaches one. A send refused by the write admission never reaches conversion, so it runs no
  hook. -/
  textConversionObserver : Option (ByteArray → IO Unit) := none
  /-- A deterministic pre-release hook attached to the client's carrier close; `none` unless
  `InternalTesting.clientWithCloseHooks` attaches one. -/
  takeoverCloseHooks : Option TransportStd.InternalTesting.CloseHooks := none
  /-- A deterministic gate attached to the client's carrier writes; `none` unless
  `InternalTesting.withWriteGate` attaches one. -/
  takeoverWriteGate : Option TransportStd.InternalTesting.WriteGate := none

private inductive Slot where
  | hooks
  | sendText
  | sendBinary
  | receive
  | close

private inductive Command : Slot → Type where
  | hooks : Command .hooks
  | sendText : Hooks → String → Command .sendText
  | sendBinary : Hooks → ByteArray → Command .sendBinary
  | receive : Hooks → Command .receive
  | close : Hooks → Option Nat → String → Command .close

/-- What each client operation delivers: the attached controls and the effectful send, receive
and close results. No branch carries the implementation or the taken-over carrier. -/
private def Result : Slot → Type
  | .hooks => Hooks
  | .sendText => IO (Except Error Unit)
  | .sendBinary => IO (Except Error Unit)
  | .receive => IO (Except Error (Option Message))
  | .close => IO (Except Error Unit)

end Client

/-- A WebSocket client over one taken-over HTTP carrier.

The value is a capability over the private client implementation: this library issues it from
`connect`, and its operations are admitted by the one private dispatcher closure that is its only
state. The constructor and that field are private, so an ordinary consumer cannot extract the
taken-over carrier the client drives; every read and write that reaches it goes through the
dispatcher, which keeps the write admission and the close handshake. -/
structure Client where
  private mk ::
  /-- The client's one private dispatcher. Every operation, and the taken-over carrier behind it,
  is reached through this closure. -/
  private run : ∀ {s : Client.Slot}, Client.Command s → Client.Result s

/-- The carrier handle a client operation uses: the base takeover with this client's attached
close hook and write gate, each only when one is attached. -/
private def attachTakeover (hooks : Client.Hooks) (takeover : TransportStd.Takeover) :
    TransportStd.Takeover :=
  let takeover : TransportStd.Takeover :=
    match hooks.takeoverWriteGate with
    | some gate => TransportStd.InternalTesting.takeoverWithWriteGate takeover gate
    | none => takeover
  match hooks.takeoverCloseHooks with
  | some closeHooks => TransportStd.InternalTesting.takeoverWithCloseHooks takeover closeHooks
  | none => takeover

/-! ## State transitions -/

private def readState (client : Client.Impl) : IO State := client.state.atomically do
  return (← get)

private def consumePending (client : Client.Impl) (count : Nat) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with pending := state.pending.consume count }

private def appendPending (client : Client.Impl) (bytes : ByteArray) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with pending := state.pending.append bytes }

private def setReassembly (client : Client.Impl)
    (reassembly : Http.WebSocket.Message.Reassembly) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with reassembly }

/-- Resolve every queued control write with `false`, so a control write waiting behind an
application writer reports the ended client instead of waiting forever. The ending transition must
set `ended` and clear the queue in the same step; this runs the resulting resolutions outside it. -/
private def refuseControlWaiters (waiters : List (IO.Promise Bool)) : IO Unit := do
  for waiter in waiters do
    let _ ← IO.Promise.resolve false waiter

private def markEnded (client : Client.Impl) (peer : Bool) : IO Unit := do
  let waiters ← client.state.atomically do
    let state ← get
    set { state with
      ended := true
      peerClosed := state.peerClosed || peer
      controlWaiters := [] }
    return state.controlWaiters
  refuseControlWaiters waiters

private def markClosed (client : Client.Impl) : IO Unit := do
  let waiters ← client.state.atomically do
    let state ← get
    set { state with
      ended := true
      closed := true
      controlWaiters := [] }
    return state.controlWaiters
  refuseControlWaiters waiters

private def markFailed (client : Client.Impl) : IO Unit := do
  let waiters ← client.state.atomically do
    let state ← get
    set { state with
      ended := true
      reassembly := {}
      controlWaiters := [] }
    return state.controlWaiters
  refuseControlWaiters waiters

private def admitRead (client : Client.Impl) : IO (Except Error Bool) :=
  client.state.atomically do
    let state ← get
    if state.ended then
      return .ok false
    if state.closing || state.reading then
      return .error .busy
    set { state with reading := true }
    return .ok true

private def releaseRead (client : Client.Impl) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with reading := false }

/-- An application send is admitted only while the client has not committed a close and no other
application send holds the write admission; a send refused by either active admission returns
`.busy`. A client whose frame layer ended without one of those admissions keeps the closed
transport refusal the carrier layer reports, so an ended client is distinguishable from a
transient conflict. The refusal is local: nothing is encoded, no carrier call is made, and no
state changes, so a send refused by another send in progress can be retried, while a send refused
because a close has committed cannot proceed on this client. -/
private def admitWrite (client : Client.Impl) : IO (Except Error Unit) :=
  client.state.atomically do
    let state ← get
    if state.closing || state.writing then
      return .error .busy
    if state.ended then
      return .error (.transport (.receiveFailed "the websocket client is closed"))
    set { state with writing := true }
    return .ok ()

/-- Release the write admission. A queued control write takes it over directly, so the control
frame is serialized immediately after the write that held it and no application send can slip in
between; with no waiter the admission is cleared. The handover keeps `writing` set and resolves the
waiter after the state step, so the waiter sees a settled admission. -/
private def releaseWrite (client : Client.Impl) : IO Unit := do
  let next ← client.state.atomically do
    let state ← get
    match state.controlWaiters with
    | [] =>
        set { state with writing := false }
        pure none
    | waiter :: rest =>
        set { state with controlWaiters := rest }
        pure (some waiter)
  match next with
  | some waiter => do
      let _ ← IO.Promise.resolve true waiter
      pure ()
  | none => pure ()

/-- The atomic decision `close` takes before it writes anything. An already-released carrier
outranks the ended state, so a later `close` stays a no-op. Otherwise the handshake commits only
when no application read or write is active and no other close has committed, and the commit itself
takes the read admission so no receive can enter beside it. -/
private inductive CloseAdmission where
  /-- The carrier was already released; there is nothing to do. -/
  | released
  /-- The frame layer already ended; only the carrier release remains. -/
  | ended
  /-- An application read or write, or another close, already holds the admission. -/
  | busy
  /-- This call now owns the close handshake. -/
  | admitted

private def admitClose (client : Client.Impl) : IO CloseAdmission :=
  client.state.atomically do
    let state ← get
    if state.closed then
      return .released
    if state.ended then
      return .ended
    if state.closing || state.reading || state.writing then
      return .busy
    set { state with closing := true, reading := true }
    return .admitted

/-! ## Failure handling -/

/-- Release the taken-over carrier, recording success. A release failure is returned as a value
so the caller can report it beside the failure that ended the operation; an IO failure thrown by
the release is returned the same way. The carrier reserves its close before tearing down, so a
failure is sticky: a later release waits for that reserved teardown to finish and reports the
carrier's stored close note rather than running the teardown again. A release refused because a
native writer still holds the carrier returns the transport's typed note without releasing
anything. -/
private def releaseCarrier (client : Client.Impl) (hooks : Client.Hooks) :
    IO (Option TransportStd.Error) := do
  let takeover : TransportStd.Takeover := client.takeover
  let carrier : TransportStd.Takeover := attachTakeover hooks takeover
  let note ←
    try
      carrier.close
    catch error =>
      pure (some (.receiveFailed s!"releasing the carrier: {error}"))
  match note with
  | some cleanup => pure (some cleanup)
  | none => do
      markClosed client
      pure none

/-- A selector that resolves with `task`'s result once it finishes. Its `unregisterFn` does
nothing: the selector owns only the observation, so a race the timeout wins leaves the task
running. -/
private def teardownTaskSelector {α : Type} (task : Task α) : Selector α where
  tryFn := do
    if ← IO.hasFinished task then
      return some task.get
    else
      return none
  registerFn waiter := do
    discard <| BaseIO.mapTask (fun result =>
      let lose := pure ()
      let win promise := promise.resolve (.ok result)
      waiter.race lose win) task
  unregisterFn := pure ()

/-- A selector that resolves at the absolute monotonic instant, or a little later. An instant
already reached yields a selector that resolves at once. -/
private def teardownTimeoutSelector (instant : Nat) : IO (Selector Unit) := do
  let remaining := instant - (← IO.monoMsNow)
  Async.block (Selector.sleep (Std.Time.Millisecond.Offset.ofNat remaining))

/-- Run a carrier teardown until it finishes or the close budget's absolute instant passes.
`none` waits without a bound, so a client with no `closeTimeout` keeps its unbounded teardown.

The operation runs in its own task, which is never cancelled: when the instant passes first,
`.error ()` is returned while the task keeps running, so it still releases the carrier and frees
what the deadline left outstanding. A result observed at or after the instant is not adopted
either, so a late success or failure cannot stand in for the deadline. -/
private def withinCloseBudget {α : Type} (budget : Option Nat) (operation : IO α) :
    IO (Except Unit α) := do
  match budget with
  | none => pure (.ok (← operation))
  | some instant => do
      let tracked : IO (Except Unit α) := do
        pure (.ok (← operation))
      let task ← IO.asTask tracked
      let attempt : Selectable (Except IO.Error (Except Unit α)) :=
        { selector := teardownTaskSelector task, cont := fun result => pure result }
      let timeoutSelector ← teardownTimeoutSelector instant
      let timeout : Selectable (Except IO.Error (Except Unit α)) :=
        { selector := timeoutSelector
          cont := fun () => pure (.ok (.error ())) }
      match ← Async.block (Selectable.one #[attempt, timeout]) with
      | .error error => throw error
      | .ok result =>
          if instant ≤ (← IO.monoMsNow) then
            pure (.error ())
          else
            pure result

/-- Release the taken-over carrier under the close budget's absolute instant. `none` keeps the
unbounded release. When the instant passes before the release finishes, the release continues in
the background and the client frame layer is ended; the carrier is retained until that release
returns, and a later `close` awaits this same release under its own budget rather than racing or
restarting it. -/
private def releaseCarrierWithin (client : Client.Impl) (hooks : Client.Hooks)
    (budget : Option Nat) :
    IO (Except Unit (Option TransportStd.Error)) := do
  match ← withinCloseBudget budget (releaseCarrier client hooks) with
  | .ok note => pure (.ok note)
  | .error () => do
      markFailed client
      pure (.error ())

/-- The failure to report: `error` alone, or both causes when releasing the carrier also failed. -/
private def withCleanup (error : Error) (cleanup : Option TransportStd.Error) : Error :=
  match cleanup with
  | some cause => .cleanupFailed error cause
  | none => error

/-- Mark the client failed, release its carrier, and report the failure together with a failed
release rather than replacing either cause. -/
private def failWith {α : Type} (client : Client.Impl) (hooks : Client.Hooks) (error : Error) :
    IO (Except Error α) := do
  markFailed client
  let cleanup ← releaseCarrier client hooks
  pure (.error (withCleanup error cleanup))

private def failProtocol {α : Type} (client : Client.Impl) (hooks : Client.Hooks)
    (message : String) : IO (Except Error α) :=
  failWith client hooks (.protocol message)

/-- Map the shared message layer's refusal onto this client's error channel. A protocol refusal
ends the carrier like any other protocol failure; a bound refusal stays a terminal bound failure
rather than becoming a protocol one. -/
private def failRefusal {α : Type} (client : Client.Impl) (hooks : Client.Hooks)
    (refusal : Http.WebSocket.Message.Refusal) : IO (Except Error α) :=
  match refusal with
  | .protocol message => failProtocol client hooks message
  | .messageLimit bound => failWith client hooks (.messageLimit bound)
  | .fragmentLimit bound => failWith client hooks (.fragmentLimit bound)

/-- The close-path form of `failWith`: report the failure with any failed release, unless the
close budget expires while the release runs, in which case the typed deadline replaces both and
the release continues in the background. -/
private def failWithWithin {α : Type} (client : Client.Impl) (hooks : Client.Hooks)
    (budget : Option Nat) (error : Error) : IO (Except Error α) := do
  markFailed client
  match ← releaseCarrierWithin client hooks budget with
  | .error () => pure (.error (.transport .deadlineExpired))
  | .ok cleanup => pure (.error (withCleanup error cleanup))

private def failProtocolWithin {α : Type} (client : Client.Impl) (hooks : Client.Hooks)
    (budget : Option Nat) (message : String) : IO (Except Error α) :=
  failWithWithin client hooks budget (.protocol message)

private def failRefusalWithin {α : Type} (client : Client.Impl) (hooks : Client.Hooks)
    (budget : Option Nat) (refusal : Http.WebSocket.Message.Refusal) : IO (Except Error α) :=
  match refusal with
  | .protocol message => failProtocolWithin client hooks budget message
  | .messageLimit bound => failWithWithin client hooks budget (.messageLimit bound)
  | .fragmentLimit bound => failWithWithin client hooks budget (.fragmentLimit bound)

private def describeFrameError : Http.WebSocket.FrameError → String
  | error => reprStr error

/-- One post-upgrade carrier read, under the client's relative bound and cancellation handle. -/
private def readControlled (client : Client.Impl) :
    IO (Except TransportStd.Error (Option ByteArray)) :=
  let takeover : TransportStd.Takeover := client.takeover
  takeover.readWith? {
    deadline := client.readDeadline
    cancel := client.cancel }

/-- One close-handshake carrier read: the client's per-read `readDeadline` and the close
handshake's absolute budget both apply, and the carrier enforces the earlier. Passing the measured
instant rather than a recomputed duration is what makes the state, encoding and scheduling time
before this read draw on the one budget. -/
private def readControlledClose (client : Client.Impl) (deadlineAt : Option Nat) :
    IO (Except TransportStd.Error (Option ByteArray)) :=
  let takeover : TransportStd.Takeover := client.takeover
  takeover.readWith? {
    deadline := client.readDeadline
    deadlineAt
    cancel := client.cancel }

/-- The absolute monotonic instant the total close budget expires, or `none` when no total budget is
configured. Measured once at `close`'s entry, before it reads the client's state, so the state
access draws on the one budget, the instant is independent of the per-read `readDeadline`, is not
restarted by any read, write or release the close makes, and the same instant is passed to each
one. Each separate `close` call measures its own budget; awaiting a teardown an earlier close or a
receive already committed is not a restart of that teardown's work. -/
private def closeBudget (client : Client.Impl) : IO (Option Nat) := do
  match client.closeTimeout with
  | none => pure none
  | some budget => pure (some ((← IO.monoMsNow) + budget.toInt.toNat))

/-! ## Sending one client frame -/

/-- Send one client frame through the carrier. `deadlineAt` is the absolute monotonic instant the
carrier write's wait through `Takeover.writeWith?` ends by; `none` uses the carrier's legacy
unbounded `write`. This is the internal write path used by the close and pong writes and by an
application send that already admitted itself; it never checks the close admission, so the close
frame and the pong written while awaiting the peer's close stay allowed. Both routes take the
carrier's one write reservation, so a write while another frame write is outstanding is refused
with the transport's typed `sendFailed` before any carrier I/O. When the bound expires while the
native write may still be running, the typed transport deadline is reported and the frame layer
ends: the carrier is deliberately not released, because freeing it would race that writer, and a
later `close` is refused with the carrier's typed deferred note until that writer returns rather
than starting another write. Nothing here cancels the writer. When a write or the frame encoding is
refused before the bound, the release that follows is waited for under that same instant (and
unbounded when `deadlineAt` is `none`), so a failed close write cannot outlast the close budget
either; a release still running at the instant continues on its own and the typed deadline is
reported instead. -/
private def sendFrameWith (client : Client.Impl) (hooks : Client.Hooks)
    (deadlineAt : Option Nat)
    (frame : Http.WebSocket.Frame) : IO (Except Error Unit) := do
  let state ← readState client
  if state.ended then
    return .error (.transport (.receiveFailed "the websocket client is closed"))
  let mask ← IO.getRandomBytes 4
  match Http.WebSocket.encode mask frame with
  | .error error =>
      failWithWithin client hooks deadlineAt (.protocol (describeFrameError error))
  | .ok bytes =>
      match hooks.writeObserver with
      | some observe => observe bytes
      | none => pure ()
      let takeover : TransportStd.Takeover := client.takeover
      let carrier : TransportStd.Takeover := attachTakeover hooks takeover
      let written ←
        match deadlineAt with
        | none => carrier.write bytes
        | some instant => carrier.writeWith? bytes { deadlineAt := instant }
      match written with
      | .error .deadlineExpired =>
          match deadlineAt with
          | some _ => do
              markFailed client
              pure (.error (.transport .deadlineExpired))
          | none => failWith client hooks (.transport .deadlineExpired)
      | .error error => failWithWithin client hooks deadlineAt (.transport error)
      | .ok () => pure (.ok ())

/-- Send one client frame with no write bound. The close and pong writes use this directly; this
function does not take the application write admission. -/
private def sendFrame (client : Client.Impl) (hooks : Client.Hooks)
    (frame : Http.WebSocket.Frame) : IO (Except Error Unit) :=
  sendFrameWith client hooks none frame

/-- Run one application send under the write admission. The admission is taken before `body`
runs and released however `body` returns or throws, so a caller can build its frame inside `body`,
a refused send builds nothing, and the client is usable again afterwards. -/
private def sendAdmitted (client : Client.Impl)
    (body : IO (Except Error Unit)) : IO (Except Error Unit) := do
  match ← admitWrite client with
  | .error error => pure (.error error)
  | .ok () =>
      try
        let result ← body
        releaseWrite client
        pure result
      catch error => do
        releaseWrite client
        throw error

/-- Send one application frame under the write admission, building the frame only after the
admission succeeds. The admission is checked before the frame is built, encoded, or the carrier is
touched: a committed close or another application send in progress is refused with `.busy`, and a
client whose frame layer already ended without either active admission is refused with the typed
closed transport failure; either leaves every piece of client and carrier state unchanged. -/
private def sendAppFrameLazy (client : Client.Impl) (hooks : Client.Hooks)
    (frame : IO Http.WebSocket.Frame) : IO (Except Error Unit) :=
  sendAdmitted client do
    let frame ← frame
    sendFrame client hooks frame

/-- Send one already-built application frame under the write admission. The admission is checked
before the frame is encoded or the carrier is touched: a committed close or another application
send in progress is refused with `.busy`, and a client whose frame layer already ended without
either active admission is refused with the typed closed transport failure; either leaves every
piece of client and carrier state unchanged. -/
private def sendAppFrame (client : Client.Impl) (hooks : Client.Hooks)
    (frame : Http.WebSocket.Frame) : IO (Except Error Unit) :=
  sendAdmitted client (sendFrame client hooks frame)

/-- Convert one text payload to UTF-8, reporting the conversion to the client's internal observer
when one is attached. Only `sendText` calls this, and only once its write admission has succeeded,
so a refused send converts nothing. -/
private def textPayload (hooks : Client.Hooks) (value : String) :
    IO ByteArray := do
  let payload := value.toUTF8
  match hooks.textConversionObserver with
  | some observe => observe payload
  | none => pure ()
  pure payload

/-- Send one internal control frame (a pong, or the peer-close echo) under the same write
admission an application send uses. When an application send already holds that admission, this
registers the control write behind it, reports the registration to the test observer, and waits for
the admission to be handed over: the control frame is then written immediately after the
application write, so `receive?` never sees the carrier's `sendFailed` for a control response. A
client that ends while the control write is queued reports the typed closed transport failure
instead of waiting. The admission is released when the write returns or throws, handing it to the
next queued control write or clearing it. -/
private def sendControlFrame (client : Client.Impl) (hooks : Client.Hooks)
    (frame : Http.WebSocket.Frame) : IO (Except Error Unit) := do
  let waiter ← (IO.Promise.new : IO (IO.Promise Bool))
  let decision : Except Error Bool ← client.state.atomically do
    let state ← get
    if state.ended then
      return .error (.transport (.receiveFailed "the websocket client is closed"))
    if state.writing then
      set { state with controlWaiters := state.controlWaiters ++ [waiter] }
      return .ok false
    set { state with writing := true }
    return .ok true
  match decision with
  | .error error => pure (.error error)
  | .ok admitted =>
      if !admitted then do
        match hooks.controlQueuedObserver with
        | some observe => observe frame.opcode
        | none => pure ()
        match ← IO.wait waiter.result? with
        | some true => pure ()
        | _ => return .error (.transport (.receiveFailed "the websocket client is closed"))
      try
        let result ← sendFrame client hooks frame
        releaseWrite client
        pure result
      catch error => do
        releaseWrite client
        throw error

/-! ## Receiving and reassembly -/

mutual

/-- Read one complete frame's worth of input, or return the message it completes. The leading
header is validated first and the announced data length and fragment count are measured against
what the message still allows — the configured bounds for a new message, less what a fragmented
message already holds — so an oversized or over-counted frame is refused from its header, before
the payload is decoded or even awaited. A frame that breaks the message sequence stays a protocol
failure rather than becoming a bound failure. -/
private partial def pump (client : Client.Impl) (hooks : Client.Hooks) : IO (Except Error (Option Message)) := do
  let state ← readState client
  if state.ended then
    return .ok none
  match state.pending.announcement? with
  | .error error => failProtocol client hooks (describeFrameError error)
  | .ok (some header) =>
      match Http.WebSocket.Message.sequenceRefusal? state.reassembly header.opcode with
      | some message => failProtocol client hooks message
      | none =>
          match Http.WebSocket.Message.boundRefusal? client.bounds state.reassembly header with
          | some refusal => failRefusal client hooks refusal
          | none => pumpFrame client hooks state
  | .ok none => pumpFrame client hooks state

/-- Apply the input the queue already holds: deliver the leading complete frame, or read more. -/
private partial def pumpFrame (client : Client.Impl) (hooks : Client.Hooks) (state : State) :
    IO (Except Error (Option Message)) := do
  match state.pending.readyFrame? with
  | none => readMore client hooks
  | some bytes =>
      match Http.WebSocket.decode bytes with
      | .error error => failProtocol client hooks (describeFrameError error)
      | .ok (.complete frame _) => do
          consumePending client bytes.size
          handleFrame client hooks state frame
      | .ok .incomplete => readMore client hooks

/-- One carrier read. A clean end with no partial frame and no fragmented message closes the
carrier and reports end of stream; an end inside either is a typed transport failure. -/
private partial def readMore (client : Client.Impl) (hooks : Client.Hooks) : IO (Except Error (Option Message)) := do
  match ← readControlled client with
  | .error error =>
      markFailed client
      let cleanup ← releaseCarrier client hooks
      pure (.error (withCleanup (.transport error) cleanup))
  | .ok (some bytes) => do
      appendPending client bytes
      pump client hooks
  | .ok none => do
      let state ← readState client
      if state.reassembly.fragmented.isSome || state.pending.bytes > 0 then
        failWith client hooks (.transport (.receiveFailed "the carrier ended inside a message"))
      else do
        markEnded client false
        match ← releaseCarrier client hooks with
        | some cause => pure (.error (.transport cause))
        | none => pure (.ok none)

private partial def handleFrame (client : Client.Impl) (hooks : Client.Hooks) (state : State)
    (frame : Http.WebSocket.Frame) : IO (Except Error (Option Message)) := do
  match frame.opcode with
  | .ping =>
      match ← sendControlFrame client hooks
          { fin := true, opcode := .pong, payload := frame.payload } with
      | .error error => pure (.error error)
      | .ok () => pump client hooks
  | .pong => pump client hooks
  | .close =>
      match Http.WebSocket.closeInfo frame with
      | .error error => failProtocol client hooks (describeFrameError error)
      | .ok info => do
          -- Echo the close with no status: a received code such as 1010 is not a client-sendable
          -- wire code, and RFC 6455 accepts a close frame without a payload.
          match ← sendControlFrame client hooks
              { fin := true, opcode := .close, payload := ByteArray.empty } with
          | .error error => pure (.error error)
          | .ok () => do
              markEnded client true
              match ← releaseCarrier client hooks with
              | some cause => pure (.error (.transport cause))
              | none => pure (.ok (some (.close info.code info.reason)))
  | .text | .binary | .continuation =>
      match Http.WebSocket.Message.step client.bounds state.reassembly frame with
      | .error refusal => failRefusal client hooks refusal
      | .ok (reassembly, message?) => do
          setReassembly client reassembly
          match message? with
          | some message => pure (.ok (some message))
          | none => pump client hooks

end

/-! ## Closing -/

mutual

/-- Write this side's close frame under the total close budget, then wait for the peer's answering
close frame. The close frame and any pong written while waiting are bounded by the one absolute
instant the budget names, and a read is bounded by that instant and the caller's per-read
`readDeadline`. A data frame that arrives meanwhile is not delivered, but it is validated under
the same sequencing, bound and UTF-8 rules; a ping is still answered. Any malformed frame is a
protocol failure, and a carrier end before the close is typed after the carrier is released within
the same budget. A release the budget cannot wait for keeps running on its own and the typed
deadline replaces that failure, as it does for a release that completes after the instant. -/
private partial def awaitClose (client : Client.Impl) (hooks : Client.Hooks) (budget : Option Nat) :
    IO (Except Error Unit) := do
  let state ← readState client
  if state.ended then
    pure (.ok ())
  else do
    match state.pending.announcement? with
    | .error error => failProtocolWithin client hooks budget (describeFrameError error)
    | .ok (some header) => do
        if !header.opcode.isControl then
          match Http.WebSocket.Message.sequenceRefusal? state.reassembly header.opcode with
          | some message => failProtocolWithin client hooks budget message
          | none =>
              match Http.WebSocket.Message.boundRefusal? client.bounds state.reassembly header with
              | some refusal => failRefusalWithin client hooks budget refusal
              | none => awaitCloseFrame client hooks state budget
        else awaitCloseFrame client hooks state budget
    | .ok none => awaitCloseFrame client hooks state budget

/-- Apply the input the close handshake already holds: its close frame ends the handshake, and a
data frame advances the reassembly without being delivered. -/
private partial def awaitCloseFrame (client : Client.Impl) (hooks : Client.Hooks) (state : State)
    (budget : Option Nat) : IO (Except Error Unit) := do
  match state.pending.readyFrame? with
  | none => readMoreClose client hooks budget
  | some bytes =>
      match Http.WebSocket.decode bytes with
      | .error error => failProtocolWithin client hooks budget (describeFrameError error)
      | .ok (.complete frame _) => do
          consumePending client bytes.size
          match frame.opcode with
          | .close =>
              match Http.WebSocket.closeInfo frame with
              | .error error => failProtocolWithin client hooks budget (describeFrameError error)
              | .ok _ => do
                  markEnded client true
                  match ← releaseCarrierWithin client hooks budget with
                  | .error () => pure (.error (.transport .deadlineExpired))
                  | .ok (some cause) => pure (.error (.transport cause))
                  | .ok none => pure (.ok ())
          | .ping =>
              match ← sendFrameWith client hooks budget
                  { fin := true, opcode := .pong, payload := frame.payload } with
              | .error error => pure (.error error)
              | .ok () => awaitClose client hooks budget
          | .pong => awaitClose client hooks budget
          | .text | .binary | .continuation =>
              match Http.WebSocket.Message.advance client.bounds state.reassembly frame with
              | .error refusal => failRefusalWithin client hooks budget refusal
              | .ok reassembly => do
                  setReassembly client reassembly
                  awaitClose client hooks budget
      | .ok .incomplete => readMoreClose client hooks budget

/-- One carrier read while waiting for the peer's close, under the close budget's absolute instant
and the per-read `readDeadline`, whichever expires first. End of carrier before the close frame is a
typed protocol failure, because the handshake the caller asked for did not complete. -/
private partial def readMoreClose (client : Client.Impl) (hooks : Client.Hooks) (budget : Option Nat) :
    IO (Except Error Unit) := do
  match ← readControlledClose client budget with
  | .error error =>
      markFailed client
      match ← releaseCarrierWithin client hooks budget with
      | .error () => pure (.error (.transport .deadlineExpired))
      | .ok cleanup => pure (.error (withCleanup (.transport error) cleanup))
  | .ok (some bytes) => do
      appendPending client bytes
      awaitClose client hooks budget
  | .ok none =>
      failProtocolWithin client hooks budget
        "the carrier ended without the peer's close frame"

end

private def closeHandshake (client : Client.Impl) (hooks : Client.Hooks) (code : Option Nat) (reason : String)
    (budget : Option Nat) : IO (Except Error Unit) := do
  match Http.WebSocket.closeFrame code reason with
  | .error error => failWithWithin client hooks budget (.protocol (describeFrameError error))
  | .ok frame =>
      match ← sendFrameWith client hooks budget frame with
      | .error error => pure (.error error)
      | .ok () => awaitClose client hooks budget

/-! ## The upgrade -/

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

/-- RFC 4648 base64, standard alphabet with `=` padding. The upgrade nonce is the only caller, so
it lives here rather than making this package depend on a runtime's crypto surface. -/
private def base64 (input : ByteArray) : String := Id.run do
  let alphabet : Array Char :=
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/".toList.toArray
  let mut out := ""
  let mut i := 0
  while i + 3 ≤ input.size do
    let x := (input[i]!.toNat <<< 16) ||| (input[i + 1]!.toNat <<< 8)
      ||| input[i + 2]!.toNat
    out := out.push alphabet[(x >>> 18) &&& 63]!
    out := out.push alphabet[(x >>> 12) &&& 63]!
    out := out.push alphabet[(x >>> 6) &&& 63]!
    out := out.push alphabet[x &&& 63]!
    i := i + 3
  if input.size - i == 1 then
    let x := input[i]!.toNat <<< 16
    out := out.push alphabet[(x >>> 18) &&& 63]!
    out := out.push alphabet[(x >>> 12) &&& 63]!
    out := out.push '='
    out := out.push '='
  else if input.size - i == 2 then
    let x := (input[i]!.toNat <<< 16) ||| (input[i + 1]!.toNat <<< 8)
    out := out.push alphabet[(x >>> 18) &&& 63]!
    out := out.push alphabet[(x >>> 12) &&& 63]!
    out := out.push alphabet[(x >>> 6) &&& 63]!
    out := out.push '='
  return out

/-- The response head of the upgrade exchange, or a typed failure. The head is the first event a
well-formed response delivers; any other event before it is skipped under the fuel bound, so a
response that never delivers a head is a protocol refusal rather than an accepted upgrade. -/
private partial def nextHead (exchange : TransportStd.Exchange) (fuel : Nat) :
    IO (Except Error Http.Wire.ResponseHead) := do
  if fuel == 0 then
    pure (.error (.protocol "the upgrade response did not deliver a response head"))
  else
    match ← TransportStd.nextEvent exchange with
    | .error error => pure (.error (.transport error))
    | .ok none =>
        pure (.error (.protocol "the upgrade response ended before a response head"))
    | .ok (some (.head head)) => pure (.ok head)
    | .ok (some _) => nextHead exchange (fuel - 1)

/-- Drain a refused upgrade exchange to its terminal event, so its carrier reservation is
released and the carrier can be closed. `none` means the exchange ended, `some error` is why the
drain could not reach that point. -/
private partial def drainExchange (exchange : TransportStd.Exchange) (fuel : Nat) :
    IO (Option TransportStd.Error) := do
  if fuel == 0 then
    pure (some (.receiveFailed
      "the refused upgrade response did not end within the drain bound"))
  else
    match ← TransportStd.nextEvent exchange with
    | .error error => pure (some error)
    | .ok none => pure none
    | .ok (some _) => drainExchange exchange (fuel - 1)

/-- Release a carrier whose upgrade was refused. A switched carrier is taken over and closed,
which returns its exact prefetched suffix; a carrier still carrying the refused exchange is
drained to its terminal event and then closed. Both return the carrier's typed release failure,
which the caller reports beside the refusal that ended the upgrade.

The drain is how a non-switching response's exchange reservation is released: `Std.Async` offers
no eager close for a client socket and the exchange exposes no abandon, so a response body that
does not end within the drain bound is reported as a cleanup failure and the reserved carrier is
left to transport finalization. A caller that wants that path bounded by time sets
`transport.deadline`, which the exchange's own reads observe. -/
private def releaseExchange (exchange : TransportStd.Exchange)
    (connection : TransportStd.Connection) : IO (Option TransportStd.Error) := do
  match ← TransportStd.Exchange.takeover? exchange with
  | some takeover => TransportStd.Takeover.close takeover
  | none =>
      match ← drainExchange exchange 65536 with
      | some error => pure (some error)
      | none =>
          match ← TransportStd.Connection.close connection with
          | .ok note => pure note
          | .error error =>
              pure (some (TransportStd.Error.receiveFailed
                (s!"closing the refused upgrade carrier: "
                  ++ TransportStd.ConnectionError.toString error)))

/-- Build a client over a taken-over carrier: its prefetched bytes are the initial pending input,
and the configured message and read bounds apply. This is the one construction path `connect`
uses. -/
private def fromTakeover (takeover : TransportStd.Takeover) (config : Config) :
    IO Client.Impl := do
  let pending : Http.WebSocket.Message.Pending :=
    if takeover.prefetched.isEmpty then {}
    else
      { chunks := #[takeover.prefetched],
        bytes := takeover.prefetched.size }
  let state ← Std.Mutex.new ({ pending } : State)
  let bounds : Http.WebSocket.Message.Bounds :=
    { maxMessageBytes := config.maxMessageBytes,
      maxMessageFragments := config.maxMessageFragments }
  pure {
    takeover, state, bounds, readDeadline := config.readDeadline,
    closeTimeout := config.closeTimeout, cancel := config.transport.cancel }

/-- The phase of a WebSocket connection establishment. -/
inductive ConnectPhase where
  /-- URL and upgrade-request validation before any carrier work, and the carrier's name
  resolution and TCP connect. A setup deadline or cancellation observed before the carrier reaches
  the TLS phase is also this phase. -/
  | setup
  /-- TLS session creation and handshake failures for `wss`, including certificate and hostname
  verification refusals. -/
  | tlsHandshake
  /-- Every failure after the transport connection succeeds, including writing the upgrade
  request, reading and validating the response, and taking over the carrier. -/
  | httpUpgrade
deriving Repr, BEq

/-- The phase's name, as used in the failure rendering. -/
def ConnectPhase.toString : ConnectPhase → String
  | .setup => "setup"
  | .tlsHandshake => "tlsHandshake"
  | .httpUpgrade => "httpUpgrade"

instance : ToString ConnectPhase := ⟨ConnectPhase.toString⟩

/-- A failed `connect`: the phase it failed in and the failure cause. The cause is the unchanged
`WebSocketStd.Error`; the rendering prefixes its rendering with the phase. -/
structure ConnectFailure where
  /-- The phase the failure came from. -/
  phase : ConnectPhase
  /-- The failure cause, with its own variant and rendering intact. -/
  cause : Error
deriving Repr, BEq

/-- The failure as one line: the phase name, `": "`, and the cause's own rendering. -/
def ConnectFailure.toString (failure : ConnectFailure) : String :=
  failure.phase.toString ++ ": " ++ Error.toString failure.cause

instance : ToString ConnectFailure := ⟨ConnectFailure.toString⟩

/-- Carry the transport's connect phase through to the WebSocket boundary. -/
private def transportPhase : TransportStd.Internal.ConnectPhase → ConnectPhase
  | .setup => .setup
  | .tlsHandshake => .tlsHandshake

/-! ## The public client -/

/-- The implementation behind `sendText`: run one text send under the private client state and the
controls attached to the handle. -/
private def sendTextImpl (client : Client.Impl) (hooks : Client.Hooks) (value : String) :
    IO (Except Error Unit) :=
  sendAppFrameLazy client hooks do
    let payload ← textPayload hooks value
    pure { fin := true, opcode := .text, payload }

/-- The implementation behind `sendBinary`: run one binary send under the private client state and
the controls attached to the handle. -/
private def sendBinaryImpl (client : Client.Impl) (hooks : Client.Hooks) (value : ByteArray) :
    IO (Except Error Unit) :=
  sendAppFrame client hooks { fin := true, opcode := .binary, payload := value }

/-- The implementation behind `receive?`: run one admitted receive under the private client state
and the controls attached to the handle. -/
private def receiveImpl (client : Client.Impl) (hooks : Client.Hooks) :
    IO (Except Error (Option Message)) := do
  match ← admitRead client with
  | .error error => pure (.error error)
  | .ok false => pure (.ok none)
  | .ok true =>
      try
        let message ← pump client hooks
        releaseRead client
        pure message
      catch error =>
        releaseRead client
        throw error

/-- The implementation behind `close`: run one close handshake under the private client state and
the controls attached to the handle. -/
private def closeImpl (client : Client.Impl) (hooks : Client.Hooks)
    (code : Option Nat) (reason : String) : IO (Except Error Unit) := do
  -- Measure the one total budget before reading the state, so the state access is drawn on it.
  let budget ← closeBudget client
  match ← admitClose client with
  | .released =>
      -- A released carrier has nothing left to tear down or wait for.
      pure (.ok ())
  | .ended =>
      -- The frame layer already ended; skip the handshake and let the transport distinguish a
      -- live writer from a committed teardown. A live writer is refused without release; a
      -- committed teardown is awaited under this caller's budget, returning a deadline if it
      -- remains pending and its stored note when it finishes.
      match ← releaseCarrierWithin client hooks budget with
      | .error () => pure (.error (.transport .deadlineExpired))
      | .ok (some cause) => pure (.error (.transport cause))
      | .ok none => pure (.ok ())
  | .busy =>
      -- An application read or write, or another close, holds the admission. Nothing was
      -- written, reserved, or ended, so the caller can retry.
      pure (.error .busy)
  | .admitted =>
      try
        let outcome ← closeHandshake client hooks code reason budget
        releaseRead client
        pure outcome
      catch error => do
        releaseRead client
        throw error

/-- The private dispatcher every library-issued client dispatches over. It is the only route by
which a client operation reaches the taken-over carrier, so sends keep their write admission, the
close handshake keeps its one budget, and every result stays a caller-visible value. -/
private def dispatch (impl : Client.Impl) : Client :=
  Client.mk fun {_s} cmd =>
    match cmd with
    | .hooks => ({} : Client.Hooks)
    | .sendText hooks value => sendTextImpl impl hooks value
    | .sendBinary hooks value => sendBinaryImpl impl hooks value
    | .receive hooks => receiveImpl impl hooks
    | .close hooks code reason => closeImpl impl hooks code reason

/-- Send one text message as a single masked text frame, converting the value to UTF-8 only after
the send has been admitted.

The send is admitted only while the client has not committed a close and no other application
send is in flight; otherwise it returns `Error.busy` before the value is converted, the frame is
encoded, or the carrier is touched, and the client's state and carrier are left unchanged. A client
whose frame layer has ended without either of those active admissions instead returns the typed
closed transport failure `.transport (.receiveFailed "the websocket client is closed")`, also before
any conversion. The admission is released when the write returns, so an ordinary send remains
usable beside a concurrent receive. -/
def sendText (client : Client) (value : String) : IO (Except Error Unit) :=
  client.run (.sendText (client.run .hooks) value)

/-- Send one binary message as a single masked binary frame, byte for byte.

The send is admitted only while the client has not committed a close and no other application
send is in flight; otherwise it returns `Error.busy` before the frame is encoded or the carrier is
touched, and the client's state and carrier are left unchanged. A client whose frame layer has
ended without either of those active admissions instead returns the typed closed transport failure
`.transport (.receiveFailed "the websocket client is closed")`. -/
def sendBinary (client : Client) (value : ByteArray) : IO (Except Error Unit) :=
  client.run (.sendBinary (client.run .hooks) value)

/-- Receive one message, answering a ping with a pong and sequencing fragments under the bounds.

`none` means the carrier has ended cleanly or the client has already closed; a closed client does
not re-enter the admission. A second concurrent receive, or a receive beside a committed close, is
`.busy` and leaves the carrier to the operation that holds it. A protocol, bound, or transport
failure ends the client and releases the carrier, and is reported once. When a native write still
holds the carrier, that release is refused and deferred rather than freeing the carrier under the
writer, so the client is ended while its socket and TLS session stay retained until the writer
returns; a later `close` retries that pre-teardown refusal once the writer completes. A release
that had already reserved the teardown is sticky instead: it is not retried, and a later `close`
reports its stored typed note. -/
def receive? (client : Client) : IO (Except Error (Option Message)) :=
  client.run (.receive (client.run .hooks))

/-- Close the client: commit the close handshake, send a close frame, and await the peer's
answering close frame under one total `Config.closeTimeout` budget, then release the carrier.

The commit is one atomic admission decision with the application sends: it succeeds only when no
application read or write is active and no other close has committed, and it takes the close
intent before the first close-frame write. A call that cannot commit returns `.busy` without
writing, reserving, releasing, or ending anything, so the caller can retry once the active
operation finishes. After the commit, `sendText` and `sendBinary` return `.busy` before encoding or
touching the carrier, while the close frame and any pong the handshake writes remain allowed.

The budget is measured once as an absolute monotonic instant when `close` is entered, before it
reads the client's state, and the close frame write, every pong written while waiting, and every
read while waiting are all bounded by that same instant, so a ping answered, a pong consumed, or
time spent validating and encoding never restarts or rebases it. A read is also bounded by the
shorter per-read `readDeadline`; a write is bounded only by the budget instant. The wait is the
ordinary controlled carrier read, so an expired bound and a signalled cancellation are typed and
release the carrier. A native write cannot be interrupted: if the budget expires while a close or
pong write is outstanding, the typed deadline failure is reported and the frame layer ends without
releasing the carrier, because that write may still be running and freeing the carrier would free
its TLS session under the writer. Nothing cancels the writer and the carrier is retained for
runtime finalization; a later `close` is refused with the carrier's typed deferred note until that
writer returns and never starts a second write.
The final carrier release — the TLS `close_notify` and the socket release — is waited for under the
same instant, including after the peer's close frame. A committed release still running when the
instant passes is left to finish on its own and the typed deadline is reported instead, so the
carrier may be retained briefly past the deadline result. The frame layer ends then too: a later
`close` skips the handshake and awaits that same committed release under its own fresh budget,
reporting the typed deadline when that budget expires first and the release's stored note once it
has finished, without racing or restarting it. During a live close handshake, a peer that ends the
carrier without a close frame is a typed protocol failure. A handshake begun on a live client
succeeds only after the peer's answering close frame is observed and the carrier release completes;
it is idempotent once the carrier is released, and a no-op after the peer's close frame has
already released it. Once the frame layer has already ended, `close` skips the handshake and needs
no peer close frame: it returns `.ok` if the carrier is already released (a clean end-of-stream),
or when this call's own release attempt completes cleanly under its fresh budget. A receive
failure may leave the release for a later `close` once a live writer returns; otherwise the typed
deferred, deadline, or stored transport result is reported as described above. An ended client
never re-enters the handshake, and a peer-initiated close is echoed exactly once by `receive?`,
never again here. A carrier release that fails is reported as a typed transport failure and is
sticky rather than retryable: the carrier reserved its close before the release, so the client
stays non-resumable and a later `close` reports the carrier's stored typed note instead of running
the teardown again. A release refused before teardown because a native writer still holds the
carrier is different: nothing was closed or released, and a later `close` after that writer returns
performs the release. A reason without a code, a code outside the client-sendable wire set, and a
reason over the control-frame size are protocol refusals. -/
def close (client : Client) (code : Option Nat := some 1000) (reason : String := "") :
    IO (Except Error Unit) :=
  client.run (.close (client.run .hooks) code reason)

/-- Connect to `url`, complete a validated upgrade, and take over its carrier.

`url` must name `ws` or `wss`; those map to the transport's `http` and verified `https`. The
handshake key is 16 random octets encoded with the local RFC 4648 base64; the caller's
subprotocol, when present, is offered and must be echoed exactly. A failed status or field
validation, and a response that does not hand over its carrier, release the carrier before the
typed protocol error is reported.

Success is a `Client`. A failure is a `ConnectFailure`: `phase` names the stage that failed and
`cause` retains the prior `Error` with its own variant and rendering. URL and upgrade-request
validation, and the carrier's name resolution and TCP connect, are `.setup`; TLS session creation
and handshake failures for `wss` are `.tlsHandshake`; every failure after the transport connection
succeeds, including writing the upgrade request, reading and validating the response, and taking
over the carrier, is `.httpUpgrade`. The failure's rendering is the phase name, `": "`, and the
cause's unchanged rendering. TLS trust — the platform roots plus an optional caller CA file,
always with hostname verification — is exactly the transport's. -/
def connect (config : Config) (url : String) : IO (Except ConnectFailure Client) := do
  match Url.parse? url with
  | none => pure (.error ⟨.setup, .protocol s!"invalid websocket URL: {url}"⟩)
  | some parsed =>
      match transportUrl? parsed with
      | .error message => pure (.error ⟨.setup, .protocol message⟩)
      | .ok transportUrl => do
          let nonce ← IO.getRandomBytes 16
          let key := base64 nonce
          match upgradeHeaders? key config.subprotocol with
          | .error message => pure (.error ⟨.setup, .protocol message⟩)
          | .ok headers => do
              let request : Request := { method := .get, url := transportUrl, headers }
              match ← TransportStd.Internal.connectWithPhase config.transport request with
              | .error failure =>
                  pure (.error ⟨transportPhase failure.phase, .transport failure.cause⟩)
              | .ok connection =>
                  match ← TransportStd.Connection.start connection request with
                  | .error (.exchange error) =>
                      pure (.error ⟨.httpUpgrade, .transport error⟩)
                  | .error error =>
                      pure (.error ⟨.httpUpgrade, .protocol
                        (TransportStd.ConnectionError.toString error)⟩)
                  | .ok exchange => do
                      match ← nextHead exchange 4096 with
                      | .error error => do
                          let cleanup ← releaseExchange exchange connection
                          pure (.error ⟨.httpUpgrade, withCleanup error cleanup⟩)
                      | .ok head => do
                          let response : Response := {
                            version := head.version,
                            status := head.status,
                            headers := head.headers }
                          match Http.WebSocket.Handshake.validateResponse key
                              config.subprotocol response with
                          | .error error => do
                              let cleanup ← releaseExchange exchange connection
                              pure (.error ⟨.httpUpgrade, withCleanup
                                (.protocol (describeHandshakeError error)) cleanup⟩)
                          | .ok () =>
                              match ← TransportStd.Exchange.takeover? exchange with
                              | some takeover => do
                                  let impl ← fromTakeover takeover config
                                  pure (.ok (dispatch impl))
                              | none => do
                                  let cleanup ← releaseExchange exchange connection
                                  pure (.error ⟨.httpUpgrade, withCleanup (.protocol
                                    "the upgrade response did not hand over its carrier")
                                    cleanup⟩)

/-! ## Test seam -/

namespace Client

/-- Re-issue a client handle with modified attached controls. The returned handle delegates every
command to the given handle's private dispatcher, so it still dispatches through the library's
private handler; only the controls it reports are changed. -/
private def withHooks (client : Client) (modify : Hooks → Hooks) : Client :=
  Client.mk fun {_s} cmd =>
    match cmd with
    | .hooks => modify (client.run .hooks)
    | .sendText hooks value => client.run (.sendText hooks value)
    | .sendBinary hooks value => client.run (.sendBinary hooks value)
    | .receive hooks => client.run (.receive hooks)
    | .close hooks code reason => client.run (.close hooks code reason)

end Client

namespace InternalTesting

/-- Attach a deterministic pre-release hook to the client's taken-over carrier.

  This is a test seam, not a supported API: its shape and meaning may change without notice, and
  no production route reads it. The returned client is the same client over the same carrier, with
  the hook attached to that carrier's close. Only the release that reserves the carrier runs the
  hook, after the reservation and immediately before the real teardown; a close that is already
  reserved or refused runs no hook. The hook only blocks or delays, and the release it holds
  reports the carrier's own close note once it returns. -/
def clientWithCloseHooks (client : Client)
    (hooks : TransportStd.InternalTesting.CloseHooks) : Client :=
  Client.withHooks client fun attached => { attached with takeoverCloseHooks := some hooks }

/-- Attach an observation hook run with every encoded client frame immediately before the carrier
write it belongs to.

  This is a test seam, not a supported API: its shape and meaning may change without notice, and
  no production route reads it. The returned client is the same client over the same carrier, with
  the hook run before each frame write — application, close, and pong alike — and with the same
  bytes the carrier is about to write. The hook only observes: it does not replace, delay, or alter
  the write, and the client remains absent a hook unless this function attaches one. -/
def withWriteObserver (client : Client) (observe : ByteArray → IO Unit) : Client :=
  Client.withHooks client fun attached => { attached with writeObserver := some observe }

/-- Attach an observation hook run when an internal control write — a pong answering the peer's
ping, or the peer-close echo — is registered behind an application writer that holds the write
admission.

  This is a test seam, not a supported API: its shape and meaning may change without notice, and
  no production route reads it. The returned client is the same client over the same carrier, with
  the hook run once for that control frame, immediately after its registration in the shared write
  admission and before it waits for the application writer to hand the admission over. It reports
  the control frame's own opcode. A control write that finds the admission free is not behind an
  application writer and runs no hook, and the hook only observes: it does not delay, replace, or
  alter the control write. -/
def withControlWriteQueuedObserver (client : Client)
    (observe : Http.WebSocket.Opcode → IO Unit) : Client :=
  Client.withHooks client fun attached => { attached with controlQueuedObserver := some observe }

/-- Attach an observation hook run with the UTF-8 bytes of every text payload the client converts
for a `sendText` that has already passed its write admission.

  This is a test seam, not a supported API: its shape and meaning may change without notice, and
  no production route reads it. The returned client is the same client over the same carrier, with
  the hook run immediately after each conversion, with the bytes that conversion produced. A send
  refused by the write admission — a busy client, a committed close, or an already ended client —
  converts nothing and runs no hook. The hook only observes: it does not replace, delay, or alter
  the payload, and the client remains absent a hook unless this function attaches one. -/
def withTextConversionObserver (client : Client)
    (observe : ByteArray → IO Unit) : Client :=
  Client.withHooks client fun attached => { attached with textConversionObserver := some observe }

/-- Attach a deterministic gate to the client's taken-over carrier. Every write that reserves the
carrier runs the gate after the reservation and before the real native write, so a test can hold
an application send inside its reservation and release it on its own signal; the write itself
still reaches the carrier.

  This is a test seam, not a supported API: its shape and meaning may change without notice, and
  no production route reads it. The returned client is the same client over the same carrier. -/
def withWriteGate (client : Client)
    (gate : TransportStd.InternalTesting.WriteGate) : Client :=
  Client.withHooks client fun attached => { attached with takeoverWriteGate := some gate }

end InternalTesting

end WebSocketStd

/-
  One HTTP/1.1 exchange over LeanIn's TCP carrier (or a supplied byte carrier, including the
  Unix-domain carrier) and, for `https`, the shared TLS session.

  The pure `Http.Engine` owns the exchange state and every wire decision. This module owns the
  effects around it: resolve and connect the URL's authority, write the request actions
  `Engine.start` emits, feed received plaintext bytes to `Engine.step`, and translate the carrier's
  stop and read-bound outcomes into the engine's own `.cancel` and `.deadline` inputs.

  The carrier seam is built from a `Transport` record: one bounded cancelable read, one
  send-all write, and one release. `Transport` is the byte carrier under this exchange seam, distinct from
  the session-level whole-response `Http.Session.Transport` in the shared core. For `http` and
  `https` this adapter builds the record from the TCP client `Config.clientKind` selects. The
  default is a `LeanIn.Net.Tcp.PinnedClient`: its connect pins the handle to the carrier step that
  ran it, and every read, write and close must run on that owner, because a foreign step is
  refused before any socket work. `Config.clientKind := .ordinary` selects the ordinary
  `LeanIn.Net.Tcp.Client` instead: no owner binding, the same typed read outcomes, the same
  connect-deadline reduction and post-connect deadline check, and a send or release classified
  onto the same typed send and cleanup outcomes. This adapter issues every carrier
  operation from the exchange's own pump — for the pinned client, the lane that connected the
  handle — and callers issue their exchanges through `Runtime.runOn` on the loop and executor they
  own. One definition, `closePinned`, is the package's only pinned teardown, reached through the
  pinned TCP record's `close`; on
  pinned LeanIn v0.34.1 it is the handle's owner-lane close, which is the only teardown the pinned surface
  offers, so a runtime that later gains a foreign close or cancel changes that definition alone.

  The carrier seam is one `Link`: a read reports data, a clean end, a stop, or an expiry; a write
  sends bytes; a close releases the carrier. Plain HTTP reports the TCP client's end as `.eof`.
  TLS reports `.eof` only for `Tls.Session`'s `close_notify` outcome; a raw transport end is
  handed to `Tls.Session.inputEof` first, and the session's `.truncated` refusal is a typed TLS
  failure rather than an HTTP end of input.

  Every carrier read runs on the caller's `Controls.hooks` and `Controls.clock`, and its bound is
  the caller's relative `Controls.readDeadline`, reduced by the absolute deadline's remainder and
  passed to the transport record's `recv`; the TCP record forwards it to the selected client's
  `recv?` — `LeanIn.Net.Tcp.PinnedClient.recv?` for the pinned client, `LeanIn.Net.Tcp.recv?` for
  the ordinary one — which reads at most 65536 bytes per call. The
  adapter reads no clock of its own: `Controls.deadlineAt`, when set, is an absolute instant on
  the caller's clock that caps each read by the time left before it, so a peer that stays inside
  every per-read bound still fails when the exchange passes that instant. The carrier's own
  relative wait is measured again on that clock when the carrier starts it, because the read may
  be dispatched some time after the adapter computed its bound: the wait is floored to whole
  milliseconds and capped by what is left of the absolute budget, and an instant already reached
  makes it immediate. A successful carrier read is measured against the same instant again before
  its bytes are returned: data whose read began before the instant but returned at or after it is
  reported as the typed deadline instead of being delivered.

  The exchange is pulled: `openStream` returns after the response head, and `Stream.read?` delivers
  body chunks and the trailer section in engine order. Completion yields `none`; a typed failure
  replaces every later pull.

  A `101 Switching Protocols` response ends at its head. When the stream's head is a `101`, call
  `Stream.takeover?` before any body pull: it hands back a `Takeover` holding the still-open
  carrier, the exact bytes already read after the head, and raw `read?`, `write`, and `close`
  operations. The carrier never carries another HTTP exchange after that handoff.

  The same carrier can carry sequential exchanges. `connect` opens it for one request's origin and
  `Connection.start` runs one exchange at a time over it, handing each exchange its own `Controls`.
  A start for a different origin is refused before any request byte is written. A connection
  carries one exchange at a time; a completed exchange leaves it reusable only when the request
  used keep-alive rendering and the response's own framing permits another exchange, so a response
  carrying `Connection: close` or a close-delimited body is never reused. `Connection.reusable?`
  reports that eligibility, and `Connection.close` releases a carrier with no exchange in flight. A
  release's TLS `close_notify` is best effort: `Connection.closeNote?` reports, after a successful
  close, that the notice did not reach the peer, while a failed carrier close is what
  `Connection.close` returns. `openStream` remains the one-shot route: it opens a carrier and
  starts one closing-mode exchange.
-/
import LeanIn.Async
import LeanIn.Net.Tcp
import LeanIn.Runtime.Blocking
import LeanIn.Task.Error
import Std.Sync.Mutex
import Tls
import Http.Client.Config
import Http.Engine
import Http.Wire.BodyAccumulator
import Http.Policy.Reuse
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.Refinement

namespace TransportLeanin

/-- This package's error channel. -/
abbrev EA := LeanIn.Task.EAsync Error

open Http

/-- The connection mode a request head is rendered with. A request carrying an `Upgrade` field is
rendered in the upgrade mode so the generated `Connection: Upgrade` field is written; every other
request keeps the caller's lifecycle mode. The carrier's own connection mode stays the caller's:
rendering an upgrade does not make the carrier close or stay open after a non-switching response. -/
private def requestHeadMode (request : Request) (connectionMode : Http.Wire.ConnectionMode) :
    Http.Wire.ConnectionMode :=
  if request.headers.any (fun header => header.nameEq "upgrade") then
    .upgrade
  else
    connectionMode

/-! ## Small lifts and the carrier seam -/

/-- An `IO` action that this adapter models as infallible. Native calls that can fail return an
`Except` and are handled at their own site instead. -/
private def liftIO {α : Type} (action : IO α) : EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

/-- Run a carrier computation and hand its result back as a value, so a typed `.deadline` can be
classified before it is folded into a read failure.

Mapping note: the hand-written CPS constructor
`⟨fun k ctx => action.step (fun result ctx' => k (.ok result) ctx') ctx⟩` is replaced by the library's
`EAsync.ofAsync` lift, which steps `action` in the caller's `Task.Ctx` verbatim and remaps only the
continuation's result into the outer channel. The lift is used rather than a machine `awaitOp` because a
carrier action may be owner-bound (`PinnedClient` operations compare the step's owner capability and
identity), and `awaitOp` synthesizes an ownerless context. -/
private def captureNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    EA (Except LeanIn.Net.Error α) :=
  LeanIn.Task.EAsync.ofAsync action

/-- Run a carrier computation on the `IO.Error` channel and hand its result back as a value, so
the ordinary client's send and close failures can be classified at their own sites.

Mapping note: the hand-written CPS constructor is replaced by `EAsync.ofAsync action`, which steps the
action in the caller's `Task.Ctx` verbatim and wraps only the result; no `awaitOp` context is
synthesized, so the step's cancellation token and routes stay the caller's own. -/
private def captureIOError {α : Type} (action : LeanIn.Task.EAsync IO.Error α) :
    EA (Except IO.Error α) :=
  LeanIn.Task.EAsync.ofAsync action

/-- A carrier failure's text, without re-classifying it. -/
private def netMessage : LeanIn.Net.Error → String
  | .connect message => message
  | .dns message => message
  | .deadline => "the carrier deadline expired"
  | .cancelled => "the carrier operation was cancelled"
  | .busy => "the carrier is already busy with another operation"
  | .closed => "the carrier is closed"
  | .io message => message

/-- A failure of one carrier operation, in the class of that operation. A cancelled operation keeps
its own text, so a caller's withdrawal is not reported as an expired budget. -/
private def netFailure (operation : String) : LeanIn.Net.Error → Error
  | .deadline => .connectFailed s!"{operation}: the deadline expired"
  | .cancelled => .connectFailed s!"{operation}: {netMessage .cancelled}"
  | .dns message => .resolveFailed message
  | .connect message => .connectFailed message
  | error => .connectFailed s!"{operation}: {netMessage error}"

/-- One carrier observation. `eof` is a clean plaintext end: for TLS it is the peer's
`close_notify`, never a bare transport close. -/
inductive RawRead where
  | data (bytes : ByteArray)
  | eof
  | stopped
  | deadline

/-- The engine input one carrier observation denotes. The approved seam is
`ReadSignal.toEngineInput`; this is the only production mapping from a carrier observation to an
`Http.Engine.Input`, so the pump does not restate the signal-to-input cases. -/
private def RawRead.toEngineInput : RawRead → Http.Engine.Input
  | .data bytes => ReadSignal.toEngineInput (.bytes bytes)
  | .eof => ReadSignal.toEngineInput .peerClosed
  | .stopped => ReadSignal.toEngineInput .cancelled
  | .deadline => ReadSignal.toEngineInput .deadline

/-- The byte-carrier record the exchange seam is built from: one bounded cancelable read, one
send-all write, and one release. Its outcome shapes are the TCP clients' own, and every stop and
absolute-deadline classification stays in the exchange seam above it, so any carrier satisfies the
same semantics. `Transport` is the byte carrier under this exchange seam; the session-level
whole-response `Http.Session.Transport` lives in the shared core. -/
structure Transport where
  /-- One cancelable bounded read, taking the exchange's controls, the clock to arm the wait on
  (the caller's clock with its wait re-measured against the absolute deadline), and the relative
  bound. `some (some bytes)` is data, `some none` a clean end, `none` a stop that won, and
  `.error .deadline` an expired bound. -/
  recv : Controls → LeanIn.Runtime.Clock → Option Std.Time.Millisecond.Offset →
    EA (Except LeanIn.Net.Error (Option (Option ByteArray)))
  /-- One send-all write of a buffer. -/
  send : ByteArray → EA Unit
  /-- Release the carrier. A thrown error is the carrier's own shutdown or close failure. -/
  close : Unit → EA Unit

/-- The carrier seam the engine pump drives. Each field is a function so every pull asks the
carrier for one more observation; the closure's state is the live socket and, for TLS, the
session. Reads and writes take the controls of the exchange that issues them, so a later exchange
on the same carrier is not bound to the stop token, read bound, or absolute deadline of the
first. -/
structure Link where
  read : Controls → Unit → EA RawRead
  write : Controls → ByteArray → EA Unit
  /-- Release the carrier. A thrown error is the carrier's own shutdown or close failure. The
  returned option is the release's note: `some error` means the carrier was released but its TLS
  `close_notify`, or the drain that sends it, failed; `none` means the notice was sent or none was
  attempted. The note lives in the closure, so a release that fails before the socket is closed
  still reports the note to the close that finally succeeds. -/
  close : Unit → EA (Option Error)

/-! ## The absolute exchange deadline -/

/-- What the caller's absolute exchange deadline leaves for a wait that has not started. -/
private inductive DeadlineState where
  /-- No absolute deadline is configured; the caller's relative bounds alone apply. -/
  | absent
  /-- The absolute instant has been reached or passed, so a wait must not start. -/
  | reached
  /-- The whole milliseconds left before the absolute instant, rounded down. A remainder smaller
  than one millisecond leaves zero, so the requested wait is never longer than the time left at the
  check. -/
  | pending (milliseconds : Nat)

/-- Measure `Controls.deadlineAt` against the caller's clock. The field is an instant on
`Controls.clock.now` rather than a duration, so each wait receives what is left from the current
reading and the instant is never restarted. The remainder is floored to whole milliseconds because
the carrier's wait takes that granularity: a ceiling could delay the failure past the instant, and
a zero remainder is left as zero rather than raised to a millisecond. With no absolute deadline
this reads no clock. -/
private def deadlineState (controls : Controls) : EA DeadlineState := do
  match controls.deadlineAt with
  | none => pure .absent
  | some instant =>
      let now ← liftIO controls.clock.now
      if now < instant then
        pure (.pending ((instant - now) / 1000000))
      else
        pure .reached

/-- Whether the caller's stop token is already set. A boundary that has already reached the
absolute instant reports a stop the caller has already requested as the cancellation, so the two
outcomes stay distinct. -/
private def stopSet (controls : Controls) : EA Bool :=
  liftIO (BaseIO.toIO (LeanIn.Task.Cancel.isSet controls.stop.token))

/-- A configured relative timeout reduced to the absolute deadline's remainder when that ends
sooner. -/
private def boundedTimeout (configured : Std.Time.Millisecond.Offset) (milliseconds : Nat) :
    Std.Time.Millisecond.Offset :=
  if configured.toInt ≤ (milliseconds : Int) then configured
  else Std.Time.Millisecond.Offset.ofNat milliseconds

/-- The relative bound one carrier read receives, from the caller's per-read bound and the
absolute deadline's remainder. Only called while a remainder exists. -/
private def boundedReadDeadline (controls : Controls) (milliseconds : Nat) :
    Std.Time.Millisecond.Offset :=
  match controls.readDeadline with
  | none => Std.Time.Millisecond.Offset.ofNat milliseconds
  | some relative => boundedTimeout relative milliseconds

/-- Wait on the caller's clock for at most `requested`, measured against the absolute `instant`
each time the wait is armed. The remainder is floored to the carrier's whole-millisecond
granularity, the requested wait is capped by it, and an instant already reached — or a remainder
below one millisecond — becomes an immediate wait; there is no one-millisecond minimum. A wait
shortened by the absolute budget is measured again when it wakes, so a clock that resumes it early
cannot turn the expiry into a later one, while a wake that leaves less than a whole millisecond is
not re-armed. -/
private partial def sleepBeforeDeadline (clock : LeanIn.Runtime.Clock) (instant : Nat)
    (requested : Std.Time.Millisecond.Offset) : LeanIn.Task.Async Unit := do
  let now ← clock.now
  let remaining := if now < instant then (instant - now) / 1000000 else 0
  let wait :=
    if remaining = 0 then Std.Time.Millisecond.Offset.ofNat 0
    else if requested.toInt ≤ (remaining : Int) then requested
    else Std.Time.Millisecond.Offset.ofNat remaining
  clock.sleep wait
  if wait.toInt < requested.toInt then
    let after ← clock.now
    let left := if after < instant then (instant - after) / 1000000 else 0
    if left > 0 then
      sleepBeforeDeadline clock instant requested
    else
      pure ()
  else
    pure ()

/-- The caller's clock with only its wait re-measured against the exchange's absolute deadline.
`now` and the scheduling operations remain the caller's own, and the wait helper reads and
delegates through the caller's clock rather than this wrapper, so no measurement or delegation
recurses. The read's own post-wake check classifies what the carrier returned against the same
clock. With no absolute deadline the caller's relative bound passes through unchanged. -/
private def deadlineClock (controls : Controls) : LeanIn.Runtime.Clock :=
  { controls.clock with
    sleep := fun requested =>
      match controls.deadlineAt with
      | none => controls.clock.sleep requested
      | some instant => sleepBeforeDeadline controls.clock instant requested }

/-- Refuse a boundary that has already reached the caller's absolute exchange deadline. A stop the
caller has already requested is reported as the cancellation it is. -/
private def requireBeforeDeadline (controls : Controls) : EA Unit := do
  match ← deadlineState controls with
  | .reached =>
      if ← stopSet controls then
        throw (.protocolFailed .cancelled)
      else
        throw (.protocolFailed .deadlineExpired)
  | _ => pure ()

/-- Refuse a boundary at which the caller has already signalled a stop, or an absolute deadline is
already reached. The deferred request-body source's `openReader` and `next` take no stop parameter,
so this check runs before either effect; a signalled stop is reported as the cancellation it is
even when no absolute deadline is configured. A stop that arrives while a callback runs cannot be
observed there, because those effects have no cancellation input. -/
private def requireBeforeSource (controls : Controls) : EA Unit := do
  if ← stopSet controls then
    throw (.protocolFailed .cancelled)
  match ← deadlineState controls with
  | .reached => throw (.protocolFailed .deadlineExpired)
  | _ => pure ()

/-! ## TCP operations -/

/-- One cancelable transport read under an explicit relative bound. A stop reports `.stopped`; an
expired bound reports `.deadline`; a raw end reports `.eof`. The carrier consumes nothing when the
stop or the bound wins. The transport's `recv` takes only a relative bound and the TCP record reads
at most 65536 bytes, and already-buffered data can win its race even when the bound has expired, so
a successful read that returns bytes re-reads the caller's clock: once the absolute instant is
reached the caller receives the typed deadline, not the late bytes. The carrier's own wait is
measured against that instant again when it arms, through `deadlineClock`, so a bound computed
before a delayed dispatch cannot extend the expiry past the instant. -/
private def readTransportBound (transport : Transport) (controls : Controls)
    (deadline : Option Std.Time.Millisecond.Offset) : EA RawRead := do
  match ← transport.recv controls (deadlineClock controls) deadline with
  | .ok (some (some bytes)) =>
      match ← deadlineState controls with
      | .reached =>
          if ← stopSet controls then pure .stopped else pure .deadline
      | _ => pure (.data bytes)
  | .ok (some none) => pure .eof
  | .ok none => pure .stopped
  | .error .deadline => pure .deadline
  | .error error => throw (.receiveFailed (netMessage error))

/-- One cancelable transport read on the caller's hooks and clock. A stop reports `.stopped`; an
expired read bound or a reached absolute exchange deadline reports `.deadline`; a raw end reports
`.eof`. The bound is relative and applies to this read alone: it is the caller's `readDeadline` and
the floored whole-millisecond remainder of the time left before `deadlineAt`, whichever ends
sooner. A deadline already reached is refused without a carrier read, and a successful read is
measured again after it returns, so a byte already buffered when the instant passes is reported as
the deadline rather than delivered. -/
private def readTransport (transport : Transport) (controls : Controls) : EA RawRead := do
  match ← deadlineState controls with
  | .reached =>
      if ← stopSet controls then pure .stopped else pure .deadline
  | .absent => readTransportBound transport controls controls.readDeadline
  | .pending milliseconds =>
      readTransportBound transport controls (some (boundedReadDeadline controls milliseconds))

/-- Send one buffer over the transport. -/
private def writeTransport (transport : Transport) (bytes : ByteArray) :
    EA Unit := do
  if bytes.isEmpty then
    pure ()
  else
    transport.send bytes

/-- The package's one PinnedClient teardown seam.

The pinned LeanIn v0.34.1 surface has no foreign close and no cancel: its close is owner-only and no
write is abortable, so the supported teardown is this owner-lane close, and it must be issued on
the carrier that connected the handle. Every release in this package — a connect that failed or
missed the absolute deadline, an exchange or stream failure, a takeover, and a pooled carrier's
close — reaches the handle through this definition, so a runtime that later offers a foreign close
or cancel changes here and nowhere else. -/
private def closePinned (client : LeanIn.Net.Tcp.PinnedClient) : EA Unit := do
  match ← captureNet (LeanIn.Net.Tcp.PinnedClient.close client) with
  | .ok () => pure ()
  | .error error => throw (.cleanupFailed (netMessage error))

/-- The pinned client as the byte-carrier record the exchange seam is built from. Its read and
write keep the pinned handle's own operations and error classification, and its release reaches the
package's one pinned teardown seam, `closePinned`. -/
private def tcpTransport (client : LeanIn.Net.Tcp.PinnedClient) : Transport :=
  { recv := fun controls clock deadline =>
      captureNet
        (LeanIn.Net.Tcp.PinnedClient.recv? client controls.hooks clock controls.stop deadline)
    send := fun bytes => do
      match ← captureNet (LeanIn.Net.Tcp.PinnedClient.sendAll client #[bytes]) with
      | .ok () => pure ()
      | .error error => throw (.sendFailed (netMessage error))
    close := fun () => closePinned client }

/-- A release failure's own text, without its class prefix, so it is reported beside the failure
that caused the release instead of reading as two nested cleanup failures. -/
private def cleanupDetail : Error → String
  | .cleanupFailed detail => detail
  | error => toString error

/-- Release the pinned client, returning the failure as a value instead of raising it, so a caller
that has already failed can report both that failure and this release. -/
private def tryClosePinned (client : LeanIn.Net.Tcp.PinnedClient) : EA (Option Error) := do
  try
    closePinned client
    pure none
  catch error => pure (some error)

/-- Release the transport, returning the failure as a value instead of raising it, so a caller that
has already failed can report both that failure and this release. -/
private def tryCloseTransport (transport : Transport) : EA (Option Error) := do
  try
    transport.close ()
    pure none
  catch error => pure (some error)

/-- The failure to report when releasing the carrier fails while another failure is being
reported: the original failure and the release failure are both named. -/
private def releaseFailure (primary cleanup : Error) : Error :=
  .cleanupFailed s!"{toString primary}; releasing the carrier failed: {cleanupDetail cleanup}"

/-! ## The ordinary client -/

/-- Release an ordinary client, raising the failure on this adapter's typed channel. Unlike the
pinned teardown, the ordinary client's close is not owner-lane: any step that holds the carrier
can release it. -/
private def closeUnpinned (client : LeanIn.Net.Tcp.Client) : EA Unit := do
  match ← captureIOError (LeanIn.Net.Tcp.close client) with
  | .ok () => pure ()
  | .error error => throw (.cleanupFailed error.toString)

/-- Release the ordinary client, returning the failure as a value instead of raising it, so a
caller that has already failed can report both that failure and this release. -/
private def tryCloseUnpinned (client : LeanIn.Net.Tcp.Client) : EA (Option Error) := do
  try
    closeUnpinned client
    pure none
  catch error => pure (some error)

/-- The ordinary client as the byte-carrier record the exchange seam is built from. Its read
keeps the ordinary client's own outcome shapes — data, a clean end, a stop that won, an expired
bound — exactly the shapes the pinned record maps, so every stop and absolute-deadline
classification above the record is unchanged. Its send and release run on the ordinary client's
`IO.Error` channel and classify onto this adapter's typed send and cleanup outcomes. -/
private def tcpTransportUnpinned (client : LeanIn.Net.Tcp.Client) : Transport :=
  { recv := fun controls clock deadline =>
      captureNet
        (LeanIn.Net.Tcp.recv? client controls.hooks clock controls.stop deadline)
    send := fun bytes => do
      match ← captureIOError (LeanIn.Net.Tcp.sendAll client #[bytes]) with
      | .ok () => pure ()
      | .error error => throw (.sendFailed error.toString)
    close := fun () => closeUnpinned client }

/-! ## The host connect on the pinned client -/

/-- What one host resolution reported to the connect that started it. -/
private inductive HostResolution where
  /-- The resolver answered with these addresses, in the order they should be tried. -/
  | addresses (records : Array Std.Net.SocketAddress)
  /-- The resolver refused the lookup; the message is the resolver's own. -/
  | failed (message : String)
  /-- This runtime's loop could not run the lookup. -/
  | local (message : String)
  /-- The connect's total budget expired before the lookup answered. -/
  | expired

/-- Resolve the host once through the configured resolver (`Config.resolver`). The lookup runs
under this computation's own cancellation token, so the connect's budget can withdraw it, and the
completion is delivered on the route the connect's carrier owns. -/
private def resolveHostStep (resolver : LeanIn.Net.Resolver) (host : String) (port : UInt16) :
    LeanIn.Task.Async HostResolution := do
  match ← resolver.resolve host port.toNat with
  | .ok records => pure (.addresses (records.map fun record => record.address))
  | .error (.failed message) => pure (.failed message)
  | .error (.local message) => pure (.local message)

/-- Run one participant of the resolution race on the compiled item guard: await the caller-supplied
program through `LeanIn.Async.awaitOp` on the shared push and return its value.

Mapping note: the hand-written CPS item guard is replaced by this compiled `async def`
participant, whose awaited program is guarded by LeanIn's compiled item guard. A raw `IO.Error`
thrown by the program's first step or by an item pushed through its context routes reaches the
machine failure channel once, so the machine entry delivers it as the spawned child's `.error`
value and stock `Task.Async.spawn` settles the child's handle through `Task.settleCompleted`
before the race's select can return. The awaited program keeps the spawned child's own
cancellation token and ambient/identity fields; its pushed items use the guard's wrapped
`resume`, `routeAt` and `resumeShared` routes over the shared push, with `ownerWake` at the
guard's `none` so a channel wake falls back to the guarded shared route. -/
private async def settleAsDataMachine (u : Unit) (α : Type)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (program : LeanIn.Task.Async α) : α := do
  let _unused := u
  let value : α := await (LeanIn.Async.awaitOp push program)
  return value

/-- Bind a fired race child's context into the compiled participant's awaited program.

The thin one-purpose adapter runs `program.step` under the guard's wrapped context with the
spawned child's own cancellation token and ambient/identity fields copied, so cancellation
observers, registered cleanups, and a default resolver's submitted-owner token stay bound to
the child. Its `resume`, `routeAt` and `resumeShared` routes come from the compiled guard over
the shared push, so every pushed item's raw throw reaches the machine failure channel;
`ownerWake` is the guard context's `none`, keeping a channel wake on the guarded shared route. -/
private def settleAsData {α : Type} (program : LeanIn.Task.Async α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx =>
    let guarded : LeanIn.Task.Async α :=
      ⟨fun k' guardCtx =>
        program.step k' { ctx with
          resume := guardCtx.resume
          routeAt := guardCtx.routeAt
          resumeShared := guardCtx.resumeShared
          ownerWake := guardCtx.ownerWake }⟩
    (settleAsDataMachine () α ctx.resumeShared guarded).step k ctx⟩

/-- Which participant of the resolution race won: the lookup or the connect's deadline. -/
private inductive RaceWinner (α : Type) where
  | resolution (outcome : Except IO.Error α)
  | deadline (outcome : Except IO.Error α)

/-- The resolution race on the machine-await composition: awaits `Runtime.select` over the two child
`Task.Join` cells through `awaitOp` on the caller's shared push, maps the winning arm to its race index
and outcome, cancels the loser through `Leaf.cancel` with the caller-supplied cancelled value, and awaits
the loser's handle so both cells are settled before returning.

Mapping note: the CPS `Leaf.race` composition (a `Task.select` over both handles followed by
`Leaf.cancel` of each loser) is replaced by a compiled machine whose select is `Runtime.select` over two
`SelectArm.cell` arms; `Runtime.select` withdraws only its own losing arm registrations, so the loser's
cancellation is caller-owned (`Leaf.cancel`), and the loser's value stays readable through its
`Task.Join` cell. The machine's awaits go through `awaitOp` on the shared route; the child spawns remain in
`raceChildren` so the children keep the caller's step context, while `settleAsData` runs each child program
through the compiled item guard with the spawned child's cancellation token, ambient local state, and
identity fields preserved and its pushed items routed through the guarded shared push. -/
private async def raceResolutionMachine (u : Unit) (α : Type)
    (push : LeanIn.Task.Item → BaseIO Unit) (hooks : LeanIn.Runtime.Hooks) (cancelled : α)
    (resolutionHandle : LeanIn.Task.Task (Except IO.Error α))
    (deadlineHandle : LeanIn.Task.Task (Except IO.Error α)) :
    Nat × Except IO.Error α := do
  let _unused := u
  let chosen : RaceWinner α :=
    await (LeanIn.Async.awaitOp push
      (LeanIn.Runtime.select
        (LeanIn.Runtime.SelectArm.cell resolutionHandle.cell RaceWinner.resolution)
        [LeanIn.Runtime.SelectArm.cell deadlineHandle.cell RaceWinner.deadline]))
  let result : Nat × Except IO.Error α :=
    match chosen with
    | .resolution outcome => (0, outcome)
    | .deadline outcome => (1, outcome)
  let loser : LeanIn.Task.Task (Except IO.Error α) :=
    if result.1 == 0 then deadlineHandle else resolutionHandle
  LeanIn.Runtime.Leaf.cancel hooks loser push (.ok cancelled)
  let loserOutcome : Except IO.Error α :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.await loser))
  let _used := loserOutcome
  return result

/-- Spawn both participants of the resolution race, race them on the machine-await composition, and wait
for the cancelled loser's handle before returning, together with both handles.

The race runs over `Except IO.Error α`, so a child's thrown `IO.Error` is its value and its handle settles.
`raceResolutionMachine` selects the winner, cancels the loser through `Leaf.cancel`/`Task.cancelCore`, and
only after that cancellation awaits the loser's handle, so the caller returns with both cells settled. The
children are parameters, so the race can be driven with injected computations; `connectPinnedHost` passes
the lookup and the live sleep. -/
private def raceChildren {α : Type} (hooks : LeanIn.Runtime.Hooks) (cancelled : α)
    (resolution deadline : LeanIn.Task.Async α) :
    LeanIn.Task.Async (LeanIn.Task.Task (Except IO.Error α) ×
      LeanIn.Task.Task (Except IO.Error α) × (Nat × Except IO.Error α)) := do
  let resolutionHandle ← LeanIn.Task.Async.spawn (settleAsData resolution)
  let deadlineHandle ← LeanIn.Task.Async.spawn (settleAsData deadline)
  let push ← LeanIn.Task.Async.resumeShared
  let result? ←
    raceResolutionMachine () α push hooks cancelled resolutionHandle deadlineHandle
  match result? with
  | .ok result => pure (resolutionHandle, deadlineHandle, result)
  | .error error => LeanIn.Task.Async.ofIO (throw error)

/-- Race the lookup against the connect's deadline and return the winner's outcome.

The winner's outcome is the race's value; the loser's cancellation and settlement are completed by
`raceChildren` before this returns.

Mapping note: the CPS `Leaf.race` step is replaced by `raceResolutionMachine`, a compiled machine that
awaits `Runtime.select` over the two child `Task.Join` cells and owns the loser cancellation and
settlement. -/
private def raceResolution (hooks : LeanIn.Runtime.Hooks)
    (resolution deadline : LeanIn.Task.Async HostResolution) :
    LeanIn.Task.Async (Nat × Except IO.Error HostResolution) := do
  let (_, _, result) ← raceChildren hooks HostResolution.expired resolution deadline
  pure result

/-- An `IO` action on the carrier's error channel. The task layer's own lift is for
`EAsync IO.Error`, so this channel spells it out. -/
private def liftNetIO {α : Type} (action : IO α) : LeanIn.Task.EAsync LeanIn.Net.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

/-- End a computation with a raw `IO.Error` rather than a typed constructor.

The carrier channel carries `LeanIn.Net.Error`, so a failure from one of the resolution children cannot
ride it as itself. This throws the error from the step instead: the shared bridge wraps every item of the
program it drives and publishes the original error to the calling thread, while the owner route raises it on
the thread that drove the step.

Mapping note: the CPS constructor `⟨fun _ _ => throw error⟩` is replaced by
`EAsync.ofAsync (Async.ofIO (throw error))`; the IO lift throws out of the step exactly as the CPS form
did, keeping the raw `IO.Error` off the typed error channel. -/
private def throwIO {ε α : Type} (error : IO.Error) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (throw error))

/-- The connect's whole-millisecond total budget, clamped the way the pinned connect clamps the
per-attempt bound it receives. -/
private def budgetMilliseconds (timeout : Std.Time.Millisecond.Offset) : Nat :=
  let requested := timeout.toInt
  if requested <= 0 then 0 else requested.toNat.min 0xFFFFFFFF

/-- The identity the pinned carrier compares: the executing executor's opaque token and the worker
index it runs on. Both are read from one context, so neither can be paired with the other's origin,
and `none` is a step that owns no carrier, which the pinned surface refuses. The token cannot be
derived from the index, though a caller can write the worker fields, so the pair is scheduling
metadata rather than a capability and is only ever compared with the identity a step itself
recorded. -/
private structure OwnerIdentity where
  token : LeanIn.Sched.Executor.OwnerToken
  worker : Nat

/-- The executing step's owner identity, read at that step.

Kept in CPS form: public `Task.Async.currentOwnerLane?`/`worker?` observations exist at pinned LeanIn
v0.34.1, but a generic machine's `awaitOp` (and direct `LeanIn.Async.awaitOp`) synthesizes an
ownerless context, so a generic machine body cannot read the owner identity this step recorded;
carried pinned-body awaits lower through `(PinnedConn.route c).awaitOp` with the per-run bound
owner-lane context. This CPS step read remains the route's owner-identity read. Flip when LeanIn
ships a machine-awaitable current-step identity read or a context-preserving await. -/
private def stepOwner? : LeanIn.Task.Async (Option OwnerIdentity) :=
  ⟨fun k ctx =>
    k (match ctx.executorToken, ctx.worker? with
      | some token, some worker => some ⟨token, worker⟩
      | _, _ => none) ctx⟩

/-- Whether `running` is `stored`: the same executor identity and the same worker index. A foreign
executor's worker `0` and an unbound step both count as foreign. -/
private def ownerMatches (stored running : Option OwnerIdentity) : Bool :=
  match stored, running with
  | some stored, some running =>
      LeanIn.Sched.Executor.OwnerToken.same stored.token running.token &&
        stored.worker == running.worker
  | _, _ => false

/-- Connect to the URL's authority on a `PinnedClient`, preserving the established host connect.

The lookup runs once through the configured resolver (`Config.resolver`) and is raced against one
live total-budget timer started before it; a lookup the budget cancels is a deadline, not a caller
cancellation. A raw `IO.Error` from either racer settles as that child's value, so the race cancels
the loser and the error is rethrown from this computation's step instead of escaping the worker
that ran the child.
The resolved addresses are then tried in resolver order, each with what is left of that same budget,
and the address's own connect timer is the pinned connect's: a per-attempt expiry is a deadline,
a refused attempt moves to the next address, and the last failure is what is reported when none
connects. The connect-order contracts pin that this route resolves through `Config.resolver` and
tries the returned addresses in resolver order with failover to a serving address. Per-address
budget accounting is LeanIn's PHC scenario. The handle's owner is the carrier step that ran this
connect, so every later read, write and close must come back to that same owner. -/
private def connectPinnedHost (resolver : LeanIn.Net.Resolver) (host : String) (port : UInt16)
    (timeout : Std.Time.Millisecond.Offset) :
    LeanIn.Task.EAsync LeanIn.Net.Error (LeanIn.Net.Tcp.PinnedClient × Option OwnerIdentity) := do
  let hooks ← liftNetIO LeanIn.Runtime.Hooks.new
  let started ← liftNetIO IO.monoNanosNow
  let requested := budgetMilliseconds timeout
  let total := requested * 1000000
  let lookup := resolveHostStep resolver host port
  let limit : LeanIn.Task.Async HostResolution := do
    let _ ← (LeanIn.Runtime.Clock.live hooks).sleep
      (Std.Time.Millisecond.Offset.ofNat requested)
    pure HostResolution.expired
  let (winner, outcome) ←
    LeanIn.Task.EAsync.ofAsync (raceResolution hooks lookup limit)
  let addresses ←
    match winner, outcome with
    | 0, .ok (.addresses addresses) => pure addresses
    | 0, .ok (.failed message) => throw (.dns message)
    | 0, .ok (.local message) => throw (.io message)
    | _, .error error => throwIO error
    | _, _ => throw .deadline
  if addresses.isEmpty then
    throw (.dns s!"the resolver returned no addresses for {host}")
  let mut last : Option LeanIn.Net.Error := none
  for address in addresses.toList do
    let now ← liftNetIO IO.monoNanosNow
    let spent := now - started
    if spent >= total then throw .deadline
    let remaining := total - spent
    let milliseconds := (remaining / 1000000).max 1
    let attempt : Except LeanIn.Net.Error (LeanIn.Net.Tcp.PinnedClient × Option OwnerIdentity) ←
      try
        let owner ← LeanIn.Task.EAsync.ofAsync stepOwner?
        let client ← LeanIn.Net.Tcp.PinnedClient.connect address
          (Std.Time.Millisecond.Offset.ofNat milliseconds)
        pure (.ok (client, owner))
      catch error => pure (.error error)
    match attempt with
    | .ok (client, owner) => return (client, owner)
    | .error .deadline => throw .deadline
    | .error error => last := some error
  throw (last.getD (.connect s!"no address of {host} connected"))

/-- Connect the URL's authority under the configured connect timeout, further bounded by the time
left before the caller's absolute exchange deadline. The connect is not raced against the caller's
stop token or read bound. It resolves once through the configured resolver (`Config.resolver`) and
tries the returned addresses in the resolver's order under one live total budget measured from
before the lookup; the lookup's own race retires that budget's timer when it settles, so a
caller-owned carrier loop carries no live wheel entry into a later harness-clock arm. A deadline
already reached refuses the connect before it starts, and is checked once more after the carrier
is open because the connect itself cannot be preempted. That arrangement is the adapter's intended
implementation policy. The connect-order contracts pin that this route resolves through
`Config.resolver` and tries the returned addresses in resolver order with failover to a serving
address. Per-address budget accounting is LeanIn's PHC scenario. -/
private def connectClient (config : Config) (url : Url) (port : UInt16)
    (controls : Controls) : EA (LeanIn.Net.Tcp.PinnedClient × Option OwnerIdentity) := do
  match ← deadlineState controls with
  | .reached => throw (.connectFailed "connect: the deadline expired")
  | state =>
      let timeout :=
        match state with
        | .absent => config.connectTimeout
        | .pending milliseconds => boundedTimeout config.connectTimeout milliseconds
        | .reached => config.connectTimeout -- refused by the branch above
      match ← captureNet (connectPinnedHost config.resolver url.host port timeout) with
      | .error error => throw (netFailure "connect" error)
      | .ok (client, owner) =>
          match ← deadlineState controls with
          | .reached =>
              match ← tryClosePinned client with
              | none => throw (.connectFailed "connect: the deadline expired")
              | some cleanup =>
                  throw (releaseFailure (.connectFailed "connect: the deadline expired") cleanup)
          | _ => pure (client, owner)

/-- Connect the URL's authority on the ordinary client under the configured connect timeout,
further bounded by the time left before the caller's absolute exchange deadline, exactly as the
pinned connect bounds its own. The caller's clock drives the connect budget — including every
resolution and attempt timer — so a deterministic caller decides the host budget instead of a
live clock; the typed outcomes are the pinned connect's: a lookup failure is a resolver failure,
an expired budget or attempt is a deadline, and the last refused attempt is what is reported when
none connects. A deadline already reached refuses the connect before it starts, and is checked
once more after the carrier is open, releasing the client through the ordinary close when the
instant was reached in between. The connect is not raced against the caller's stop token or read
bound, the same as the pinned connect. -/
private def connectClientUnpinned (config : Config) (url : Url) (port : UInt16)
    (controls : Controls) : EA LeanIn.Net.Tcp.Client := do
  match ← deadlineState controls with
  | .reached => throw (.connectFailed "connect: the deadline expired")
  | state =>
      let timeout :=
        match state with
        | .absent => config.connectTimeout
        | .pending milliseconds => boundedTimeout config.connectTimeout milliseconds
        | .reached => config.connectTimeout -- refused by the branch above
      match ← captureNet
          (LeanIn.Net.Tcp.connectHostWithClock url.host port controls.clock timeout
            config.resolver) with
      | .error error => throw (netFailure "connect" error)
      | .ok client =>
          match ← deadlineState controls with
          | .reached =>
              match ← tryCloseUnpinned client with
              | none => throw (.connectFailed "connect: the deadline expired")
              | some cleanup =>
                  throw (releaseFailure (.connectFailed "connect: the deadline expired") cleanup)
          | _ => pure client

/-! ## The plain carrier -/

/-- A plain HTTP carrier over a transport record. The close is idempotent here, because both an
explicit `Stream.close` and the release after a typed failure can reach it. -/
private def plainLink (transport : Transport) : IO Link := do
  let closed ← IO.mkRef false
  let link : Link :=
    { read := fun controls () => readTransport transport controls
      write := fun _ bytes => writeTransport transport bytes
      close := fun () => do
        unless ← liftIO closed.get do
          transport.close ()
          liftIO (closed.set true)
        pure none }
  return link

/-! ## The TLS carrier -/

/-- The session's plaintext read bound. `Tls.Session.read` applies its own ceiling; this keeps the
requested chunk within the configured read geometry. -/
private def tlsReadBound (config : Config) : Nat :=
  config.recvChunkSize.toNat

/-- Drain every ciphertext array the session wants sent, in order. -/
private partial def drainOutput (session : Tls.Session) (transport : Transport)
    (fuel : Nat) : EA Unit := do
  if fuel = 0 then
    throw (.sendFailed "the TLS session kept producing ciphertext")
  else
    let bytes ← liftIO (Tls.Session.takeOutput session)
    if bytes.isEmpty then
      pure ()
    else do
      writeTransport transport bytes
      drainOutput session transport (fuel - 1)

/-- Report the transport's end to the session, once, after every received byte was fed. -/
private def notifyInputEof (session : Tls.Session) (ended : IO.Ref Bool) : IO Unit := do
  unless ← ended.get do
    ended.set true
    Tls.Session.inputEof session

/-- One non-blocking handshake step, with its queued output drained after every call. A raw end
is reported to the session and the step is retried, so the session classifies a truncation
instead of this adapter inventing an end of input. -/
private partial def handshakeLoop (session : Tls.Session) (transport : Transport)
    (controls : Controls) (ended : IO.Ref Bool) (fuel : Nat) : EA Unit := do
  if fuel = 0 then
    throw (.tlsFailed .handshake)
  else
    requireBeforeDeadline controls
    match ← liftIO (Tls.Session.handshake session) with
    | .error error => throw (.tlsFailed error)
    | .ok step =>
        drainOutput session transport fuel
        match step with
        | .complete => pure ()
        | .wantOutput => handshakeLoop session transport controls ended (fuel - 1)
        | .wantInput =>
            match ← readTransport transport controls with
            | .data bytes =>
                match ← liftIO (Tls.Session.feed session bytes) with
                | .error error => throw (.tlsFailed error)
                | .ok () => handshakeLoop session transport controls ended (fuel - 1)
            | .eof =>
                liftIO (notifyInputEof session ended)
                handshakeLoop session transport controls ended (fuel - 1)
            | .stopped => throw (.protocolFailed .cancelled)
            | .deadline => throw (.protocolFailed .deadlineExpired)

/-- Read plaintext through the session. `eof` is the peer's `close_notify`; a transport end is fed
to `inputEof` and the session's answer is what this reports, so `.truncated` never becomes an HTTP
end of input. The session may answer from plaintext it already decrypted, so the absolute exchange
deadline is checked before each session read as well as inside the carrier read: data that the
session buffered before the instant is not delivered past it. -/
private partial def tlsRead (session : Tls.Session) (transport : Transport)
    (config : Config) (controls : Controls) (ended : IO.Ref Bool)
    (fuel : Nat) : EA RawRead := do
  if fuel = 0 then
    throw (.receiveFailed "the TLS session kept asking for input without producing plaintext")
  else
    requireBeforeDeadline controls
    drainOutput session transport fuel
    match ← liftIO (Tls.Session.read session (tlsReadBound config)) with
    | .error error => throw (.tlsFailed error)
    | .ok (.data bytes) => pure (.data bytes)
    | .ok .eof => pure .eof
    | .ok .wantWrite => tlsRead session transport config controls ended (fuel - 1)
    | .ok .wantRead =>
        match ← readTransport transport controls with
        | .data bytes =>
            match ← liftIO (Tls.Session.feed session bytes) with
            | .error error => throw (.tlsFailed error)
            | .ok () => tlsRead session transport config controls ended (fuel - 1)
        | .eof =>
            liftIO (notifyInputEof session ended)
            tlsRead session transport config controls ended (fuel - 1)
        | .stopped => pure .stopped
        | .deadline => pure .deadline

/-- Write plaintext through the session, resuming at the accepted byte count and draining the
session's output after every step.

The `.wantRead` branch is defensive with the pinned session: renegotiation is disabled, a TLS 1.3
KeyUpdate is processed on a read, and the bridge maps a terminal write failure to a session error,
so no peer input reaches a `.wantRead` write today and no fixture exercises the branch. It stays
so that a session which does ask for input during a write is still classified correctly. -/
private partial def tlsWrite (session : Tls.Session) (transport : Transport)
    (controls : Controls) (ended : IO.Ref Bool) (plaintext : ByteArray)
    (offset : Nat) (fuel : Nat) : EA Unit := do
  if offset >= plaintext.size then
    drainOutput session transport fuel
  else if fuel = 0 then
    throw (.sendFailed "the TLS session kept refusing the payload")
  else
    match ← liftIO (Tls.Session.write session plaintext (USize.ofNat offset)) with
    | .error error => throw (.tlsFailed error)
    | .ok (.written count) =>
        drainOutput session transport fuel
        let accepted := count.toNat
        if accepted = 0 then
          throw (.sendFailed "the TLS session accepted no payload byte")
        else
          tlsWrite session transport controls ended plaintext
            (offset + accepted) (fuel - 1)
    | .ok .wantWrite =>
        drainOutput session transport fuel
        tlsWrite session transport controls ended plaintext offset (fuel - 1)
    | .ok .wantRead =>
        match ← readTransport transport controls with
        | .data bytes =>
            match ← liftIO (Tls.Session.feed session bytes) with
            | .error error => throw (.tlsFailed error)
            | .ok () =>
                tlsWrite session transport controls ended plaintext offset (fuel - 1)
        | .eof =>
            liftIO (notifyInputEof session ended)
            tlsWrite session transport controls ended plaintext offset (fuel - 1)
        | .stopped => throw (.protocolFailed .cancelled)
        | .deadline => throw (.protocolFailed .deadlineExpired)

/-- Start this side's close, send its queued output, and release the session.

The close notice is best effort: once the response is complete, a peer that has already closed its
side cannot accept another record, and that is not a response failure. A shutdown or drain failure
is returned as this release's note instead of being raised, so the session is still freed and the
caller still releases the socket: the carrier's own close is what a close reports. The note covers
both the session refusing further output after a failed exchange and the queued notice not
reaching the peer. Releasing the session is separate from closing the socket: once
`Tls.Session.free` has run, a retried close skips the shutdown and the output drain, because a
freed session cannot accept another of either. -/
private def releaseTls (session : Tls.Session) (transport : Transport)
    (fuel : Nat) : EA (Option Error) := do
  let started : Except Error (Option Tls.ShutdownOutcome) ←
    try
      pure (.ok (some (← liftIO (Tls.Session.shutdown session))))
    catch e =>
      pure (.error (.sendFailed s!"starting the TLS close: {e}"))
  let note ←
    match started with
    | .error error => pure (some error)
    | .ok none => pure none
    | .ok (some .refused) =>
        -- The session produced no close_notify; the record layer refused the alert.
        pure (some (.tlsFailed .record))
    | .ok (some .queued) | .ok (some .wantRead) | .ok (some .wantWrite) =>
        try
          drainOutput session transport fuel
          pure none
        catch error => pure (some error)
  liftIO (Tls.Session.free session)
  pure note

/-- Build the TLS carrier `Link` over an already-verified session and its transport. The release
queues this side's `close_notify` when it has not been released yet, frees the session once, and
then closes the transport; the returned note is the TLS release note. -/
private def tlsLinkOf (session : Tls.Session) (transport : Transport) (config : Config)
    (ended : IO.Ref Bool) : IO Link := do
  let closed ← IO.mkRef false
  let sessionReleased ← IO.mkRef false
  let note ← IO.mkRef (none : Option Error)
  pure
    { read := fun controls () => tlsRead session transport config controls ended 1048576
      write := fun controls bytes =>
        tlsWrite session transport controls ended bytes 0 1048576
      close := fun () => do
        unless ← liftIO closed.get do
          unless ← liftIO sessionReleased.get do
            liftIO (note.set (← releaseTls session transport 1048576))
            liftIO (sessionReleased.set true)
          transport.close ()
          liftIO (closed.set true)
        liftIO (note.get) }

/-- Create the verified TLS session for `url` over `transport` and drive its handshake to
completion under `controls`, freeing the session and closing the transport on every failure. -/
private def openTlsSession (config : Config) (url : Url) (transport : Transport)
    (controls : Controls) : EA (Tls.Session × IO.Ref Bool) := do
  let ended ← liftIO (IO.mkRef false)
  let session ←
    match ← liftIO (Tls.Session.new {
        host := config.tlsVerificationHost url.host
        caFile := config.caFile
        clientCertFile := config.tlsClientCertFile
        clientKeyFile := config.tlsClientKeyFile
        alpn := config.tlsAlpn }) with
    | .error error =>
        match ← tryCloseTransport transport with
        | none => throw (.tlsFailed error)
        | some cleanup => throw (releaseFailure (.tlsFailed error) cleanup)
    | .ok session => pure session
  try
    handshakeLoop session transport controls ended 1048576
    pure (session, ended)
  catch error =>
    liftIO (Tls.Session.free session)
    match ← tryCloseTransport transport with
    | none => throw error
    | some cleanup => throw (releaseFailure error cleanup)

/-- Upgrade the transport to a verified TLS session and return the TLS carrier. A refused chain or
name, an unsupported protocol, a truncation, and every other typed failure while the session is
established are reported as they occurred; no field in this adapter can disable verification. Every
failure path here releases the transport, and a release that itself fails is reported as
`cleanupFailed` naming both failures. -/
private def tlsLink (transport : Transport) (config : Config) (url : Url)
    (controls : Controls) : EA Link := do
  let (session, ended) ← openTlsSession config url transport controls
  try
    let selected ← liftIO (Tls.Session.negotiatedAlpn session)
    match selected with
    | none => pure ()
    | some protocol =>
        if protocol == "http/1.1" then pure ()
        else throw (.unsupportedAlpn protocol)
    liftIO (tlsLinkOf session transport config ended)
  catch error =>
    liftIO (Tls.Session.free session)
    match ← tryCloseTransport transport with
    | none => throw error
    | some cleanup => throw (releaseFailure error cleanup)

/-! ## The connection -/

/-- The origin a carrier is bound to: the lowercased scheme, the lowercased host, and the
effective port. The carrier's connection and, for `https`, its certificate verification are for
this origin alone, so a further exchange must name the same origin. -/
private structure Origin where
  scheme : String
  host : String
  port : UInt16

namespace Origin

private def ofRequest (scheme : String) (request : Request) (port : UInt16) : Origin :=
  { scheme, host := request.url.host.toLower, port }

private def describe (origin : Origin) : String :=
  s!"{origin.scheme}://{origin.host}:{origin.port.toNat}"

/-- Whether a request, with its scheme already lowercased and its effective port resolved, names
the same origin. -/
private def isSameOrigin (origin : Origin) (scheme : String) (request : Request)
    (port : UInt16) : Bool :=
  origin.scheme == scheme && origin.host == request.url.host.toLower && origin.port == port

end Origin

/-- The mutable disposition of one carrier, guarded by its connection's mutex. The reservation is
taken atomically before the first asynchronous carrier operation, so two starts cannot both believe
the carrier is idle and a close cannot enter while a start or stream owns it. `generation` names the
exchange that holds the claim, so a stream whose generation was superseded never touches a later
exchange's carrier. -/
private structure CarrierState where
  /-- The carrier's close has completed successfully. Only a close whose `Link` release returned
  sets this, so a failed close stays retryable. -/
  closed : Bool := false
  /-- A caller has reserved the carrier's single close and is releasing the `Link`. While set, no
  exchange may start and no other caller may release the carrier. -/
  closing : Bool := false
  /-- Whether the last completed exchange left the carrier eligible for another exchange. -/
  reusable : Bool := true
  /-- Whether an exchange is being consumed; the carrier holds at most one at a time. -/
  inFlight : Bool := false
  /-- The exchange that currently holds, or most recently held, the claim. -/
  generation : Nat := 0

/-- The representation of one open carrier: the `Link` built from the transport record and, for
`https`, its verified TLS session; the configuration and origin it was opened for; and the guarded
disposition every start, stream transition and close consults. -/
private structure ConnectionImpl where
  link : Link
  config : Config
  /-- The origin the carrier was opened for. -/
  origin : Origin
  /-- The step that opened the carrier, exactly as the pinned handle records it; `none` for an
  unpinned carrier, which no step owns. For an owner-bound carrier `Connection.close` admits only
  this step, and a foreign or unbound caller is refused before the disposition changes; an
  owner-free carrier closes from any step. -/
  owner : Option OwnerIdentity
  /-- Which TCP client kind the carrier is built from, recorded at connect. A read-only
  observation: it never changes a runtime decision. -/
  clientKind : ClientKind

  /-- The carrier's closed, close-reservation, reuse, and in-flight disposition. -/
  state : Std.Mutex CarrierState
  /-- The note the carrier's release reported once it succeeded: the TLS `close_notify` or drain
  failure the close did not turn into a result. Only a successful release publishes it, so a
  failed close leaves the carrier's pending note unobservable. -/
  closeNoteState : IO.Ref (Option Error)

namespace Connection

/-- The operations behind a connection, kept in a private spec so the public type has no public
eliminator: no `casesOn` can reach the pinned carrier, its origin, or its mutable disposition. -/
private structure Spec where
  /-- The value's own type. -/
  ty : Type
  /-- Wrap the implementation the constructor produced. -/
  ofImpl : ConnectionImpl → ty
  /-- Unwrap a value for an operation in this file. -/
  toImpl : ty → ConnectionImpl

private def specImpl : Spec where
  ty := ConnectionImpl
  ofImpl := id
  toImpl := id

private opaque spec : Spec := specImpl

end Connection

/-- **One open carrier bound to a single origin.** A token rather than a record: the transport
record, the origin, and the exchange disposition behind it are the private spec's, so only this
module's connect and test-only carrier seams build one, and a caller holds it and issues `start`,
`reusable?`, `closeNote?`, and `close`. It carries one exchange at a time, and only while the
previous response leaves it reusable. The reuse disposition is recorded as the response is
decoded, so a caller never reconstructs it from framing the engine has already cleared. -/
def Connection : Type := (Connection.spec).ty

namespace Connection

private def ofImpl (impl : ConnectionImpl) : Connection := (Connection.spec).ofImpl impl

private def toImpl (connection : Connection) : ConnectionImpl :=
  (Connection.spec).toImpl connection

private def link (connection : Connection) : Link := (toImpl connection).link

private def config (connection : Connection) : Config := (toImpl connection).config

private def origin (connection : Connection) : Origin := (toImpl connection).origin

private def owner (connection : Connection) : Option OwnerIdentity := (toImpl connection).owner

private def state (connection : Connection) : Std.Mutex CarrierState :=
  (toImpl connection).state

private def closeNoteState (connection : Connection) : IO.Ref (Option Error) :=
  (toImpl connection).closeNoteState

end Connection

/-- Why a carrier could not start an exchange. -/
inductive ConnectionError where
  /-- The carrier is already carrying an exchange or releasing its `Link`; that operation must
  finish first. -/
  | busy
  /-- The carrier is closed, or its last response ended or refused the connection. -/
  | notReusable (detail : String)
  /-- The carrier's own failure, as the transport reported it: a start that failed before the
  response began, or a close that could not release the carrier. -/
  | exchange (error : Error)
deriving Repr, BEq

/-- The refusal as one line, naming its class and detail. -/
def ConnectionError.toString : ConnectionError → String
  | .busy => "the connection is already carrying an exchange or releasing its carrier"
  | .notReusable detail => s!"the connection cannot carry another exchange: {detail}"
  | .exchange error => error.toString

instance : ToString ConnectionError := ⟨ConnectionError.toString⟩

/-- The failure an `openStream` caller sees when its freshly opened carrier cannot start an
exchange. The one-shot route never observes a busy or refused carrier, but every path is mapped so
no failure is silently dropped. -/
private def connectionErrorToError : ConnectionError → Error
  | .exchange error => error
  | .busy => .connectFailed "the connection was already carrying an exchange"
  | .notReusable detail => .connectFailed detail

/-- Mark the carrier non-reusable under its mutex. -/
private def Connection.refuseReuse (connection : Connection) : IO Unit :=
  connection.state.atomically do
    let state ← get
    set { state with reusable := false }

/-- Reserve the carrier for one exchange, atomically and before any asynchronous carrier I/O. The
returned generation identifies the claimant; the refusal is the existing connection error. -/
private def Connection.claim (connection : Connection) :
    IO (Except ConnectionError Nat) :=
  connection.state.atomically do
    let state ← get
    if state.closed then
      return .error (.notReusable "the connection is closed")
    else if state.closing || state.inFlight then
      return .error .busy
    else if !state.reusable then
      return .error (.notReusable "the carrier was left non-reusable")
    else do
      let generation := state.generation + 1
      set { state with inFlight := true, generation }
      return .ok generation

/-- End the claim held by `generation` and reserve the carrier's single close, atomically. `true`
means this call owns the close and must release the `Link` through `runClose`; `false` means the
stream is stale, the carrier is already closed, or another caller owns the close. -/
private def Connection.endClaim (connection : Connection) (generation : Nat) : IO Bool :=
  connection.state.atomically do
    let state ← get
    if state.generation != generation || state.closed then
      return false
    else if state.closing then
      return false
    else do
      set { state with closing := true, reusable := false, inFlight := false }
      return true

/-- End the claim only while `generation` still holds one, reserving the carrier's single close,
atomically. `false` means the exchange already ended its claim — its completion close ran, whether
or not it succeeded — or another caller owns the close; either way this call must not attempt
another release. -/
private def Connection.endClaimIfHeld (connection : Connection) (generation : Nat) : IO Bool :=
  connection.state.atomically do
    let state ← get
    if state.generation != generation || state.closed || !state.inFlight then
      return false
    else if state.closing then
      return false
    else do
      set { state with closing := true, reusable := false, inFlight := false }
      return true

/-- Finish the claim held by `generation`. A keep-alive exchange whose response stayed reusable
releases the carrier without closing it; every other completion reserves its close atomically.
`true` means the caller must release the `Link` through `runClose`; `false` means the carrier is
already closed, another caller owns the close, or the exchange left the carrier reusable. -/
private def Connection.finishClaim (connection : Connection) (generation : Nat)
    (keepAlive : Bool) : IO Bool :=
  connection.state.atomically do
    let state ← get
    if state.generation != generation || state.closed then
      return false
    else if keepAlive && state.reusable then do
      set { state with inFlight := false }
      return false
    else if state.closing then
      return false
    else do
      set { state with closing := true, reusable := false, inFlight := false }
      return true

/-- Record that the reserved carrier close released the `Link`. This is the only transition that
sets `closed`. -/
private def Connection.closeClaimSucceeded (connection : Connection) : IO Unit :=
  connection.state.atomically do
    let state ← get
    set { state with closed := true, closing := false }

/-- Record that the reserved carrier close failed. The carrier returns to a retryable,
non-reusable state: a later close may reserve it again, and no exchange may start on it. -/
private def Connection.closeClaimFailed (connection : Connection) : IO Unit :=
  connection.state.atomically do
    let state ← get
    set { state with closing := false, reusable := false, inFlight := false }

/-- Release the `Link` this caller reserved under the mutex, then record the outcome. The mutex is
not held across the carrier close. A failed release stays retryable: the error is raised and the
next close attempt may reserve the carrier again. The carrier's note is published only when the
release succeeds; a failed release leaves it pending inside the carrier for the retry. -/
private def Connection.runClose (connection : Connection) : EA Unit := do
  try
    let note ← connection.link.close ()
    liftIO (connection.closeNoteState.set note)
    liftIO (connection.closeClaimSucceeded)
  catch error =>
    liftIO (connection.closeClaimFailed)
    throw error

/-- Release a claim this caller holds, returning a close failure as a value so it can be reported
beside the failure that ended the exchange. -/
private def Connection.abandon (connection : Connection) (generation : Nat) :
    EA (Option Error) := do
  if ← liftIO (connection.endClaim generation) then
    try
      connection.runClose
      pure none
    catch error => pure (some error)
  else
    pure none

/-- Reserve the carrier's close when no exchange is in flight and no close is already reserved.
`true` means the caller must release the `Link` through `runClose`; `false` means the carrier is
already closed; an in-flight exchange or another caller's close is `.busy`. -/
private def Connection.claimClose (connection : Connection) :
    IO (Except ConnectionError Bool) :=
  connection.state.atomically do
    let state ← get
    if state.closed then
      return .ok false
    else if state.closing || state.inFlight then
      return .error .busy
    else do
      set { state with closing := true, reusable := false }
      return .ok true

/-! ## The stream -/

/-- The representation of one live response stream: the final head, the carrier claim it holds,
the engine state and queued actions of the exchange, and the terminal and takeover flags. -/
private structure StreamImpl where
  /-- The final response head. -/
  response : Http.StreamResponse
  connection : Connection
  /-- The connection mode the request head was rendered with. -/
  connectionMode : Http.Wire.ConnectionMode
  /-- The controls this exchange's carrier reads and writes run under. -/
  controls : Controls
  engine : IO.Ref Http.Engine.State
  pending : IO.Ref (Array Http.Engine.Action)
  terminal : IO.Ref Bool
  /-- Whether a `Takeover` now owns the carrier. A taken-over stream never closes it. -/
  takenOver : IO.Ref Bool
  /-- The carrier claim this stream holds. A stream whose generation was superseded never affects a
  later exchange's carrier. -/
  generation : Nat

namespace Stream

/-- The operations behind a stream, kept in a private spec so the public type has no public
eliminator: no `casesOn` can reach the carrier, the engine state, or the claim behind one. -/
private structure Spec where
  ty : Type
  ofImpl : StreamImpl → ty
  toImpl : ty → StreamImpl

private def specImpl : Spec where
  ty := StreamImpl
  ofImpl := id
  toImpl := id

private opaque spec : Spec := specImpl

end Stream

/-- **A live response stream.** A token rather than a record: the carrier claim, the engine state,
and the exchange's flags are the private spec's, so a caller observes the final head through
`Stream.response` and advances the exchange through `read?`, `takeover?`, and `close`. `response`
is the final head, available before any body byte; `read?` delivers body chunks and the trailer
section in engine order, then `none`. The stream runs one exchange of the connection it was
started on, under that exchange's `Controls`. -/
def Stream : Type := (Stream.spec).ty

namespace Stream

private def ofImpl (impl : StreamImpl) : Stream := (Stream.spec).ofImpl impl

private def toImpl (stream : Stream) : StreamImpl := (Stream.spec).toImpl stream

/-- The final response head, available before any body byte. -/
def response (stream : Stream) : Http.StreamResponse := (toImpl stream).response

private def connection (stream : Stream) : Connection := (toImpl stream).connection

private def connectionMode (stream : Stream) : Http.Wire.ConnectionMode :=
  (toImpl stream).connectionMode

private def controls (stream : Stream) : Controls := (toImpl stream).controls

private def engine (stream : Stream) : IO.Ref Http.Engine.State := (toImpl stream).engine

private def pending (stream : Stream) : IO.Ref (Array Http.Engine.Action) :=
  (toImpl stream).pending

private def terminal (stream : Stream) : IO.Ref Bool := (toImpl stream).terminal

private def takenOver (stream : Stream) : IO.Ref Bool := (toImpl stream).takenOver

private def generation (stream : Stream) : Nat := (toImpl stream).generation

end Stream

/-- Remember one engine transition for one exchange: its successor state and the actions the
carrier must perform in order. Close-delimited framing is recorded here, while the decoder still
carries it, because completion normalizes the decoder to its terminal phase. -/
private def adoptTransition (connection : Connection) (engine : IO.Ref Http.Engine.State)
    (pending : IO.Ref (Array Http.Engine.Action)) (transition : Http.Engine.Transition) :
    IO Unit := do
  engine.set transition.state
  pending.set transition.actions
  if transition.state.decoder.phase == .untilClose then
    connection.refuseReuse

/-- Apply the pure reuse policy to a response head the engine just delivered. The header and
version reasons are final once the head is known. -/
private def noteHeadReuse (connection : Connection) (head : Http.Wire.ResponseHead) :
    IO Unit := do
  match Http.Policy.Reuse.decide head.version head.headers .noBody with
  | .reusable => pure ()
  | .notReusable _ => connection.refuseReuse

/-- Adopt one engine transition for the stream through the shared carrier rule. -/
private def Stream.adopt (stream : Stream) (transition : Http.Engine.Transition) : IO Unit :=
  adoptTransition stream.connection stream.engine stream.pending transition

/-- Record the stream response head's reuse disposition through the shared carrier rule. -/
private def Stream.noteResponseHead (stream : Stream) (head : Http.Wire.ResponseHead) : IO Unit :=
  noteHeadReuse stream.connection head

/-- End the exchange's claim and release its carrier, returning a release failure as a value so the
handler that reports the primary failure can name both. `none` means this caller released the
carrier, the carrier was already closed, another caller owns its close, or the exchange already
ended its claim when its completion close ran. -/
private def Stream.releaseQuietly (stream : Stream) : EA (Option Error) := do
  liftIO (stream.terminal.set true)
  if ← liftIO (stream.connection.endClaimIfHeld stream.generation) then
    try
      stream.connection.runClose
      pure none
    catch error => pure (some error)
  else
    pure none

/-- Complete the exchange. A keep-alive exchange whose response left the carrier reusable releases
its claim without closing the carrier; every other completion closes it. A close that fails ends
the claim anyway, so the completion failure is raised without another release attempt and the
carrier stays retryable through `Connection.close`. -/
private def Stream.finish (stream : Stream) : EA Unit := do
  liftIO (stream.terminal.set true)
  if ← liftIO (stream.connection.finishClaim stream.generation
      (stream.connectionMode == .keepAlive)) then
    stream.connection.runClose
  else
    pure ()

/-- Release the carrier and stop delivering pieces. Idempotent. Closing a live or just-completed
stream terminates its exchange and the carrier it runs on; a stream whose claim was superseded
leaves the carrier to its current owner and to `Connection.close`. -/
def Stream.close (stream : Stream) : EA Unit := do
  if ← liftIO stream.takenOver.get then
    pure ()
  else do
    liftIO (stream.terminal.set true)
    if ← liftIO (stream.connection.endClaim stream.generation) then
      stream.connection.runClose
    else
      pure ()

/-- One pull, after the head. A response head here is an engine invariant violation, reported
loudly rather than ignored. Each pull first refuses a boundary that has already reached the
exchange's absolute deadline, so a piece the engine or the TLS session buffered earlier is not
delivered past the instant. -/
private partial def Stream.pull (stream : Stream) :
    EA (Option Http.StreamPiece) := do
  if ← liftIO stream.terminal.get then
    pure none
  else
    requireBeforeDeadline stream.controls
    let pending ← liftIO stream.pending.get
    match pending[0]? with
    | some action =>
        liftIO (stream.pending.set (pending.extract 1 pending.size))
        match action with
        | .bodyChunk bytes =>
            if bytes.isEmpty then Stream.pull stream else pure (some (.data bytes))
        | .trailers fields => pure (some (.trailers fields))
        | .complete =>
            stream.finish
            pure none
        | .switchProtocols _ =>
            throw (.receiveFailed
              "the response switched protocols; take over the carrier with Stream.takeover?")
        | .fail failure =>
            throw (.protocolFailed failure)
        | .responseHead _ =>
            throw (.receiveFailed "the engine delivered a second response head")
        | .writeRequestHead bytes | .writeRequestBody bytes =>
            stream.connection.link.write stream.controls bytes
            Stream.pull stream
        | .writeRequestBodySource _ =>
            throw (.sendFailed "the request body source action appeared after the request write")
    | none =>
        let state ← liftIO stream.engine.get
        let observation ← stream.connection.link.read stream.controls ()
        liftIO (stream.adopt (Http.Engine.step state observation.toEngineInput))
        Stream.pull stream

/-- Deliver the next response piece: one body chunk, the trailer section, or `none` after
completion. The head is already on `response`. A switching response has no HTTP body: after its
head, take the carrier with `Stream.takeover?` instead of pulling here, which refuses the switch
and ends the exchange. A typed failure replaces every later pull; a pull that starts at or past the
exchange's absolute deadline fails that way too, even when a piece is already buffered, so a late
exchange does not deliver it. An exchange failure that still holds its claim is reported first,
with a failed carrier release named beside it. A failure raised by the completion close is reported
alone: that close ended the claim, so it is not retried here, and the carrier stays retryable
through `Connection.close`. -/
def Stream.read? (stream : Stream) : EA (Option Http.StreamPiece) := do
  try
    Stream.pull stream
  catch error =>
    liftIO (stream.terminal.set true)
    match ← stream.releaseQuietly with
    | some cleanup => throw (releaseFailure error cleanup)
    | none => throw error

/-! ## Taking over an upgraded carrier -/

/-- The representation of a taken-over carrier: the prefetched bytes, the claim it retains, the
`Link`, and the controls the raw traffic runs under. -/
private structure TakeoverImpl where
  /-- The exact bytes read after the response head, the caller's first payload input. -/
  prefetched : ByteArray
  connection : Connection
  link : Link
  controls : Controls
  generation : Nat

namespace Takeover

/-- The operations behind a takeover, kept in a private spec so the public type has no public
eliminator: no `casesOn` can reach the carrier or the claim behind one. -/
private structure Spec where
  ty : Type
  ofImpl : TakeoverImpl → ty
  toImpl : ty → TakeoverImpl

private def specImpl : Spec where
  ty := TakeoverImpl
  ofImpl := id
  toImpl := id

private opaque spec : Spec := specImpl

end Takeover

/-- **A carrier taken over after a switching response.** A token rather than a record: the carrier
and the claim behind it are the private spec's, so a caller observes `prefetched` and drives the
carrier with `read?`, `readWith?`, `readOrigin?`, `write`, and `close`. The carrier is still open,
and `prefetched` is every byte already read after the response head terminator, so it is the
caller's first payload input. The carrier is transferred once: no further HTTP exchange may start
on it. The transferred controls keep the caller's stop token, clock, and relative read bound but
clear the HTTP exchange deadline, because raw switched-protocol traffic is not an HTTP response
read. -/
def Takeover : Type := (Takeover.spec).ty

namespace Takeover

private def ofImpl (impl : TakeoverImpl) : Takeover := (Takeover.spec).ofImpl impl

private def toImpl (takeover : Takeover) : TakeoverImpl := (Takeover.spec).toImpl takeover

/-- The exact bytes read after the response head, the caller's first payload input. -/
def prefetched (takeover : Takeover) : ByteArray := (toImpl takeover).prefetched

private def connection (takeover : Takeover) : Connection := (toImpl takeover).connection

private def link (takeover : Takeover) : Link := (toImpl takeover).link

private def controls (takeover : Takeover) : Controls := (toImpl takeover).controls

private def generation (takeover : Takeover) : Nat := (toImpl takeover).generation

end Takeover

/-- Read raw bytes from a taken-over carrier. `none` is the peer's clean end of input; a stopped
read is `Error.protocolFailed .cancelled` and an expired read bound is
`Error.protocolFailed .deadlineExpired`. The HTTP exchange's absolute deadline is not carried into
the takeover, so only the relative read bound applies here. -/
def Takeover.read? (takeover : Takeover) : EA (Option ByteArray) := do
  match ← takeover.link.read takeover.controls () with
  | .data bytes => pure (some bytes)
  | .eof => pure none
  | .stopped => throw (.protocolFailed .cancelled)
  | .deadline => throw (.protocolFailed .deadlineExpired)

/-- The current instant on this takeover's captured clock, in monotone nanoseconds.

This reads only the clock the carrier was taken over with: it performs no carrier I/O and changes
no carrier or exchange state, so a caller can measure a receive's start and what remains of its
budget without consuming input. -/
def Takeover.readOrigin? (takeover : Takeover) : EA Nat := do
  liftIO takeover.controls.clock.now

/-- Read raw bytes from a taken-over carrier under a caller's stop token and one read's bound.

`readDeadline` is the relative bound for this read alone, measured on this takeover's captured
clock from the read's own start: a caller holding a budget for a larger operation passes what is
left of it, so time spent handling frames or answering a ping between reads is not granted to a
later read. The bound is floored to whole milliseconds, and a bound that is spent or below one
millisecond expires without a carrier read, so the read cannot wait past the caller's instant.
`readDeadline = none` leaves the read with no relative bound. The read uses `stop` in place of the
takeover's captured stop, and the HTTP exchange's absolute deadline is not carried into the
takeover.

`none` is the peer's clean end of input; a stopped read is `Error.protocolFailed .cancelled` and
an expired bound is `Error.protocolFailed .deadlineExpired`. -/
def Takeover.readWith? (takeover : Takeover) (stop : LeanIn.Task.Task Unit)
    (readDeadline : Option Std.Time.Millisecond.Offset) : EA (Option ByteArray) := do
  let controls ←
    match readDeadline with
    | none => pure { takeover.controls with stop := stop, readDeadline := none }
    | some readDeadline =>
        if 1 ≤ readDeadline.toInt.toNat then
          pure { takeover.controls with stop := stop, readDeadline := some readDeadline }
        else do
          let stopped ← liftIO (BaseIO.toIO (LeanIn.Task.Cancel.isSet stop.token))
          if stopped then
            throw (.protocolFailed .cancelled)
          else
            throw (.protocolFailed .deadlineExpired)
  match ← takeover.link.read controls () with
  | .data bytes => pure (some bytes)
  | .eof => pure none
  | .stopped => throw (.protocolFailed .cancelled)
  | .deadline => throw (.protocolFailed .deadlineExpired)

/-- Write raw bytes over a taken-over carrier. -/
def Takeover.write (takeover : Takeover) (bytes : ByteArray) : EA Unit :=
  takeover.link.write takeover.controls bytes

/-- Release the taken-over carrier once, ending the exchange's claim. A release failure is
returned as a value so the caller can report it without losing the carrier's own note. -/
def Takeover.close (takeover : Takeover) : EA (Option Error) := do
  if ← liftIO (takeover.connection.endClaim takeover.generation) then
    try
      takeover.connection.runClose
      pure none
    catch error => pure (some error)
  else
    pure none

/-- Take over the carrier of a stream whose response switched protocols. Call it after
`Connection.start` has returned the stream for the `101` and before any `Stream.read?`: the pending
`Http.Engine.Action.switchProtocols` transfers the still-open carrier with the exact prefetched
suffix. The handle's controls clear the exchange's absolute deadline: a `101` ends this HTTP
exchange, and the raw traffic after it is not a response read. After this call, `Stream.read?`
reports `none` and `Stream.close` leaves the carrier to the handle. Only the first call returns a
handle; later calls return `none`. -/
def Stream.takeover? (stream : Stream) : EA (Option Takeover) := do
  if ← liftIO stream.terminal.get then
    pure none
  else if ← liftIO stream.takenOver.get then
    pure none
  else do
    let pending ← liftIO stream.pending.get
    match (pending[0]? : Option Http.Engine.Action) with
    | some (.switchProtocols prefetched) => do
        liftIO (stream.pending.set #[])
        liftIO (stream.terminal.set true)
        liftIO (stream.takenOver.set true)
        pure (some (Takeover.ofImpl {
          prefetched
          connection := stream.connection
          link := stream.connection.link
          controls := { stream.controls with deadlineAt := none }
          generation := stream.generation }))
    | _ => pure none

/-! ## Opening the exchange -/

/-- The port the URL names, or the scheme's default, or why it cannot be used. -/
private def portFor (url : Url) (fallback : Nat) : Except Error UInt16 :=
  if url.host.isEmpty then
    .error (.invalidUrl "the URL has no host")
  else
    let port := url.port.getD fallback
    if port = 0 || port > 65535 then
      .error (.invalidUrl s!"port {port} is outside 1..65535")
    else
      .ok (UInt16.ofNat port)

/-- The request actions `Engine.start` emits, with an empty body write omitted and a source
marker left for the caller to stream. A render refusal is returned before any socket is made. -/
private def requestBytes (start : Http.Engine.Transition) : Except Error (Array ByteArray) :=
  match start.actions.findSome? (fun action =>
      match action with
      | .fail failure => some failure
      | _ => none) with
  | some failure => .error (.protocolFailed failure)
  | none =>
      .ok (start.actions.filterMap fun action =>
        match action with
        | .writeRequestHead bytes => some bytes
        | .writeRequestBody bytes => if bytes.isEmpty then none else some bytes
        | .writeRequestBodySource _ => none
        | _ => none)

/-- One CRLF, written after a chunk's data. -/
private def crlf : ByteArray := String.toUTF8 "\r\n"

/-- Open a request body source, keeping an IO failure as the typed write failure it is. -/
private def openBodySource (source : Http.BodySource) : IO (Except Error Http.BodyReader) := do
  try
    pure (.ok (← source.openReader))
  catch e =>
    pure (.error (.sendFailed s!"opening the request body source: {e}"))

/-- Pull one observation from a request body cursor, keeping an IO failure typed. -/
private def nextBodyRead (reader : Http.BodyReader) : IO (Except Error Http.BodyRead) := do
  try
    pure (.ok (← reader.next))
  catch e =>
    pure (.error (.sendFailed s!"reading the request body source: {e}"))

/-- Refuse a fixed-length piece that would carry more bytes than the declared count. -/
private def checkFixedPiece (written declared : Nat) (size : Nat) : EA Unit := do
  if written + size > declared then
    throw (.sendFailed
      s!"the request body source supplied more than its declared {declared} bytes")
  else
    pure ()

/-- Refuse a fixed-length source that ended short of its declared byte count. -/
private def checkFixedEnd (written declared : Nat) : EA Unit := do
  if written == declared then
    pure ()
  else
    throw (.sendFailed
      s!"the request body source ended after {written} of {declared} declared bytes")

/-- Write one nonempty piece of an unknown-length source as its own wire chunk, with the CRLF that
closes it. -/
private def writeChunkedPiece (link : Link) (controls : Controls) (bytes : ByteArray) :
    EA Unit := do
  link.write controls (Http.Engine.chunkSizeLine bytes.size)
  link.write controls bytes
  link.write controls crlf

/-- Write a known-length source raw, one pulled piece at a time. The running total is checked
before each piece, so the carrier never carries more bytes than `Content-Length` promised, and
the source's end is checked against the declared count, so a short source fails instead of leaving
the peer waiting. -/
private partial def writeFixedBodySource (link : Link) (controls : Controls)
    (reader : Http.BodyReader) (declared written : Nat) : EA Unit := do
  match ← liftIO (nextBodyRead reader) with
  | .error error => throw error
  | .ok .end => checkFixedEnd written declared
  | .ok (.error detail) =>
      throw (.sendFailed s!"the request body source failed: {detail}")
  | .ok (.piece bytes) =>
      if bytes.isEmpty then
        writeFixedBodySource link controls reader declared written
      else do
        checkFixedPiece written declared bytes.size
        link.write controls bytes
        writeFixedBodySource link controls reader declared (written + bytes.size)

/-- Write an unknown-length source with chunked transfer coding. Every nonempty pulled piece is
its own wire chunk, and the empty final chunk follows the source's end. -/
private partial def writeChunkedBodySource (link : Link) (controls : Controls)
    (reader : Http.BodyReader) : EA Unit := do
  match ← liftIO (nextBodyRead reader) with
  | .error error => throw error
  | .ok .end => link.write controls Http.Engine.chunkTerminator
  | .ok (.error detail) =>
      throw (.sendFailed s!"the request body source failed: {detail}")
  | .ok (.piece bytes) =>
      if bytes.isEmpty then
        writeChunkedBodySource link controls reader
      else do
        writeChunkedPiece link controls bytes
        writeChunkedBodySource link controls reader

/-- Open the source and write it under the framing its declared length selects. -/
private def writeBodySource (link : Link) (controls : Controls)
    (source : Http.BodySource) : EA Unit := do
  match ← liftIO (openBodySource source) with
  | .error error => throw error
  | .ok reader =>
      match source.length with
      | some declared => writeFixedBodySource link controls reader declared 0
      | none => writeChunkedBodySource link controls reader

/-- Pump the engine until the final response head arrives. A head is delivered before any body
bytes, so the returned stream is positioned at the first piece after it. Each step first refuses a
boundary that has already reached the exchange's absolute deadline, so a deadline reached while
the request was being written is reported before any further response read starts. -/
private partial def takeResponseHead (stream : Stream) : EA Stream := do
  requireBeforeDeadline stream.controls
  let pending ← liftIO stream.pending.get
  match pending[0]? with
  | some action =>
      liftIO (stream.pending.set (pending.extract 1 pending.size))
      match action with
      | .responseHead head =>
          liftIO (stream.noteResponseHead head)
          pure (Stream.ofImpl { Stream.toImpl stream with response := {
            version := head.version, status := head.status, headers := head.headers } })
      | .fail failure =>
          throw (.protocolFailed failure)
      | .writeRequestHead bytes | .writeRequestBody bytes =>
          stream.connection.link.write stream.controls bytes
          takeResponseHead stream
      | .writeRequestBodySource _ =>
          throw (.sendFailed "the request body source action appeared after the request write")
      | .switchProtocols _ =>
          throw (.receiveFailed "the engine switched protocols before a response head")
      | _ =>
          throw (.receiveFailed "the engine delivered body pieces before a response head")
  | none =>
      let state ← liftIO stream.engine.get
      let observation ← stream.connection.link.read stream.controls ()
      liftIO (stream.adopt (Http.Engine.step state observation.toEngineInput))
      takeResponseHead stream

/-- Refuse a request the carrier cannot carry: a scheme other than `http` or `https`, a port the
URL cannot name, or an authority different from the carrier's origin. Nothing is written when this
refuses. -/
private def Connection.checkRequest (connection : Connection) (request : Request) :
    EA (Except ConnectionError Unit) := do
  let scheme := request.url.scheme.toLower
  let (port, _) ←
    match scheme with
    | "http" =>
        match portFor request.url 80 with
        | .error error => return .error (.exchange error)
        | .ok port => pure (port, false)
    | "https" =>
        match portFor request.url 443 with
        | .error error => return .error (.exchange error)
        | .ok port => pure (port, true)
    | other => return .error (.exchange (.unsupportedScheme other))
  if !connection.origin.isSameOrigin scheme request port then
    let requested := Origin.describe (Origin.ofRequest scheme request port)
    let carried := Origin.describe connection.origin
    return .error (.exchange (.invalidUrl
      s!"the request names {requested}, but the connection carries {carried}"))
  return .ok ()

/-- Start one exchange over an open carrier and return its stream positioned after the response
head.

The request must name the carrier's origin, because the socket and the verified TLS session are for
that origin alone. Each exchange carries its own `Controls`, so a later start is not bound to the
stop token, read bound, or absolute deadline of the first. A start whose controls already reach
their absolute deadline is refused before the carrier is claimed or any request byte is written; a
deadline reached while the request is being written is reported at the first response-read
boundary. The carrier is reserved atomically before the first asynchronous carrier operation, so a
concurrent start sees it in flight and a close cannot enter while the exchange or its stream owns
it. A keep-alive exchange whose response leaves the carrier reusable leaves it open for the next
exchange; a closing exchange ends the carrier at completion. `Connection.reusable?` reports the
carrier's eligibility between exchanges. -/
def Connection.start (connection : Connection) (request : Request) (controls : Controls)
    (connectionMode : Http.Wire.ConnectionMode := .keepAlive) :
    EA (Except ConnectionError Stream) := do
  match ← connection.checkRequest request with
  | .error error => return .error error
  | .ok () => pure ()
  let start := Http.Engine.start connection.config.limits request
    (requestHeadMode request connectionMode)
  match requestBytes start with
  | .error error => return .error (.exchange error)
  | .ok bytes =>
      match ← deadlineState controls with
      | .reached =>
          if ← stopSet controls then
            return .error (.exchange (.protocolFailed .cancelled))
          else
            return .error (.exchange (.protocolFailed .deadlineExpired))
      | _ => pure ()
      match ← liftIO connection.claim with
      | .error error => return .error error
      | .ok generation =>
          let writeResult : Except Error Unit ← try
              bytes.forM fun chunk => connection.link.write controls chunk
              match request.bodySource with
              | some source => writeBodySource connection.link controls source
              | none => pure ()
              pure (.ok ())
            catch error => pure (.error error)
          match writeResult with
          | .error error =>
              match ← connection.abandon generation with
              | none => return .error (.exchange error)
              | some cleanup => return .error (.exchange (releaseFailure error cleanup))
          | .ok () =>
              let engine ← liftIO (IO.mkRef start.state)
              let pending ← liftIO (IO.mkRef (#[] : Array Http.Engine.Action))
              let terminal ← liftIO (IO.mkRef false)
              let takenOver ← liftIO (IO.mkRef false)
              let placeholder : Http.StreamResponse :=
                { version := Version.http11, status := { code := 0 }, headers := #[] }
              let initial : Stream := Stream.ofImpl
                { response := placeholder, connection, connectionMode, controls, engine, pending,
                  terminal, takenOver, generation }
              let head : Except Error Stream ← try
                  let stream ← takeResponseHead initial
                  pure (.ok stream)
                catch error => pure (.error error)
              match head with
              | .ok stream => pure (.ok stream)
              | .error error =>
                  liftIO (initial.terminal.set true)
                  match ← connection.abandon generation with
                  | none => return .error (.exchange error)
                  | some cleanup => return .error (.exchange (releaseFailure error cleanup))

/-- Whether the carrier can start an exchange now: it is open, no exchange is being consumed, and
the last completed response left it reusable. A fresh carrier is eligible. -/
def Connection.reusable? (connection : Connection) : EA Bool :=
  liftIO (connection.state.atomically do
    let state ← get
    return (!state.closed && !state.inFlight && state.reusable))

/-- Close the carrier: queue this side's TLS `close_notify` when a session exists, then release the
socket and the session. The close is reserved under the carrier's mutex, so a concurrent start or a
stream in flight is refused rather than racing the `Link`; a carrier with an exchange in flight
must not be closed, because that exchange's next read would use a freed session. The carrier is
marked closed only after the release succeeds, so a failed close is reported and stays retryable; a
successful close publishes the carrier's note for `Connection.closeNote?`. -/
def Connection.close (connection : Connection) : EA (Except ConnectionError Unit) := do
  let running ← LeanIn.Task.EAsync.ofAsync stepOwner?
  if connection.owner.isSome && !ownerMatches connection.owner running then
    pure (.error (.exchange (.cleanupFailed "the carrier close must run on the step that opened it")))
  else
    match ← liftIO connection.claimClose with
    | .error error => pure (.error error)
    | .ok false => pure (.ok ())
    | .ok true =>
        try
          connection.runClose
          pure (.ok ())
        catch error => pure (.error (.exchange error))

/-- The note this carrier's TLS release reported, after a successful close.

`none` means the `close_notify` was sent, or that no notice was attempted: a plain HTTP carrier, a
connection that has not been closed, or a close that has not succeeded. `some error` means the
carrier was released but the TLS notice did not reach the peer: either the exchange completed and
the peer had already closed its side, or the exchange itself ended in a TLS error, so the session
refused further output. A failed exchange can therefore leave a note.

The note is a diagnostic, not a status: it never changes the result of `Connection.close`, which
reports only the carrier's own shutdown or close. Read it only after a `Connection.close` that
returned `.ok ()`; before that, and after a failed close, the value is not meaningful and the
close's own error is the report. A failed carrier close keeps the note pending inside the carrier,
and a later close that succeeds publishes it. -/
def Connection.closeNote? (connection : Connection) : EA (Option Error) :=
  liftIO connection.closeNoteState.get

/-- Which TCP client the carrier is built from, recorded at connect: `.pinned` for the
owner-affine pinned client, `.ordinary` for the ordinary client. A read-only observation, so a
caller can bind the carrier it exchanged over to its client kind; it never changes a runtime
decision, and the carrier stays an opaque handle. -/
def Connection.clientKind (connection : Connection) : ClientKind :=
  (toImpl connection).clientKind

/-- Validate `request` for the exchange seam: parse the scheme and port, refuse an invalid TLS
server-name override and a zero TLS read geometry on `https`, and render the request header and
body through the engine before any socket is made. -/
private def validateRequest (config : Config) (request : Request) :
    EA (String × UInt16 × Bool) := do
  let scheme := request.url.scheme.toLower
  let (port, secure) ←
    match scheme with
    | "http" =>
        match portFor request.url 80 with
        | .error error => throw error
        | .ok port => pure (port, false)
    | "https" =>
        match portFor request.url 443 with
        | .error error => throw error
        | .ok port => pure (port, true)
    | other => throw (.unsupportedScheme other)
  if secure then
    match config.tlsServerName with
    | some name =>
        if !Http.Client.TlsConfig.validServerName name then
          throw (.tlsFailed .setup)
    | none => pure ()
  if secure && config.recvChunkSize == 0 then
    throw .invalidRecvChunkSize
  match requestBytes (Http.Engine.start config.limits request
      (requestHeadMode request .keepAlive)) with
  | .error error => throw error
  | .ok _ => pure ()
  pure (scheme, port, secure)

/-- Assemble an open connection around `link` for `request`'s origin, with the same origin,
client kind and fresh disposition every `connect` produces. -/
private def assembleConnection (config : Config) (request : Request) (scheme : String)
    (port : UInt16) (owner : Option OwnerIdentity) (link : Link) : EA Connection := do
  let state ← liftIO (Std.Mutex.new ({} : CarrierState))
  let closeNoteState ← liftIO (IO.mkRef (none : Option Error))
  pure (Connection.ofImpl {
    link, config, origin := Origin.ofRequest scheme request port
    owner, clientKind := config.clientKind, state, closeNoteState })

/-- Open a carrier for `request`'s origin without starting an exchange. The request is rendered
first, so an unrenderable request fails before a socket is made; the `https` handshake verifies the
peer before any request byte is sent. The carrier then carries exchanges through
`Connection.start` until its reuse disposition ends it. -/
def connect (config : Config) (request : Request) (controls : Controls) : EA Connection := do
  let (scheme, port, secure) ← validateRequest config request
  let (transport, owner) ←
    match config.clientKind with
    | .pinned => do
        let (client, owner) ← connectClient config request.url port controls
        pure (tcpTransport client, owner)
    | .ordinary => do
        let client ← connectClientUnpinned config request.url port controls
        pure (tcpTransportUnpinned client, none)
  let link ←
    if secure then
      tlsLink transport config request.url controls
    else
      liftIO (plainLink transport)
  assembleConnection config request scheme port owner link

/-- Drain the rest of one exchange after its head into a whole response, retaining pieces through a
`BodyAccumulator`. Trailing fields are ignored by this whole-response route, matching the
package's existing whole-response route. -/
private partial def drainWholeResponse (stream : Stream)
    (body : Http.Wire.BodyAccumulator) : EA Response := do
  match ← Stream.read? stream with
  | none =>
      pure {
        version := stream.response.version
        status := stream.response.status
        headers := stream.response.headers
        body := body.body }
  | some (.data bytes) =>
      match body.add bytes with
      | .error error => throw (.protocolFailed (.wire error))
      | .ok next => drainWholeResponse stream next
  | some (.trailers _) => drainWholeResponse stream body

/-- Run an exchange action and capture its typed failure as a value, so the carrier can be
released exactly once on both outcomes. -/
private def captureExchangeError {α : Type} (action : EA α) : EA (Except Error α) := do
  try
    pure (.ok (← action))
  catch error => pure (.error error)

/-- Carry one whole H1 response over a supplied byte-carrier record, closing the carrier exactly
once on every path. Production entry; may not call `InternalTesting`.

The request is validated and rendered before any carrier write, the connection is assembled over
the plain link around the supplied record with the current step's owner identity, and the
exchange runs in closing mode so completion releases the carrier. A validation refusal, write
failure, read or protocol failure, cancellation, deadline, over-limit refusal, and successful
completion each close the carrier once; a close failure beside a primary failure names both as
`.cleanupFailed`, and a close failure on an otherwise successful exchange is the returned
`.cleanupFailed` error. -/
def exchangeOverTransport (config : Config) (request : Request)
    (controls : Controls) (transport : Transport)
    (limit? : Option Nat := none) : EA Response := do
  let closed ← liftIO (IO.mkRef false)
  let owned : Transport :=
    { transport with
      close := fun () => do
        if ← liftIO closed.get then
          pure ()
        else do
          liftIO (closed.set true)
          transport.close () }
  let body :=
    match limit? with
    | some limit => Http.Wire.BodyAccumulator.bounded limit
    | none => Http.Wire.BodyAccumulator.unbounded
  let outcome ← captureExchangeError do
    let (scheme, port, _) ← validateRequest config request
    let owner ← LeanIn.Task.EAsync.ofAsync stepOwner?
    let link ← liftIO (plainLink owned)
    let connection ← assembleConnection config request scheme port owner link
    match ← Connection.start connection request controls .closing with
    | .error error => throw (connectionErrorToError error)
    | .ok stream => drainWholeResponse stream body
  match outcome with
  | .ok response =>
      match ← tryCloseTransport owned with
      | none => pure response
      | some cleanup => throw cleanup
  | .error error =>
      match ← tryCloseTransport owned with
      | none => throw error
      | some cleanup => throw (releaseFailure error cleanup)

/-! ## The injection seam -/

namespace InternalTesting

/-- Build a `Connection` over a supplied carrier `Link` instead of opening one for the request's
origin. This is a test-only seam: it exists so a check can inject a carrier whose close fails, it
is not supported public API, and no production path may call it. The request's scheme, port, and
renderability are validated exactly as `connect` validates them, and the returned connection owns a
fresh mutex and carrier disposition, so every claim, start, stream, close, and generation
transition still runs through the ordinary `Connection` methods. This constructs no carrier I/O:
the supplied link is the carrier. -/
def connectionWithLink (config : Config) (request : Request) (link : Link) :
    EA Connection := do
  let owner ← LeanIn.Task.EAsync.ofAsync stepOwner?
  let scheme := request.url.scheme.toLower
  let (port, secure) ←
    match scheme with
    | "http" =>
        match portFor request.url 80 with
        | .error error => throw error
        | .ok port => pure (port, false)
    | "https" =>
        match portFor request.url 443 with
        | .error error => throw error
        | .ok port => pure (port, true)
    | other => throw (.unsupportedScheme other)
  if secure && config.recvChunkSize == 0 then
    throw .invalidRecvChunkSize
  match requestBytes (Http.Engine.start config.limits request
      (requestHeadMode request .keepAlive)) with
  | .error error => throw error
  | .ok _ => pure ()
  let state ← liftIO (Std.Mutex.new ({} : CarrierState))
  let closeNoteState ← liftIO (IO.mkRef (none : Option Error))
  pure (Connection.ofImpl {
    link, config, origin := Origin.ofRequest scheme request port
    owner, clientKind := config.clientKind, state, closeNoteState })

/-- Build a `Connection` over a supplied carrier `Transport` instead of opening one for the
request's origin. This is a test-only seam: it exists so a check can drive an exchange over a
carrier that is not a pinned TCP client, it is not supported public API, and no production path may
call it. The request's scheme, port, and renderability are validated exactly as `connect` validates
them, and the returned connection owns a fresh mutex and carrier disposition, so every claim,
start, stream, close, and generation transition still runs through the ordinary `Connection`
methods. The supplied record is wrapped in a plain `Link`; this issues no carrier I/O. -/
def connectionWithTransport (config : Config) (request : Request) (transport : Transport) :
    EA Connection := do
  let owner ← LeanIn.Task.EAsync.ofAsync stepOwner?
  let scheme := request.url.scheme.toLower
  let (port, secure) ←
    match scheme with
    | "http" =>
        match portFor request.url 80 with
        | .error error => throw error
        | .ok port => pure (port, false)
    | "https" =>
        match portFor request.url 443 with
        | .error error => throw error
        | .ok port => pure (port, true)
    | other => throw (.unsupportedScheme other)
  if secure && config.recvChunkSize == 0 then
    throw .invalidRecvChunkSize
  match requestBytes (Http.Engine.start config.limits request
      (requestHeadMode request .keepAlive)) with
  | .error error => throw error
  | .ok _ => pure ()
  let link ← liftIO (plainLink transport)
  let state ← liftIO (Std.Mutex.new ({} : CarrierState))
  let closeNoteState ← liftIO (IO.mkRef (none : Option Error))
  pure (Connection.ofImpl {
    link, config, origin := Origin.ofRequest scheme request port
    owner, clientKind := config.clientKind, state, closeNoteState })

/-- Drive the production resolution race over injected child computations and return both child handles
with its result.

This is a test-only seam: it exists so a check can observe that an `IO.Error` thrown by a child stays that
child's value, that both cells settle, that the loser's token is set and the winner's is not, and that the
error is the race's outcome. It is not supported public API and no production path calls it. The injected
children replace only the lookup and the deadline timer; the spawn, the race, the loser cancellation and
the loser wait are the production helper's. -/
def raceResolution {α : Type} (hooks : LeanIn.Runtime.Hooks) (cancelled : α)
    (resolution deadline : LeanIn.Task.Async α) :
    LeanIn.Task.Async (LeanIn.Task.Task (Except IO.Error α) ×
      LeanIn.Task.Task (Except IO.Error α) × (Nat × Except IO.Error α)) :=
  raceChildren hooks cancelled resolution deadline

end InternalTesting

/-! ## Adaptive TLS handshake seam -/

namespace Internal

/-- A verified TLS session handed from the adaptive ALPN handshake to the HTTP/2 connection actor
as its first episode: the live pinned client, the established session, the session's input-end
flag and the plaintext read geometry. The receiving actor owns the handle on the owner lane and
closes the client and frees the session on teardown. -/
structure AdaptiveTlsSeed where
  /-- The live pinned TCP client that performed the verified handshake. -/
  client : LeanIn.Net.Tcp.PinnedClient
  /-- The established verified TLS session over `client`. -/
  session : Tls.Session
  /-- Whether the raw transport end was already reported to the session. -/
  ended : IO.Ref Bool
  /-- The TLS plaintext read geometry the session was configured with. -/
  recvChunkSize : Nat

/-- What one adaptive verified TLS handshake yields: either an HTTP/1.1 carrier over the same
established session or the live seed for an HTTP/2 first episode. -/
inductive AdaptiveConnectOutcome where
  /-- The server selected `http/1.1` or no ALPN: one open HTTP/1.1 connection over the session. -/
  | h1 (connection : Connection)
  /-- The server selected `h2`: the live session and pinned client for an HTTP/2 first episode. -/
  | h2 (seed : AdaptiveTlsSeed)

private def failAdaptiveTls {α : Type} (session : Tls.Session) (transport : Transport)
    (error : Error) : EA α := do
  liftIO (Tls.Session.free session)
  match ← tryCloseTransport transport with
  | none => throw error
  | some cleanup => throw (releaseFailure error cleanup)

/-- Perform one verified TLS handshake to `request`'s origin, offering `config.tlsAlpn`, and hand
back either an HTTP/1.1 connection over that same session or the live seed for an HTTP/2 episode.
No second socket or handshake is opened: `some "h2"` yields the H2 seed, `some "http/1.1"` or `none`
assembles an H1 connection, and any other selected protocol fails typed `unsupportedAlpn` after
freeing the session and closing the pinned client. This is an internal seam for the client
backend, not public API. -/
def adaptiveConnect (config : Config) (request : Request) (controls : Controls) :
    EA AdaptiveConnectOutcome := do
  let (scheme, port, secure) ← validateRequest config request
  if !secure then
    throw (.unsupportedScheme scheme)
  let (client, owner) ← connectClient config request.url port controls
  let transport := tcpTransport client
  let (session, ended) ← openTlsSession config request.url transport controls
  let selected ← liftIO (Tls.Session.negotiatedAlpn session)
  match selected with
  | some "h2" =>
      pure (.h2 { client := client, session := session, ended := ended,
                  recvChunkSize := config.recvChunkSize.toNat })
  | none => do
      let link ← liftIO (tlsLinkOf session transport config ended)
      pure (.h1 (← assembleConnection config request scheme port owner link))
  | some "http/1.1" => do
      let link ← liftIO (tlsLinkOf session transport config ended)
      pure (.h1 (← assembleConnection config request scheme port owner link))
  | some other =>
      failAdaptiveTls session transport (.unsupportedAlpn other)

end Internal

/-- Carry one request and return the live stream positioned after the response head.

`http` runs over `LeanIn.Net.Tcp.PinnedClient`; `https` runs the same carrier through a
`Tls.Session`, whose chain and peer-name verification cannot be disabled. The handle is pinned to
the carrier step that ran the connect, so the caller must run this and every later `Stream`,
`Takeover`, `Exchange`, and `Connection` operation through `Runtime.runOn` on the same loop and
executor; a foreign step is refused before any socket work. The caller's hooks,
clock, stop token, relative read bound, and absolute exchange deadline reach every carrier read
through `Controls`. `Controls.deadlineAt`, when set, caps the connect timeout by the time left
before it and bounds every response read and TLS plaintext boundary; the pinned connect API measures
that timeout on the live clock, so an injected clock cannot interrupt an in-flight TCP/DNS connect
at the injected instant. A request write already in flight is not preempted, so a deadline reached
during one is reported at the next response boundary. In the response pump, stop and deadline map
through `ReadSignal.toEngineInput`; a stop or deadline observed while reading for the TLS handshake
or a TLS write is reported directly as
`.protocolFailed .cancelled` or `.protocolFailed .deadlineExpired`. The TCP connect is not raced
against either signal, and neither is a plain request write or the transport write of TLS
ciphertext. A TLS request write can still need more protocol input, and that carrier read runs on
the caller's `Controls`, so a stop or an expired bound can end that read while the write is in
progress. A raw TCP end is not an HTTP end for TLS, because the session decides whether the
stream closed cleanly or was truncated. -/
def openStream (config : Config) (request : Request) (controls : Controls) :
    EA Stream := do
  let connection ← connect config request controls
  match ← connection.start request controls .closing with
  | .ok stream => pure stream
  | .error error =>
      let mapped := connectionErrorToError error
      match ← connection.close with
      | .ok () => throw mapped
      | .error (.exchange cleanup) => throw (releaseFailure mapped cleanup)
      | .error _ => throw mapped

/-! ## The early exchange handle -/

/-- One increment from an early exchange handle. -/
inductive ExchangeEvent where
  /-- The final response head. -/
  | head (response : Http.StreamResponse)
  /-- One body piece, the trailer section included. -/
  | piece (piece : Http.StreamPiece)

/-- What one request-body source action on the pool produced. The typed failure rides in the
`Except` channel, so a refused source and a completed step share one handle. -/
private inductive SendStep where
  /-- The source opened its reader. -/
  | opened (reader : Http.BodyReader)
  /-- The source supplied one piece. -/
  | piece (bytes : ByteArray)
  /-- The source reported its end. -/
  | ended

/-- A source action running on the pool, with the stop handle that interrupts a response read when
that action is ready. The two are created together and the handle is never reused, so a read can
only ever arm a handle for the step that is still outstanding. -/
private structure SendStepState where
  task : LeanIn.Task.Task (Except Error SendStep)
  stop : LeanIn.Task.Task Unit
  /-- The pool job's admission: `some true` once its source step is admitted for execution, `some false`
  when it observed the caller's stop and skipped the callback. An admitted callback body may begin
  after the response head is observed; the source step was already in flight. -/
  admission : IO.Ref (Option Bool)
  /-- Resolved after `admission` is written, so the carrier waits for the handshake without
  polling. -/
  admissionSignal : IO.Promise (Except IO.Error Unit)

/-- The concurrent-send state of one exchange.

The request-body source's `openReader` and `next` are blocking `IO` callbacks, and this adapter
must keep reading the response while one of them is in flight. They therefore run on the pool's own
thread, one action at a time, and the exchange reads their results without blocking. The pool is
private to this exchange and created lazily, so an exchange that never uses
`Exchange.nextEventWhileSending` starts no worker; its `hooks` are private too, so the caller's own
`Controls.hooks` registry is written only by the carrier step.

The session owns the whole request-body rendering: the source until it is opened, the opened
reader, the running total against a declared length, the step on the pool, and the stop handle of
the response read currently armed. No field is written by a pool thread; the pool only runs the
callbacks, so every carrier read and write stays on the exchange's own pump. -/
private structure SendSession where
  pool : LeanIn.Runtime.BlockingPool
  hooks : LeanIn.Runtime.Hooks
  source : Http.BodySource
  reader : IO.Ref (Option Http.BodyReader)
  /-- The declared request-body length; `none` selects chunked transfer coding. -/
  declared : Option Nat
  written : IO.Ref Nat
  step : IO.Ref (Option SendStepState)
  /-- The stop handle the exchange-scoped caller-stop watcher cancels while a read is armed, or
  `none` when no read is reading beside the source. -/
  activeStop : IO.Ref (Option (LeanIn.Task.Task Unit))
  /-- The exchange's one caller-stop watcher, kept so it can be cancelled when the source side
  ends; `none` once retired. -/
  stopWatcher : IO.Ref (Option (LeanIn.Task.Task (Except IO.Error Unit)))
  /-- The source reported its end. -/
  ended : IO.Ref Bool

/-- A stop handle that is not the caller's: this exchange resolves its cell to interrupt one read
when the source side has work waiting, which leaves the caller's own stop handle untouched. -/
private def freshStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell, token }

/-- Open the source on the pool, keeping its failure typed. -/
private def openStep (source : Http.BodySource) : IO (Except Error SendStep) := do
  match ← openBodySource source with
  | .ok reader => pure (.ok (.opened reader))
  | .error error => pure (.error error)

/-- Pull one observation from the source on the pool, keeping its failure typed. -/
private def pullStep (reader : Http.BodyReader) : IO (Except Error SendStep) := do
  match ← nextBodyRead reader with
  | .ok (.piece bytes) => pure (.ok (.piece bytes))
  | .ok .end => pure (.ok .ended)
  | .ok (.error detail) =>
      pure (.error (.sendFailed s!"the request body source failed: {detail}"))
  | .error error => pure (.error error)

/-- The pool job's machine body: announces admission from the pool job before invoking the source
callback, and lets the top-level finalizer announce `false` when the job completes without having
announced. -/
private async def spawnSendStepMachine (u : Unit)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (pool : LeanIn.Runtime.BlockingPool) (hooks : LeanIn.Runtime.Hooks)
    (callerToken : LeanIn.Task.Cancel) (terminal : IO.Ref Bool) (abandoned : IO.Ref Bool)
    (admission : IO.Ref (Option Bool))
    (admissionSignal : IO.Promise (Except IO.Error Unit))
    (action : IO (Except Error SendStep)) : Except Error SendStep := do
  finally do
    let admissionState : Option Bool :=
      await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO admission.get))
    match admissionState with
    | some _ => return ()
    | none =>
        await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO do
          admission.set (some false)
          IO.Promise.resolve (.ok ()) admissionSignal))
        return ()
  let _unused := u
  let job : IO (Except Error SendStep) := do
    if ← terminal.get then do
      admission.set (some false)
      IO.Promise.resolve (.ok ()) admissionSignal
      pure (.error (.sendFailed "the exchange ended before the request body source started"))
    else if ← BaseIO.toIO (LeanIn.Task.Cancel.isSet callerToken) then do
      admission.set (some false)
      IO.Promise.resolve (.ok ()) admissionSignal
      pure (.error (.protocolFailed .cancelled))
    else if ← abandoned.get then do
      admission.set (some false)
      IO.Promise.resolve (.ok ()) admissionSignal
      pure (.error (.sendFailed "the request body source was abandoned before it started"))
    else do
      admission.set (some true)
      IO.Promise.resolve (.ok ()) admissionSignal
      action
  let result : Except IO.Error (Except Error SendStep) :=
    await (LeanIn.Async.awaitOp push (LeanIn.Runtime.spawnBlockingE pool hooks job))
  match result with
  | .ok value => return value
  | .error error =>
      return .error (.sendFailed s!"submitting the request body source: {error}")

/-- Submit one source action to the pool and return its handle. The action runs on a pool thread,
so a blocked callback never occupies the carrier; its completion is delivered through the runtime's
shared route. `spawnBlockingE`'s own channel reports only a refused submission, mapped here to the
adapter's typed send failure.

The job announces its admission from the pool thread before it invokes the source callback, deciding
from state the carrier has already published: the exchange's terminal flag, then the caller's own
stop token, then the abandoned flag. A set flag or token skips the callback and reports a typed
result — the exchange ending, the caller's cancellation, or the abandoned source — so the carrier
observes that outcome without a source effect. The caller token is the one the caller and the
exchange-scoped watcher use; the step's own fresh token stays the `Link.read` interruption handle
and is never consulted here. An admitted job is a callback already in flight and cannot be
preempted; the pump awaits admission before reading the response, so a later head cannot admit
another step, and any result from an already-admitted step is discarded if the head wins. The pool
serves a queued job even after `shutdown`, which is why admission is decided inside the job.

Mapping note: the pool job runs in the compiled `spawnSendStepMachine`, whose top-level `finally do`
finalizer writes `admission := some false` and resolves `admissionSignal` when a job that has not
announced reaches completion, failure or abort, so the exactly-once announce bracket spans the job;
the four admission branches stay inline in the job with the same typed results and error text, and
the pool submission is awaited through `LeanIn.Async.awaitOp` on the exchange's shared push. A raw
IO step throw from the pool submission (`BlockingPool.submit`, which throws only once the pool is
shutting down) lies outside the compiled finalizer guarantee because pinned LeanIn v0.34.1's finalizer lowering does
not wrap a raw step throw, so that path escapes without the finalizer's false announcement. No public
exchange entry reaches it: every `pool.shutdown` call site sets `sourceAbandoned` or `ended` before
shutting down, and `startSourceStep` runs only from `sendingStep` when both flags are false. -/
private def spawnSendStep (pool : LeanIn.Runtime.BlockingPool) (hooks : LeanIn.Runtime.Hooks)
    (callerToken : LeanIn.Task.Cancel) (terminal : IO.Ref Bool) (abandoned : IO.Ref Bool)
    (admission : IO.Ref (Option Bool))
    (admissionSignal : IO.Promise (Except IO.Error Unit))
    (action : IO (Except Error SendStep)) : EA (LeanIn.Task.Task (Except Error SendStep)) := do
  let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.resumeShared
  let program : LeanIn.Task.Async (Except Error SendStep) := do
    match ← spawnSendStepMachine () push pool hooks callerToken terminal abandoned
        admission admissionSignal action with
    | .ok value => pure value
    | .error error =>
        pure (.error (.sendFailed s!"submitting the request body source: {error}"))
  let handle ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.spawn program)
  pure handle

/-- The watcher body: waits for `watched` and then cancels `stop` with the caller's shared push. -/
private async def wakeOnMachine (u : Unit) (push : LeanIn.Task.Item → BaseIO Unit)
    (α : Type) (watched : LeanIn.Task.Task α) (stop : LeanIn.Task.Task Unit) : Unit := do
  let _unused := u
  let _watched : α := await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.await watched))
  await (LeanIn.Async.awaitOp push
    (LeanIn.Task.Async.ofIO (LeanIn.Task.Task.cancel stop push ())))
  return ()

/-- Resolve `stop` once `watched` completes.

Mapping note: the watcher body is the compiled `wakeOnMachine`, started through
`Task.Async.spawn` as a machine child whose handle is discarded as before. Its awaits go through
`LeanIn.Async.awaitOp` on the caller's shared push, and it cancels `stop` with that same push. -/
private def wakeOn {α : Type} (watched : LeanIn.Task.Task α)
    (stop : LeanIn.Task.Task Unit) : EA Unit := do
  let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.resumeShared
  let _ ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.spawn (wakeOnMachine () push α watched stop))
  pure ()

/-- Resolve a read's stop handle from the carrier step, through its own route. `recv?` reports the
stop winner without consuming anything, so a read armed with an already-resolved handle returns
without waiting for the peer. -/
private def resolveStop (stop : LeanIn.Task.Task Unit) : EA Unit := do
  let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
  liftIO (LeanIn.Task.Task.cancel stop push ())

/-- Cancel the exchange's caller-stop watcher and clear its session slot. The cancellation value is
private and never observed. The slot is cleared before the cancellation, so a caller-stop resolution
that delivers the watcher's already-registered continuation finds `stopWatcher` as `none` and
returns without cancelling an armed read. Called once; a second call finds no handle. -/
private def resolveWatcher (watcher : LeanIn.Task.Task (Except IO.Error Unit)) : EA Unit := do
  let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.resumeShared
  liftIO (LeanIn.Task.Task.cancel watcher push (.ok ()))

private def retireStopWatcher (session : SendSession) : EA Unit := do
  match ← liftIO session.stopWatcher.get with
  | none => pure ()
  | some watcher =>
      liftIO (session.stopWatcher.set none)
      resolveWatcher watcher

/-- The representation of one early exchange handle: the carrier and the claim it holds, the
exchange's controls, the engine state and queued actions, the deferred request body and its
concurrent-send state, and the flags the two pull routes share. -/
private structure ExchangeImpl where
  connection : Connection
  /-- The controls this exchange's carrier reads and writes run under. -/
  controls : Controls
  /-- The carrier claim this exchange holds. -/
  generation : Nat
  engine : IO.Ref Http.Engine.State
  pending : IO.Ref (Array Http.Engine.Action)
  terminal : IO.Ref Bool
  /-- The request body source this exchange still has to write, `none` once the whole request is on
  the wire. -/
  deferredBody : IO.Ref (Option Http.BodySource)
  /-- Whether the final response head has been delivered. The deferred body is written only after
  this, so the head always precedes the first source pull. -/
  headSeen : IO.Ref Bool
  /-- The concurrent-send state, once `Exchange.nextEventWhileSending` has adopted the deferred
  source. While it is present, both pull routes drive the response through it; after a final head is
  observed, no further source step is admitted. -/
  send : IO.Ref (Option SendSession)
  /-- The deferred source was abandoned before it reported its end, because the final response
  arrived first. No further source step is admitted and no later request-body write is started; any
  already-admitted result is discarded. -/
  sourceAbandoned : IO.Ref Bool
  /-- The response completed after an abandoned source; exactly one later pull reports the typed
  `Error.sendFailed`. -/
  refusalPending : IO.Ref Bool

namespace Exchange

/-- The operations behind an early exchange, kept in a private spec so the public type has no public
eliminator: no `casesOn` can reach the carrier, the engine state, or the deferred body behind one. -/
private structure Spec where
  ty : Type
  ofImpl : ExchangeImpl → ty
  toImpl : ty → ExchangeImpl

private def specImpl : Spec where
  ty := ExchangeImpl
  ofImpl := id
  toImpl := id

private opaque spec : Spec := specImpl

end Exchange

/-- **A pull handle for one exchange started by `openExchange`.** A token rather than a record: the
carrier claim, the engine state, and the deferred source are the private spec's, so a caller drives
the exchange through `nextEvent`, `nextEventWhileSending`, and `close`, and never reaches the
carrier directly.

The rendered request head has been written and the handle is returned before the response head is
read and before a source-backed request body is pulled. `Exchange.nextEvent` delivers the final head
first, then body pieces and trailers in engine order, then `none`. The pull after the head writes
the deferred request body, so the head is observable while the source is still unpulled and a write
failure ends the exchange with the typed error. `Exchange.nextEventWhileSending` instead advances
that body beside the response read, so a final head that arrives mid-body is returned without
waiting for the source to finish; the response still streams in engine order, and one typed refusal
follows an abandoned source. `Exchange.close` ends the handle early without pulling that source. The
handle runs one closing-mode exchange: completion, a terminal failure, or `close` releases the
carrier. -/
def Exchange : Type := (Exchange.spec).ty

namespace Exchange

private def ofImpl (impl : ExchangeImpl) : Exchange := (Exchange.spec).ofImpl impl

private def toImpl (exchange : Exchange) : ExchangeImpl := (Exchange.spec).toImpl exchange

private def connection (exchange : Exchange) : Connection := (toImpl exchange).connection

private def controls (exchange : Exchange) : Controls := (toImpl exchange).controls

private def generation (exchange : Exchange) : Nat := (toImpl exchange).generation

private def engine (exchange : Exchange) : IO.Ref Http.Engine.State := (toImpl exchange).engine

private def pending (exchange : Exchange) : IO.Ref (Array Http.Engine.Action) :=
  (toImpl exchange).pending

private def terminal (exchange : Exchange) : IO.Ref Bool := (toImpl exchange).terminal

private def deferredBody (exchange : Exchange) : IO.Ref (Option Http.BodySource) :=
  (toImpl exchange).deferredBody

private def headSeen (exchange : Exchange) : IO.Ref Bool := (toImpl exchange).headSeen

private def send (exchange : Exchange) : IO.Ref (Option SendSession) := (toImpl exchange).send

private def sourceAbandoned (exchange : Exchange) : IO.Ref Bool :=
  (toImpl exchange).sourceAbandoned

private def refusalPending (exchange : Exchange) : IO.Ref Bool :=
  (toImpl exchange).refusalPending

end Exchange

/-- Adopt one engine transition for the exchange through the shared carrier rule. -/
private def Exchange.adopt (exchange : Exchange) (transition : Http.Engine.Transition) :
    IO Unit :=
  adoptTransition exchange.connection exchange.engine exchange.pending transition

/-- Complete the exchange. The route is one-shot and closing, so completion reserves the carrier's
close; a close that fails ends the claim anyway and is raised without another release attempt. -/
private def Exchange.finish (exchange : Exchange) : EA Unit := do
  liftIO (exchange.terminal.set true)
  if ← liftIO (exchange.connection.finishClaim exchange.generation false) then
    exchange.connection.runClose
  else
    pure ()

/-- Release the carrier of a failed exchange, returning a release failure as a value so the
handler that reports the primary failure can name both. -/
private def Exchange.releaseQuietly (exchange : Exchange) : EA (Option Error) := do
  liftIO (exchange.terminal.set true)
  if ← liftIO (exchange.connection.endClaimIfHeld exchange.generation) then
    try
      exchange.connection.runClose
      pure none
    catch error => pure (some error)
  else
    pure none

/-- What one queued engine action decided for a pull. -/
private inductive ActionStep where
  /-- No queued action is pending; the pull must read the carrier. -/
  | none
  /-- One action was consumed without deciding this pull. -/
  | consumed
  /-- One action was consumed and this pull reports this outcome: an event, or `none` after
  completion. -/
  | emit (result : Option ExchangeEvent)

/-- Consume one queued engine action. This is the one place an action becomes an `ExchangeEvent`,
so the ordinary and sending pulls cannot diverge in the response stream or in its terminal
handling. A final response head abandons an unfinished source: it admits no additional source step,
starts no later request-body write, and discards any result from an already-admitted step. A source
whose end step was already consumed is not an abandonment. -/
private def Exchange.takeAction (exchange : Exchange) : EA ActionStep := do
  let pending ← liftIO exchange.pending.get
  match pending[0]? with
  | none => pure .none
  | some action =>
      liftIO (exchange.pending.set (pending.extract 1 pending.size))
      match action with
      | .responseHead head =>
          liftIO (noteHeadReuse exchange.connection head)
          liftIO (exchange.headSeen.set true)
          match ← liftIO exchange.send.get with
          | some session =>
              if !(← liftIO exchange.sourceAbandoned.get) && !(← liftIO session.ended.get) then do
                liftIO (exchange.sourceAbandoned.set true)
                liftIO (session.pool.shutdown)
                retireStopWatcher session
          | none => pure ()
          pure (.emit (some (.head {
            version := head.version, status := head.status, headers := head.headers })))
      | .bodyChunk bytes =>
          if bytes.isEmpty then
            pure .consumed
          else
            pure (.emit (some (.piece (.data bytes))))
      | .trailers fields => pure (.emit (some (.piece (.trailers fields))))
      | .complete =>
          exchange.finish
          if ← liftIO exchange.sourceAbandoned.get then
            liftIO (exchange.refusalPending.set true)
          pure (.emit none)
      | .switchProtocols _ =>
          throw (.receiveFailed
            "the response switched protocols; the exchange handle has no takeover")
      | .fail failure => throw (.protocolFailed failure)
      | .writeRequestHead _ | .writeRequestBody _ | .writeRequestBodySource _ =>
          throw (.sendFailed "the engine emitted a request-write action after the request start")

/-- Consume queued actions until one decides the pull. The absolute deadline is refused before
each action, so a piece the engine or the TLS session buffered earlier is not delivered past the
instant. -/
private partial def Exchange.takeQueuedEvent (exchange : Exchange) :
    EA (Option (Option ExchangeEvent)) := do
  requireBeforeDeadline exchange.controls
  match ← exchange.takeAction with
  | .emit result => pure (some result)
  | .consumed => exchange.takeQueuedEvent
  | .none => pure none

/-- One pull of the ordinary route. A response head here is the final head; a switching response
ends the HTTP exchange and this handle has no takeover, so a later pull refuses it. -/
private partial def Exchange.pull (exchange : Exchange) :
    EA (Option ExchangeEvent) := do
  if ← liftIO exchange.terminal.get then
    pure none
  else
    match ← exchange.takeQueuedEvent with
    | some result => pure result
    | none =>
        let state ← liftIO exchange.engine.get
        let observation ← exchange.connection.link.read exchange.controls ()
        liftIO (exchange.adopt (Http.Engine.step state observation.toEngineInput))
        exchange.pull

/-- Wind down: the pump admits no further source step, discards any already-resolved result, retires
the caller-stop watcher, and tells the pool to stop without waiting. A job admitted before shutdown
may still invoke or finish its callback on the pool thread; its result is discarded and cannot lead
to another write. -/
private def Exchange.endSending (exchange : Exchange) : EA Unit := do
  match ← liftIO exchange.send.get with
  | none => pure ()
  | some session =>
      liftIO (exchange.sourceAbandoned.set true)
      liftIO (session.pool.shutdown)
      retireStopWatcher session

/-- Adopt a deferred source for concurrent sending: create this exchange's private pool, hooks,
and step state. Nothing is started here, so the first source effect is ordered after the pull's
deadline and stop checks. -/
private def Exchange.adoptSend (exchange : Exchange) (source : Http.BodySource) :
    EA SendSession := do
  let pool ← liftIO (LeanIn.Runtime.BlockingPool.new 1)
  let hooks ← liftIO LeanIn.Runtime.Hooks.new
  let reader ← liftIO (IO.mkRef (none : Option Http.BodyReader))
  let written ← liftIO (IO.mkRef 0)
  let step ← liftIO (IO.mkRef (none : Option SendStepState))
  let activeStop ← liftIO (IO.mkRef (none : Option (LeanIn.Task.Task Unit)))
  let stopWatcher ← liftIO (IO.mkRef (none : Option (LeanIn.Task.Task (Except IO.Error Unit))))
  let ended ← liftIO (IO.mkRef false)
  let session : SendSession :=
    { pool, hooks, source, reader, declared := source.length, written, step, activeStop,
      stopWatcher, ended }
  liftIO (exchange.send.set (some session))
  pure session

/-- The caller-stop watcher body: waits for the caller's stop, then cancels the armed read's stop
handle unless the watcher has been retired from the session. -/
private async def startStopWatcherMachine (u : Unit)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (callerStop : LeanIn.Task.Task Unit)
    (activeStop : IO.Ref (Option (LeanIn.Task.Task Unit)))
    (stopWatcher : IO.Ref (Option (LeanIn.Task.Task (Except IO.Error Unit)))) : Unit := do
  let _unused := u
  let _callerStop : Unit := await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.await callerStop))
  let watcherState : Option (LeanIn.Task.Task (Except IO.Error Unit)) :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO stopWatcher.get))
  match watcherState with
  | none => return ()
  | some _ =>
      let activeState : Option (LeanIn.Task.Task Unit) :=
        await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO activeStop.get))
      match activeState with
      | some stop =>
          await (LeanIn.Async.awaitOp push
            (LeanIn.Task.Async.ofIO (LeanIn.Task.Task.cancel stop push ())))
      | none => pure ()
      return ()

/-- Watch the caller's stop once for the whole exchange. While a read is armed beside the source,
a cancelled caller stop resolves that read's own stop handle, so a stop does not wait for the next
source step. A stop that arrives while no read is armed is observed by the pump's boundary check;
the re-check in `Exchange.readBesideSource` closes the gap between storing the handle and this
watcher reading it. The handle is kept in the session so the watcher can be retired when the
source side ends, rather than staying parked on a caller stop that may never arrive.

Mapping note: the watcher body is the compiled `startStopWatcherMachine`, started through
`Task.Async.spawn` as a machine child whose handle is retained in the session for retirement. Its
awaits go through `LeanIn.Async.awaitOp` on the exchange's shared push; after the caller stop
resolves, the machine re-reads the session's `stopWatcher` slot and does not cancel an armed read
once `retireStopWatcher` has cleared it, so a retired watcher's late continuation is a no-op. -/
private def Exchange.startStopWatcher (exchange : Exchange) (session : SendSession) : EA Unit := do
  let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.resumeShared
  let callerStop := exchange.controls.stop
  let watcher ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.spawn
      (startStopWatcherMachine () push callerStop session.activeStop session.stopWatcher))
  liftIO (session.stopWatcher.set (some watcher))

/-- Start the next source action on the pool: the source is opened first, then the opened reader
is pulled. The step's stop handle is created with it and resolved by a watcher on that step, so a
response read is interrupted exactly when this step has work waiting; the handle is never reused,
so a resolution can only name the step that was actually outstanding. -/
private def Exchange.startSourceStep (exchange : Exchange) (session : SendSession) : EA Unit := do
  let stop ← liftIO freshStop
  let admission ← liftIO (IO.mkRef (none : Option Bool))
  let admissionSignal ←
    liftIO (IO.Promise.new (α := Except IO.Error Unit))
  let action : IO (Except Error SendStep) ←
    match ← liftIO session.reader.get with
    | some reader => pure (pullStep reader)
    | none => pure (openStep session.source)
  let task ← spawnSendStep session.pool session.hooks exchange.controls.stop.token
    exchange.terminal exchange.sourceAbandoned admission admissionSignal action
  liftIO (session.step.set (some { task, stop, admission, admissionSignal }))
  wakeOn task stop

/-- Write one source step's result on the carrier. The framing and its checks are the deferred
write's own helpers, so a piece reaches the wire exactly as the sequential route renders it. Every
write here runs with no read outstanding, so a TLS session is never called from two directions at
once. -/
private def Exchange.consumeSend (exchange : Exchange) (session : SendSession)
    (result : Except Error SendStep) : EA Unit := do
  match result with
  | .error error => throw error
  | .ok (.opened reader) =>
      liftIO (session.reader.set (some reader))
  | .ok (.piece bytes) =>
      if bytes.isEmpty then
        pure ()
      else do
        match session.declared with
        | some declared =>
            let written ← liftIO session.written.get
            checkFixedPiece written declared bytes.size
            exchange.connection.link.write exchange.controls bytes
            liftIO (session.written.set (written + bytes.size))
        | none => writeChunkedPiece exchange.connection.link exchange.controls bytes
  | .ok .ended =>
      match session.declared with
      | some declared =>
          let written ← liftIO session.written.get
          checkFixedEnd written declared
      | none => exchange.connection.link.write exchange.controls Http.Engine.chunkTerminator
      liftIO (session.ended.set true)
      liftIO (session.pool.shutdown)
      retireStopWatcher session

/-- Read the response with no source step in flight: the source has ended or was abandoned, so
the ordinary carrier read and the caller's own controls apply. -/
private def Exchange.readResponseOnly (exchange : Exchange) : EA Unit := do
  let state ← liftIO exchange.engine.get
  let observation ← exchange.connection.link.read exchange.controls ()
  liftIO (exchange.adopt (Http.Engine.step state observation.toEngineInput))

/-- The admission wait on the machine-await composition: awaits the leaf promise await as a task-op
through `awaitOp` on the caller's shared push, mapping its channel onto this adapter's typed send
failure. -/
private async def waitAdmissionMachine (u : Unit)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (hooks : LeanIn.Runtime.Hooks)
    (signal : IO.Promise (Except IO.Error Unit)) :
    Except Error Unit := do
  let _unused := u
  let result : Except IO.Error Unit :=
    await (LeanIn.Async.awaitOp push (LeanIn.Runtime.Leaf.awaitPromiseE hooks signal))
  let mapped : Except Error Unit :=
    match result with
    | .ok () => .ok ()
    | .error error => .error (.sendFailed
        s!"the request body source admission failed: {error}")
  return mapped

/-- Wait for a source step's admission signal on the machine-await composition, mapping its channel
onto this adapter's. The pool job resolves it from its own thread, so the carrier parks without
blocking.

Mapping note: the hand-written CPS step
`(Leaf.awaitPromiseE hooks signal).step (fun result ctx' => k ... ctx') ctx` is replaced by the
compiled `waitAdmissionMachine`, which awaits `Leaf.awaitPromiseE hooks signal` as a task-op through
`LeanIn.Async.awaitOp` on the step's `resumeShared` push; the awaited op's `Except IO.Error Unit` stays
in the value and is mapped to the typed `.sendFailed` inside the machine, so an admission failure keeps
its error text. -/
private def waitAdmission (hooks : LeanIn.Runtime.Hooks)
    (signal : IO.Promise (Except IO.Error Unit)) : EA Unit :=
  show LeanIn.Task.Async (Except Error Unit) from do
    let push ← LeanIn.Task.Async.resumeShared
    let result? ← waitAdmissionMachine () push hooks signal
    match result? with
    | .ok result => pure result
    | .error error => LeanIn.Task.Async.ofIO (throw error)

/-- Whether the step's pool job admitted the callback. The recorded state is read first, so an
already-admitted step costs one ref read and does not park; only an unresolved admission waits on
the job's signal. -/
private def Exchange.awaitAdmission (exchange : Exchange) (state : SendStepState) :
    EA Bool := do
  match ← liftIO state.admission.get with
  | some admitted => pure admitted
  | none =>
      let _ ← waitAdmission exchange.controls.hooks state.admissionSignal
      match ← liftIO state.admission.get with
      | some admitted => pure admitted
      | none => throw (.sendFailed "the request body source did not report its admission")

/-- Read the response beside an unresolved source step.

The job's admission is awaited first, so the read never starts for a source step that was not admitted.
An already-admitted pull may have its user callback begin after the head is observed; if the response
wins, its result is discarded and never written. A job that observed the caller's stop skipped the
callback and reports cancellation here instead of a source effect; an ending exchange leaves the
carrier untouched and an already-abandoned source is read past, while only a refused submission
reports the step's typed send failure. The read then uses this step's own
stop handle: it is resolved by the step's watcher when the source has work waiting, or by the
exchange-scoped caller-stop watcher; the read itself is never cancelled, so a winning stop leaves
the carrier's bytes buffered for the next read. A stop winner whose caller token is set is fed to
the engine as the cancellation it is. A source winner consumed nothing: the next loop consumes the
step and writes it. -/
private def Exchange.readBesideSource (exchange : Exchange) (session : SendSession)
    (state : SendStepState) : EA Unit := do
  if ← exchange.awaitAdmission state then do
    liftIO (session.activeStop.set (some state.stop))
    if ← stopSet exchange.controls then
      liftIO (session.activeStop.set none)
      throw (.protocolFailed .cancelled)
    let engine ← liftIO exchange.engine.get
    let observation ← exchange.connection.link.read
      { exchange.controls with stop := state.stop } ()
    liftIO (session.activeStop.set none)
    match observation with
    | .stopped =>
        if ← stopSet exchange.controls then
          liftIO (exchange.adopt (Http.Engine.step engine RawRead.stopped.toEngineInput))
        else
          pure ()
    | other => liftIO (exchange.adopt (Http.Engine.step engine other.toEngineInput))
  else do
    -- The job skipped the callback: the exchange had ended, the caller had stopped, or the source
    -- was already abandoned. Classify that same published state in the order the job used; only a
    -- refused submission reaches the last branch, whose typed failure is the step's own result.
    liftIO (session.step.set none)
    resolveStop state.stop
    if ← liftIO exchange.terminal.get then
      -- The exchange is over: do not touch the carrier, so a close that freed it is not raced. The
      -- pump's next terminal check returns `none`.
      pure ()
    else if ← stopSet exchange.controls then
      throw (.protocolFailed .cancelled)
    else if ← liftIO exchange.sourceAbandoned.get then
      exchange.readResponseOnly
    else do
      let result ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.await state.task)
      exchange.consumeSend session result

/-- Give the response priority over an already-resolved source step.

The step's stop handle is resolved synchronously first — `Task.cancel` resolves through
`Join.resolveFirst`, so the step watcher's own resolution is the same no-op — which is why the read
cannot wait for the peer even when that watcher has not run yet. In `ReadSlot.recv?` the readiness
handle is listed before the stop, so an outcome the reader has already buffered wins and is
consumed; a stop winner consumes nothing. A stop winner is arbitrated exactly as the ordinary
beside-source read arbitrates it: a caller stop that has been signalled since the pump's entry check
is fed to the engine as the cancellation it is and the source result is left unconsumed, while only
a source-only stop consumes that result once.

Response bytes that keep arriving are processed the same way, and because the handle stays resolved
an empty arbitration returns at once, so the pump never parks on a source result it has observed.

Queued engine actions still win first: the caller consumes them before this runs, so a final head
already decoded abandons the source instead of this being reached. -/
private def Exchange.arbitrateSend (exchange : Exchange) (session : SendSession)
    (state : SendStepState) (result : Except Error SendStep) : EA Unit := do
  resolveStop state.stop
  let engine ← liftIO exchange.engine.get
  match ← exchange.connection.link.read
      { exchange.controls with stop := state.stop } () with
  | .stopped =>
      if ← stopSet exchange.controls then
        liftIO (exchange.adopt (Http.Engine.step engine RawRead.stopped.toEngineInput))
      else do
        liftIO (session.step.set none)
        exchange.consumeSend session result
  | observation =>
      liftIO (exchange.adopt (Http.Engine.step engine observation.toEngineInput))

/-- Advance the exchange while the source is being sent: consume a resolved source step, or start
the next one and read beside the unresolved one. A resolved step is given the response read first,
so buffered head bytes win before a ready piece is written; once the source is abandoned a resolved
step is discarded without a read or a write. -/
private def Exchange.sendingStep (exchange : Exchange) (session : SendSession) : EA Unit := do
  if ← stopSet exchange.controls then
    throw (.protocolFailed .cancelled)
  match ← liftIO session.step.get with
  | some state =>
      match ← liftIO (LeanIn.Task.Join.value? state.task.cell) with
      | some result =>
          if ← liftIO exchange.sourceAbandoned.get then
            liftIO (session.step.set none)
            exchange.readResponseOnly
          else
            exchange.arbitrateSend session state result
      | none =>
          if ← liftIO exchange.sourceAbandoned.get then
            exchange.readResponseOnly
          else
            exchange.readBesideSource session state
  | none =>
      if ← liftIO exchange.sourceAbandoned.get then
        exchange.readResponseOnly
      else if ← liftIO session.ended.get then
        exchange.readResponseOnly
      else
        Exchange.startSourceStep exchange session

/-- One pull while the source is being sent. Queued response actions are delivered first, so a
final head already decoded wins before another source piece could be written. -/
private partial def Exchange.sendingPull (exchange : Exchange) : EA (Option ExchangeEvent) := do
  match ← liftIO exchange.send.get with
  | none => exchange.pull
  | some session =>
      if ← liftIO exchange.terminal.get then
        pure none
      else
        match ← exchange.takeQueuedEvent with
        | some result => pure result
        | none => do
            exchange.sendingStep session
            exchange.sendingPull

/-- One pull of an early exchange, shared by both routes.

The first pull reads the response, so the final head arrives before a deferred request body source
is touched. On the ordinary route, the first pull after the head writes that source and reports its
failure, or the wire write's failure, once as the typed error. On the sending route, the source is
opened on the exchange's own pool and its pieces are written beside the response read; once such a
session exists, both routes drive the response through it without another source effect.

A final head observed while a source is being sent abandons it: no further source step is admitted,
and no subsequent request-body write is started. An already-admitted pull may begin executing its
callback after the head; its result is discarded. The response streams on. When that response
completes, exactly one later pull from either route reports
`Error.sendFailed`; every later pull is terminal. A typed failure replaces every later pull. -/
private def Exchange.pullEvent (exchange : Exchange) (whileSending : Bool) :
    EA (Option ExchangeEvent) := do
  if ← liftIO exchange.refusalPending.get then
    liftIO (exchange.refusalPending.set false)
    throw (.sendFailed "the request body source was abandoned when the response arrived")
  try
    if ← liftIO exchange.terminal.get then
      pure none
    else if whileSending then
      match ← liftIO exchange.send.get with
      | some _ => exchange.sendingPull
      | none =>
          match ← liftIO exchange.deferredBody.get with
          | some source =>
              liftIO (exchange.deferredBody.set none)
              if ← liftIO exchange.headSeen.get then
                -- A final head delivered before this step already won the race, so the source is
                -- abandoned without ever being opened or pulled.
                liftIO (exchange.sourceAbandoned.set true)
                exchange.pull
              else do
                let session ← exchange.adoptSend source
                exchange.startStopWatcher session
                exchange.sendingPull
          | none => exchange.pull
    else
      match ← liftIO exchange.send.get with
      | some _ => exchange.sendingPull
      | none =>
          if ← liftIO exchange.headSeen.get then
            match ← liftIO exchange.deferredBody.get with
            | some source =>
                requireBeforeSource exchange.controls
                liftIO (exchange.deferredBody.set none)
                writeBodySource exchange.connection.link exchange.controls source
            | none => pure ()
          exchange.pull
  catch error =>
    liftIO (exchange.terminal.set true)
    exchange.endSending
    match ← exchange.releaseQuietly with
    | some cleanup => throw (releaseFailure error cleanup)
    | none => throw error

/-- Deliver the next increment of an early exchange on the ordinary route: the final response head
first, then body pieces and trailers, then `none` after completion.

The first pull reads the response, so the head arrives before a deferred request body source is
touched. The first pull after the head writes that source and reports its failure, or the wire
write's failure, once as the typed error. A typed failure replaces every later pull.

That deferred pull first refuses a deadline or stop that is already set, so a stop signalled after
the head and before the pull starts no source effect. The source callbacks take no stop parameter,
so a callback already running is not preempted.

`Exchange.close` ends the handle without another pull: it discards an unwritten deferred source and
releases the carrier through the exchange's single-close reservation. -/
def Exchange.nextEvent (exchange : Exchange) : EA (Option ExchangeEvent) :=
  Exchange.pullEvent exchange false

/-- Deliver the next increment of an early exchange while advancing the deferred request body
beside the response read. This is the additive early-response route for a peer that can answer
before the whole request body has been sent.

Each source step is admitted on the private pool before the corresponding response read, so a blocked
`openReader` or `next` does not occupy the carrier. Every returned piece is written on the carrier.
Once a final head is observed, no further source step is admitted and no later request-body chunk is
written. An already-admitted pull may begin executing its user callback after the head; its result is
discarded and never written. The response head, body pieces, and trailer section
are then delivered in engine order; after completion, the next pull from either route reports one
typed `Error.sendFailed` for the abandoned source, and every later pull is `none`.

The pool is private to the exchange and created only when this route first adopts the deferred
source; `Exchange.close` and a terminal failure wind it down without waiting for a callback that is
already running. With no deferred source this pulls the response exactly like `Exchange.nextEvent`.

The pump performs every carrier read and write itself and keeps at most one carrier operation in
flight, so a TLS session is never called concurrently from two directions. A response read beside
the source is interrupted only through the non-consuming readiness stop: that read consumes
nothing, and the carrier's bytes stay buffered for the next read. -/
def Exchange.nextEventWhileSending (exchange : Exchange) : EA (Option ExchangeEvent) :=
  Exchange.pullEvent exchange true

/-- Close the exchange without another pull. The handle becomes terminal, queued events and an
unwritten deferred request body are discarded — the source is never opened or pulled — and a
concurrent-send session is wound down, discarding a callback that is still running rather than
waiting for it. The exchange's carrier claim is ended under the carrier's single-close
reservation. Idempotent: every close after the first finds the carrier closing or closed and
reports success, and a failed release stays retryable. A release failure is reported as the
carrier's own `ConnectionError`. -/
def Exchange.close (exchange : Exchange) : EA (Except ConnectionError Unit) := do
  liftIO (exchange.terminal.set true)
  liftIO (exchange.deferredBody.set none)
  liftIO (exchange.pending.set #[])
  liftIO (exchange.refusalPending.set false)
  exchange.endSending
  if ← liftIO (exchange.connection.endClaim exchange.generation) then
    try
      exchange.connection.runClose
      pure (.ok ())
    catch error => pure (.error (.exchange error))
  else
    pure (.ok ())

/-- Start one exchange and return a pull handle before the response head is read and before a
source-backed request body is pulled. The rendered request head, and a request without a source's
whole body, is written before this returns. The carrier is rendered in the closing mode, matching
`openStream`. -/
private def Connection.startDeferred (connection : Connection) (request : Request)
    (controls : Controls) : EA (Except ConnectionError Exchange) := do
  match ← connection.checkRequest request with
  | .error error => return .error error
  | .ok () => pure ()
  let start := Http.Engine.start connection.config.limits request
    (requestHeadMode request .closing)
  match requestBytes start with
  | .error error => return .error (.exchange error)
  | .ok bytes =>
      match ← deadlineState controls with
      | .reached =>
          if ← stopSet controls then
            return .error (.exchange (.protocolFailed .cancelled))
          else
            return .error (.exchange (.protocolFailed .deadlineExpired))
      | _ => pure ()
      match ← liftIO connection.claim with
      | .error error => return .error error
      | .ok generation =>
          let writeResult : Except Error Unit ← try
              bytes.forM fun chunk => connection.link.write controls chunk
              pure (.ok ())
            catch error => pure (.error error)
          match writeResult with
          | .error error =>
              match ← connection.abandon generation with
              | none => return .error (.exchange error)
              | some cleanup => return .error (.exchange (releaseFailure error cleanup))
          | .ok () =>
              let engine ← liftIO (IO.mkRef start.state)
              let pending ← liftIO (IO.mkRef (#[] : Array Http.Engine.Action))
              let terminal ← liftIO (IO.mkRef false)
              let deferredBody ← liftIO (IO.mkRef request.bodySource)
              let headSeen ← liftIO (IO.mkRef false)
              let send ← liftIO (IO.mkRef (none : Option SendSession))
              let sourceAbandoned ← liftIO (IO.mkRef false)
              let refusalPending ← liftIO (IO.mkRef false)
              pure (.ok (Exchange.ofImpl {
                connection, controls, generation, engine, pending, terminal,
                deferredBody, headSeen, send, sourceAbandoned, refusalPending }))

/-- Open one exchange and return its pull handle before the response head is read and before the
request body source is first pulled. The rendered request head is written before this returns; a
source-backed request leaves its body unwritten. `Exchange.nextEvent` reads the response, so the
final head is delivered while the source is still unpulled, and the next pull writes the request
body, reporting any write failure as the typed error. This route is for a peer that can answer
before the request body is complete; a peer that waits for the whole body before responding blocks
the head pull until the exchange's absolute deadline or stop token fires.

The request is rendered in the closing mode, so the carrier is released when the exchange ends. A
caller can end the handle early with `Exchange.close`; that discards the unwritten source without
pulling it. This route is additive: `openStream` still writes the whole request and returns after
the response head. -/
def openExchange (config : Config) (request : Request) (controls : Controls) :
    EA Exchange := do
  let connection ← connect config request controls
  match ← connection.startDeferred request controls with
  | .ok exchange => pure exchange
  | .error error =>
      let mapped := connectionErrorToError error
      match ← connection.close with
      | .ok () => throw mapped
      | .error (.exchange cleanup) => throw (releaseFailure mapped cleanup)
      | .error _ => throw mapped

end TransportLeanin

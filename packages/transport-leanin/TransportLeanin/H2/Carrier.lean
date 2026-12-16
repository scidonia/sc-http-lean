/-
  The pinned HTTP/2 carrier bridge: `Http.H2` frames over one owner-lane `PinnedClient`.

  This module carries the std HTTP/2 multiplexer (`Http.H2.Multiplexer`) over a plain TCP
  connection opened through `LeanIn.Net.Tcp.PinnedClient`. The route is **cleartext h2c
  prior-knowledge only**: it opens a plain TCP connection and writes the HTTP/2 connection preface,
  with no TLS session or ALPN offer. A request whose scheme is not `http` is refused before a socket
  is made, and TLS is outside this module's boundary.

  ## Topology decision: the owner-lane shape

  `Http.H2.Multiplexer` is Std.Async/IO-shaped over an IO `Http.H2.Carrier`: its reader is an OS
  task that loops on `Carrier.read`, its writes are synchronous IO calls, and its blocking awaits
  wait on a condvar. LeanIn's pinned client is owner-lane-affine: the lane that connected its handle
  owns every later read, write and close, and the caller's carrier loop is driven only while a
  `Runtime.runOn` program is outstanding. Two shapes are rejected by that:

  * a per-call `runOn` bridge for carrier read and write from the multiplexer's reader task would
    put two concurrent drivers on one caller-owned loop, which the runtime refuses; and
  * parking the driving thread on a Std condvar completion cell stops the pump, so the relays can
    never move a byte.

  The chosen shape is the owner-lane relay topology:

  * **reader relay** — a lane child parked on `PinnedClient.recv?` that pushes inbound chunks into
    the inbound mailbox. Its clean end, its failure, or the caller's stop publishes a terminal into
    the mailbox so the multiplexer's reader task observes `read` ending or failing.
  * **writer relay** — a lane child parked on a `LeanIn.Task.Sync.Channel` receive that calls
    `PinnedClient.sendAll` for each queued buffer.
  * **carrier write is fire-and-forget enqueue** — `Carrier.write` enqueues the buffer into the
    writer channel and returns. The actual `sendAll` happens later on the owner lane, so this
    bridge cannot report a socket write failure through the call that queued the bytes. Instead a
    writer-relay send failure publishes a terminal read failure into the inbound mailbox, which
    makes the driver's reader fail every open and queued stream with a typed transport failure. A
    full or closed writer channel is refused immediately as `writeFailed`.
  * **carrier read** — `Carrier.read n` blocks the calling task on the inbound mailbox and returns
    at most `n` octets; returning fewer is ordinary, and an empty result means the connection is
    closed. Buffered chunks are returned before a published terminal.
  * **blocking interactions park lane-side** — `Http.H2.Multiplexer.new`'s synchronous handshake
    and `Http.H2.StreamHandle.await` both block an OS thread, so each runs on a
    `LeanIn.Runtime.BlockingPool` job waited for through `spawnBlockingE` while the `runOn`
    program is parked. The driving thread therefore keeps pumping the owner loop for the whole
    wait, and the relays run while the handshake or handle awaits its bytes.

  The rejected alternative — a dedicated carrier thread via `startCarriersFrom` plus foreign
  reply-cell dispatch for every operation — is workable but adds a second concurrency discipline;
  this module uses the owner-lane shape.

  ## Driver precondition

  The caller drives everything from the owner thread inside `Runtime.withCarrierLoop`. Every
  operation is issued through a `Runtime.runOn`-shaped entry point against that same caller-owned
  carrier loop and executor: `connect`, `Connection.submit`, `Connection.await`,
  `Connection.cancel`, `Connection.deadline` and `Connection.close` each run one `runOn` program on
  that loop. Every carrier operation stays on that loop's owner lane, and every await parks inside
  the `runOn` program so the loop is pumped for the whole wait. The loop must be the one the
  calling thread created with `withCarrierLoop`; the caller must issue every operation on the
  returned connection — including every later submit, await, cancel, deadline and close — from that
  same owner thread while the loop is alive. A connection or a handle that outlives the
  `withCarrierLoop` continuation has no driver and its operations cannot complete. This is the same
  documented precondition `TransportLeanin.pooledPool` carries.

  ## Failure mapping

  Carrier write failures map to `Error.sendFailed`, carrier read failures to
  `Error.receiveFailed`, and a TCP connect or relay-setup failure to `Error.connectFailed`. An
  HTTP/2 stream outcome maps its transport failures the same way. `StreamError.cancelled` and
  `StreamError.deadline` keep their distinct classes as `Error.protocolFailed .cancelled` and
  `Error.protocolFailed .deadlineExpired`, and `StreamError.unsupportedRequest` becomes
  `Error.protocolFailed (.invalidRequestBody detail)`. `TransportLeanin.Error` has no HTTP/2
  protocol or compression constructor, so an HTTP/2 protocol or HPACK refusal is reported as
  `Error.receiveFailed` carrying the structured value's rendering rather than being silently
  folded into a success or a transport write failure.

  The route carries no replay or `unprocessed?` promise: the owner-lane bridge emits frames as it
  receives them and keeps no replay point for a refused stream, so a caller must not read an
  unprocessed prefix out of an outcome from this route.

  This module is imported directly (`import TransportLeanin.H2.Carrier`); the package facade does
  not re-export it.
-/
import Http.H2Driver
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Blocking
import LeanIn.Sched.Executor
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error

namespace TransportLeanin.H2

open Http

/-! ## Failure mapping -/

/-- The carrier failure for one pinned network error, preserving the operation's class. -/
private def netMessage : LeanIn.Net.Error → String
  | .connect message => message
  | .dns message => message
  | .deadline => "the carrier deadline expired"
  | .cancelled => "the carrier operation was cancelled"
  | .busy => "the carrier is already busy with another operation"
  | .closed => "the carrier is closed"
  | .io message => message

/-- A connection refusal, classified on the adapter's error channel. A resolver refusal stays
`resolveFailed`; every other connect or deadline refusal is `connectFailed`. -/
private def netFailure (operation : String) : LeanIn.Net.Error → Error
  | .dns message => .resolveFailed message
  | .deadline => .connectFailed s!"{operation}: the deadline expired"
  | .cancelled => .connectFailed s!"{operation}: {netMessage .cancelled}"
  | .connect message => .connectFailed message
  | error => .connectFailed s!"{operation}: {netMessage error}"

/-- The adapter class for one HTTP/2 carrier failure. -/
private def transportErrorToError : Http.H2.TransportError → Error
  | .writeFailed detail => .sendFailed detail
  | .readFailed detail => .receiveFailed detail
  | .closed => .receiveFailed "the HTTP/2 connection closed"

/-- The adapter class for one HTTP/2 exchange refusal. The shared `Error` type has no HTTP/2
protocol or compression constructor, so the peer's protocol and compression refusals are reported
as `receiveFailed` with the structured refusal rendered in the detail. -/
private def exchangeErrorToError : Http.H2.ExchangeError → Error
  | .transport error => transportErrorToError error
  | .protocol error => .receiveFailed s!"HTTP/2 protocol refusal: {reprStr error}"
  | .hpack error => .receiveFailed s!"HTTP/2 header-compression refusal: {reprStr error}"
  | .unsupportedRequest detail => .protocolFailed (.invalidRequestBody detail)

/-- The adapter class for one terminal HTTP/2 stream outcome. -/
private def streamErrorToError : Http.H2.StreamError → Error
  | .transport error => transportErrorToError error
  | .protocol error => .receiveFailed s!"HTTP/2 protocol refusal: {reprStr error}"
  | .hpack error => .receiveFailed s!"HTTP/2 header-compression refusal: {reprStr error}"
  | .unsupportedRequest detail => .protocolFailed (.invalidRequestBody detail)
  | .cancelled => .protocolFailed .cancelled
  | .deadline => .protocolFailed .deadlineExpired

/-! ## Inbound mailbox -/

/-- The inbound mailbox's state: pending chunks in FIFO order, and the terminal published by the
reader relay or the writer relay. A terminal does not discard bytes already queued; `read` drains
the chunks before reporting the terminal. -/
private structure InboundState where
  front : List ByteArray := []
  back : List ByteArray := []
  terminal : Option (Except Http.H2.TransportError Unit) := none

/-- The byte mailbox between the owner-lane reader relay and the multiplexer's reader task. A
`Std.Mutex` plus condvar lets an off-lane IO task block for bytes without parking the owner lane. -/
private structure Mailbox where
  state : Std.Mutex InboundState
  ready : Std.Condvar

namespace Mailbox

/-- A fresh empty mailbox. -/
private def new : IO Mailbox := do
  pure { state := ← Std.Mutex.new ({} : InboundState), ready := ← Std.Condvar.new }

/-- Queue one inbound chunk. The reader relay calls this on the owner lane; an empty chunk is
ignored. -/
private def push (mailbox : Mailbox) (bytes : ByteArray) : IO Unit := do
  if bytes.isEmpty then
    pure ()
  else do
    mailbox.state.atomically do
      modify fun state => { state with back := bytes :: state.back }
    mailbox.ready.notifyAll

/-- Publish the first terminal outcome. A later terminal does not replace the first, so a clean
local close is not rewritten by the read failure that follows it. -/
private def publishTerminal (mailbox : Mailbox)
    (outcome : Except Http.H2.TransportError Unit) : IO Unit := do
  let changed ← mailbox.state.atomically do
    let state ← get
    if state.terminal.isNone then
      set { state with terminal := some outcome }
      pure true
    else
      pure false
  if changed then
    mailbox.ready.notifyAll

/-- Pop the head of the FIFO chunk queue, reversing the back list into the front when needed. -/
private def takeFront (state : InboundState) : InboundState × Option ByteArray :=
  match state.front with
  | bytes :: rest => ({ state with front := rest }, some bytes)
  | [] =>
      match state.back.reverse with
      | [] => (state, none)
      | bytes :: rest => ({ state with front := rest, back := [] }, some bytes)

/-- Read at most `count` octets, blocking until bytes or a terminal are available. Fewer than
`count` is ordinary; an empty array is the connection closed; a published failure is returned the
same way. Buffered bytes are delivered before a published terminal. -/
private def read (mailbox : Mailbox) (count : Nat) :
    IO (Except Http.H2.TransportError ByteArray) :=
  mailbox.state.atomicallyOnce mailbox.ready
    (pred := do
      let state ← get
      pure (count == 0 || !state.front.isEmpty || !state.back.isEmpty || state.terminal.isSome))
    (k := do
      let state ← get
      if count == 0 then
        pure (.ok ByteArray.empty)
      else
        let (next, chunk?) := takeFront state
        match chunk? with
        | some chunk =>
            if chunk.size <= count then
              set next
              pure (.ok chunk)
            else
              let head := chunk.extract 0 count
              let tail := chunk.extract count chunk.size
              set { next with front := tail :: next.front }
              pure (.ok head)
        | none =>
            match state.terminal with
            | some (.ok ()) => pure (.ok ByteArray.empty)
            | some (.error error) => pure (.error error)
            | none =>
                pure (.error (.readFailed
                  "the inbound mailbox woke with no bytes and no terminal outcome")))

end Mailbox

/-! ## Writer queue -/

/-- Queue one outbound buffer onto the writer relay's channel. The write is fire-and-forget: a
queued buffer's later socket failure reaches the multiplexer through the inbound mailbox's terminal
rather than through this call. A full or closed channel is refused immediately. -/
private def writeOutbound (outbound : LeanIn.Task.Sync.Channel ByteArray)
    (push : LeanIn.Task.Item → BaseIO Unit) (bytes : ByteArray) :
    IO (Except Http.H2.TransportError Unit) := do
  if bytes.isEmpty then
    pure (.ok ())
  else
    match ← LeanIn.Task.Sync.Channel.trySend outbound bytes push with
    | .sent => pure (.ok ())
    | .full => pure (.error (.writeFailed "the pinned HTTP/2 writer queue is full"))
    | .closed => pure (.error (.writeFailed "the pinned HTTP/2 connection is closed"))

/-! ## Lane-side lifts -/

/-- Lift an IO action into this module's failing computation. Used for IO steps that do not throw
in practice (channel close, mailbox publication). -/
private def liftIOAsync {α : Type} (action : IO α) : LeanIn.Task.EAsync Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

/-- Run a carrier computation and keep its typed outcome as a value, so the relay can classify it
before folding it into a mailbox terminal. -/
private def captureNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync Error (Except LeanIn.Net.Error α) :=
  ⟨fun k ctx => action.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Lift a setup IO action, mapping a thrown `IO.Error` to `connectFailed`. -/
private def liftSetup {α : Type} (context : String) (action : IO α) :
    LeanIn.Task.EAsync Error α :=
  ⟨fun k ctx => do
    let outcome : Except Error α ←
      try pure (.ok (← action))
      catch error => pure (.error (.connectFailed s!"{context}: {error}"))
    match outcome with
    | .ok value => k (.ok value) ctx
    | .error error => k (.error error) ctx⟩

/-- Lift a teardown IO action, keeping a thrown `IO.Error` as a `cleanupFailed` value. -/
private def attemptIO {α : Type} (context : String) (action : IO α) :
    LeanIn.Task.EAsync Error (Except Error α) :=
  ⟨fun k ctx => do
    let outcome : Except Error α ←
      try pure (.ok (← action))
      catch error => pure (.error (.cleanupFailed s!"{context}: {error}"))
    k (.ok outcome) ctx⟩

/-! ## Owner-lane relays -/

/-- The reader relay: a lane child parked on `PinnedClient.recv?`, pushing each inbound chunk into
the mailbox. An end of input, a stop winner, or a read failure publishes one terminal into the
mailbox and ends the relay. The caller's stop is passed to `recv?` so a stop wakes a parked read
without tearing down the lane; a local close reports `.closed` and publishes a clean end. -/
private partial def readerRelay (client : LeanIn.Net.Tcp.PinnedClient)
    (controls : Controls) (inbound : Mailbox) :
    LeanIn.Task.EAsync Error Unit := do
  match ← captureNet (LeanIn.Net.Tcp.PinnedClient.recv? client controls.hooks controls.clock
      controls.stop none) with
  | .ok (some (some bytes)) =>
      liftIOAsync (inbound.push bytes)
      readerRelay client controls inbound
  | .ok (some none) =>
      liftIOAsync (inbound.publishTerminal (.ok ()))
  | .ok none =>
      liftIOAsync (inbound.publishTerminal
        (.error (.readFailed "the pinned HTTP/2 reader stopped on the caller's stop signal")))
  | .error .closed =>
      liftIOAsync (inbound.publishTerminal (.ok ()))
  | .error error =>
      liftIOAsync (inbound.publishTerminal
        (.error (.readFailed s!"the pinned HTTP/2 reader failed: {netMessage error}")))

/-- The writer relay: a lane child parked on the outbound channel, sending each queued buffer with
`PinnedClient.sendAll`. A send failure publishes a read-failure terminal into the inbound mailbox
so the driver's reader fails every stream, then ends the relay. A closed channel ends the relay. -/
private partial def writerRelay (client : LeanIn.Net.Tcp.PinnedClient)
    (inbound : Mailbox) (outbound : LeanIn.Task.Sync.Channel ByteArray) :
    LeanIn.Task.EAsync Error Unit := do
  match ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv outbound) with
  | .value bytes =>
      match ← captureNet (LeanIn.Net.Tcp.PinnedClient.sendAll client #[bytes]) with
      | .ok () => writerRelay client inbound outbound
      | .error error =>
          liftIOAsync (inbound.publishTerminal (.error (.readFailed
            s!"the pinned HTTP/2 writer relay failed: {netMessage error}")))
  | .closed => pure ()
  | .empty => writerRelay client inbound outbound

/-! ## Connection state -/

/-- The close arbitration state: the first caller leads, later callers join it, and a completed
close reports its recorded note. -/
private structure CloseState where
  started : Bool := false
  done : Bool := false
  note : Option Error := none

private inductive CloseDecision where
  | owner
  | waiter
  | done (note : Option Error)

/-- The live owner-lane resources behind one connection. -/
private structure RouteData where
  client : LeanIn.Net.Tcp.PinnedClient
  inbound : Mailbox
  outbound : LeanIn.Task.Sync.Channel ByteArray
  pool : LeanIn.Runtime.BlockingPool
  hooks : LeanIn.Runtime.Hooks
  readerTask : LeanIn.Task.Task (Except Error Unit)
  writerTask : LeanIn.Task.Task (Except Error Unit)
  closeState : Std.Mutex CloseState
  closeReady : Std.Condvar

/-- Run one blocking action on this connection's blocking pool and convert its completion to this
module's failing computation, so the driving `runOn` program parks lane-side and the pump keeps the
relays running for the whole wait. -/
private def blocking {α : Type} (route : RouteData) (mapError : IO.Error → Error)
    (action : IO α) : LeanIn.Task.EAsync Error α :=
  ⟨fun k ctx =>
    (LeanIn.Runtime.spawnBlockingE route.pool route.hooks action).step
      (fun result ctx' => k (match result with
        | .ok value => .ok value
        | .error error => .error (mapError error)) ctx') ctx⟩

/-- Await one relay task and return its failure as a value rather than throwing it. -/
private def awaitOutcome (task : LeanIn.Task.Task (Except Error Unit)) :
    LeanIn.Task.EAsync Error (Option Error) :=
  ⟨fun k ctx =>
    (LeanIn.Task.Async.await task).step
      (fun result ctx' => k (.ok (match result with
        | .ok () => none
        | .error error => some error)) ctx') ctx⟩

/-- Keep the first recorded failure from a teardown sequence. -/
private def firstError (recorded : Option Error) (next : Option Error) : Option Error :=
  match recorded with
  | some _ => recorded
  | none => next

/-- Close the outbound queue, publish a clean terminal into the inbound mailbox, close the pinned
client on its owner lane, await both relays, and shut the blocking pool down. Every step is
attempted even after an earlier failure, and the first failure is returned. -/
private def teardown (route : RouteData) : LeanIn.Task.EAsync Error (Option Error) := do
  let closeOutcome ← attemptIO "closing the HTTP/2 writer queue"
    (LeanIn.Task.Sync.Channel.close route.outbound)
  let note1 := firstError none
    (match closeOutcome with | .error error => some error | .ok () => none)
  let terminalOutcome ← attemptIO "ending the HTTP/2 inbound mailbox"
    (route.inbound.publishTerminal (.ok ()))
  let note2 := firstError note1
    (match terminalOutcome with | .error error => some error | .ok () => none)
  let clientOutcome :
      Except Error Unit ← do
    match ← captureNet (LeanIn.Net.Tcp.PinnedClient.close route.client) with
    | .ok () => pure (.ok ())
    | .error error => pure (.error (.cleanupFailed
        s!"closing the pinned client: {netMessage error}"))
  let note3 := firstError note2
    (match clientOutcome with | .error error => some error | .ok () => none)
  let readerOutcome ← awaitOutcome route.readerTask
  let note4 := firstError note3 readerOutcome
  let writerOutcome ← awaitOutcome route.writerTask
  let note5 := firstError note4 writerOutcome
  let poolOutcome ← attemptIO "shutting down the HTTP/2 blocking pool"
    route.pool.shutdownAndWait
  let note6 := firstError note5
    (match poolOutcome with | .error error => some error | .ok () => none)
  pure note6

/-- The close program: tear the route down and raise its first failure, if any. -/
private def closeProgram (route : RouteData) : LeanIn.Task.EAsync Error Unit := do
  match ← teardown route with
  | some error => throw error
  | none => pure ()

/-! ## Multiplexer operations -/

/-- Submit one request through the public multiplexer. `Multiplexer.submit` is non-blocking: the
request HEADERS is written under the state lock and its carrier write enqueues the frame. -/
private def submitProgram (mux : Http.H2.Multiplexer) (request : Request) :
    LeanIn.Task.EAsync Error Http.H2.StreamHandle := do
  match ← liftIOAsync (Http.H2.Multiplexer.submit mux request) with
  | .error error => throw (exchangeErrorToError error)
  | .ok handle => pure handle

/-- Wait for one handle's terminal outcome by parking the blocking await on the route's pool. The
`runOn` program stays outstanding, so the driver keeps pumping the relays while the handle waits. -/
private def awaitProgram (route : RouteData) (handle : Http.H2.StreamHandle) :
    LeanIn.Task.EAsync Error Http.H2.Result := do
  match ← blocking route
      (fun error => .receiveFailed s!"waiting for the HTTP/2 response: {error}")
      (Http.H2.StreamHandle.await handle) with
  | .error error => throw (streamErrorToError error)
  | .ok result => pure result

/-- Cancel one handle through the public signal route. -/
private def cancelProgram (handle : Http.H2.StreamHandle) :
    LeanIn.Task.EAsync Error Unit := do
  match ← liftIOAsync (Http.H2.StreamHandle.cancel handle) with
  | .error error => throw (streamErrorToError error)
  | .ok () => pure ()

/-- Deliver one handle's deadline signal through the public signal route. -/
private def deadlineProgram (handle : Http.H2.StreamHandle) :
    LeanIn.Task.EAsync Error Unit := do
  match ← liftIOAsync (Http.H2.StreamHandle.deadline handle) with
  | .error error => throw (streamErrorToError error)
  | .ok () => pure ()

/-! ## Connect -/

/-- The connect timeout, reduced to the remaining absolute deadline when one is configured and
refused before the connect if the instant has already passed. -/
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

/-- The connect program run on the owner lane: connect the pinned client, create the mailboxes and
blocking pool, spawn the two owner-lane relays, and run the HTTP/2 handshake on the pool while the
program parks. A handshake failure tears every resource down before returning the typed refusal. -/
private def connectProgram {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (config : Config) (controls : Controls) (timeout : Std.Time.Millisecond.Offset)
    (host : String) (port : UInt16) :
    LeanIn.Task.EAsync Error (Http.H2.Multiplexer × RouteData) := do
  let client ←
    match ← captureNet
        (LeanIn.Net.Tcp.PinnedClient.connectHostWithClock host port controls.clock timeout
          config.resolver) with
    | .ok client => pure client
    | .error error => throw (netFailure "connect" error)
  let inbound ← liftSetup "creating the inbound mailbox" Mailbox.new
  let outbound ← liftSetup "creating the writer queue"
    (LeanIn.Task.Sync.Channel.new ByteArray 1024)
  let pool ← liftSetup "creating the blocking pool" (LeanIn.Runtime.BlockingPool.new 4)
  let closeState ← liftSetup "creating the close state" (Std.Mutex.new ({} : CloseState))
  let closeReady ← liftSetup "creating the close notification" Std.Condvar.new
  let readerTask ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.spawn (readerRelay client controls inbound))
  let writerTask ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.spawn (writerRelay client inbound outbound))
  let route : RouteData :=
    { client, inbound, outbound, pool, hooks := controls.hooks,
      readerTask, writerTask, closeState, closeReady }
  let push : LeanIn.Task.Item → BaseIO Unit :=
    fun item => LeanIn.Sched.Executor.pushPinnedRaw executor 0 item
  let carrier : Http.H2.Carrier :=
    { write := fun bytes => writeOutbound outbound push bytes
      read := fun count => inbound.read count }
  let handshake ← blocking route
    (fun error => .connectFailed s!"submitting the HTTP/2 handshake job: {error}")
    (Http.H2.Multiplexer.new carrier)
  match handshake with
  | .error error =>
      let cleanup ← teardown route
      let primary := exchangeErrorToError error
      match cleanup with
      | some cleanupError =>
          throw (.cleanupFailed
            s!"{toString primary}; cleaning up the failed setup failed: {toString cleanupError}")
      | none => throw primary
  | .ok mux => pure (mux, route)

/-- A live pinned HTTP/2 connection (cleartext h2c prior-knowledge) carrying `Http.H2.Multiplexer`
frames over one owner-lane `PinnedClient`.

The `mux` field is the working multiplexer. Its operations are issued through this connection's
entry points (`submit`, `await`, `cancel`, `deadline`, `close`), which each run a `Runtime.runOn`
program on the caller's carrier loop; a caller that drives the multiplexer directly is still bound
by the driver precondition stated in this module's documentation. -/
structure Connection where
  private mk ::
  /-- The live multiplexer over the pinned connection. -/
  mux : Http.H2.Multiplexer
  private route : RouteData
  private submitLane : Request → IO (Except Error Http.H2.StreamHandle)
  private awaitLane : Http.H2.StreamHandle → IO (Except Error Http.H2.Result)
  private cancelLane : Http.H2.StreamHandle → IO (Except Error Unit)
  private deadlineLane : Http.H2.StreamHandle → IO (Except Error Unit)
  private closeLane : Unit → IO (Except Error Unit)

/-- Submit one request on this connection's multiplexer. The operation runs on the caller's owner
lane; the request's HEADERS frame is enqueued for the writer relay. -/
def Connection.submit (connection : Connection) (request : Request) :
    IO (Except Error Http.H2.StreamHandle) :=
  connection.submitLane request

/-- Wait for one handle's terminal response or typed failure. The blocking handle await runs on
the connection's blocking pool while the driving `runOn` program parks, so the owner loop keeps
pumping the relays for the whole wait. -/
def Connection.await (connection : Connection) (handle : Http.H2.StreamHandle) :
    IO (Except Error Http.H2.Result) :=
  connection.awaitLane handle

/-- Cancel one handle on this connection's owner lane. -/
def Connection.cancel (connection : Connection) (handle : Http.H2.StreamHandle) :
    IO (Except Error Unit) :=
  connection.cancelLane handle

/-- Deliver the caller's deadline signal to one handle on this connection's owner lane. -/
def Connection.deadline (connection : Connection) (handle : Http.H2.StreamHandle) :
    IO (Except Error Unit) :=
  connection.deadlineLane handle

/-- Close the connection: end the inbound mailbox, close the outbound queue, close the pinned
client on its owner lane, await the two relays, and shut the blocking pool down. The first call
leads; a later call reports the same clean result or typed close failure. `none` is a clean close
and `some error` is the first typed failure observed during teardown. -/
def Connection.close (connection : Connection) : IO (Option Error) := do
  let decision ← connection.route.closeState.atomically do
    let state ← get
    if state.done then
      return CloseDecision.done state.note
    else if state.started then
      return CloseDecision.waiter
    else
      set { state with started := true }
      return CloseDecision.owner
  match decision with
  | .done note => pure note
  | .waiter =>
      connection.route.closeState.atomicallyOnce connection.route.closeReady
        (pred := do return (← get).done)
        (k := do return (← get).note)
  | .owner =>
      let note ←
        try
          let outcome ← connection.closeLane ()
          match outcome with
          | .ok () => pure (none : Option Error)
          | .error error => pure (some error)
        catch error =>
          pure (some (.cleanupFailed s!"closing the pinned HTTP/2 connection: {error}"))
      connection.route.closeState.atomically do
        let state ← get
        set { state with done := true, note := note }
      connection.route.closeReady.notifyAll
      pure note

/-- Connect a plain TCP pinned client to `host:port` and build a working HTTP/2 multiplexer over
the owner-lane relays. The caller supplies the carrier loop it owns and the executor whose worker
drives it; every operation on the returned connection, including `close`, must be issued from that
same owner thread inside the `Runtime.withCarrierLoop` continuation, and the connection must not
outlive it. The route is cleartext h2c prior-knowledge only. -/
def connectHost {cap : Nat} (config : Config)
    (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop)
    (controls : IO Controls)
    (host : String) (port : UInt16) :
    IO (Except Error Connection) := do
  if host.isEmpty then
    return .error (.invalidUrl "the URL has no host")
  if config.clientKind != .pinned then
    return .error (.connectFailed
      "the pinned HTTP/2 route requires Config.clientKind .pinned")
  let ctrlOutcome : Except IO.Error Controls ←
    try pure (.ok (← controls))
    catch error => pure (.error error)
  match ctrlOutcome with
  | .error error =>
      pure (.error (.connectFailed s!"preparing the HTTP/2 route controls: {error}"))
  | .ok ctrl => do
      let timeoutOutcome : Except IO.Error (Except Error Std.Time.Millisecond.Offset) ←
        try pure (.ok (← connectTimeout config ctrl))
        catch error => pure (.error error)
      match timeoutOutcome with
      | .error error =>
          pure (.error (.connectFailed s!"reading the connect deadline: {error}"))
      | .ok (.error error) => pure (.error error)
      | .ok (.ok timeout) => do
          let programOutcome :
              Except IO.Error (Except Error (Http.H2.Multiplexer × RouteData)) ←
            try
              pure (.ok (← LeanIn.Runtime.runOn lp executor
                (connectProgram executor config ctrl timeout host port)))
            catch error => pure (.error error)
          match programOutcome with
          | .error error =>
              pure (.error (.connectFailed
                s!"running the pinned HTTP/2 route on the owner lane: {error}"))
          | .ok (.error error) => pure (.error error)
          | .ok (.ok (mux, route)) =>
              pure (.ok {
                mux := mux
                route := route
                submitLane := fun request =>
                  LeanIn.Runtime.runOn lp executor (submitProgram mux request)
                awaitLane := fun handle =>
                  LeanIn.Runtime.runOn lp executor (awaitProgram route handle)
                cancelLane := fun handle =>
                  LeanIn.Runtime.runOn lp executor (cancelProgram handle)
                deadlineLane := fun handle =>
                  LeanIn.Runtime.runOn lp executor (deadlineProgram handle)
                closeLane := fun () =>
                  LeanIn.Runtime.runOn lp executor (closeProgram route) })

/-- The HTTP/2 port of a URL: 80 unless the URL names one, refused when the host is empty or the
port is outside 1..65535. -/
private def portFor (url : Url) : Except Error UInt16 :=
  if url.host.isEmpty then
    .error (.invalidUrl "the URL has no host")
  else
    let port := url.port.getD 80
    if port == 0 || port > 65535 then
      .error (.invalidUrl s!"port {port} is outside 1..65535")
    else
      .ok (UInt16.ofNat port)

/-- Connect to the origin `request` names and build the pinned HTTP/2 route. The route is
cleartext h2c prior-knowledge only: a scheme other than `http` is refused before any socket is
made. The request supplies only its origin; it is not rendered or sent, and the returned connection
sends only what the caller submits. -/
def connect {cap : Nat} (config : Config)
    (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop)
    (controls : IO Controls)
    (request : Request) :
    IO (Except Error Connection) := do
  let scheme := request.url.scheme.toLower
  if scheme != "http" then
    return .error (.connectFailed
      s!"the pinned HTTP/2 route carries cleartext h2c prior-knowledge over http only, not scheme {request.url.scheme}")
  match portFor request.url with
  | .error error => pure (.error error)
  | .ok port => connectHost config executor lp controls request.url.host port

end TransportLeanin.H2

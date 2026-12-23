/-
  A pooled `Http.Session.Transport` over the LeanIn adapter.

  `Connection` already carries one exchange at a time and records the response's reuse
  disposition as it is consumed. This module supplies that carrier type to the generic
  `Http.Session.Pool`: open a carrier with `connect`, drain one exchange with
  `Connection.start`/`Stream.read?`, expose `Connection.reusable?` as the post-drain veto, and
  close with `Connection.close`. The pool, not this adapter, decides origin keying, the response
  framing and the reuse policy; for the buffered route this module only assembles the whole
  `Http.Response` the pool evaluates.

  The legacy buffered `exchange` route is unbounded and keeps that behaviour. `exchangeBounded?`
  is the bounded whole-response route: it assembles body pieces through
  `Http.Wire.BodyAccumulator`, counts them as delivered (including content-encoded bytes, without
  decoding), and refuses an over-limit body with `WireError.bodyTooLarge limit` before the piece
  is retained or joined. `Http.Session.Pool.sendBounded` defaults the limit to
  `Http.Wire.defaultMaxBodyBytes` (1 MiB, 1,048,576 octets) and refuses rather than falling back
  to the unbounded route when this capability is absent. The incremental `exchangeStream` route
  is unchanged.

  The optional `exchangeStream` operation is the pooled incremental route: the response head is
  available before the body, each pull is one `Stream.read?`, and an abandoned stream calls
  `Stream.close` promptly so its carrier is released before the pool's own close. A switching
  response has no HTTP body: its carrier is released through `Stream.takeover?` and
  `Takeover.close` before the head is returned. Each pull yields body bytes or the trailing
  fields (`StreamPiece.trailers`) in wire order before `read?` reports `none`; the buffered
  drain routes assemble only the body and leave `Response.trailers` empty. The adapter's
  exchange is request-body write-first: the rendered request head and whole request body or
  `bodySource` are written before the response head is read, so request-body and response
  streaming do not interleave on this HTTP/1.1 carrier route.

  The owner route — `pooledCarrier`, and the `pooledPool` that installs it — submits every carrier
  operation's root on worker 0's pinned lane of the supplied executor and pins every resumed step
  there, so an operation and any `PinnedClient` carrier it drives stay on worker 0's lane even while
  another worker is active. The loop is caller-owned: it must be the loop the calling thread
  created with `Runtime.withCarrierLoop`, and every operation, including every later use of a
  carrier the pool hands out, must be issued from that same owner thread while the loop is alive.
  An open `Connection` keeps submitting its reads, writes and close to that loop, so the pool and
  its carriers must not outlive the `withCarrierLoop` continuation. On the loop's owner thread
  `Runtime.runOn` drives worker 0 and the loop only for the wait until the completion is
  delivered, so that caller needs no separate driver, and the carrier program itself never runs
  from the driver's stealable root. `sharedPooledPool` is the explicit shared-call route for the
  two shared caller shapes: it pins every program on the caller's behalf to worker 0 of the
  executor, as described at that definition, and never runs the program from the caller's own
  root, so no caller self-services its own call. A caller that owns no carrier loop — and must not
  be a LeanIn carrier task — hands the call to that lane and blocks for the reply, so the
  application must keep actively driving worker 0 and the loop while the call is outstanding.
  Every exchange still gets its own `Controls`, so a later exchange is not bound to the stop
  token, read bound, or absolute deadline of an earlier one.

  The module is imported directly by a caller that wants pooling; the package root does not
  re-export it. `openStream` is the package-root route: it is one-shot, and its documented
  behaviour stays that route's contract. This module adds the pooled routes alongside that
  package-root surface. `pooledPool` is for a caller that owns the carrier loop.
  `sharedPooledPool` is for the owner of the supplied loop or a non-carrier caller with no carrier
  loop; a caller that owns a different loop is refused.
-/
import Http.Session.Pool
import Http.Wire.BodyAccumulator
import LeanIn.Async
import LeanIn.Runtime.Basic
import LeanIn.Sched.Executor
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.Exchange

namespace TransportLeanin

open Http

/-- Map a connection refusal, including a typed close refusal, onto this adapter's error
channel. -/
private def connectionErrorToError : ConnectionError → Error
  | .exchange error => error
  | .busy =>
      .connectFailed "the connection was already carrying an exchange or releasing its carrier"
  | .notReusable detail => .connectFailed detail

/-- Pull the rest of one exchange after its head and assemble the whole response the pool
evaluates, retaining pieces through a `BodyAccumulator`. `Stream.read?` ends the exchange's claim
on the carrier; a read failure or a refused over-limit piece is thrown so the carrier is not
returned to the pool. A bounded accumulator refuses the piece before retaining it and reports the
adapter's typed `WireError.bodyTooLarge limit`; the legacy unbounded route uses
`BodyAccumulator.unbounded` and is unchanged in behaviour. -/
private partial def drainStream (stream : Stream)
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
      | .ok next => drainStream stream next
  | some (.trailers _) => drainStream stream body

/-- Start and drain one exchange on an open carrier, assembling under `limit?`. -/
private def exchangeProgram (limit? : Option Nat) (controls : Controls)
    (connection : Connection) (request : Request) : EA Response := do
  let body :=
    match limit? with
    | some limit => Http.Wire.BodyAccumulator.bounded limit
    | none => Http.Wire.BodyAccumulator.unbounded
  match ← Connection.start connection request controls .keepAlive with
  | .error error => throw (connectionErrorToError error)
  | .ok stream => drainStream stream body

/-- Carry one exchange over an open carrier and drain it to completion, assembling under
`limit?`. The request uses the keep-alive rendering, so the adapter leaves a reusable carrier
open; a response that ends the carrier is closed by the adapter at completion and reported by
`Connection.reusable?` as the pool's veto. The program is submitted through `run`, which decides
the dispatch lane for the calling route. -/
private def exchangeOnWithin (run : {α : Type} → EA α → IO (Except Error α))
    (controls : IO Controls) (limit? : Option Nat) (connection : Connection)
    (request : Request) : IO (Except Error Response) := do
  let exchangeControls ← controls
  run (exchangeProgram limit? exchangeControls connection request)

/-- The legacy whole-response route: assemble without a body bound. -/
private def exchangeOn (run : {α : Type} → EA α → IO (Except Error α))
    (controls : IO Controls) (connection : Connection) (request : Request) :
    IO (Except Error Response) :=
  exchangeOnWithin run controls none connection request

/-- Start one exchange and return its head with a pull-based piece source. The request uses the
keep-alive rendering, so a completed response leaves the carrier for the pool's reuse decision. A
switching response has no HTTP body: its carrier is released through `Stream.takeover?` and
`Takeover.close` before the head is returned, and the source then reports completion. A release
failure is the stream-start failure: the carrier is left to the pool, which closes it and reports a
close failure of its own through the pool's `onCloseFailure` hook.

Every carrier operation, including each later pull and the final close, goes through `run`; the owner
lane and the shared bridge differ only in that function, so one body defines both. -/
private def exchangeStreamVia (run : {α : Type} → EA α → IO (Except Error α))
    (controls : IO Controls) (connection : Connection) (request : Request) :
    IO (Except Error (Http.Session.Pool.CarrierStream Error)) := do
  let exchangeControls ← controls
  match ← run (Connection.start connection request exchangeControls .keepAlive) with
  | .error error => pure (.error error)
  | .ok (.error connectionError) => pure (.error (connectionErrorToError connectionError))
  | .ok (.ok stream) => do
      let head := stream.response
      if head.status.code == 101 then do
        match ← run (Stream.takeover? stream) with
        | .error error => do
            let _ ← run (Stream.close stream)
            pure (.error error)
        | .ok none => do
            let _ ← run (Stream.close stream)
            pure (.error (.receiveFailed
              "the switching response head had no takeover handle"))
        | .ok (some takeover) =>
            match ← run (Takeover.close takeover) with
            | .error error => pure (.error error)
            | .ok (some error) => pure (.error error)
            | .ok none => pure (.ok {
                head := head
                read? := pure (.ok none)
                close := pure () })
      else do
        let stop := do
          match ← run (Stream.close stream) with
          | .ok () => pure ()
          | .error error => throw (IO.userError error.toString)
        pure (.ok {
          head := head
          read? := run (Stream.read? stream)
          close := stop })

/-- One dispatched call: the token that skips its queued steps, and the first-wins reply a carrier
publishes to the thread waiting for it. The reply has two readers — a caller that owns the carrier loop
awaits the join cell from the computation it drives, and a caller that owns none blocks on the mutex — and a
carrier publishes to both, so each shape sees the same first outcome. -/
private structure SharedCall (β : Type) where
  cancel : LeanIn.Task.Cancel
  cell : LeanIn.Task.Join (Except IO.Error β)
  push : LeanIn.Task.Item → BaseIO Unit
  reply : Std.Mutex (Option (Except IO.Error β))
  ready : Std.Condvar

namespace SharedCall

variable {β : Type}

/-- A call with no outcome published yet. `push` is worker 0's foreign-safe pinned lane, so the driving
caller's wait is resolved where the owner drives, never from a shared-list delivery. -/
private def new {cap : Nat} (executor : LeanIn.Runtime.Executor cap) : IO (SharedCall β) := do
  return { cancel := ← LeanIn.Task.Cancel.new
           cell := ← LeanIn.Task.Join.new
           push := fun item => LeanIn.Sched.Executor.pushPinnedRaw executor 0 item
           reply := ← Std.Mutex.new none
           ready := ← Std.Condvar.new }

/-- Publish the call's first outcome to both readers.

The reply lock reserves the outcome first, so a racing completion cannot win after a failure has been observed
and `complete`/`fail` leave the cell alone when they lose. Only the winning branch sets the call's token, and
only for an uncaught `IO.Error`: a losing failure must not cancel work after a success has won. The winner
alone resolves the cell, which is therefore resolved exactly once, and only then is the blocking waiter
notified. The token is set under the same lock before the outcome is stored, so the queued steps are already
skippable when either waiter is released. -/
private def publish (call : SharedCall β) (outcome : Except IO.Error β) (cancel : Bool) : IO Unit := do
  let published ← call.reply.atomically do
    match ← get with
    | some _ => pure false
    | none =>
        if cancel then BaseIO.toIO call.cancel.set
        set (some outcome)
        pure true
  if published then
    let _ ← LeanIn.Task.Join.resolveFirst? call.cell call.push outcome
    call.ready.notifyAll

/-- Publish the call's value. -/
private def complete (call : SharedCall β) (value : β) : IO Unit :=
  call.publish (.ok value) false

/-- Publish an uncaught `IO.Error` and cancel this call. -/
private def fail (call : SharedCall β) (error : IO.Error) : IO Unit :=
  call.publish (.error error) true

/-- Block the calling thread until the call publishes, then return its value or rethrow its uncaught
`IO.Error` unchanged. Only a thread that drives no carrier loop may wait here. -/
private def await (call : SharedCall β) : IO β := do
  match ← call.reply.atomicallyOnce call.ready
      (pred := do
        let reply ← get
        pure reply.isSome)
      (k := do
        let reply ← get
        pure reply) with
  | some (.ok value) => pure value
  | some (.error error) => throw error
  | none => throw (IO.userError
      "TransportLeanin.Pool.sharedPooledPool: the reply wait ended with no outcome published")

/-- The outcome wait on the machine-await composition: awaits the call's outcome cell through
`awaitOp` on the caller's shared push and returns its value, raising an uncaught `IO.Error` through
the machine's failure channel. -/
private async def waitMachine (u : Unit) (β : Type)
    (push : LeanIn.Task.Item → BaseIO Unit) (call : SharedCall β) : β := do
  let _unused := u
  let outcome : Except IO.Error β :=
    await (LeanIn.Async.awaitOp push
      (LeanIn.Task.Async.await (⟨call.cell, call.cancel⟩ : LeanIn.Task.Task (Except IO.Error β))))
  match outcome with
  | .ok value => return value
  | .error error => throw error

/-- Wait for the call's outcome as a computation, for a caller that does drive the carrier loop. The
completion resolves this cell through the pinned lane, so the caller's thread drives worker 0 and the loop
until it arrives; the carrier program itself is never this driver's root. The failure is rethrown
unchanged on the caller's channel.

Mapping note: the hand-written CPS step
`(Async.await ⟨call.cell, call.cancel⟩).step (fun outcome ctx' => k ... ctx') ctx` is replaced by the
compiled `waitMachine`, which awaits the outcome as a task-op through `LeanIn.Async.awaitOp` on the
caller's `resumeShared` push and returns its value, raising an uncaught `IO.Error` through the wrapper's
`Async.ofIO (throw error)` so it reaches the caller unchanged. The awaited operation is only a
`Task.Join` cell read, which consults no step owner identity, and the outcome cell is still resolved
through the call's pinned lane, so the driver's own root is only the wait. -/
private def wait (call : SharedCall β) : LeanIn.Task.Async β := do
  let push ← LeanIn.Task.Async.resumeShared
  let result? ← waitMachine () β push call
  match result? with
  | .ok value => pure value
  | .error error => LeanIn.Task.Async.ofIO (throw error)

/-- A step with this call's failure boundary around its action.

The cancellation check is an outer one, read at fire time, and the item keeps the token the runtime gave
it: an item a computation stamped itself keeps its own token, and the bare `ofAction` items the leaf
completions push keep none. `Item.fireWith`'s own skip therefore stays the runtime's decision, and this
call's token is consulted beside it, so a queued step stops once the call has failed even when it belongs
to a spawned child whose token has not been set. -/
private def guard (call : SharedCall β) (item : LeanIn.Task.Item) : LeanIn.Task.Item :=
  { item with
    act := fun worker => do
      unless ← BaseIO.toIO (LeanIn.Task.Cancel.isSet call.cancel) do
        try item.act worker catch error => call.fail error }

/-- The context a dispatched call's steps run under. Every scheduling route ignores its supplied firing index
and pins guarded items to worker 0, including local resumes, shared deliveries and owner wakes. No item can
be stolen onto another executor worker. The context names the lane its items really fire on — worker 0's
settlement capability and the runtime's worker-identity lookup — so a connection-level settlement (a send or
close that parks on the connection's carrier loop) resolves against that lane instead of being refused for
want of a capability. Both parameters are what the pinned connect's own capture reads as well:
`PinnedClient.connect` captures the context's owner-stop capability and refuses without one, and it records
the connecting lane from the context's current firing identity, which the identity lookup must name for this
context's executor and worker. The shared route's pinned-carrier connect was therefore defective before this
change — under it a pinned carrier could not connect at all — and this context is what repairs it; a pinned
carrier's later operations still ride the pinned cell, which reads neither parameter. -/
private def context {cap : Nat} (call : SharedCall β) (executor : LeanIn.Runtime.Executor cap) :
    LeanIn.Task.Ctx :=
  LeanIn.Task.Ctx.at call.cancel
    (fun _ item => LeanIn.Sched.Executor.pushPinnedRaw executor 0
      (LeanIn.Task.Item.sendable (call.guard item)).val)
    (fun item => LeanIn.Sched.Executor.pushPinnedRaw executor 0
      (LeanIn.Task.Item.sendable (call.guard item)).val)
    (fun _ item => LeanIn.Sched.Executor.tryPushPinnedRaw executor 0
      (LeanIn.Task.Item.sendable (call.guard item)).val)
    (LeanIn.Sched.Executor.ownerToken executor) {} 0
    (ownerStop := some
      (LeanIn.Sched.Executor.ownerStop executor
        (LeanIn.Sched.Executor.workerId executor 0)))
    (ownerIdentities := LeanIn.Runtime.ownerIdentities executor)

/-- The root item of a dispatched call: run the program's first step under the worker-0 context, publish its
value when the program finishes, and carry the call's token so `fireWith` skips it after a failure. -/
private def root {cap : Nat} (call : SharedCall β) (executor : LeanIn.Runtime.Executor cap)
    (program : LeanIn.Task.Async β) : LeanIn.Task.Item :=
  call.guard (LeanIn.Task.Item.ofIndexed (some call.cancel) (fun _ =>
    program.step (fun value _ => call.complete value) (call.context executor)))

/-- Enqueue one carrier program's root on worker 0's pinned lane and return the call that publishes its
outcome.

The root goes through the foreign-safe push: the pool's owner drives that worker, and a delivery from a
thread that owns no queue may not use the owner-only verb. Only worker 0 is named. -/
private def dispatch {cap : Nat} {β : Type} (executor : LeanIn.Runtime.Executor cap)
    (program : LeanIn.Task.Async β) : IO (SharedCall β) := do
  let call ← new (β := β) executor
  BaseIO.toIO (LeanIn.Sched.Executor.pushPinnedRaw executor 0
    (LeanIn.Task.Item.sendable (call.root executor program)).val)
  pure call

/-- Hand one carrier program to worker 0 and block the calling thread for its value. -/
private def dispatchToWorker {cap : Nat} {β : Type} (executor : LeanIn.Runtime.Executor cap)
    (program : LeanIn.Task.Async β) : IO β := do
  (← dispatch executor program).await

/-- Hand one carrier program to worker 0 and drive the calling thread's own loop until its outcome is
delivered.

The program is enqueued first, on the same pinned lane, and `Runtime.runOn` then drives worker 0 and `lp`
only for the completion: the wait computation is the only thing that reaches the driver's stealable root.
The loop is checked before the enqueue, because a refusal after the root is queued would leave an
owner-sensitive step on the lane with nothing to fire it. The check requires the loop's exact recorded owner,
so both a different thread and a loop that recorded no owner are refused before anything is queued. -/
private def dispatchOnOwner {cap : Nat} {β : Type} (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (program : LeanIn.Task.Async β) : IO β := do
  let here := (← IO.getTID).toNat
  match ← lp.ownerTid? with
  | some owner =>
      unless here == owner do
        throw (.userError
          s!"Io.CarrierLoop: a loop is driven only by its owning carrier thread ({owner}), not {here}")
  | none =>
      throw (.userError
        "Io.CarrierLoop: the loop has no owning carrier thread, so only a registered caller-owned loop can be driven here")
  let call ← dispatch executor program
  LeanIn.Runtime.runOn lp executor call.wait


end SharedCall

/-- The owner lane's stream route: each operation is dispatched through the owner-pinned dispatch
against the caller's loop and the matching executor. This is the owner-lane entry shell, not a seam:
it composes the same `exchangeStreamVia` body the shared bridge uses. -/
private def exchangeStreamOn {cap : Nat} (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (controls : IO Controls) (connection : Connection) (request : Request) :
    IO (Except Error (Http.Session.Pool.CarrierStream Error)) :=
  exchangeStreamVia
    (fun {α : Type} (program : EA α) => SharedCall.dispatchOnOwner executor lp program)
    controls connection request

/-- The close operation as one carrier program: close the carrier, map a close refusal onto this
adapter's error channel, and on a successful close read the published close note. -/
private def closeProgram (connection : Connection) : EA (Option Error) := do
  match ← Connection.close connection with
  | .error error => pure (some (connectionErrorToError error))
  | .ok () => Connection.closeNote? connection

/-- The adapter operations the generic pool drives. Every operation is submitted as a carrier program
on worker 0's pinned lane of the supplied executor through the owner-pinned dispatch, and its resumed
steps are pinned there too, so the operation and the carrier's `PinnedClient` stay on worker 0's lane
even while another worker is active. The calling thread must be `lp`'s exact recorded owner thread;
a different thread is refused before anything is queued. `reusable?` lifts the carrier's query and
returns a failure as `.error error`, never as a false answer, so the pool vetoes, closes and reports
the diagnostic rather than merely closing. A close failure is a carrier-teardown diagnostic, not an
exchange outcome: a pooled exchange has already returned its response or failure before the pool
closes the carrier, so `close` reports the typed failure or the published close note as `some error`
and a clean close as `none`, and the pool's sink decides what to do with it. The note is read only
after a successful close, because a failed close leaves it pending and reports its own error. -/
def pooledCarrier {cap : Nat} (config : Config) (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (controls : IO Controls) : Http.Session.Pool.Carrier Connection Error where
  acquire := fun request => do
    let exchangeControls ← controls
    SharedCall.dispatchOnOwner executor lp (connect config request exchangeControls)
  exchange := fun connection request =>
    exchangeOn (fun {α : Type} (program : EA α) =>
      SharedCall.dispatchOnOwner executor lp program) controls connection request
  exchangeBounded? := some fun limit connection request => do
    match ← exchangeOnWithin (fun {α : Type} (program : EA α) =>
        SharedCall.dispatchOnOwner executor lp program) controls (some limit) connection request with
    | .error error => pure (.error (.error error))
    | .ok response => pure (.ok response)
  exchangeStream := some (exchangeStreamOn lp executor controls)
  reusable? := fun connection => do
    match ← SharedCall.dispatchOnOwner executor lp (Connection.reusable? connection) with
    | .ok eligible => pure (.ok eligible)
    | .error error => pure (.error error)
  close := fun connection => do
    match ← SharedCall.dispatchOnOwner executor lp (closeProgram connection) with
    | .ok note => pure note
    | .error error => pure (some error)

/-- The pooled LeanIn adapter as an `Http.Session.Pool.Pool`. Callers obtain the unchanged
`Http.Session.Transport` seam with `Http.Session.Pool.toTransport` and may keep the returned pool
to invoke `Http.Session.Pool.sweep`. Acquisition expires only the origin it selects, so a
long-lived caller should call `sweep` explicitly when it may stop acquiring an origin; the pool
runs no timer or background task.

The caller supplies a carrier loop it owns and the executor whose worker drives it. Every operation
on this pool is submitted on worker 0's pinned lane of that executor and its resumed steps are pinned
there, so carriers and their `PinnedClient` stay owner-affine on worker 0 while other workers may be
active. The loop must come from `Runtime.withCarrierLoop` on the calling thread, and every pool
operation, and every subsequent use of a carrier the pool hands out, must be issued from that thread
inside the same continuation. A pool or carrier that outlives the loop has no driver and its
operations cannot complete. The caller also supplies the `Controls` factory its runtime requires. -/
def pooledPool {cap : Nat} (poolConfig : Http.Session.Pool.Config Error) (config : Config)
    (executor : LeanIn.Runtime.Executor cap) (lp : LeanIn.Runtime.Io.CarrierLoop)
    (controls : IO Controls) :
    IO (Http.Session.Pool Connection Error) :=
  Http.Session.Pool.new poolConfig (pooledCarrier config executor lp controls)

/-! ## The shared bridge

`sharedPooledPool` is the additive opt-in route for the shared caller shapes that do not use the
owner-local `pooledPool` entry. Like the owner route, it hands each pool operation to worker 0 of the
supplied executor on its pinned lane: a caller that does own `lp` gets that pinned lane for the program
and drives worker 0 with `Runtime.runOn` only until the completion is delivered, while a caller that
owns no carrier loop must not drive `lp` itself and blocks for the reply. The owner-sensitive program
never runs from a root a thief could take.

The failure boundary is the item, not the root step. A `Task.Item` action is the only execution boundary the
runtime offers, and a later step of a computation can throw from `Item.fireWith` without ever reaching the
completion continuation, so every pushed step is wrapped here: a root's first step, a resumed step, a
continuation delivered from another thread, and one delivered through an owner wake. The local route
and `resumeShared` send guarded items through `pushPinnedRaw` to worker 0, and the owner-wake route sends
them through `tryPushPinnedRaw` to worker 0; a thief cannot run one of this call's steps on another
worker. A thrown `IO.Error` that wins the first-outcome
publication sets the call's token as it is published; every guarded step reads that token at fire time, so the
call's remaining queued steps are skipped, including a spawned child's step whose own token the runtime leaves
alone. A failure that loses to an already-published outcome changes nothing, so a late error cannot cancel work
whose success has won. The caller rethrows the winning error on its own channel. A typed `TransportLeanin.Error`
is untouched: it travels as the program's value, which is the existing channel. Setting the token stops queued
steps only: an operation already running on a native or blocking thread is not aborted, and no shutdown
admission is claimed either. -/

/-- Run one carrier program for the shared pool.

Both caller shapes enqueue the program's root on worker 0's pinned lane; only the wait differs. On the
thread that owns `lp`, `Runtime.runOn` drives worker 0 and `lp` until the completion is delivered, so the
owner-sensitive program never runs from the driver's stealable root. On a thread that owns no carrier loop
the program is dispatched the same way and this thread blocks for the reply. A thread that owns a
*different* loop is refused before anything is queued. A LeanIn carrier worker is not a supported caller
either way: it would re-enter its own lane's driver, or wait on a lane it has to run itself. This is the
shared-lane entry shell, not a seam: it composes the dispatch and wait entries above. -/
private def sharedRun {cap : Nat} {β : Type} (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (program : LeanIn.Task.Async β) : IO β := do
  if ← LeanIn.Runtime.Io.ownsCarrierLoop then
    SharedCall.dispatchOnOwner executor lp program
  else
    SharedCall.dispatchToWorker executor program

/-- The pool's carrier operations for a caller that may not drive the owner lane. Each entry point is one
program handed to `sharedRun`: the typed results keep their shape, and an `IO.Error` thrown by any step
reaches this caller's channel through the bridge instead of the carrier loop that fired the step. -/
private def sharedCarrier {cap : Nat} (config : Config) (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (controls : IO Controls) :
    Http.Session.Pool.Carrier Connection Error where
  acquire := fun request => do
    let exchangeControls ← controls
    sharedRun executor lp (connect config request exchangeControls)
  exchange := fun connection request => do
    let exchangeControls ← controls
    sharedRun executor lp (exchangeProgram none exchangeControls connection request)
  exchangeBounded? := some fun limit connection request => do
    let exchangeControls ← controls
    match ← sharedRun executor lp
        (exchangeProgram (some limit) exchangeControls connection request) with
    | .error error => pure (.error (.error error))
    | .ok response => pure (.ok response)
  exchangeStream := some (exchangeStreamVia
    (fun {α : Type} (program : EA α) => sharedRun executor lp program) controls)
  reusable? := fun connection => do
    match ← sharedRun executor lp (Connection.reusable? connection) with
    | .ok eligible => pure (.ok eligible)
    | .error error => pure (.error error)
  close := fun connection => do
    match ← sharedRun executor lp (closeProgram connection) with
    | .ok note => pure note
    | .error error => pure (some error)

/-- The pooled LeanIn adapter for the shared caller shapes.

Same inputs and result as `pooledPool`, which stays the owner-local default; this route is additive and
opt-in. Like `pooledPool`, it pins every pool operation and its resumed steps to worker 0 of `executor`;
unlike `pooledPool`, it accepts a caller that owns no carrier loop and leaves the driving of worker 0 and
`lp` to the application for that shape. A caller on the thread that owns `lp` gets the owner-lane
behaviour of `pooledPool` unchanged. A thread that owns no carrier loop must not drive `lp` itself, so
every pool operation it issues is handed to worker 0 of `executor` and that thread waits for the reply.
That wait is the route's precondition:

* the application that owns the pool must keep actively driving worker 0 and `lp` for as long as any call is
  outstanding; nothing in this module drives them, so a call issued with no active driver cannot complete;
* only the thread that owns `lp` and callers that own no carrier loop are supported. A LeanIn carrier task
  is not a supported caller and must not invoke this API;
* this route addresses only worker 0: it takes no worker-selection argument, never self-services a call on the
  caller's own root, and exposes no server-group or per-worker capability. It does not use the pinned LeanIn v0.30.0
  `Pinned.placeOn` placement or `Runtime.serveGroupCarriers` routes;
* every in-flight call must finish before the loop and the executor are shut down, because the runtime
  exposes no timed wait and no shutdown admission that a reply wait could observe.

A dispatched call's steps are guarded one item at a time, so an `IO.Error` thrown by any of them is rethrown
unchanged on the caller's IO channel and the call's remaining queued steps are skipped. A typed
`TransportLeanin.Error` is unaffected: it stays the program's value, as it does for `pooledPool`. Carrier
teardown remains owner-lane only, so carriers the pool closes are closed on worker 0. -/
def sharedPooledPool {cap : Nat} (poolConfig : Http.Session.Pool.Config Error) (config : Config)
    (executor : LeanIn.Runtime.Executor cap) (lp : LeanIn.Runtime.Io.CarrierLoop)
    (controls : IO Controls) :
    IO (Http.Session.Pool Connection Error) :=
  Http.Session.Pool.new poolConfig (sharedCarrier config executor lp controls)

end TransportLeanin

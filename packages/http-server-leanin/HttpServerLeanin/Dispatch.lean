/-
  The dispatch surface: the bounded worker mailbox pool and the request interface the
  dispatched serving route delivers.

  A mailbox pool is a fixed set of bounded mailboxes backed by
  `LeanIn.Runtime.LaneHandoff.Mpsc`, one per worker drain loop. Each mailbox owns a data ring of
  the pool's capacity and a `SharedWake` on a fixed worker of the executor, whose registration's
  strict target wakes that worker's drain loop. An offer is a non-blocking `tryOffer` that
  rotates across the mailboxes: it returns `admitted` when a mailbox takes the job and `withheld`
  when every mailbox is full, in which case the job enters a withheld queue and no mailbox slot
  is consumed. A drain loop awaits owner work on its own queue, takes one job at a time, runs it
  to completion, settles its in-flight count, then re-offers the withheld queue from the front
  until an offer is withheld again. Every withheld job therefore runs once a drain frees room,
  and the queue preserves the order in which offers found no room.

  The pool is generic over the job type: an HTTP/1.1 request's handler job and an HTTP/2
  stream's work item are both offerable without reshaping this module. The executor runs each
  drain loop on the worker its mailbox's wake registration targets, and shutdown seals the data
  rings so each loop drains accepted jobs and observes the seal at its owner await.

  A dispatched request carries its parsed head, the body in the form the selected dispatch
  supplies, and the serving lane's identity read from the accepted connection. Inline dispatch
  hands the handler a live owner-lane body cursor on the connection's lane. Mailbox dispatch
  buffers the body on the owner lane and offers the handler computation as a job to a bounded
  mailbox, with the connection's progress withheld until the handler's outcome returns.
-/
import Http.H1
import Http.Server
import Http.Telemetry
import LeanIn.Runtime.Basic
import LeanIn.Runtime.LaneHandoff.Mpsc
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error

namespace HttpServerLeanin

/- The server-side telemetry seam: the inactive default is `none`; when a route accepts
`some config`, each inbound request runs one start/complete bracket and reports one
`Http.Telemetry.ServerLifecycle` to `config.observer.onServerComplete`. -/

/-- One parsed request offered to the application route-template lookup. The application owns
matching; the returned template (never the raw target) is the only path-shaped value reported. -/
abbrev ServerRouteTemplate := Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate

/-- What starts a server lifecycle. `requestId` is a server-adapter-assigned, per-route monotonic
token correlating `onStart`/`onComplete`; it is not sent to the telemetry lifecycle. `headers`
are the decoded request header name/value pairs (for `traceparent`/`tracestate` extraction); the
raw target/path is not included. -/
structure ServerStart where
  requestId : Nat
  parseRefusal : Bool
  method : Option Http.Method := none
  routeTemplate : Option Http.Telemetry.RouteTemplate := none
  headers : Array (String × String) := #[]
deriving Repr, BEq

/-- Complete bracket paired with one `ServerStart`. -/
structure ServerComplete where
  start : ServerStart
  lifecycle : Http.Telemetry.ServerLifecycle
deriving Repr, BEq

/-- The server-side telemetry configuration. The default is inert: no callback, clock read,
route-template lookup, or `Task.Local` installation occurs. -/
structure ServerTelemetry where
  /-- The observer-agnostic seam completion callback. Inert default. -/
  observer : Http.Telemetry.Observer := {}
  /-- Application-supplied route-template lookup, called once after a head parses (before
  framing/limit refusals and before the handler); its result is the only route identifier
  reported. Default: no template. -/
  routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun _ => none
  /-- Start observation; called once per request lifecycle (including parse refusals) before any
  handler runs. Default inert. -/
  onStart : ServerStart → IO Unit := fun _ => pure ()
  /-- Paired completion observation (active gauge/span pairing). Default inert. -/
  onComplete : ServerComplete → IO Unit := fun _ => pure ()
  /-- Build the per-request ambient context. `some local` is installed on the handler
  computation; `none` leaves the ambient context untouched. Default `none`. -/
  localContext : ServerStart → IO (Option LeanIn.Task.Local) := fun _ => pure none
  /-- Millisecond timestamp source used only for `ServerLifecycle.durationMs` when telemetry is
  active; read once at start and once at completion. Tests inject a deterministic value. Default
  reads the live monotonic clock. -/
  nowMs : IO Nat := IO.monoMsNow

namespace Dispatch

/-- What a non-blocking offer did. `admitted` means a mailbox took the job and its drain loop
runs it; `withheld` means every mailbox was full — nothing was enqueued, the job is registered
for re-offer, and the offering caller withholds its progress until its job eventually runs. -/
inductive OfferOutcome where
  | admitted
  | withheld
  deriving Repr, BEq, DecidableEq

/-- One step of a dispatched route's teardown, in the order the route runs and reports it. -/
inductive TeardownStep where
  /-- Route admission is closed and the handler drain is stopped. -/
  | stopAccepting
  /-- The route handler drain closes under its policy. -/
  | drainHandlers
  /-- The dispatch mailbox is shut down and its drain loops exit. -/
  | closeMailboxes
  /-- The route's blocking pool is shut down and waited for. -/
  | closeBlockingPool
  /-- The group's connection drain is observed at group return. -/
  | waitConnections

/-- What one teardown step reported. -/
inductive StepStatus where
  /-- The step completed without an error. -/
  | clean
  /-- The step failed with this error. -/
  | failed (error : IO.Error)
  /-- The step did not apply to this route selection. -/
  | notNeeded

/-- One teardown step's outcome. -/
structure StepRecord where
  step : TeardownStep
  status : StepStatus

/-- Per-dispatch terminal classification, first-wins by per-request state. -/
inductive HandlerOutcome where
  /-- The handler returned and its response path completed. -/
  | completed
  /-- The handler or its response write failed with this error. -/
  | handlerFailed (error : IO.Error)
  /-- A request was cancelled before its handler started. -/
  | cancelledBeforeStart
  /-- A running handler observed cancellation and produced no response. -/
  | cancelledRunning
  /-- The route stopped accepting handlers before this request was dispatched. -/
  | refused

/-- Counts of dispatched handler outcomes observed by one route. -/
structure HandlerCounts where
  completed : Nat := 0
  failed : Nat := 0
  cancelledBeforeStart : Nat := 0
  cancelledRunning : Nat := 0
  refused : Nat := 0

/-- The overall terminal classification of one dispatched route. -/
inductive CloseOutcome where
  | closed
  | handlerFailed (error : IO.Error)
  | timedOut
  | aborted
  | stepFailed (step : TeardownStep) (error : IO.Error)

/-- What one mailbox shutdown reported: the number of drain loops observed exited and the number
of withheld jobs re-offered into a mailbox queue and drained. -/
structure MailboxCloseReport where
  loopsStopped : Nat
  withheldDrained : Nat

/-- The observational report of one dispatched route: the terminal outcome, one record per
teardown step in fixed order, the group and route handler drain reports, the handler outcome
counts, the number of connections refused at the route boundary after route stop, and — for the
mailbox selection — the report `Mailbox.shutdown` returned when the `closeMailboxes` step was
clean. `mailbox?` is `none` for the inline selection (whose `closeMailboxes` step is `notNeeded`)
and `none` when `Mailbox.shutdown` threw (the failed step and the outcome carry the error). -/
structure DispatchReport where
  outcome : CloseOutcome
  steps : List StepRecord
  group : LeanIn.Runtime.Drain.Report
  handlers : LeanIn.Runtime.Drain.Report
  handlerOutcomes : HandlerCounts
  refusedConnections : Nat
  mailbox? : Option MailboxCloseReport := none

/-- What one dispatched request's body is: the live owner-lane cursor under inline dispatch, or
the bytes the route buffered before offering under mailbox dispatch. -/
inductive DispatchBody where
  | live (next : LeanIn.Runtime.Pinned Http.BodyRead)
  | buffered (bytes : ByteArray)

/-- One request the dispatched route delivers: the parsed head, the body in the form the dispatch
selection chose, the serving lane's identity — the accepted connection's
`PinnedConn.acceptedLoopId?` value, constant across its keep-alive session — and the request's
cooperative cancellation token, minted per handler dispatch. -/
structure DispatchRequest where
  head : Http.H1.RequestHead
  lane? : Option Nat
  body : DispatchBody
  /-- The request's cancellation token. Handlers observe it with `Task.Cancel.isSet` or
  `Task.Cancel.watch`; existing handlers ignore it. -/
  cancel? : Option LeanIn.Task.Cancel := none

/-- The inline-dispatched handler: runs on the connection's owner lane, exactly `serveH1CarrierGroupPinnedStreaming`'s
handler shape over the dispatched request. -/
abbrev DispatchHandler (Context : Type) :=
  Context → DispatchRequest → LeanIn.Runtime.Pinned Http.Server.Response

/-- The options of one dispatched serving route: the accept-boundary admission bound and the
route teardown controls. -/
structure DispatchOptions where
  /-- The admission bound: `some n` serves at most `n` connections at once. A connection accepted
  while `n` connections are already being served is refused at the accept boundary — it is closed
  on its own owner without a request byte read or a response byte written — and the route keeps
  serving the connections it admitted. `none` admits every accepted connection. The bound counts
  connections currently being served (occupancy), not cumulative admissions: a refused connection
  frees no slot, and an admitted connection releases its slot when its connection ends, so the
  next accept can take it. -/
  admission? : Option Nat := none
  /-- The policy for the route handler drain; `.settle` is the lossless default. -/
  teardown : LeanIn.Runtime.Drain.Policy := .settle
  /-- Optional caller cancellation token; fire it with `LeanIn.Task.Cancel.cancel` to request
  route teardown. -/
  stop? : Option LeanIn.Task.Cancel := none
  /-- Optional server telemetry seam; `none` is inert. -/
  telemetry? : Option ServerTelemetry := none

/-- How a drain loop runs one popped job. The capability is explicit in the type because the
drain loop is generic over `Job` and cannot apply an arbitrary value as `IO Unit`. The step is
the runtime's computation type, so a drain loop composes the job's steps into its own and parks
on the job's awaits — the carrier is released while a job's handler runs and the mailbox's slot
stays held until the job completes. The `IO Unit` instance is the plain closure route — quick
coordination steps and the check-owned gates — lifted with `Task.Async.ofIO`; an `Async Unit`
job is itself; a later HTTP/2 item implements the class for its own typed work-item record
without touching this core. -/
class MailboxJob (Job : Type) where
  run : Job → LeanIn.Task.Async Unit

instance : MailboxJob (IO Unit) where
  run act := LeanIn.Task.Async.ofIO act

instance : MailboxJob (LeanIn.Task.Async Unit) where
  run := id

/-- The withheld register: a two-list FIFO, so registering an offer that found no room is O(1)
and re-offer takes the oldest withheld job first. Each job is prepended once and moved by at
most one reverse, so both ends are O(1) amortised. -/
private structure WithheldQueue (Job : Type) where
  front : List Job
  back : List Job

private def WithheldQueue.push {Job : Type} (q : WithheldQueue Job) (job : Job) :
    WithheldQueue Job :=
  { q with back := job :: q.back }

private def WithheldQueue.pop? {Job : Type} (q : WithheldQueue Job) :
    Option (Job × WithheldQueue Job) :=
  match q.front with
  | job :: rest => some (job, { q with front := rest })
  | [] =>
      match q.back.reverse with
      | [] => none
      | job :: rest => some (job, { q with front := rest, back := [] })

/-- A read-only observation of one mailbox's counts. `admitted` is the number of jobs placed
into a mailbox queue, `withheld` the number currently in the withheld FIFO, `running` the number
of jobs currently executing in a drain loop, and `completed` the number of jobs that finished,
including jobs skipped as already terminal. -/
structure MailboxCounts where
  admitted : Nat
  withheld : Nat
  running : Nat
  completed : Nat

/-- The name an offer reports after the mailbox has been shut down. -/
private def mailboxShutDownMessage : String :=
  "HttpServerLeanin.Dispatch.Mailbox.offer: the mailbox has been shut down"

/-- The private implementation of one bounded worker mailbox pool: its Mpsc queues, their wake
registrations, the pool bookkeeping, and the retained drain-loop handles. -/
private structure MailboxImpl (Job : Type) where
  queues : Array LeanIn.Runtime.LaneHandoff.Mpsc
  registrations : Array LeanIn.Runtime.WakeRegistration
  lock : Std.BaseMutex
  cv : Std.Condvar
  withheld : IO.Ref (WithheldQueue Job)
  rotation : IO.Ref Nat
  closed : IO.Ref Bool
  shutdownClaimed : IO.Ref Bool
  admitted : IO.Ref Nat
  running : IO.Ref Nat
  completed : IO.Ref Nat
  loopsExited : IO.Ref Nat
  withheldDrained : IO.Ref Nat
  shutdownReport? : IO.Ref (Option MailboxCloseReport)
  loopHandles : IO.Ref (Array (LeanIn.Task.Task Unit))

/-- The private parameterised wrapper through which `Mailbox` is exposed opaquely. -/
private structure MailboxSpec where
  ty : Type → Type
  ofImpl : {Job : Type} → MailboxImpl Job → ty Job
  toImpl : {Job : Type} → ty Job → MailboxImpl Job

private def mailboxSpecImpl : MailboxSpec where
  ty := MailboxImpl
  ofImpl := fun {Job : Type} (impl : MailboxImpl Job) => impl
  toImpl := fun {Job : Type} (impl : MailboxImpl Job) => impl

private opaque mailboxSpec : MailboxSpec := mailboxSpecImpl

/-- One bounded worker mailbox pool with its drain loops. Generic over the job: an HTTP/1.1
request's handler job and an HTTP/2 stream's work item are both offerable. Offers use each
mailbox queue's non-blocking `tryOffer` (a full mailbox reports `full` and nothing is enqueued);
each drain loop awaits owner work, takes one job at a time, runs it to completion, settles its
in-flight count, then re-offers the withheld register until an offer is withheld again. The
mailbox retains its drain-loop handles and tracks their exits, admissions and completions for
`counts`/`waitFor` and `shutdown`. The type is opaque: no public constructor, field, eliminator
or recursor reaches the queues, wake registrations, or pool bookkeeping state. -/
def Mailbox (Job : Type) : Type := mailboxSpec.ty Job

private def Mailbox.ofImpl {Job : Type} (impl : MailboxImpl Job) : Mailbox Job :=
  mailboxSpec.ofImpl impl

private def Mailbox.toImpl {Job : Type} (m : Mailbox Job) : MailboxImpl Job :=
  mailboxSpec.toImpl m

private def WithheldQueue.size {Job : Type} (q : WithheldQueue Job) : Nat :=
  q.front.length + q.back.length

/-- Read the mailbox's counts. The caller holds the pool lock. -/
private def MailboxImpl.readCounts {Job : Type} (m : MailboxImpl Job) : IO MailboxCounts := do
  let admitted ← m.admitted.get
  let running ← m.running.get
  let completed ← m.completed.get
  let withheld ← m.withheld.get
  pure { admitted := admitted, withheld := withheld.size, running := running,
         completed := completed }

/-- Notify the mailbox condition variable that pool state changed. The caller holds the pool
lock. -/
private def MailboxImpl.notify {Job : Type} (m : MailboxImpl Job) : IO Unit :=
  m.cv.notifyAll

/-- Take the pool lock around `act`. The critical sections read and update pool bookkeeping and
make non-blocking queue admission attempts; no action inside waits on mailbox room. -/
private def MailboxImpl.withLock {Job : Type} {α : Type} (m : MailboxImpl Job) (act : IO α) :
    IO α := do
  m.lock.lock
  try
    act
  finally
    m.lock.unlock

/-- Try to place `job` in a mailbox queue, starting at rotation position `start` and visiting
every mailbox once. Returns the mailbox index that took the job, or `none` when every mailbox
reported `full`. The caller holds the pool lock. -/
private partial def tryPlaceFrom {Job : Type}
    (queues : Array LeanIn.Runtime.LaneHandoff.Mpsc)
    (job : Job) (start offset : Nat) :
    IO (Option Nat) := do
  let n := queues.size
  if offset < n then
    let i := (start + offset) % n
    match queues[i]? with
    | none => tryPlaceFrom queues job start (offset + 1)
    | some queue =>
        match ← LeanIn.Runtime.LaneHandoff.Mpsc.tryOffer queue job with
        | .accepted => pure (some i)
        | .full => tryPlaceFrom queues job start (offset + 1)
        | .closed =>
            throw (IO.userError s!"HttpServerLeanin.Dispatch.Mailbox.offer: mailbox {i} is closed; \
              the offer has no mailbox to enter")
  else
    pure none

/-- Re-offer withheld jobs from the front of the register until one finds no room again. The
caller holds the pool lock, so a withheld job is offered before any later offer can take a
freed slot, and a job that is not placed stays at the front for the next pass. -/
private def reofferWithheldLocked {Job : Type} (m : MailboxImpl Job) : IO Unit := do
  let n := m.queues.size
  let mut offering := true
  while offering do
    let withheld ← m.withheld.get
    match withheld.pop? with
    | none => offering := false
    | some (job, rest) =>
        let rotation ← m.rotation.get
        match ← tryPlaceFrom m.queues job (rotation % n) 0 with
        | some i =>
            m.withheld.set rest
            m.rotation.set ((i + 1) % n)
            let admitted ← m.admitted.get
            m.admitted.set (admitted + 1)
            let drained ← m.withheldDrained.get
            m.withheldDrained.set (drained + 1)
            m.notify
        | none => offering := false

/-- One mailbox's drain loop: await owner work on its queue, take one job at a time, run it to
completion, settle its in-flight count, then re-offer the withheld register until an offer is
withheld again. A sealed and drained queue leaves at the owner await, and a destroyed queue
leaves at the owner await or at the closed take. -/
private partial def drainLoop {Job : Type} [MailboxJob Job] (m : MailboxImpl Job)
    (queue : LeanIn.Runtime.LaneHandoff.Mpsc) : LeanIn.Task.Async Unit := do
  match ← LeanIn.Runtime.LaneHandoff.Mpsc.awaitOwner queue with
  | .closed => pure ()
  | .sealed => pure ()
  | .work =>
      let batch ← LeanIn.Task.Async.ofIO
        (LeanIn.Runtime.LaneHandoff.Mpsc.takeDataBatch (α := Job) queue 1)
      match batch with
      | .batch items =>
          match items with
          | [] => drainLoop m queue
          | job :: _ =>
              let _ : Unit ← LeanIn.Task.Async.ofIO (m.withLock do
                let running ← m.running.get
                m.running.set (running + 1)
                m.notify)
              let _ : Unit ← MailboxJob.run job
              let _ : Unit ← LeanIn.Task.Async.ofIO do
                let _ ← LeanIn.Runtime.LaneHandoff.Mpsc.settleInFlight queue 1
                m.withLock do
                  let running ← m.running.get
                  m.running.set (if running > 0 then running - 1 else 0)
                  let completed ← m.completed.get
                  m.completed.set (completed + 1)
                  m.notify
                  reofferWithheldLocked m
              drainLoop m queue
      | .empty => drainLoop m queue
      | .closed => pure ()

/-- One drain loop with its terminal exit recorded in the mailbox's exit counter. The handle
spawned for this computation is retained by the mailbox until the mailbox drops. -/
private partial def drainLoopEntry {Job : Type} [MailboxJob Job] (m : MailboxImpl Job)
    (queue : LeanIn.Runtime.LaneHandoff.Mpsc) : LeanIn.Task.Async Unit := do
  drainLoop m queue
  LeanIn.Task.Async.ofIO (m.withLock do
    let exited ← m.loopsExited.get
    m.loopsExited.set (exited + 1)
    m.notify)

/-- Place one drain loop on `worker`'s pinned lane, so its context names that worker and its
owner-stop settlement and owner wake route belong to the same worker its mailbox's `SharedWake`
targets. -/
private def spawnDrainLoop {cap : Nat} {Job : Type} [MailboxJob Job]
    (executor : LeanIn.Runtime.Executor cap) (worker : Nat)
    (m : MailboxImpl Job) (queue : LeanIn.Runtime.LaneHandoff.Mpsc) :
    IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let cancel ← LeanIn.Task.Cancel.new
  let handle : LeanIn.Task.Task Unit := ⟨cell, cancel⟩
  let item := LeanIn.Task.Item.ofIndexed (some cancel)
    (fun i => LeanIn.Runtime.fired cancel executor (drainLoopEntry m queue)
      (fun value ctx => LeanIn.Task.settleCompleted handle ctx.resume value) i)
  match ← LeanIn.Sched.Executor.tryPushPinnedRaw executor worker
      (LeanIn.Task.Item.sendable item).val with
  | .accepted => pure handle
  | .refused =>
      throw (IO.userError
        s!"HttpServerLeanin.Dispatch.Mailbox.new: the executor refused to place a mailbox drain loop on worker {worker}")

/-- Create a pool of `mailboxes` bounded mailboxes of `capacity` jobs each — one
`LeanIn.Runtime.LaneHandoff.Mpsc` data ring of that capacity with an unused control ring of
capacity one, one `LeanIn.Runtime.SharedWake` registration on the worker index `i % workerCount`,
and one drain loop pinned to that worker per mailbox. A zero mailbox count or a zero capacity is
refused, naming the value, as `Mpsc.new` refuses a zero capacity: a pool with no mailbox takes
no offer and a mailbox with no room admits none. -/
def Mailbox.new (Job : Type) {cap : Nat} [MailboxJob Job]
    (executor : LeanIn.Runtime.Executor cap) (mailboxes : Nat) (capacity : Nat) :
    IO (Mailbox Job) := do
  if mailboxes == 0 then
    throw (IO.userError s!"HttpServerLeanin.Dispatch.Mailbox.new: mailboxes {mailboxes} leaves no mailbox to take an offer, so no job could ever run; a bounded pool needs at least one mailbox")
  if capacity == 0 then
    throw (IO.userError s!"HttpServerLeanin.Dispatch.Mailbox.new: capacity {capacity} leaves no room for a job, so no offer could ever be admitted; a rendezvous needs a different shape than a buffer")
  let workerCount := LeanIn.Sched.Executor.workerCount executor
  let withheld ← IO.mkRef ({ front := [], back := [] } : WithheldQueue Job)
  let rotation ← IO.mkRef (0 : Nat)
  let lock ← Std.BaseMutex.new
  let cv ← Std.Condvar.new
  let closed ← IO.mkRef false
  let shutdownClaimed ← IO.mkRef false
  let admitted ← IO.mkRef (0 : Nat)
  let running ← IO.mkRef (0 : Nat)
  let completed ← IO.mkRef (0 : Nat)
  let loopsExited ← IO.mkRef (0 : Nat)
  let withheldDrained ← IO.mkRef (0 : Nat)
  let shutdownReport? ← IO.mkRef (none : Option MailboxCloseReport)
  let loopHandles ← IO.mkRef (#[] : Array (LeanIn.Task.Task Unit))
  let queuesRef ← IO.mkRef (#[] : Array LeanIn.Runtime.LaneHandoff.Mpsc)
  let registrationsRef ← IO.mkRef (#[] : Array LeanIn.Runtime.WakeRegistration)
  let cleanup : IO Unit := do
    for queue in ← queuesRef.get do
      LeanIn.Runtime.LaneHandoff.Mpsc.destroy queue
    for registration in ← registrationsRef.get do
      LeanIn.Runtime.WakeRegistration.close registration
  try
    for i in List.range mailboxes do
      let queue ← LeanIn.Runtime.LaneHandoff.Mpsc.new capacity 1
      queuesRef.modify fun queues => queues.push queue
      let worker := i % workerCount
      let wake ← LeanIn.Runtime.SharedWake.new executor worker
      match ← LeanIn.Runtime.SharedWake.attach wake with
      | .attached registration =>
          registrationsRef.modify fun registrations => registrations.push registration
          LeanIn.Runtime.LaneHandoff.Mpsc.attachOwner queue
            (LeanIn.Runtime.WakeRegistration.target registration)
      | .refused reason =>
          throw (IO.userError
            s!"HttpServerLeanin.Dispatch.Mailbox.new: the shared wake for mailbox {i} on worker {worker} was refused: {reprStr reason}")
  catch error =>
    cleanup
    throw error
  let queues ← queuesRef.get
  let registrations ← registrationsRef.get
  let m : MailboxImpl Job :=
    { queues := queues, registrations := registrations, lock := lock, cv := cv,
      withheld := withheld, rotation := rotation, closed := closed,
      shutdownClaimed := shutdownClaimed, admitted := admitted, running := running,
      completed := completed, loopsExited := loopsExited, withheldDrained := withheldDrained,
      shutdownReport? := shutdownReport?, loopHandles := loopHandles }
  let handles ←
    try
      let mut spawned : Array (LeanIn.Task.Task Unit) := #[]
      for i in List.range queues.size do
        match queues[i]? with
        | some queue =>
            let handle ← spawnDrainLoop executor (i % workerCount) m queue
            spawned := spawned.push handle
        | none =>
            throw (IO.userError
              "HttpServerLeanin.Dispatch.Mailbox.new: a mailbox queue disappeared during setup")
      pure spawned
    catch error =>
      cleanup
      throw error
  loopHandles.set handles
  pure (Mailbox.ofImpl m)

/-- One request a mailbox-dispatched handler receives: the parsed head, the serving lane's
identity, the body the route buffered on the owner lane before offering, and the request's
cooperative cancellation token. The identity travels with the buffered request under both
dispatch selections. -/
structure BufferedRequest where
  head : Http.H1.RequestHead
  /-- The serving lane's identity, as `PinnedConn.acceptedLoopId?` reports it — the same
  observable `DispatchRequest.lane?` carries under inline dispatch; constant across a
  keep-alive session. -/
  lane? : Option Nat
  body : ByteArray
  /-- The request's cancellation token. Handlers observe it with `Task.Cancel.isSet` or
  `Task.Cancel.watch`; existing handlers ignore it. -/
  cancel? : Option LeanIn.Task.Cancel := none

/-- A mailbox-dispatched handler: a runtime computation over the buffered request, run off the
connection's lane. The request carries the serving lane's identity, the same observable the
inline selection delivers on `DispatchRequest.lane?`. Its failure is that connection's
failure. -/
abbrev MailboxHandler (Context : Type) :=
  Context → BufferedRequest → LeanIn.Task.EAsync IO.Error Http.Server.Response

/-- One mailbox dispatch selection: the bounded mailboxes and the handler they run. The failure
callback is required, so a caller names its failure policy, as `serveH1SinglePinnedBuffered` requires
`onBodyFailure`. -/
structure RequestMailbox (Context : Type) where
  private mk ::
  mailbox : Mailbox (LeanIn.Task.Async Unit)
  handler : MailboxHandler Context
  onHandlerFailure : IO.Error → IO Unit

/-- Build the request mailbox over `executor`: `mailboxes` bounded mailboxes of `capacity` jobs
each — the opaque `Mailbox` wrapper over `LeanIn.Runtime.LaneHandoff.Mpsc` queues with one
`LeanIn.Runtime.SharedWake` registration and drain loop per mailbox — and the handler and required
failure callback an offered handler job runs with. -/
def RequestMailbox.new {cap : Nat} (Context : Type)
    (executor : LeanIn.Runtime.Executor cap) (handler : MailboxHandler Context)
    (onHandlerFailure : IO.Error → IO Unit)
    (mailboxes : Nat := 1) (capacity : Nat := 64) : IO (RequestMailbox Context) := do
  let mailbox ← Mailbox.new (LeanIn.Task.Async Unit) executor mailboxes capacity
  pure { mailbox := mailbox, handler := handler, onHandlerFailure := onHandlerFailure }

/-- The dispatch selection one `serveH1CarrierGroupPinnedDispatch` call serves. `.inline` runs the handler on the
connection's owner lane with the same pipeline, refusal, limits, framing, reuse and handler-error
behavior `serveH1CarrierGroupPinnedStreaming` has. `.mailbox` buffers the request body on the owner lane and offers the
handler computation to the selected mailbox, withholding the connection's progress until the
job's outcome returns to the owner lane. -/
inductive DispatchSelection (Context : Type) where
  | inline (handler : DispatchHandler Context)
  | mailbox (mailbox : RequestMailbox Context)

/-- Offer a job without blocking: rotate across the mailboxes from the current rotation
position and return `admitted` when a mailbox takes the job; if every mailbox reports `full`,
register the job at the back of the withheld queue and return `withheld`, enqueueing nothing.
The offering caller waits for nothing here and never parks; its withheld progress stays with
the caller until a drain frees room and re-offers the job. -/
def Mailbox.offer {Job : Type} (m : Mailbox Job) (job : Job) : IO OfferOutcome := do
  let impl := Mailbox.toImpl m
  impl.withLock do
    if ← impl.closed.get then
      throw (IO.userError mailboxShutDownMessage)
    let n := impl.queues.size
    let rotation ← impl.rotation.get
    match ← tryPlaceFrom impl.queues job (rotation % n) 0 with
    | some i =>
        impl.rotation.set ((i + 1) % n)
        let admitted ← impl.admitted.get
        impl.admitted.set (admitted + 1)
        impl.notify
        pure .admitted
    | none =>
        let withheld ← impl.withheld.get
        impl.withheld.set (withheld.push job)
        impl.notify
        pure .withheld

/-- Read the mailbox's current counts under its lock. -/
def Mailbox.counts {Job : Type} (m : Mailbox Job) : IO MailboxCounts := do
  let impl := Mailbox.toImpl m
  impl.withLock impl.readCounts

/-- Wait, without reading a clock, until the mailbox's counts satisfy `predicate`, and return
the observed counts. This is read-only observation over the mailbox's own lock and condition
variable: it changes no offer or drain state. -/
def Mailbox.waitFor {Job : Type} (m : Mailbox Job) (predicate : MailboxCounts → Bool) :
    IO MailboxCounts := do
  let impl := Mailbox.toImpl m
  impl.lock.lock
  try
    let mut current ← impl.readCounts
    while !predicate current do
      impl.cv.wait impl.lock
      current ← impl.readCounts
    pure current
  finally
    impl.lock.unlock

/-- Shut the mailbox down without dropping any admitted or withheld job: refuse later offers
with the named user error, let the drain loops re-offer and drain every queued and withheld job,
seal every mailbox queue, wait for every drain loop to record its exit, finish and destroy the
queues, and close their wake registrations. Concurrent or later shutdown calls wait for the
first shutdown and return its report. -/
def Mailbox.shutdown {Job : Type} (m : Mailbox Job) :
    IO MailboxCloseReport := do
  let impl := Mailbox.toImpl m
  let first ← impl.withLock do
    if ← impl.shutdownClaimed.get then
      pure false
    else
      impl.shutdownClaimed.set true
      impl.closed.set true
      impl.notify
      pure true
  if first then
    impl.withLock do
      while (← impl.withheld.get).size > 0 do
        impl.cv.wait impl.lock
    for queue in impl.queues do
      LeanIn.Runtime.LaneHandoff.Mpsc.sealData queue
      LeanIn.Runtime.LaneHandoff.Mpsc.sealControl queue
    let (loopsStopped, withheldDrained) ← impl.withLock do
      while (← impl.loopsExited.get) < impl.queues.size do
        impl.cv.wait impl.lock
      pure (← impl.loopsExited.get, ← impl.withheldDrained.get)
    for queue in impl.queues do
      match ← LeanIn.Runtime.LaneHandoff.Mpsc.finish queue with
      | .settled => pure ()
      | .notSealed =>
          throw (IO.userError
            "HttpServerLeanin.Dispatch.Mailbox.shutdown: a mailbox queue was not sealed before finish")
      | .blocked =>
          throw (IO.userError
            "HttpServerLeanin.Dispatch.Mailbox.shutdown: a mailbox queue still held accepted or in-flight work after every drain loop stopped")
      LeanIn.Runtime.LaneHandoff.Mpsc.destroy queue
    for registration in impl.registrations do
      LeanIn.Runtime.WakeRegistration.close registration
    let report : MailboxCloseReport :=
      { loopsStopped := loopsStopped, withheldDrained := withheldDrained }
    impl.withLock do
      impl.shutdownReport?.set (some report)
      impl.notify
    pure report
  else
    impl.withLock do
      let mut report? ← impl.shutdownReport?.get
      while report?.isNone do
        impl.cv.wait impl.lock
        report? ← impl.shutdownReport?.get
      match report? with
      | some report => pure report
      | none =>
          throw (IO.userError
            "HttpServerLeanin.Dispatch.Mailbox.shutdown: the shutdown ended without a report")

/-- Destroy every mailbox queue, close its wake registration, and refuse later offers without
waiting for drain-loop exit. This is the startup-error close for a route whose carriers never
ran its drain loops: no job was admitted on that path, so it does not drain the withheld
register. -/
def Mailbox.closeChannels {Job : Type} (m : Mailbox Job) : IO Unit := do
  let impl := Mailbox.toImpl m
  impl.withLock do
    impl.closed.set true
    impl.notify
  for queue in impl.queues do
    LeanIn.Runtime.LaneHandoff.Mpsc.destroy queue
  for registration in impl.registrations do
    LeanIn.Runtime.WakeRegistration.close registration

end Dispatch

/-- The decoded request header pairs offered to the application start observation: header name
and value strings only, with no raw request target or path. -/
def serverStartHeaders (head : Http.H1.RequestHead) : Array (String × String) :=
  head.headers.map fun header => (header.name, header.value)

/-- Non-negative difference used for `durationMs`, saturating at zero when the completion clock
reads before the start clock. -/
def serverDurationMs (startMs endMs : Nat) : Nat :=
  if endMs >= startMs then endMs - startMs else 0

/-- Per-request lifecycle state: the configuration, the start record, the optional ambient
local, both payload-byte counters, and the first-wins completion claim. Callbacks and counters
belong to the request's owning lane; completion is emitted at most once. -/
structure ServerLifecycleState where
  config : ServerTelemetry
  start : ServerStart
  local? : Option LeanIn.Task.Local
  startMs : Nat
  requestBytes : IO.Ref Nat
  responseBytes : IO.Ref Nat
  claimed : IO.Ref Bool

/-- The per-route telemetry runtime: the active configuration and its monotonic request-id
allocator. `none` is the inert route; no state is allocated. -/
structure ServerTelemetryRuntime where
  config : ServerTelemetry
  nextId : IO.Ref Nat

/-- Build the route runtime for `telemetry?`: `none` stays inert with no allocation; `some config`
allocates one per-route request-id counter and reads no clock. -/
def ServerTelemetryRuntime.new (telemetry? : Option ServerTelemetry) :
    IO (Option ServerTelemetryRuntime) :=
  match telemetry? with
  | none => pure none
  | some config => do
      let nextId ← IO.mkRef 0
      pure (some { config := config, nextId := nextId })

/-- Allocate the next per-route monotonic request id. -/
def ServerTelemetryRuntime.allocId (runtime : ServerTelemetryRuntime) : IO Nat := do
  let id ← runtime.nextId.get
  runtime.nextId.set (id + 1)
  pure id

/-- Run one request lifecycle start: allocate its request id, build its `ServerStart`, read the
start timestamp once, call `onStart`, then build the optional local context. Inert routes never
call this. -/
def ServerTelemetryRuntime.startRequest (runtime : ServerTelemetryRuntime)
    (makeStart : Nat → ServerStart) : IO ServerLifecycleState := do
  let id ← runtime.allocId
  let start := makeStart id
  let startMs ← runtime.config.nowMs
  runtime.config.onStart start
  let local? ← runtime.config.localContext start
  let requestBytes ← IO.mkRef 0
  let responseBytes ← IO.mkRef 0
  let claimed ← IO.mkRef false
  pure { config := runtime.config, start := start, local? := local?, startMs := startMs
         requestBytes := requestBytes, responseBytes := responseBytes, claimed := claimed }

/-- Add decoded request payload octets actually read through the request cursor. -/
def ServerLifecycleState.addRequestBytes (state : ServerLifecycleState) (count : Nat) : IO Unit :=
  if count == 0 then pure ()
  else state.requestBytes.modify (fun total => total + count)

/-- Add response payload octets actually sent for this request. -/
def ServerLifecycleState.addResponseBytes (state : ServerLifecycleState) (count : Nat) : IO Unit :=
  if count == 0 then pure ()
  else state.responseBytes.modify (fun total => total + count)

/-- Emit this request's terminal lifecycle once, first-wins: compute the payload-byte totals and
saturating `durationMs`, call `onComplete`, then `observer.onServerComplete`. A later completion
attempt is a no-op. -/
def ServerLifecycleState.complete (state : ServerLifecycleState)
    (outcome : Http.Telemetry.Outcome) : IO Unit := do
  let first ← state.claimed.modifyGet fun claimed => (!claimed, true)
  if first then
    let endMs ← state.config.nowMs
    let requestBytes ← state.requestBytes.get
    let responseBytes ← state.responseBytes.get
    let lifecycle : Http.Telemetry.ServerLifecycle :=
      { method := state.start.method
        routeTemplate := state.start.routeTemplate
        outcome := outcome
        bytes := { requestBytes := requestBytes, responseBytes := responseBytes }
        durationMs := some (serverDurationMs state.startMs endMs) }
    state.config.onComplete { start := state.start, lifecycle := lifecycle }
    state.config.observer.onServerComplete lifecycle

end HttpServerLeanin

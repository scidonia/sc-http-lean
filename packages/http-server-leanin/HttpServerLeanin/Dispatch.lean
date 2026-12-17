/-
  The dispatch surface: the bounded worker mailbox pool and the request interface the
  dispatched serving route delivers.

  A mailbox pool is a fixed set of bounded channels, one per worker drain loop. An offer is a
  non-blocking send that rotates across the channels: it returns `admitted` when a channel takes
  the job and `withheld` when every channel is full, in which case the job enters a withheld
  queue and no channel slot is consumed. A drain loop waits on its own channel, runs a received
  job to completion, then re-offers the withheld queue from the front until an offer is withheld
  again. Every withheld job therefore runs once a drain frees room, and the queue preserves the
  order in which offers found no room.

  The pool is generic over the job type: an HTTP/1.1 request's handler job and an HTTP/2
  stream's work item are both offerable without reshaping this module. It uses the channel's
  own `trySend` and `recv`, the runtime executor for the drain loops, and the runtime's shared
  push route for receiver wakes.

  A dispatched request carries its parsed head, the body in the form the selected dispatch
  supplies, and the serving lane's identity read from the accepted connection. Inline dispatch
  hands the handler a live owner-lane body cursor on the connection's lane. Mailbox dispatch
  buffers the body on the owner lane and offers the handler computation as a job to a bounded
  mailbox, with the connection's progress withheld until the handler's outcome returns.
-/
import Http.H1
import Http.Server
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Task.Error
import LeanIn.Task.Sync

namespace HttpServerLeanin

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
of withheld jobs re-offered into a channel and drained. -/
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

/-- The inline-dispatched handler: runs on the connection's owner lane, exactly `serve`'s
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
into a channel, `withheld` the number currently in the withheld register, `running` the number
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

/-- One bounded worker mailbox pool with its drain loops. Generic over the job: an HTTP/1.1
request's handler job and an HTTP/2 stream's work item are both offerable. Offers use the
channel's non-blocking `trySend` (a full mailbox reports `full` and nothing is enqueued); each
drain loop pops a job, runs it to completion, then re-offers the withheld register until an
offer is withheld again. The mailbox retains its drain-loop handles and tracks their exits,
admissions and completions for `counts`/`waitFor` and `shutdown`. -/
structure Mailbox (Job : Type) where
  private mk ::
  private channels : Array (LeanIn.Task.Sync.Channel Job)
  private push : LeanIn.Task.Item → BaseIO Unit
  private lock : Std.BaseMutex
  private cv : Std.Condvar
  private withheld : IO.Ref (WithheldQueue Job)
  private rotation : IO.Ref Nat
  private closed : IO.Ref Bool
  private shutdownClaimed : IO.Ref Bool
  private admitted : IO.Ref Nat
  private running : IO.Ref Nat
  private completed : IO.Ref Nat
  private loopsExited : IO.Ref Nat
  private withheldDrained : IO.Ref Nat
  private shutdownReport? : IO.Ref (Option MailboxCloseReport)
  private loopHandles : IO.Ref (Array (LeanIn.Task.Task Unit))

private def WithheldQueue.size {Job : Type} (q : WithheldQueue Job) : Nat :=
  q.front.length + q.back.length

/-- Read the mailbox's counts. The caller holds the pool lock. -/
private def Mailbox.readCounts {Job : Type} (m : Mailbox Job) : IO MailboxCounts := do
  let admitted ← m.admitted.get
  let running ← m.running.get
  let completed ← m.completed.get
  let withheld ← m.withheld.get
  pure { admitted := admitted, withheld := withheld.size, running := running,
         completed := completed }

/-- Notify the mailbox condition variable that pool state changed. The caller holds the pool
lock. -/
private def Mailbox.notify {Job : Type} (m : Mailbox Job) : IO Unit :=
  m.cv.notifyAll

/-- Take the pool lock around `act`. The critical sections only read and update pool state and
issue non-blocking channel sends; no action inside waits on mailbox room. -/
private def Mailbox.withLock {Job : Type} {α : Type} (m : Mailbox Job) (act : IO α) : IO α := do
  m.lock.lock
  try
    act
  finally
    m.lock.unlock

/-- Try to place `job` in a channel, starting at rotation position `start` and visiting every
channel once. Returns the channel index that took the job, or `none` when every channel reported
`full`. The caller holds the pool lock. -/
private partial def tryPlaceFrom {Job : Type}
    (channels : Array (LeanIn.Task.Sync.Channel Job))
    (push : LeanIn.Task.Item → BaseIO Unit) (job : Job) (start offset : Nat) :
    IO (Option Nat) := do
  let n := channels.size
  if offset < n then
    let i := (start + offset) % n
    match channels[i]? with
    | none => tryPlaceFrom channels push job start (offset + 1)
    | some channel =>
        match ← LeanIn.Task.Sync.Channel.trySend channel job push with
        | .sent => pure (some i)
        | .full => tryPlaceFrom channels push job start (offset + 1)
        | .closed =>
            throw (IO.userError s!"HttpServerLeanin.Dispatch.Mailbox.offer: mailbox {i} is closed; \
              the offer has no mailbox to enter")
  else
    pure none

/-- Re-offer withheld jobs from the front of the register until one finds no room again. The
whole pass holds the pool lock, so a withheld job is offered before any later offer can take a
freed slot, and a job that is not placed stays at the front for the next pass. -/
private def reofferWithheld {Job : Type} (m : Mailbox Job) : IO Unit :=
  m.withLock do
    let n := m.channels.size
    let mut offering := true
    while offering do
      let withheld ← m.withheld.get
      match withheld.pop? with
      | none => offering := false
      | some (job, rest) =>
          let rotation ← m.rotation.get
          match ← tryPlaceFrom m.channels m.push job (rotation % n) 0 with
          | some i =>
              m.withheld.set rest
              m.rotation.set ((i + 1) % n)
              let admitted ← m.admitted.get
              m.admitted.set (admitted + 1)
              let drained ← m.withheldDrained.get
              m.withheldDrained.set (drained + 1)
              m.notify
          | none => offering := false

/-- One mailbox's drain loop: wait on its own channel, run the received job to completion, then
re-offer the withheld register until an offer is withheld again. -/
private partial def drainLoop {Job : Type} [MailboxJob Job] (m : Mailbox Job)
    (channel : LeanIn.Task.Sync.Channel Job) : LeanIn.Task.Async Unit := do
  match ← LeanIn.Task.Sync.Channel.recv channel with
  | .value job =>
      let _ : Unit ← LeanIn.Task.Async.ofIO (m.withLock do
        let running ← m.running.get
        m.running.set (running + 1)
        m.notify)
      let _ : Unit ← MailboxJob.run job
      let _ : Unit ← LeanIn.Task.Async.ofIO (m.withLock do
        let running ← m.running.get
        m.running.set (if running > 0 then running - 1 else 0)
        let completed ← m.completed.get
        m.completed.set (completed + 1)
        m.notify)
      let _ : Unit ← LeanIn.Task.Async.ofIO (reofferWithheld m)
      drainLoop m channel
  | .closed => pure ()
  | .empty => pure ()

/-- One drain loop with its terminal exit recorded in the mailbox's exit counter. The handle
spawned for this computation is retained by the mailbox until the mailbox drops. -/
private partial def drainLoopEntry {Job : Type} [MailboxJob Job] (m : Mailbox Job)
    (channel : LeanIn.Task.Sync.Channel Job) : LeanIn.Task.Async Unit := do
  drainLoop m channel
  LeanIn.Task.Async.ofIO (m.withLock do
    let exited ← m.loopsExited.get
    m.loopsExited.set (exited + 1)
    m.notify)

/-- Create a pool of `mailboxes` bounded channels of `capacity` jobs each and start one drain
loop per channel on `executor`. A zero mailbox count or a zero capacity is refused, naming the
value, as `Sync.Channel.new` refuses a zero capacity: a pool with no mailbox takes no offer and
a mailbox with no room admits none. -/
def Mailbox.new (Job : Type) {cap : Nat} [MailboxJob Job]
    (executor : LeanIn.Runtime.Executor cap) (mailboxes : Nat) (capacity : Nat) :
    IO (Mailbox Job) := do
  if mailboxes == 0 then
    throw (IO.userError s!"HttpServerLeanin.Dispatch.Mailbox.new: mailboxes {mailboxes} leaves no mailbox to take an offer, so no job could ever run; a bounded pool needs at least one mailbox")
  if capacity == 0 then
    throw (IO.userError s!"HttpServerLeanin.Dispatch.Mailbox.new: capacity {capacity} leaves no room for a job, so no offer could ever be admitted; a rendezvous needs a different shape than a buffer")
  let mut channels : Array (LeanIn.Task.Sync.Channel Job) := #[]
  for _ in List.range mailboxes do
    channels := channels.push (← LeanIn.Task.Sync.Channel.new Job capacity)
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
  let m : Mailbox Job :=
    { channels := channels, push := LeanIn.Runtime.sharedPush executor, lock := lock, cv := cv,
      withheld := withheld, rotation := rotation, closed := closed,
      shutdownClaimed := shutdownClaimed, admitted := admitted, running := running,
      completed := completed, loopsExited := loopsExited, withheldDrained := withheldDrained,
      shutdownReport? := shutdownReport?, loopHandles := loopHandles }
  let mut handles : Array (LeanIn.Task.Task Unit) := #[]
  for channel in channels do
    let handle ← LeanIn.Runtime.Handle.spawn (LeanIn.Runtime.handle executor) .normal
      (drainLoopEntry m channel)
    handles := handles.push handle
  loopHandles.set handles
  pure m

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
callback is required, so a caller names its failure policy, as `serveShared` requires
`onBodyFailure`. -/
structure RequestMailbox (Context : Type) where
  private mk ::
  mailbox : Mailbox (LeanIn.Task.Async Unit)
  handler : MailboxHandler Context
  onHandlerFailure : IO.Error → IO Unit

/-- Build the request mailbox over `executor`: `mailboxes` bounded channels of `capacity` jobs
each, one drain loop per channel, and the handler and required failure callback an offered
handler job runs with. -/
def RequestMailbox.new {cap : Nat} (Context : Type)
    (executor : LeanIn.Runtime.Executor cap) (handler : MailboxHandler Context)
    (onHandlerFailure : IO.Error → IO Unit)
    (mailboxes : Nat := 1) (capacity : Nat := 64) : IO (RequestMailbox Context) := do
  let mailbox ← Mailbox.new (LeanIn.Task.Async Unit) executor mailboxes capacity
  pure { mailbox := mailbox, handler := handler, onHandlerFailure := onHandlerFailure }

/-- The dispatch selection one `serveDispatched` call serves. `.inline` runs the handler on the
connection's owner lane with the same pipeline, refusal, limits, framing, reuse and handler-error
behavior `serve` has. `.mailbox` buffers the request body on the owner lane and offers the
handler computation to the selected mailbox, withholding the connection's progress until the
job's outcome returns to the owner lane. -/
inductive DispatchSelection (Context : Type) where
  | inline (handler : DispatchHandler Context)
  | mailbox (mailbox : RequestMailbox Context)

/-- Offer a job without blocking: rotate across the mailboxes from the current rotation
position and return `admitted` when a channel takes the job; if every channel reports `full`,
register the job at the back of the withheld queue and return `withheld`, enqueueing nothing.
The offering caller waits for nothing here and never parks; its withheld progress stays with
the caller until a drain frees room and re-offers the job. -/
def Mailbox.offer {Job : Type} (m : Mailbox Job) (job : Job) : IO OfferOutcome :=
  m.withLock do
    if ← m.closed.get then
      throw (IO.userError mailboxShutDownMessage)
    let n := m.channels.size
    let rotation ← m.rotation.get
    match ← tryPlaceFrom m.channels m.push job (rotation % n) 0 with
    | some i =>
        m.rotation.set ((i + 1) % n)
        let admitted ← m.admitted.get
        m.admitted.set (admitted + 1)
        m.notify
        pure .admitted
    | none =>
        let withheld ← m.withheld.get
        m.withheld.set (withheld.push job)
        m.notify
        pure .withheld

/-- Read the mailbox's current counts under its lock. -/
def Mailbox.counts {Job : Type} (m : Mailbox Job) : IO MailboxCounts :=
  m.withLock m.readCounts

/-- Wait, without reading a clock, until the mailbox's counts satisfy `predicate`, and return
the observed counts. This is read-only observation over the mailbox's own lock and condition
variable: it changes no offer or drain state. -/
def Mailbox.waitFor {Job : Type} (m : Mailbox Job) (predicate : MailboxCounts → Bool) :
    IO MailboxCounts := do
  m.lock.lock
  try
    let mut current ← m.readCounts
    while !predicate current do
      m.cv.wait m.lock
      current ← m.readCounts
    pure current
  finally
    m.lock.unlock

/-- Shut the mailbox down without dropping any admitted or withheld job: refuse later offers
with the named user error, let the drain loops drain every queued and re-offered withheld job,
close every channel, and wait for every drain loop to record its exit. Concurrent or later
shutdown calls wait for the first shutdown and return its report. -/
def Mailbox.shutdown {Job : Type} (m : Mailbox Job) :
    IO MailboxCloseReport := do
  let first ← m.withLock do
    if ← m.shutdownClaimed.get then
      pure false
    else
      m.shutdownClaimed.set true
      m.closed.set true
      m.notify
      pure true
  if first then
    m.withLock do
      while (← m.withheld.get).size > 0 do
        m.cv.wait m.lock
    for channel in m.channels do
      LeanIn.Task.Sync.Channel.close channel
    let loopsStopped ← m.withLock do
      while (← m.loopsExited.get) < m.channels.size do
        m.cv.wait m.lock
      m.loopsExited.get
    let withheldDrained ← m.withLock do m.withheldDrained.get
    let report : MailboxCloseReport :=
      { loopsStopped := loopsStopped, withheldDrained := withheldDrained }
    m.withLock do
      m.shutdownReport?.set (some report)
      m.notify
    pure report
  else
    m.withLock do
      let mut report? ← m.shutdownReport?.get
      while report?.isNone do
        m.cv.wait m.lock
        report? ← m.shutdownReport?.get
      match report? with
      | some report => pure report
      | none =>
          throw (IO.userError
            "HttpServerLeanin.Dispatch.Mailbox.shutdown: the shutdown ended without a report")

/-- Close every channel and refuse later offers without waiting for drain-loop exit. This is
the startup-error close for a route whose carriers never ran its drain loops: no job was
admitted on that path, so it does not drain the withheld register. -/
def Mailbox.closeChannels {Job : Type} (m : Mailbox Job) : IO Unit :=
  m.withLock do
    m.closed.set true
    m.notify
    for channel in m.channels do
      LeanIn.Task.Sync.Channel.close channel

end Dispatch

end HttpServerLeanin

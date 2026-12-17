/-
  D1: the dispatched route's teardown runs a typed drain over its handler tickets, stops route
  admission, shuts the mailbox down without dropping queued or withheld jobs, and reports every
  teardown step, handler outcome and refused connection.

  Actor: a package consumer serving loopback connections through
  `HttpServerLeanin.serveDispatchedWithReport` with public `DispatchSelection`, `DispatchOptions`,
  `RequestMailbox`, `DispatchRequest`/`BufferedRequest` cancellation tokens, `Mailbox.counts`/
  `Mailbox.waitFor`, `DispatchReport` and `HarnessClock` values. Each scenario builds its own
  executor, route, mailbox, gates and handler state; the check-owned gates and tallies live under
  one `Std.Mutex` whose condition variable signals every state change. D6.1 acts on the route's
  pre-carrier startup-error path (`p = 0`) before any socket exists; D6.2 pre-fires its stop
  token before route start.

  Boundary: the public dispatched route's teardown surface: route admission stop after
  `options.stop?` is fired with `Task.Cancel.cancel`, per-request cancellation-token observation
  at the handler, the typed step/handler/close report returned by the route, mailbox shutdown and
  counts, the pre-carrier startup-error cleanup (`Mailbox.closeChannels` and post-close offer
  refusal), the already-set stop-token startup path, and the client-observed response bytes or
  EOF on the `127.0.0.1` loopback connection. No internal adapter call, external network, model,
  wall clock, or fixture file is involved.
  Time-dependent scenarios drive `LeanIn.Runtime.HarnessClock` only (`HarnessClock.pending`,
  `HarnessClock.advance`, `HarnessClock.now`) and never sleep on a live clock.

  Given: each scenario owns its route, handler state, gates and connections; every connection is
  closed by the client before the route returns. D1 runs at `p = 1` with `count? = some 2`; D2 at
  `p = 1` with `count? = some 3` and one capacity-1 mailbox; D3.1 at `p = 1` with `count? = some
  1`, D3.2 at `p = 1` with `count? = some 2`, each with one capacity-1 mailbox and a fresh
  `HarnessClock` supplied to `.cancelAfter`; D4.1 at `p = 2` with `count? = some 2` and two inline
  handlers; D4.2 at `p = 1` with `count? = some 2` and one capacity-1 mailbox; D5 at `p = 1` with
  `count? = some 1` and no stop token; D6.1 at `p = 0` with `count? = some 1`, one capacity-1
  mailbox and no stop token; D6.2 at `p = 1` with `count? = some 1`, one capacity-1 mailbox and
  a stop token already fired with `Task.Cancel.cancel` before the route starts.

  When: D1 keeps one connection alive across two requests and fires the stop token before a
  second connection connects and sends nothing; D2 keeps one mailbox handler running, queues one
  request and withholds one further request, then fires the stop token under `.abort`; D3 fires
  the stop token under `.cancelAfter` with the handler gated (D3.1) or parked (D3.2), then
  releases the handler (D3.1) or advances the harness clock once (D3.2); D4.1 releases a gated
  inline handler into a scripted error while its cooperative sibling waits on its release
  channel; D4.2 sends a failing mailbox handler request then a succeeding one; D5 sends one
  scripted request with no stop token; D6.1 calls `serveDispatchedWithReport` directly at `p = 0`
  with a never-invoked mailbox handler, an `announce` invocation counter and one `Mailbox.offer`
  probe; D6.2 fires the stop token before route start and reads one loopback connection B to EOF.

  Then:
    1. D1.1 inline: A's two parsed responses match the scripted status and body bytes; B's
       read-to-end is empty and its target's handler started count is 0; the report is closed,
       group accepted and settled are 2, route handlers are closed with 2 accepted and settled,
       2 completed handler outcomes equal to the observed A1/A2 completions, 0 failures and
       refusals, 1 refused connection bound to B's empty EOF and zero starts, the five teardown
       steps in fixed order with `closeMailboxes` notNeeded, no mailbox report, and inner `.ok ()`.
    2. D1.2 mailbox: the same exchange and assertions, with the pre-stop mailbox counts snapshot
       (admitted 2, running 0, withheld 0, completed 2) and a mailbox close report of one stopped
       loop and withheldDrained equal to the pre-stop withheld count, with `closeMailboxes` clean.
    3. D2 `.abort`: one running job, one queued placement, one withheld job and none completed
       holds before the stop token fires; the running handler observes its cancellation token and
       none of the three clients receives a response byte; the report is aborted with 3 accepted
       and settled handlers, 3 cancel requests, 0 cancel failures, 1 cancelledRunning bound to the
       running handler's start and watch, 2 cancelledBeforeStart bound to the two handlers that
       never started, clean steps, a mailbox report of one stopped loop and withheldDrained equal
       to the observed withheld count, and post-return mailbox counts with 3 admitted, 3
       completed, 0 running and 0 withheld.
    4. D3.1 `.cancelAfter` before the deadline: the armed harness timer is observed pending after
       the stop token, the released handler completes its scripted response with no trailing
       bytes, the clock instant stays 0, the pending timer count returns to 0, and the report is
       closed with one accepted and settled handler, no cancellation requests, one completed
       outcome, no refused connections, clean steps and a mailbox report of one stopped loop.
    5. D3.2 `.cancelAfter` at the deadline: advancing the harness clock once moves the instant
       past 0 and reports true, cancels the running handler with its token observed and no normal
       completion, leaves the refused connection and the cancelled connection with empty
       read-to-end bytes, and reports timedOut with one accepted and settled handler, one cancel
       request, one cancelledRunning bound to the handler's start and watch, 1 refused connection
       bound to the refused connection's empty EOF and the single handler start, 2 accepted and
       settled group connections, pending timer count 0 and a mailbox report of one stopped loop.
    6. D4.1 inline failure with `.abort`: both inline handlers start concurrently while gated; the
       failing handler's rethrown error and the report outcome both carry the same scripted
       message, the cooperative sibling's token is set and its response is suppressed with empty
       client EOF, the reports show one failed handler outcome bound to the failure, one
       cancelledRunning bound to the sibling's start and watch, aborted handlers with 2 accepted
       and settled and 1 cancel request, clean steps with `closeMailboxes` notNeeded, and no
       mailbox report.
    7. D4.2 mailbox failure containment: the failing request's read-to-end is empty with one
       failure callback carrying the scripted message, the later request completes with its
       scripted status and body, the route result is `.ok ()` and the report is closed with one
       failed and one completed handler outcome bound to the callback, empty EOF and response,
       clean steps and a mailbox report of one stopped loop.
    8. D5.1 inline: the report lists exactly the five teardown steps in fixed order with
       `closeMailboxes` notNeeded, no mailbox report, group accepted and settled 1, route handlers
       closed with 1 accepted and settled, 1 completed handler outcome bound to the client's
       scripted response and observed completion, and 0 refused connections.
    9. D5.2 mailbox: the same exchange with the five teardown steps in fixed order and every
       status clean, a mailbox report of one stopped loop and 0 withheld drained, and the same
       client-bound and handler-bound counts.
    10. D6.1 pre-carrier startup error at `p = 0`: the direct route call throws `.userError`
        whose message equals `LeanIn.Runtime.serveGroupZeroCarriersMessage`, `announce` was
        never invoked, handler starts, completions and failure callbacks are 0, the post-return
        mailbox counts are all 0, and the later `Mailbox.offer` throws `.userError` whose exact
        message is the mailbox-shutdown refusal.
    11. D6.2 already-set stop token before route start: the pre-fired token is observed set, B's
        read-to-end is empty with zero handler starts, the route inner outcome is `.ok ()`, the
        report is closed with the five teardown steps in fixed order and every status clean,
        group accepted and settled are 1, `refusedConnections` is 1 bound to B's empty EOF and
        zero starts, handlers are closed with 0 accepted, settled, requests and failures, all
        handler outcomes are 0, the mailbox report has one stopped loop and 0 withheld drained,
        and post-return mailbox counts are all 0.

  Why: D1 pins the dispatched route's teardown report, lossless `.settle` close, typed `.abort`
  and `.cancelAfter` cancellation outcomes, inline-failure propagation with cooperative sibling
  cancellation, mailbox failure containment, pre-carrier startup-error cleanup, the already-set
  stop-token startup path, and the per-step report ordering at the public route boundary.

  Run from `packages/http-server-leanin/check/contracts`:
    lake build http-server-leanin-d1-drain-contract &&
      timeout --kill-after=1s 40s lake exe http-server-leanin-d1-drain-contract
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import HttpServerLeanin.Dispatch
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Sync.Mutex

open Http
open Http.Server
open HttpServerLeanin
open HttpServerLeanin.Dispatch

namespace D1DispatchDrainContract

/-! ## Reporting -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def reportPass (label : String) : IO Unit :=
  IO.println s!"PASS {label}"

/-- A readable rendering of body bytes for failure messages. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def describeServedUnit : Except IO.Error Unit → String
  | .ok () => "ok"
  | .error error => s!"error {error}"

def describeStep : TeardownStep → String
  | .stopAccepting => "stopAccepting"
  | .drainHandlers => "drainHandlers"
  | .closeMailboxes => "closeMailboxes"
  | .closeBlockingPool => "closeBlockingPool"
  | .waitConnections => "waitConnections"

def describeStatus : StepStatus → String
  | .clean => "clean"
  | .notNeeded => "notNeeded"
  | .failed error => s!"failed({error})"

def describeSteps (steps : List StepRecord) : String :=
  String.intercalate "; " (steps.map fun record =>
    s!"{describeStep record.step}={describeStatus record.status}")

def describeOutcome : CloseOutcome → String
  | .closed => "closed"
  | .handlerFailed error => s!"handlerFailed({error})"
  | .timedOut => "timedOut"
  | .aborted => "aborted"
  | .stepFailed step error => s!"stepFailed({describeStep step}, {error})"

def describeHandlerCounts (counts : HandlerCounts) : String :=
  s!"completed={counts.completed}, failed={counts.failed}, \
    cancelledBeforeStart={counts.cancelledBeforeStart}, \
    cancelledRunning={counts.cancelledRunning}, refused={counts.refused}"

def describeMailboxReport (report : DispatchReport) : String :=
  match report.mailbox? with
  | none => "none"
  | some r => s!"some loopsStopped={r.loopsStopped}, withheldDrained={r.withheldDrained}"

/-! ## Step, outcome and report bindings -/

inductive StepKind where
  | clean
  | notNeeded

def isStep : TeardownStep → TeardownStep → Bool
  | .stopAccepting, .stopAccepting => true
  | .drainHandlers, .drainHandlers => true
  | .closeMailboxes, .closeMailboxes => true
  | .closeBlockingPool, .closeBlockingPool => true
  | .waitConnections, .waitConnections => true
  | _, _ => false

def statusMatches (status : StepStatus) : StepKind → Bool
  | .clean =>
      match status with
      | .clean => true
      | _ => false
  | .notNeeded =>
      match status with
      | .notNeeded => true
      | _ => false

/-- The five teardown steps in fixed order, with the mailbox step clean or notNeeded and every
other step clean. -/
def stepsHaveShape (steps : List StepRecord) (mailboxStep : StepKind) : Bool :=
  match steps with
  | [stop, drain, mailboxes, pool, wait] =>
      isStep stop.step .stopAccepting && statusMatches stop.status .clean
        && isStep drain.step .drainHandlers && statusMatches drain.status .clean
        && isStep mailboxes.step .closeMailboxes && statusMatches mailboxes.status mailboxStep
        && isStep pool.step .closeBlockingPool && statusMatches pool.status .clean
        && isStep wait.step .waitConnections && statusMatches wait.status .clean
  | _ => false

def outcomeIsClosed : CloseOutcome → Bool
  | .closed => true
  | _ => false

def outcomeIsAborted : CloseOutcome → Bool
  | .aborted => true
  | _ => false

def outcomeIsTimedOut : CloseOutcome → Bool
  | .timedOut => true
  | _ => false

def outcomeIsHandlerFailedMessage (expected : String) : CloseOutcome → Bool
  | .handlerFailed (.userError message) => message == expected
  | _ => false

def drainReportMatches (report : LeanIn.Runtime.Drain.Report)
    (kind : LeanIn.Runtime.Drain.CloseKind) (accepted settled cancelRequested cancelFailures : Nat) :
    Bool :=
  report.kind == kind && report.accepted == accepted && report.settled == settled
    && report.cancelRequested == cancelRequested && report.cancelFailures == cancelFailures

def handlerCountsMatch (counts : HandlerCounts) (completed failed cancelledBeforeStart
    cancelledRunning refused : Nat) : Bool :=
  counts.completed == completed && counts.failed == failed
    && counts.cancelledBeforeStart == cancelledBeforeStart
    && counts.cancelledRunning == cancelledRunning && counts.refused == refused

def mailboxReportAbsent (report : DispatchReport) : Bool :=
  match report.mailbox? with
  | none => true
  | some _ => false

def mailboxReportMatches (report : DispatchReport) (loopsStopped withheldDrained : Nat) : Bool :=
  match report.mailbox? with
  | none => false
  | some r => r.loopsStopped == loopsStopped && r.withheldDrained == withheldDrained

def servedOkUnit : Except IO.Error Unit → Bool
  | .ok () => true
  | .error _ => false

def servedErrorIs (expected : String) : Except IO.Error Unit → Bool
  | .error (.userError message) => message == expected
  | _ => false

/-! ## In-memory bodies and scripted responses -/

/-- A finite, in-memory body source: its reader yields the one piece and then reports the end.
Each `openReader` starts a fresh cursor, so opening the source does not consume the response. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

/-- A finite body source that knows its exact byte count. -/
def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

def d1FirstTarget : String := "/d1/inline/first"
def d1SecondTarget : String := "/d1/inline/second"
def d1RefusedTarget : String := "/d1/inline/refused"
def d2ATarget : String := "/d2/a"
def d2BTarget : String := "/d2/b"
def d2CTarget : String := "/d2/c"
def d3Target : String := "/d3/before"
def d3TimedTarget : String := "/d3/deadline"
def d4FailTarget : String := "/d4/fail"
def d4SiblingTarget : String := "/d4/sibling"
def d4MboxFailTarget : String := "/d4/mbox/fail"
def d4MboxOkTarget : String := "/d4/mbox/ok"
def d5InlineTarget : String := "/d5/inline"
def d5MailboxTarget : String := "/d5/mailbox"
def d6UnusedTarget : String := "/d6/unused"
def d6RefusedTarget : String := "/d6/refused"

/-- The scripted error message both the failing handler and the typed route report carry. -/
def scriptedMessage : String := "D1: the inline handler failed with its scripted error"

def scriptedStatus (target : String) : Nat :=
  if target == d1FirstTarget then 231
  else if target == d1SecondTarget then 232
  else if target == d1RefusedTarget then 233
  else if target == d2ATarget then 241
  else if target == d2BTarget then 242
  else if target == d2CTarget then 243
  else if target == d3Target then 251
  else if target == d3TimedTarget then 252
  else if target == d4FailTarget then 261
  else if target == d4SiblingTarget then 262
  else if target == d4MboxFailTarget then 263
  else if target == d4MboxOkTarget then 264
  else if target == d5InlineTarget then 271
  else if target == d5MailboxTarget then 272
  else 200

def responseBody (target : String) : ByteArray :=
  ("D1-response-body:" ++ target).toUTF8

def scriptedResponse (target : String) : Http.Server.Response :=
  let body := responseBody target
  { status := { code := scriptedStatus target }, headers := #[], body := some (finiteSource body) }

structure ParsedResponse where
  statusCode : Nat
  headers : Array Header
  body : ByteArray

def matchesScripted (target : String) (parsed : ParsedResponse) : Bool :=
  parsed.statusCode == scriptedStatus target && parsed.body == responseBody target

/-! ## Check-owned tallies, cancellation observations and condition variable -/

structure TargetTally where
  target : String
  started : Nat := 0
  completed : Nat := 0
  deriving Repr

structure CheckState where
  tallies : List TargetTally := []
  cancelObserved : Bool := false
  throwStarting : Bool := false
  isSetObserved : Option Bool := none
  failureCount : Nat := 0
  failureMessages : List String := []
  deriving Repr

structure CheckSync where
  state : Std.Mutex CheckState
  cv : Std.Condvar

def CheckSync.new (targets : List String) : IO CheckSync := do
  let tallies := targets.map fun target => ({ target := target } : TargetTally)
  let state ← Std.Mutex.new ({ tallies := tallies } : CheckState)
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

private def modifyTally (target : String) (f : TargetTally → TargetTally) :
    List TargetTally → List TargetTally
  | [] => []
  | tally :: rest =>
      if tally.target == target then f tally :: rest
      else tally :: modifyTally target f rest

def tallyOf? (tallies : List TargetTally) (target : String) : Option TargetTally :=
  tallies.find? fun tally => tally.target == target

def tallyIs (state : CheckState) (target : String) (started completed : Nat) : Bool :=
  match tallyOf? state.tallies target with
  | some tally => tally.started == started && tally.completed == completed
  | none => false

def totalStarted (state : CheckState) : Nat :=
  state.tallies.foldl (fun total tally => total + tally.started) 0

def describeCheckState (state : CheckState) : String :=
  s!"cancelObserved={state.cancelObserved}, throwStarting={state.throwStarting}, \
    isSetObserved={reprStr state.isSetObserved}, failureCount={state.failureCount}, \
    failureMessages={reprStr state.failureMessages}, tallies={reprStr state.tallies}"

def CheckSync.recordStart (sync : CheckSync) (target : String) : IO Unit := do
  sync.state.atomically do
    let before ← get
    set { before with
          tallies := modifyTally target
            (fun tally => { tally with started := tally.started + 1 }) before.tallies }
    sync.cv.notifyAll

def CheckSync.recordCompleted (sync : CheckSync) (target : String) : IO Unit := do
  sync.state.atomically do
    let before ← get
    set { before with
          tallies := modifyTally target
            (fun tally => { tally with completed := tally.completed + 1 }) before.tallies }
    sync.cv.notifyAll

def CheckSync.recordCancelObserved (sync : CheckSync) : IO Unit := do
  sync.state.atomically do
    let before ← get
    set { before with cancelObserved := true }
    sync.cv.notifyAll

def CheckSync.recordThrowStarting (sync : CheckSync) : IO Unit := do
  sync.state.atomically do
    let before ← get
    set { before with throwStarting := true }
    sync.cv.notifyAll

def CheckSync.recordIsSet (sync : CheckSync) (value : Bool) : IO Unit := do
  sync.state.atomically do
    let before ← get
    set { before with isSetObserved := some value }
    sync.cv.notifyAll

def errorMessage : IO.Error → String
  | .userError message => message
  | other => toString other

def CheckSync.recordFailure (sync : CheckSync) (error : IO.Error) : IO Unit := do
  let message := errorMessage error
  sync.state.atomically do
    let before ← get
    set { before with
          failureCount := before.failureCount + 1
          failureMessages := before.failureMessages ++ [message] }
    sync.cv.notifyAll

def CheckSync.waitUntil (sync : CheckSync) (predicate : CheckState → Bool) : IO Unit :=
  sync.state.atomicallyOnce sync.cv
    (pred := do pure (predicate (← get)))
    (k := pure ())

def CheckSync.snapshot (sync : CheckSync) : IO CheckState :=
  sync.state.atomically do pure (← get)

def CheckSync.waitStarted (sync : CheckSync) (target : String) : IO Unit :=
  sync.waitUntil fun state =>
    match tallyOf? state.tallies target with
    | some tally => tally.started >= 1
    | none => false

/-! ## Handler builders and the pinned/effect lifts -/

/-- Run one plain `IO` action from a pinned step and resume the pinned computation on the
connection's carrier with its result. -/
def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

/-- Run one plain `IO` action inside a `MailboxHandler` computation. -/
def liftCheck {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  monadLift action

/-- Wait on a check-owned release channel from a pinned inline handler step. -/
def awaitChannelUnit (channel : LeanIn.Task.Sync.Channel Unit) :
    LeanIn.Runtime.Pinned (LeanIn.Task.Sync.RecvResult Unit) :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv channel)))

/-- The check-owned inline handler: records its start and completion per target and returns the
scripted response. -/
def recordingInlineHandler (sync : CheckSync) : DispatchHandler Unit :=
  fun _ request => do
    let target := request.head.target
    pinnedIO (sync.recordStart target)
    pinnedIO (sync.recordCompleted target)
    pure (scriptedResponse target)

/-- The check-owned mailbox handler: records its start and completion per target and returns the
scripted response. -/
def recordingMailboxHandler (sync : CheckSync) : MailboxHandler Unit :=
  fun _ request => do
    let target := request.head.target
    liftCheck (sync.recordStart target)
    liftCheck (sync.recordCompleted target)
    pure (scriptedResponse target)

/-- The check-owned mailbox handler for the watched target: registers `Task.Cancel.watch` on the
request's token before recording its start, records the cancellation observation without waking
itself, then parks forever on an open check-owned channel with no sender or close. Other targets
record their start if ever invoked and return their scripted response. -/
def cancelParkMailboxHandler (sync : CheckSync) (watchedTarget : String)
    (parkChannel : LeanIn.Task.Sync.Channel Unit) : MailboxHandler Unit :=
  fun _ request => do
    let target := request.head.target
    if target == watchedTarget then
      match request.cancel? with
      | none =>
          throw (.userError s!"{watchedTarget}: the request carried no cancellation token")
      | some cancel =>
          let _ ← liftCheck (LeanIn.Task.Cancel.watch cancel sync.recordCancelObserved)
          liftCheck (sync.recordStart target)
          let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv parkChannel)
          liftCheck (sync.recordCompleted target)
          pure (scriptedResponse target)
    else
      liftCheck (sync.recordStart target)
      liftCheck (sync.recordCompleted target)
      pure (scriptedResponse target)

/-- The check-owned mailbox handler gated on a release channel: records its start, parks on the
channel, records its completion and returns the scripted response after the release. -/
def releaseGatedMailboxHandler (sync : CheckSync) (gatedTarget : String)
    (releaseChannel : LeanIn.Task.Sync.Channel Unit) : MailboxHandler Unit :=
  fun _ request => do
    let target := request.head.target
    liftCheck (sync.recordStart target)
    let received ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv releaseChannel)
    match received with
    | .value _ => pure ()
    | .closed =>
        throw (.userError s!"{gatedTarget}: the release channel was closed before the gate opened")
    | .empty =>
        throw (.userError s!"{gatedTarget}: the release channel reported empty on a blocking receive")
    liftCheck (sync.recordCompleted target)
    pure (scriptedResponse target)

/-- The check-owned inline handlers for D4.1: the failure target parks on its release channel,
records that it is about to throw, and throws the scripted error; the sibling registers a
cancellation watch before recording its start, the watch callback records the observation and
sends one unit to the sibling's release channel through the executor's shared push, and the
sibling wakes, records whether its token is set, and returns a scripted response the route must
suppress. -/
def failureCancelInlineHandler (sync : CheckSync)
    (failureGate siblingGate : LeanIn.Task.Sync.Channel Unit)
    (push : LeanIn.Task.Item → BaseIO Unit) : DispatchHandler Unit :=
  fun _ request => do
    let target := request.head.target
    if target == d4FailTarget then do
      pinnedIO (sync.recordStart target)
      let received ← awaitChannelUnit failureGate
      match received with
      | .value _ => pure ()
      | .closed => throw (.userError "D4: the failure gate channel was closed")
      | .empty => throw (.userError "D4: the failure gate channel reported empty")
      pinnedIO (sync.recordThrowStarting)
      throw (.userError scriptedMessage)
    else if target == d4SiblingTarget then do
      let cancel ← match request.cancel? with
        | some cancel => pure cancel
        | none => throw (.userError "D4: the sibling request carried no cancellation token")
      let watchAction : IO Unit := do
        sync.recordCancelObserved
        match ← LeanIn.Task.Sync.Channel.trySend siblingGate () push with
        | .sent => pure ()
        | .full =>
            sync.recordFailure (.userError "D4: the sibling release channel was already full")
        | .closed =>
            sync.recordFailure (.userError "D4: the sibling release channel was closed")
      let _ ← pinnedIO (LeanIn.Task.Cancel.watch cancel watchAction)
      pinnedIO (sync.recordStart target)
      let received ← awaitChannelUnit siblingGate
      match received with
      | .value _ => pure ()
      | .closed => throw (.userError "D4: the sibling release channel was closed")
      | .empty => throw (.userError "D4: the sibling release channel reported empty")
      let tokenSet ← pinnedIO (do
        let isSet ← LeanIn.Task.Cancel.isSet cancel
        pure isSet)
      pinnedIO (sync.recordIsSet tokenSet)
      pinnedIO (sync.recordCompleted target)
      pure (scriptedResponse target)
    else
      throw (.userError s!"D4: the inline handler received the unexpected target {target}")

/-- The check-owned mailbox handler for D4.2: the failure target throws the scripted error; the
success target records its completion and returns its scripted response. -/
def failureContainMailboxHandler (sync : CheckSync) : MailboxHandler Unit :=
  fun _ request => do
    let target := request.head.target
    liftCheck (sync.recordStart target)
    if target == d4MboxFailTarget then
      throw (.userError scriptedMessage)
    else if target == d4MboxOkTarget then
      liftCheck (sync.recordCompleted target)
      pure (scriptedResponse target)
    else
      throw (.userError s!"D4: the mailbox handler received the unexpected target {target}")

/-! ## Wire responses and the loopback client -/

/-- Send one request and read exactly one framed response from an open connection, stopping at
its decoder-reported end so the next request is never written over a half-parsed response. -/
partial def readResponseLoop (client : LeanIn.Net.Tcp.Client)
    (state : Http.Wire.DecoderState) (body : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Except String ParsedResponse) := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      pure (.ok (← LeanIn.Net.Tcp.recv client 65536))
    catch error => pure (.error error)
  match incoming with
  | .error error =>
      pure (.error s!"the receive failed before a complete response: {error}")
  | .ok none =>
      pure (.error "the peer closed before a complete response arrived")
  | .ok (some bytes) =>
    match Http.Wire.Decoder.step {} state bytes with
    | .error error =>
        pure (.error s!"the served response does not parse: {repr error}")
    | .terminal _ =>
        pure (.error "the decoder reached a terminal state before a response completed")
    | .needMore next =>
        readResponseLoop client next body
    | .data chunk next =>
        let body := body ++ chunk
        match next.phase with
        | .complete =>
            match next.head? with
            | none => pure (.error "the served response did not deliver a parsed head")
            | some head =>
                pure (.ok
                  { statusCode := head.status.code
                    headers := head.headers
                    body := body })
        | _ =>
            readResponseLoop client next body

def sendRequest (client : LeanIn.Net.Tcp.Client) (requestBytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  LeanIn.Net.Tcp.send client requestBytes

def sendThenRead (client : LeanIn.Net.Tcp.Client) (method : Http.Method)
    (requestBytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Except String ParsedResponse) := do
  sendRequest client requestBytes
  readResponseLoop client (Http.Wire.DecoderState.initialFor method) ByteArray.empty

/-- Read a connection to its end, returning every byte the peer wrote. -/
partial def readUntilEnd (client : LeanIn.Net.Tcp.Client) (acc : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Except String ByteArray) := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      pure (.ok (← LeanIn.Net.Tcp.recv client 65536))
    catch error => pure (.error error)
  match incoming with
  | .error error =>
      pure (.error s!"the receive failed before end of stream: {error}")
  | .ok none => pure (.ok acc)
  | .ok (some bytes) => readUntilEnd client (acc ++ bytes)

def getRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

/-- Put a transport-channel client operation on this check's `IO.Error` channel. -/
def liftNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

/-- Connect to the announced loopback port. -/
def connectPort (port : Nat) : LeanIn.Task.EAsync IO.Error LeanIn.Net.Tcp.Client := do
  liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))

/-- Close a client and turn a close failure into the check's error channel. -/
def closeClient (client : LeanIn.Net.Tcp.Client) : LeanIn.Task.EAsync IO.Error Unit := do
  LeanIn.Net.Tcp.close client

/-- Close a client whose peer already ended the connection, tolerating a close error. -/
def closeClientQuietly (client : LeanIn.Net.Tcp.Client) : LeanIn.Task.EAsync IO.Error Unit := do
  let closed : Except IO.Error Unit ← try
      closeClient client
      pure (.ok ())
    catch _ => pure (.ok ())
  match closed with
  | .ok () => pure ()
  | .error error => throw error

def releaseUnitChannel (channel : LeanIn.Task.Sync.Channel Unit)
    (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  match ← LeanIn.Task.Sync.Channel.trySend channel () push with
  | .sent => pure ()
  | .full => throw (IO.userError "the release channel was already full")
  | .closed => throw (IO.userError "the release channel was closed")

/-- Bounded, fuel-capped poll of the harness clock's pending count: no sleep and no live clock.
The fuel only bounds the observation loop; a pending deadline that never appears fails the
scenario's own assertion rather than hanging. -/
partial def pollPendingAtLeast (hc : LeanIn.Runtime.HarnessClock) (fuel : Nat) : IO Nat := do
  let pending ← LeanIn.Runtime.HarnessClock.pending hc
  if pending >= 1 || fuel == 0 then pure pending
  else pollPendingAtLeast hc (fuel - 1)

/-! ## Observations and description helpers -/

def endEmpty : Except String ByteArray → Bool
  | .ok bytes => bytes.isEmpty
  | .error _ => false

def responseMatches (target : String) : Except String ParsedResponse → Bool
  | .ok parsed => matchesScripted target parsed
  | .error _ => false

def describeParsed (target : String) (result : Except String ParsedResponse) : String :=
  match result with
  | .error detail => s!"{target}: {detail}"
  | .ok parsed =>
      s!"{target}: status {parsed.statusCode}, body {describeBytes parsed.body}"

def describeEnd (result : Except String ByteArray) : String :=
  match result with
  | .ok bytes => s!"{bytes.size} bytes {describeBytes bytes}"
  | .error detail => detail

def describeMailboxCounts (counts : MailboxCounts) : String :=
  s!"admitted={counts.admitted}, withheld={counts.withheld}, running={counts.running}, \
    completed={counts.completed}"

/-! ## Route startup and driver -/

/-- The route's published address, or the outcome of the task that was starting it. -/
structure Announce where
  state : Std.Mutex (Option (Except IO.Error Std.Net.SocketAddress))
  cv : Std.Condvar

def Announce.new : IO Announce := do
  let state ← Std.Mutex.new none
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Announce.publish (announce : Announce) (address : Std.Net.SocketAddress) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.ok address) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.fail (announce : Announce) (error : IO.Error) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.error error) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.earlyCompletionMessage : String :=
  "the route terminated before publishing its bound address"

def Announce.earlyCompletionError : IO.Error := .userError Announce.earlyCompletionMessage

def Announce.watch (announce : Announce)
    (server : _root_.Task (Except IO.Error Unit)) : IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait server with
      | .ok () =>
          Announce.fail announce
            Announce.earlyCompletionError
      | .error error => Announce.fail announce error)
    _root_.Task.Priority.dedicated
  pure ()

def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
        return (Except.error (.userError "the route startup wait woke without a state")))

def portOfAddress (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

/-- Run one client computation on the check's own carrier loop and executor. -/
structure CarrierRunner where
  run : ∀ {α : Type}, LeanIn.Task.EAsync IO.Error α → IO (Except IO.Error α)
  push : LeanIn.Task.Item → BaseIO Unit

def CarrierRunner.runOrThrow {α : Type} (runner : CarrierRunner)
    (action : LeanIn.Task.EAsync IO.Error α) : IO α := do
  match ← runner.run action with
  | .ok value => pure value
  | .error error => throw error

/-- What one dispatched route run returned: the check driver's outcome, the route's own serving
result and its observational teardown report. -/
structure RouteRunResult (α : Type) where
  client : Except IO.Error α
  served : Except IO.Error Unit
  report : Option DispatchReport

def readServed (servedRef : IO.Ref (Option (Except IO.Error Unit))) :
    IO (Except IO.Error Unit) := do
  match ← servedRef.get with
  | some outcome => pure outcome
  | none => pure (.error (.userError "the dispatch route returned no serving result"))

/-- Serve `selection` through `serveDispatchedWithReport` on `executor` with the given options
and connection bound, and drive `drive` against its published address on the check's own carrier
loop and client executor. The route and the driver both finish before this returns, and the
client outcome, serving result and teardown report are returned together. -/
def withReportRoute {α : Type} (executor : LeanIn.Runtime.Executor 256)
    (p connections : Nat) (selection : DispatchSelection Unit) (options : DispatchOptions)
    (drive : Nat → CarrierRunner → IO α) : IO (RouteRunResult α) := do
  let announce ← Announce.new
  let servedRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let reportRef ← IO.mkRef (none : Option DispatchReport)
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome, report) ←
        HttpServerLeanin.serveDispatchedWithReport executor () p
          (LeanIn.Runtime.loopback 0) selection (options := options)
          (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
      reportRef.set (some report)
      servedRef.set (some outcome)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error =>
      pure { client := .error error, served := .error error, report := none }
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun clientLoop => do
        let runner : CarrierRunner :=
          { run := fun action => LeanIn.Runtime.runOn clientLoop clientExecutor action
            push := LeanIn.Runtime.sharedPush executor }
        let result : Except IO.Error α ← try
            let value ← drive port runner
            pure (.ok value)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      match outcome with
      | .error error => do
          executor.stop
          let _ ← IO.wait server
          let finished ← IO.hasFinished server
          let report ← reportRef.get
          if finished then do
            let served ← readServed servedRef
            LeanIn.Runtime.Io.stop
            pure { client := .error error, served := served, report := report }
          else
            pure { client := .error error,
                   served := .error
                     (.userError "the dispatch route task had not finished after the client error"),
                   report := report }
      | .ok value => do
          let served ← match ← IO.wait server with
            | .ok () => readServed servedRef
            | .error error => pure (.error error)
          let report ← reportRef.get
          LeanIn.Runtime.Io.stop
          pure { client := .ok value, served := served, report := report }

/-! ## D1 — default `.settle` lossless close -/

structure D1Observation where
  firstResponse : Except String ParsedResponse
  secondResponse : Except String ParsedResponse
  bEnd : Except String ByteArray

def driveD1Lossless (sync : CheckSync) (stopToken : LeanIn.Task.Cancel)
    (mailbox? : Option (Mailbox (LeanIn.Task.Async Unit)))
    (port : Nat) (runner : CarrierRunner) :
    IO (D1Observation × Option MailboxCounts) := do
  let clientA ← runner.runOrThrow (connectPort port)
  let firstResponse ← runner.runOrThrow (sendThenRead clientA .get (getRequest d1FirstTarget))
  let secondResponse ← runner.runOrThrow (sendThenRead clientA .get (getRequest d1SecondTarget))
  sync.waitUntil fun state =>
    match tallyOf? state.tallies d1FirstTarget, tallyOf? state.tallies d1SecondTarget with
    | some first, some second =>
        first.started == 1 && first.completed == 1
          && second.started == 1 && second.completed == 1
    | _, _ => false
  let beforeStop? ← match mailbox? with
    | some mailbox =>
        some <$> Mailbox.waitFor mailbox fun counts =>
          counts.admitted == 2 && counts.running == 0 && counts.withheld == 0
            && counts.completed == 2
    | none => pure none
  LeanIn.Task.Cancel.cancel stopToken
  let clientB ← runner.runOrThrow (connectPort port)
  let bEnd ← runner.runOrThrow (readUntilEnd clientB ByteArray.empty)
  let _ ← runner.runOrThrow (closeClientQuietly clientB)
  let _ ← runner.runOrThrow (closeClientQuietly clientA)
  pure ({ firstResponse := firstResponse,
          secondResponse := secondResponse,
          bEnd := bEnd }, beforeStop?)

def d1InlineLabel : String :=
  "D1.1 default .settle lossless close on the inline selection: A's two scripted responses, B's empty refused close with zero handler starts, and the closed report with 2 completed outcomes, 1 refused connection and fixed clean steps"

def d1MailboxLabel : String :=
  "D1.2 default .settle lossless close on the mailbox selection: the same lossless exchange, the pre-stop counts snapshot, and the closeMailboxes step clean with a one-loop mailbox report"

def checkD1 (label : String) (inline : Bool) (sync : CheckSync)
    (result : RouteRunResult (D1Observation × Option MailboxCounts)) : IO Bool := do
  let finalState ← sync.snapshot
  match result.report, result.client with
  | some report, .ok (observation, beforeStop?) => do
      let firstOk := responseMatches d1FirstTarget observation.firstResponse
      let secondOk := responseMatches d1SecondTarget observation.secondResponse
      let bEndOk := endEmpty observation.bEnd
      let a1Tally := tallyIs finalState d1FirstTarget 1 1
      let a2Tally := tallyIs finalState d1SecondTarget 1 1
      let bTallyZero := tallyIs finalState d1RefusedTarget 0 0
      let observedCompletions : Nat :=
        ((tallyOf? finalState.tallies d1FirstTarget).map (·.completed)).getD 0
          + ((tallyOf? finalState.tallies d1SecondTarget).map (·.completed)).getD 0
      let counts := report.handlerOutcomes
      let completedOk :=
        counts.completed == 2 && observedCompletions == 2
          && counts.failed == 0 && counts.cancelledBeforeStart == 0
          && counts.cancelledRunning == 0 && counts.refused == 0
      let refusedOk := report.refusedConnections == 1 && bEndOk && bTallyZero
      let outcomeOk := outcomeIsClosed report.outcome
      let groupOk := report.group.accepted == 2 && report.group.settled == 2
      let handlersOk := drainReportMatches report.handlers .closed 2 2 0 0
      let mailboxStep : StepKind := if inline then .notNeeded else .clean
      let stepsOk := stepsHaveShape report.steps mailboxStep
      let mailboxOk :=
        if inline then
          mailboxReportAbsent report && beforeStop?.isNone
        else
          match beforeStop? with
          | some preStop =>
              preStop.admitted == 2 && preStop.running == 0
                && preStop.withheld == 0 && preStop.completed == 2
                && mailboxReportMatches report 1 preStop.withheld
          | none => false
      let servedOk := servedOkUnit result.served
      let ok := firstOk && secondOk && a1Tally && a2Tally && bTallyZero
        && completedOk && refusedOk && outcomeOk && groupOk && handlersOk
        && stepsOk && mailboxOk && servedOk
      let beforeStopText := match beforeStop? with
        | some preStop => describeMailboxCounts preStop
        | none => "none"
      if ok then do
        reportPass label
      else do
        reportFailure label
          s!"responses [{describeParsed d1FirstTarget observation.firstResponse}; \
            {describeParsed d1SecondTarget observation.secondResponse}]; \
            B read-to-end [{describeEnd observation.bEnd}]; \
            state [{describeCheckState finalState}]; \
            outcome {describeOutcome report.outcome}; group {reprStr report.group}; \
            handlers {reprStr report.handlers}; counts {describeHandlerCounts counts}; \
            refusedConnections {report.refusedConnections}; steps [{describeSteps report.steps}]; \
            mailbox {describeMailboxReport report}; before-stop {beforeStopText}; \
            served {describeServedUnit result.served}"
      pure ok
  | _, _ => do
      let clientText := match result.client with
        | .ok _ => "ok"
        | .error error => s!"error {error}"
      reportFailure label
        s!"the route returned no report/client observation: client {clientText}; \
          report present {result.report.isSome}; served {describeServedUnit result.served}"
      pure false

def runD11 : IO Bool := do
  let sync ← CheckSync.new [d1FirstTarget, d1SecondTarget, d1RefusedTarget]
  let stopToken ← LeanIn.Task.Cancel.new
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let result ← withReportRoute executor 1 2 (.inline (recordingInlineHandler sync))
    ({ stop? := some stopToken } : DispatchOptions)
    (driveD1Lossless sync stopToken none)
  checkD1 d1InlineLabel true sync result

def runD12 : IO Bool := do
  let sync ← CheckSync.new [d1FirstTarget, d1SecondTarget, d1RefusedTarget]
  let stopToken ← LeanIn.Task.Cancel.new
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let onFailure : IO.Error → IO Unit := fun error => sync.recordFailure error
  let mailbox ←
    RequestMailbox.new Unit executor (recordingMailboxHandler sync) onFailure 1 2
  let result ← withReportRoute executor 1 2 (.mailbox mailbox)
    ({ stop? := some stopToken } : DispatchOptions)
    (driveD1Lossless sync stopToken (some mailbox.mailbox))
  checkD1 d1MailboxLabel false sync result

/-! ## D2 — `.abort` cancellation outcomes -/

structure D2Observation where
  between : MailboxCounts
  aEnd : Except String ByteArray
  bEnd : Except String ByteArray
  cEnd : Except String ByteArray

def driveD2 (sync : CheckSync) (mailbox : RequestMailbox Unit)
    (stopToken : LeanIn.Task.Cancel) (port : Nat) (runner : CarrierRunner) :
    IO D2Observation := do
  let clientA ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest clientA (getRequest d2ATarget))
  sync.waitStarted d2ATarget
  let clientB ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest clientB (getRequest d2BTarget))
  let clientC ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest clientC (getRequest d2CTarget))
  let between ← Mailbox.waitFor mailbox.mailbox fun counts =>
    counts.running == 1 && counts.admitted == 2 && counts.withheld == 1
      && counts.completed == 0
  LeanIn.Task.Cancel.cancel stopToken
  let aEnd ← runner.runOrThrow (readUntilEnd clientA ByteArray.empty)
  let bEnd ← runner.runOrThrow (readUntilEnd clientB ByteArray.empty)
  let cEnd ← runner.runOrThrow (readUntilEnd clientC ByteArray.empty)
  let _ ← runner.runOrThrow (closeClientQuietly clientA)
  let _ ← runner.runOrThrow (closeClientQuietly clientB)
  let _ ← runner.runOrThrow (closeClientQuietly clientC)
  pure { between := between, aEnd := aEnd, bEnd := bEnd, cEnd := cEnd }

def d2Label : String :=
  "D2 .abort cancellation outcomes on the mailbox selection: one running handler with its cancellation token observed and two handlers never started, three empty client reads, and an aborted report with 3 cancelled outcomes, clean steps and a drained mailbox"

def checkD2 (sync : CheckSync) (mailbox : RequestMailbox Unit)
    (result : RouteRunResult D2Observation) : IO Bool := do
  let finalState ← sync.snapshot
  let afterCounts ← Mailbox.counts mailbox.mailbox
  match result.report, result.client with
  | some report, .ok observation => do
      let betweenOk := observation.between.running == 1
        && observation.between.admitted == 2 && observation.between.withheld == 1
        && observation.between.completed == 0
      let aEndOk := endEmpty observation.aEnd
      let bEndOk := endEmpty observation.bEnd
      let cEndOk := endEmpty observation.cEnd
      let aStarted := tallyIs finalState d2ATarget 1 0
      let bStartedZero := tallyIs finalState d2BTarget 0 0
      let cStartedZero := tallyIs finalState d2CTarget 0 0
      let cancelObserved := finalState.cancelObserved
      let counts := report.handlerOutcomes
      let outcomesOk :=
        counts.cancelledRunning == 1 && aStarted && cancelObserved
          && counts.cancelledBeforeStart == 2 && bStartedZero && cStartedZero
          && counts.completed == 0 && counts.failed == 0 && counts.refused == 0
      let groupOk := report.group.accepted == 3 && report.group.settled == 3
      let handlersOk := drainReportMatches report.handlers .aborted 3 3 3 0
      let outcomeOk := outcomeIsAborted report.outcome
      let stepsOk := stepsHaveShape report.steps .clean
      let mailboxOk := mailboxReportMatches report 1 observation.between.withheld
        && observation.between.withheld == 1
      let afterOk := afterCounts.withheld == 0 && afterCounts.running == 0
        && afterCounts.completed == 3 && afterCounts.admitted == 3
      let servedOk := servedOkUnit result.served
      let ok := betweenOk && aEndOk && bEndOk && cEndOk && aStarted && bStartedZero
        && cStartedZero && totalStarted finalState == 1 && cancelObserved
        && outcomesOk && groupOk && handlersOk && outcomeOk && stepsOk
        && mailboxOk && afterOk && servedOk
      if ok then do
        reportPass d2Label
      else do
        reportFailure d2Label
          s!"between [{describeMailboxCounts observation.between}]; \
            reads A [{describeEnd observation.aEnd}], B [{describeEnd observation.bEnd}], \
            C [{describeEnd observation.cEnd}]; state [{describeCheckState finalState}]; \
            outcome {describeOutcome report.outcome}; group {reprStr report.group}; \
            handlers {reprStr report.handlers}; counts {describeHandlerCounts counts}; \
            steps [{describeSteps report.steps}]; mailbox {describeMailboxReport report}; \
            after counts [{describeMailboxCounts afterCounts}]; \
            served {describeServedUnit result.served}"
      pure ok
  | _, _ => do
      let clientText := match result.client with
        | .ok _ => "ok"
        | .error error => s!"error {error}"
      reportFailure d2Label
        s!"the route returned no report/client observation: client {clientText}; \
          report present {result.report.isSome}; served {describeServedUnit result.served}"
      pure false

def runD2 : IO Bool := do
  let sync ← CheckSync.new [d2ATarget, d2BTarget, d2CTarget]
  let parkChannel ← LeanIn.Task.Sync.Channel.new Unit 1
  let stopToken ← LeanIn.Task.Cancel.new
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let handler := cancelParkMailboxHandler sync d2ATarget parkChannel
  let onFailure : IO.Error → IO Unit := fun error => sync.recordFailure error
  let mailbox ← RequestMailbox.new Unit executor handler onFailure 1 1
  let result ← withReportRoute executor 1 3 (.mailbox mailbox)
    ({ teardown := .abort, stop? := some stopToken } : DispatchOptions)
    (driveD2 sync mailbox stopToken)
  checkD2 sync mailbox result

/-! ## D3 — `.cancelAfter` with `HarnessClock` -/

structure D3BeforeObservation where
  armedPending : Nat
  response : Except String ParsedResponse
  aEnd : Except String ByteArray

def driveD3Before (sync : CheckSync) (hc : LeanIn.Runtime.HarnessClock)
    (stopToken : LeanIn.Task.Cancel) (releaseChannel : LeanIn.Task.Sync.Channel Unit)
    (port : Nat) (runner : CarrierRunner) : IO D3BeforeObservation := do
  let clientA ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest clientA (getRequest d3Target))
  sync.waitStarted d3Target
  LeanIn.Task.Cancel.cancel stopToken
  let armedPending ← pollPendingAtLeast hc 2000000
  releaseUnitChannel releaseChannel runner.push
  let response ← runner.runOrThrow
    (readResponseLoop clientA (Http.Wire.DecoderState.initialFor .get) ByteArray.empty)
  let aEnd ← runner.runOrThrow (readUntilEnd clientA ByteArray.empty)
  let _ ← runner.runOrThrow (closeClientQuietly clientA)
  pure { armedPending := armedPending, response := response, aEnd := aEnd }

def d3BeforeLabel : String :=
  "D3.1 .cancelAfter before its harness deadline: the armed timer is observed pending, the released handler completes its scripted response with no trailing bytes, the clock stays at 0, the timer retires to 0, and the report is closed with one completed outcome"

def checkD3Before (sync : CheckSync) (hc : LeanIn.Runtime.HarnessClock)
    (result : RouteRunResult D3BeforeObservation) : IO Bool := do
  let finalState ← sync.snapshot
  let nowAfter ← LeanIn.Runtime.HarnessClock.now hc
  let pendingAfter ← LeanIn.Runtime.HarnessClock.pending hc
  match result.report, result.client with
  | some report, .ok observation => do
      let armedOk := observation.armedPending >= 1
      let responseOk := responseMatches d3Target observation.response
      let aEndOk := endEmpty observation.aEnd
      let clockOk := nowAfter == 0 && pendingAfter == 0
      let tally := tallyIs finalState d3Target 1 1
      let counts := report.handlerOutcomes
      let outcomesOk :=
        counts.completed == 1 && tally && counts.failed == 0
          && counts.cancelledBeforeStart == 0 && counts.cancelledRunning == 0
          && counts.refused == 0
      let groupOk := report.group.accepted == 1 && report.group.settled == 1
      let handlersOk := drainReportMatches report.handlers .closed 1 1 0 0
      let outcomeOk := outcomeIsClosed report.outcome
      let stepsOk := stepsHaveShape report.steps .clean
      let mailboxOk := mailboxReportMatches report 1 0
      let refusedOk := report.refusedConnections == 0
      let servedOk := servedOkUnit result.served
      let ok := armedOk && responseOk && aEndOk && clockOk && tally && outcomesOk
        && groupOk && handlersOk && outcomeOk && stepsOk && mailboxOk && refusedOk
        && servedOk
      if ok then do
        reportPass d3BeforeLabel
      else do
        reportFailure d3BeforeLabel
          s!"armedPending {observation.armedPending}; \
            response [{describeParsed d3Target observation.response}]; \
            A read-to-end [{describeEnd observation.aEnd}]; \
            now {nowAfter}, pending {pendingAfter}; state [{describeCheckState finalState}]; \
            outcome {describeOutcome report.outcome}; group {reprStr report.group}; \
            handlers {reprStr report.handlers}; counts {describeHandlerCounts counts}; \
            refusedConnections {report.refusedConnections}; steps [{describeSteps report.steps}]; \
            mailbox {describeMailboxReport report}; served {describeServedUnit result.served}"
      pure ok
  | _, _ => do
      let clientText := match result.client with
        | .ok _ => "ok"
        | .error error => s!"error {error}"
      reportFailure d3BeforeLabel
        s!"the route returned no report/client observation: client {clientText}; \
          report present {result.report.isSome}; served {describeServedUnit result.served}"
      pure false

structure D3DeadlineObservation where
  armedPending : Nat
  advanced : Bool
  aEnd : Except String ByteArray
  bEnd : Except String ByteArray

def driveD3Deadline (sync : CheckSync) (hc : LeanIn.Runtime.HarnessClock)
    (stopToken : LeanIn.Task.Cancel) (port : Nat) (runner : CarrierRunner) :
    IO D3DeadlineObservation := do
  let clientA ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest clientA (getRequest d3TimedTarget))
  sync.waitStarted d3TimedTarget
  LeanIn.Task.Cancel.cancel stopToken
  let clientB ← runner.runOrThrow (connectPort port)
  let armedPending ← pollPendingAtLeast hc 2000000
  let advanced ← LeanIn.Runtime.HarnessClock.advance hc
  let bEnd ← runner.runOrThrow (readUntilEnd clientB ByteArray.empty)
  let _ ← runner.runOrThrow (closeClientQuietly clientB)
  let aEnd ← runner.runOrThrow (readUntilEnd clientA ByteArray.empty)
  let _ ← runner.runOrThrow (closeClientQuietly clientA)
  pure { armedPending := armedPending, advanced := advanced, aEnd := aEnd, bEnd := bEnd }

def d3DeadlineLabel : String :=
  "D3.2 .cancelAfter at its harness deadline: advancing the harness clock cancels the running handler with its token observed and no normal completion, the refused and cancelled connections read empty, and the report is timedOut with 1 refused connection, clean steps and the timer consumed"

def checkD3Deadline (sync : CheckSync) (hc : LeanIn.Runtime.HarnessClock)
    (result : RouteRunResult D3DeadlineObservation) : IO Bool := do
  let finalState ← sync.snapshot
  let nowAfter ← LeanIn.Runtime.HarnessClock.now hc
  let pendingAfter ← LeanIn.Runtime.HarnessClock.pending hc
  match result.report, result.client with
  | some report, .ok observation => do
      let armedOk := observation.armedPending >= 1
      let advanceOk := observation.advanced && nowAfter > 0 && pendingAfter == 0
      let aEndOk := endEmpty observation.aEnd
      let bEndOk := endEmpty observation.bEnd
      let tally := tallyIs finalState d3TimedTarget 1 0
      let cancelObserved := finalState.cancelObserved
      let counts := report.handlerOutcomes
      let outcomesOk :=
        counts.cancelledRunning == 1 && tally && cancelObserved
          && counts.completed == 0 && counts.failed == 0
          && counts.cancelledBeforeStart == 0 && counts.refused == 0
      let refusedOk := report.refusedConnections == 1 && bEndOk
        && totalStarted finalState == 1
      let groupOk := report.group.accepted == 2 && report.group.settled == 2
      let handlersOk := drainReportMatches report.handlers .timedOut 1 1 1 0
      let outcomeOk := outcomeIsTimedOut report.outcome
      let stepsOk := stepsHaveShape report.steps .clean
      let mailboxOk := mailboxReportMatches report 1 0
      let servedOk := servedOkUnit result.served
      let ok := armedOk && advanceOk && aEndOk && bEndOk && tally && cancelObserved
        && outcomesOk && refusedOk && groupOk && handlersOk && outcomeOk && stepsOk
        && mailboxOk && servedOk
      if ok then do
        reportPass d3DeadlineLabel
      else do
        reportFailure d3DeadlineLabel
          s!"armedPending {observation.armedPending}; advanced {observation.advanced}; \
            now {nowAfter}, pending {pendingAfter}; \
            reads A [{describeEnd observation.aEnd}], B [{describeEnd observation.bEnd}]; \
            state [{describeCheckState finalState}]; \
            outcome {describeOutcome report.outcome}; group {reprStr report.group}; \
            handlers {reprStr report.handlers}; counts {describeHandlerCounts counts}; \
            refusedConnections {report.refusedConnections}; steps [{describeSteps report.steps}]; \
            mailbox {describeMailboxReport report}; served {describeServedUnit result.served}"
      pure ok
  | _, _ => do
      let clientText := match result.client with
        | .ok _ => "ok"
        | .error error => s!"error {error}"
      reportFailure d3DeadlineLabel
        s!"the route returned no report/client observation: client {clientText}; \
          report present {result.report.isSome}; served {describeServedUnit result.served}"
      pure false

def runD31 : IO Bool := do
  let sync ← CheckSync.new [d3Target]
  let releaseChannel ← LeanIn.Task.Sync.Channel.new Unit 1
  let hc ← LeanIn.Runtime.HarnessClock.new
  let teardown : LeanIn.Runtime.Drain.Policy :=
    .cancelAfter (LeanIn.Runtime.HarnessClock.clock hc) (Std.Time.Millisecond.Offset.ofNat 1000)
  let stopToken ← LeanIn.Task.Cancel.new
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let handler := releaseGatedMailboxHandler sync d3Target releaseChannel
  let onFailure : IO.Error → IO Unit := fun error => sync.recordFailure error
  let mailbox ← RequestMailbox.new Unit executor handler onFailure 1 1
  let result ← withReportRoute executor 1 1 (.mailbox mailbox)
    ({ teardown := teardown, stop? := some stopToken } : DispatchOptions)
    (driveD3Before sync hc stopToken releaseChannel)
  checkD3Before sync hc result

def runD32 : IO Bool := do
  let sync ← CheckSync.new [d3TimedTarget]
  let parkChannel ← LeanIn.Task.Sync.Channel.new Unit 1
  let hc ← LeanIn.Runtime.HarnessClock.new
  let teardown : LeanIn.Runtime.Drain.Policy :=
    .cancelAfter (LeanIn.Runtime.HarnessClock.clock hc) (Std.Time.Millisecond.Offset.ofNat 1000)
  let stopToken ← LeanIn.Task.Cancel.new
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let handler := cancelParkMailboxHandler sync d3TimedTarget parkChannel
  let onFailure : IO.Error → IO Unit := fun error => sync.recordFailure error
  let mailbox ← RequestMailbox.new Unit executor handler onFailure 1 1
  let result ← withReportRoute executor 1 2 (.mailbox mailbox)
    ({ teardown := teardown, stop? := some stopToken } : DispatchOptions)
    (driveD3Deadline sync hc stopToken)
  checkD3Deadline sync hc result

/-! ## D4 — typed failure distinction -/

structure D4InlineObservation where
  beforeRelease : CheckState
  aEnd : Except String ByteArray
  bEnd : Except String ByteArray

def driveD4Inline (sync : CheckSync) (failureGate : LeanIn.Task.Sync.Channel Unit)
    (port : Nat) (runner : CarrierRunner) : IO D4InlineObservation := do
  let clientA ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest clientA (getRequest d4FailTarget))
  let clientB ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest clientB (getRequest d4SiblingTarget))
  sync.waitUntil fun state =>
    match tallyOf? state.tallies d4FailTarget, tallyOf? state.tallies d4SiblingTarget with
    | some failTally, some siblingTally =>
        failTally.started == 1 && failTally.completed == 0
          && siblingTally.started == 1 && siblingTally.completed == 0
    | _, _ => false
  let beforeRelease ← sync.snapshot
  releaseUnitChannel failureGate runner.push
  sync.waitUntil fun state =>
    state.throwStarting && state.cancelObserved
      && match tallyOf? state.tallies d4SiblingTarget with
          | some tally => tally.completed >= 1
          | none => false
  let aEnd ← runner.runOrThrow (readUntilEnd clientA ByteArray.empty)
  let bEnd ← runner.runOrThrow (readUntilEnd clientB ByteArray.empty)
  let _ ← runner.runOrThrow (closeClientQuietly clientA)
  let _ ← runner.runOrThrow (closeClientQuietly clientB)
  pure { beforeRelease := beforeRelease, aEnd := aEnd, bEnd := bEnd }

def d4InlineLabel : String :=
  "D4.1 typed inline failure with .abort: both inline handlers start concurrently while gated, the rethrown error and report outcome carry the same scripted message, the cooperative sibling observes its set token with its response suppressed, and the report has 1 failed and 1 cancelledRunning outcome with clean steps"

def checkD4Inline (sync : CheckSync)
    (result : RouteRunResult D4InlineObservation) : IO Bool := do
  let finalState ← sync.snapshot
  match result.report, result.client with
  | some report, .ok observation => do
      let before := observation.beforeRelease
      let bothStarted :=
        match tallyOf? before.tallies d4FailTarget,
              tallyOf? before.tallies d4SiblingTarget with
          | some failTally, some siblingTally =>
              failTally.started == 1 && failTally.completed == 0
                && siblingTally.started == 1 && siblingTally.completed == 0
          | _, _ => false
      let aEndOk := endEmpty observation.aEnd
      let bEndOk := endEmpty observation.bEnd
      let failedHandlerOk := tallyIs finalState d4FailTarget 1 0
        && finalState.throwStarting
      let siblingOk := tallyIs finalState d4SiblingTarget 1 1
        && finalState.cancelObserved
        && finalState.isSetObserved == some true
        && finalState.failureCount == 0
      let errorBindingOk := servedErrorIs scriptedMessage result.served
        && outcomeIsHandlerFailedMessage scriptedMessage report.outcome
      let counts := report.handlerOutcomes
      let outcomesOk :=
        counts.failed == 1 && failedHandlerOk
          && counts.cancelledRunning == 1 && siblingOk
          && counts.completed == 0 && counts.cancelledBeforeStart == 0
          && counts.refused == 0
      let groupOk := report.group.accepted == 2 && report.group.settled == 2
      let handlersOk := drainReportMatches report.handlers .aborted 2 2 1 0
      let stepsOk := stepsHaveShape report.steps .notNeeded
      let mailboxOk := mailboxReportAbsent report
      let ok := bothStarted && aEndOk && bEndOk && failedHandlerOk && siblingOk
        && errorBindingOk && outcomesOk && groupOk && handlersOk && stepsOk && mailboxOk
      if ok then do
        reportPass d4InlineLabel
      else do
        reportFailure d4InlineLabel
          s!"before release [{describeCheckState before}]; \
            reads A [{describeEnd observation.aEnd}], B [{describeEnd observation.bEnd}]; \
            final [{describeCheckState finalState}]; \
            served {describeServedUnit result.served}; outcome {describeOutcome report.outcome}; \
            group {reprStr report.group}; handlers {reprStr report.handlers}; \
            counts {describeHandlerCounts counts}; steps [{describeSteps report.steps}]; \
            mailbox {describeMailboxReport report}"
      pure ok
  | _, _ => do
      let clientText := match result.client with
        | .ok _ => "ok"
        | .error error => s!"error {error}"
      reportFailure d4InlineLabel
        s!"the route returned no report/client observation: client {clientText}; \
          report present {result.report.isSome}; served {describeServedUnit result.served}"
      pure false

structure D4MailboxObservation where
  aEnd : Except String ByteArray
  bResponse : Except String ParsedResponse

def driveD4Mailbox (sync : CheckSync) (port : Nat) (runner : CarrierRunner) :
    IO D4MailboxObservation := do
  let clientA ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest clientA (getRequest d4MboxFailTarget))
  let aEnd ← runner.runOrThrow (readUntilEnd clientA ByteArray.empty)
  let _ ← runner.runOrThrow (closeClientQuietly clientA)
  sync.waitUntil fun state => state.failureCount >= 1
  let clientB ← runner.runOrThrow (connectPort port)
  let bResponse ← runner.runOrThrow (sendThenRead clientB .get (getRequest d4MboxOkTarget))
  let _ ← runner.runOrThrow (closeClientQuietly clientB)
  pure { aEnd := aEnd, bResponse := bResponse }

def d4MailboxLabel : String :=
  "D4.2 mailbox failure containment: the failing request's read-to-end is empty with one failure callback carrying the scripted message, the later request completes with its scripted response, and the route reports closed with 1 failed and 1 completed outcome and clean steps"

def checkD4Mailbox (sync : CheckSync)
    (result : RouteRunResult D4MailboxObservation) : IO Bool := do
  let finalState ← sync.snapshot
  match result.report, result.client with
  | some report, .ok observation => do
      let aEndOk := endEmpty observation.aEnd
      let bResponseOk := responseMatches d4MboxOkTarget observation.bResponse
      let callbackOk := finalState.failureCount == 1
        && finalState.failureMessages == [scriptedMessage]
      let counts := report.handlerOutcomes
      let failedOk := counts.failed == 1 && callbackOk && aEndOk
      let completedOk := counts.completed == 1 && bResponseOk
        && tallyIs finalState d4MboxOkTarget 1 1
      let outcomesOk := failedOk && completedOk
        && counts.cancelledBeforeStart == 0 && counts.cancelledRunning == 0
        && counts.refused == 0
      let servedOk := servedOkUnit result.served
      let outcomeOk := outcomeIsClosed report.outcome
      let groupOk := report.group.accepted == 2 && report.group.settled == 2
      let handlersOk := drainReportMatches report.handlers .closed 2 2 0 0
      let stepsOk := stepsHaveShape report.steps .clean
      let mailboxOk := mailboxReportMatches report 1 0
      let ok := aEndOk && callbackOk && bResponseOk && outcomesOk && servedOk
        && outcomeOk && groupOk && handlersOk && stepsOk && mailboxOk
      if ok then do
        reportPass d4MailboxLabel
      else do
        reportFailure d4MailboxLabel
          s!"A read-to-end [{describeEnd observation.aEnd}]; \
            B response [{describeParsed d4MboxOkTarget observation.bResponse}]; \
            state [{describeCheckState finalState}]; \
            served {describeServedUnit result.served}; outcome {describeOutcome report.outcome}; \
            group {reprStr report.group}; handlers {reprStr report.handlers}; \
            counts {describeHandlerCounts counts}; steps [{describeSteps report.steps}]; \
            mailbox {describeMailboxReport report}"
      pure ok
  | _, _ => do
      let clientText := match result.client with
        | .ok _ => "ok"
        | .error error => s!"error {error}"
      reportFailure d4MailboxLabel
        s!"the route returned no report/client observation: client {clientText}; \
          report present {result.report.isSome}; served {describeServedUnit result.served}"
      pure false

def runD41 : IO Bool := do
  let sync ← CheckSync.new [d4FailTarget, d4SiblingTarget]
  let failureGate ← LeanIn.Task.Sync.Channel.new Unit 1
  let siblingGate ← LeanIn.Task.Sync.Channel.new Unit 1
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let push := LeanIn.Runtime.sharedPush executor
  let handler := failureCancelInlineHandler sync failureGate siblingGate push
  let result ← withReportRoute executor 2 2 (.inline handler)
    ({ teardown := .abort } : DispatchOptions)
    (driveD4Inline sync failureGate)
  checkD4Inline sync result

def runD42 : IO Bool := do
  let sync ← CheckSync.new [d4MboxFailTarget, d4MboxOkTarget]
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let handler := failureContainMailboxHandler sync
  let onFailure : IO.Error → IO Unit := fun error => sync.recordFailure error
  let mailbox ← RequestMailbox.new Unit executor handler onFailure 1 1
  let result ← withReportRoute executor 1 2 (.mailbox mailbox)
    ({} : DispatchOptions) (driveD4Mailbox sync)
  checkD4Mailbox sync result

/-! ## D5 — step records and `mailbox?` binding -/

structure D5Observation where
  response : Except String ParsedResponse

def driveD5 (sync : CheckSync) (target : String) (port : Nat) (runner : CarrierRunner) :
    IO D5Observation := do
  let client ← runner.runOrThrow (connectPort port)
  let response ← runner.runOrThrow (sendThenRead client .get (getRequest target))
  sync.waitUntil fun state =>
    match tallyOf? state.tallies target with
    | some tally => tally.started == 1 && tally.completed == 1
    | none => false
  let _ ← runner.runOrThrow (closeClientQuietly client)
  pure { response := response }

def d5InlineLabel : String :=
  "D5.1 inline teardown step records: one scripted response completes with the five teardown steps in fixed order with closeMailboxes notNeeded, no mailbox report, group and handlers accepted and settled 1, 1 completed outcome bound to the response, and 0 refused connections"

def d5MailboxLabel : String :=
  "D5.2 mailbox teardown step records: the same scripted exchange completes with the five teardown steps in fixed order and every status clean, a one-loop mailbox report with 0 withheld drained, group and handlers accepted and settled 1, 1 completed outcome bound to the response, and 0 refused connections"

def checkD5 (label : String) (inline : Bool) (target : String) (sync : CheckSync)
    (result : RouteRunResult D5Observation) : IO Bool := do
  let finalState ← sync.snapshot
  match result.report, result.client with
  | some report, .ok observation => do
      let responseOk := responseMatches target observation.response
      let tally := tallyIs finalState target 1 1
      let counts := report.handlerOutcomes
      let outcomesOk := counts.completed == 1 && responseOk && tally
        && counts.failed == 0 && counts.cancelledBeforeStart == 0
        && counts.cancelledRunning == 0 && counts.refused == 0
      let servedOk := servedOkUnit result.served
      let outcomeOk := outcomeIsClosed report.outcome
      let groupOk := report.group.accepted == 1 && report.group.settled == 1
      let handlersOk := drainReportMatches report.handlers .closed 1 1 0 0
      let mailboxStep : StepKind := if inline then .notNeeded else .clean
      let stepsOk := stepsHaveShape report.steps mailboxStep
      let mailboxOk :=
        if inline then mailboxReportAbsent report
        else mailboxReportMatches report 1 0
      let refusedOk := report.refusedConnections == 0
      let ok := responseOk && tally && outcomesOk && servedOk && outcomeOk
        && groupOk && handlersOk && stepsOk && mailboxOk && refusedOk
      if ok then do
        reportPass label
      else do
        reportFailure label
          s!"response [{describeParsed target observation.response}]; \
            state [{describeCheckState finalState}]; \
            served {describeServedUnit result.served}; outcome {describeOutcome report.outcome}; \
            group {reprStr report.group}; handlers {reprStr report.handlers}; \
            counts {describeHandlerCounts counts}; refusedConnections {report.refusedConnections}; \
            steps [{describeSteps report.steps}]; mailbox {describeMailboxReport report}"
      pure ok
  | _, _ => do
      let clientText := match result.client with
        | .ok _ => "ok"
        | .error error => s!"error {error}"
      reportFailure label
        s!"the route returned no report/client observation: client {clientText}; \
          report present {result.report.isSome}; served {describeServedUnit result.served}"
      pure false

def runD51 : IO Bool := do
  let sync ← CheckSync.new [d5InlineTarget]
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let result ← withReportRoute executor 1 1 (.inline (recordingInlineHandler sync))
    ({} : DispatchOptions) (driveD5 sync d5InlineTarget)
  checkD5 d5InlineLabel true d5InlineTarget sync result

def runD52 : IO Bool := do
  let sync ← CheckSync.new [d5MailboxTarget]
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let onFailure : IO.Error → IO Unit := fun error => sync.recordFailure error
  let mailbox ←
    RequestMailbox.new Unit executor (recordingMailboxHandler sync) onFailure 1 1
  let result ← withReportRoute executor 1 1 (.mailbox mailbox)
    ({} : DispatchOptions) (driveD5 sync d5MailboxTarget)
  checkD5 d5MailboxLabel false d5MailboxTarget sync result

/-! ## D6 — pre-carrier startup error and already-set stop token -/

/-- The exact refusal a post-shutdown `Mailbox.offer` reports. -/
def d6MailboxShutDownMessage : String :=
  "HttpServerLeanin.Dispatch.Mailbox.offer: the mailbox has been shut down"

/-- Compare a caught error against an exact `.userError` message; `none` means the call returned. -/
def caughtErrorIsUserMessage (expected : String) : Option IO.Error → Bool
  | some (.userError message) => message == expected
  | _ => false

def describeOptionError : Option IO.Error → String
  | none => "returned"
  | some error => s!"threw {error}"

structure D61Observation where
  routeError : Option IO.Error
  offerError : Option IO.Error
  announceCalls : Nat
  afterCounts : MailboxCounts

def d61Label : String :=
  "D6.1 pre-carrier startup error at p = 0 on the mailbox selection: the route throws the exact zero-carrier error with no announce call, zero handler starts, completions or failure callbacks, all-zero mailbox counts, and a later offer refused with the exact mailbox-shutdown error"

def checkD61 (sync : CheckSync) (observation : D61Observation) : IO Bool := do
  let finalState ← sync.snapshot
  let routeOk := caughtErrorIsUserMessage LeanIn.Runtime.serveGroupZeroCarriersMessage
    observation.routeError
  let offerOk := caughtErrorIsUserMessage d6MailboxShutDownMessage observation.offerError
  let announceOk := observation.announceCalls == 0
  let handlerTalliesOk := tallyIs finalState d6UnusedTarget 0 0
    && totalStarted finalState == 0 && finalState.failureCount == 0
  let counts := observation.afterCounts
  let countsOk := counts.admitted == 0 && counts.withheld == 0
    && counts.running == 0 && counts.completed == 0
  let ok := routeOk && offerOk && announceOk && handlerTalliesOk && countsOk
  if ok then do
    reportPass d61Label
  else do
    reportFailure d61Label
      s!"route [{describeOptionError observation.routeError}]; \
        offer [{describeOptionError observation.offerError}]; \
        announceCalls {observation.announceCalls}; \
        state [{describeCheckState finalState}]; \
        counts [{describeMailboxCounts counts}]"
  pure ok

def runD61 : IO Bool := do
  let sync ← CheckSync.new [d6UnusedTarget]
  let announceCalls ← IO.mkRef (0 : Nat)
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let onFailure : IO.Error → IO Unit := fun error => sync.recordFailure error
  let mailbox ←
    RequestMailbox.new Unit executor (recordingMailboxHandler sync) onFailure 1 1
  let routeCall : Except IO.Error Unit ←
    try
      let _ ← HttpServerLeanin.serveDispatchedWithReport executor () 0
        (LeanIn.Runtime.loopback 0) (.mailbox mailbox)
        (count? := some 1)
        (announce := fun _ _ => do
          let count ← announceCalls.get
          announceCalls.set (count + 1))
      pure (.ok ())
    catch error => pure (.error error)
  let routeError : Option IO.Error :=
    match routeCall with
    | .error error => some error
    | .ok () => none
  let afterCounts ← Mailbox.counts mailbox.mailbox
  let offerCall : Except IO.Error Unit ←
    try
      let _ ← Mailbox.offer mailbox.mailbox (LeanIn.Task.Async.ofIO (pure ()))
      pure (.ok ())
    catch error => pure (.error error)
  let offerError : Option IO.Error :=
    match offerCall with
    | .error error => some error
    | .ok () => none
  let finalAnnounceCalls ← announceCalls.get
  executor.stop
  checkD61 sync { routeError := routeError, offerError := offerError,
                   announceCalls := finalAnnounceCalls, afterCounts := afterCounts }

structure D62Observation where
  bEnd : Except String ByteArray

def d62Label : String :=
  "D6.2 already-set stop token before route start on the mailbox selection: the pre-fired token is observed set, B's read-to-end is empty with zero handler starts, and the report is closed with the five clean steps, one refused connection, zero handler tickets, a one-loop mailbox report and all-zero post-return mailbox counts"

def driveD62 (port : Nat) (runner : CarrierRunner) : IO D62Observation := do
  let clientB ← runner.runOrThrow (connectPort port)
  let bEnd ← runner.runOrThrow (readUntilEnd clientB ByteArray.empty)
  let _ ← runner.runOrThrow (closeClientQuietly clientB)
  pure { bEnd := bEnd }

def checkD62 (sync : CheckSync) (preFiredSet : Bool)
    (mailbox : RequestMailbox Unit) (result : RouteRunResult D62Observation) : IO Bool := do
  let finalState ← sync.snapshot
  let afterCounts ← Mailbox.counts mailbox.mailbox
  match result.report, result.client with
  | some report, .ok observation => do
      let preFiredOk := preFiredSet
      let bEndOk := endEmpty observation.bEnd
      let startZero := tallyIs finalState d6RefusedTarget 0 0
        && totalStarted finalState == 0 && finalState.failureCount == 0
      let servedOk := servedOkUnit result.served
      let outcomeOk := outcomeIsClosed report.outcome
      let groupOk := report.group.accepted == 1 && report.group.settled == 1
      let refusedOk := report.refusedConnections == 1 && bEndOk && startZero
      let handlersOk := drainReportMatches report.handlers .closed 0 0 0 0
      let countsOk := handlerCountsMatch report.handlerOutcomes 0 0 0 0 0
      let stepsOk := stepsHaveShape report.steps .clean
      let mailboxOk := mailboxReportMatches report 1 0
      let afterOk := afterCounts.admitted == 0 && afterCounts.withheld == 0
        && afterCounts.running == 0 && afterCounts.completed == 0
      let ok := preFiredOk && bEndOk && startZero && servedOk && outcomeOk
        && groupOk && refusedOk && handlersOk && countsOk && stepsOk
        && mailboxOk && afterOk
      if ok then do
        reportPass d62Label
      else do
        reportFailure d62Label
          s!"preFiredSet {preFiredSet}; B read-to-end [{describeEnd observation.bEnd}]; \
            state [{describeCheckState finalState}]; served {describeServedUnit result.served}; \
            outcome {describeOutcome report.outcome}; group {reprStr report.group}; \
            handlers {reprStr report.handlers}; \
            counts {describeHandlerCounts report.handlerOutcomes}; \
            refusedConnections {report.refusedConnections}; steps [{describeSteps report.steps}]; \
            mailbox {describeMailboxReport report}; \
            after counts [{describeMailboxCounts afterCounts}]"
      pure ok
  | _, _ => do
      let clientText := match result.client with
        | .ok _ => "ok"
        | .error error => s!"error {error}"
      reportFailure d62Label
        s!"the route returned no report/client observation: client {clientText}; \
          report present {result.report.isSome}; served {describeServedUnit result.served}"
      pure false

def runD62 : IO Bool := do
  let sync ← CheckSync.new [d6RefusedTarget]
  let stopToken ← LeanIn.Task.Cancel.new
  LeanIn.Task.Cancel.cancel stopToken
  let preFiredSet ← LeanIn.Task.Cancel.isSet stopToken
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let onFailure : IO.Error → IO Unit := fun error => sync.recordFailure error
  let mailbox ←
    RequestMailbox.new Unit executor (recordingMailboxHandler sync) onFailure 1 1
  let result ← withReportRoute executor 1 1 (.mailbox mailbox)
    ({ stop? := some stopToken } : DispatchOptions)
    driveD62
  checkD62 sync preFiredSet mailbox result

end D1DispatchDrainContract

open D1DispatchDrainContract

def main : IO UInt32 := do
  let d11 ← runD11
  let d12 ← runD12
  let d2 ← runD2
  let d31 ← runD31
  let d32 ← runD32
  let d41 ← runD41
  let d42 ← runD42
  let d51 ← runD51
  let d52 ← runD52
  let d61 ← runD61
  let d62 ← runD62
  if d11 && d12 && d2 && d31 && d32 && d41 && d42 && d51 && d52 && d61 && d62 then do
    IO.println "D1 dispatch drain contract: all assertions passed"
    pure 0
  else do
    IO.println "D1 dispatch drain contract: at least one assertion failed"
    pure 1

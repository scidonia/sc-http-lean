/-
  C1: a bounded mailbox hands offered jobs to workers non-blockingly and withholds a job when
  every mailbox is full.

  Actor: a package consumer of `http-server-leanin` that creates a `Mailbox` through the public
  `HttpServerLeanin.Dispatch` surface (`Mailbox.new`, `Mailbox.offer`, `OfferOutcome`,
  `MailboxJob`) and offers jobs. No HTTP route is involved; the check is the consumer.

  Boundary: the offer and drain behavior of the bounded mailbox core — a non-blocking offer that
  admits into a bounded queue, a drain loop that runs each admitted job to completion and
  re-offers the withheld register, and the named construction refusals.

  Given: a check-owned LeanIn executor with two carriers, check-owned `Std.Mutex`/`Std.Condvar`
  gates and per-job counters, and no external system, socket, network, model, or clock. Every
  handshake is a condition-variable signal: a gated job records its own start and signals before
  it waits on the gate, and every wait is for a state predicate rather than elapsed time.

  When: the consumer offers jobs through `Mailbox.offer` on a capacity-1 mailbox, then releases
  the gate and observes each job's counters; it offers ten distinct jobs to two mailboxes of
  capacity 4; and it constructs `Mailbox.new` with a zero capacity and with a zero mailbox count.

  Then:
    1. The gated job A is admitted, records its start, and has completed no time while its gate
       holds.
    2. While the gated job occupies the drain, a queued offer B is admitted and a further offer
       C returns `withheld`; C's own started counter is 0 when that offer returns.
    3. After the gate releases, A, B and C each have their own `started` and `completed`
       counters equal to 1, and C's start is recorded only after the release.
    4. Ten distinct offered jobs across two mailboxes each have their own `started` and
       `completed` counters equal to 1; mixed admitted and withheld offer outcomes are observed
       but not individually pinned.
    5. `Mailbox.new` with capacity 0 refuses with a message naming the capacity value, and with
       mailbox count 0 refuses with a message naming the mailbox count value.

  Why: C1 pins the bounded, non-blocking offer and the drain's re-offer of withheld jobs at the
  dispatch surface itself, without an HTTP route, so an HTTP/2 stream's work item and an HTTP/1.1
  handler job can both rely on the same mailbox core.

  Run from `packages/http-server-leanin/check/contracts`:
    lake build http-server-leanin-c1-mailbox-contract &&
      timeout --kill-after=1s 40s lake exe http-server-leanin-c1-mailbox-contract
-/
import HttpServerLeanin.Dispatch
import LeanIn.Runtime.Basic
import LeanIn.Sched.Executor
import Std.Sync.Mutex

open HttpServerLeanin.Dispatch

namespace C1MailboxContract

/-! ## Reporting -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def reportPass (label : String) : IO Unit :=
  IO.println s!"PASS {label}"

/-! ## Check-owned job tallies and gate

  Each job has its own entry in the shared tally list, so the exactly-once assertions bind each
  job to its own counters rather than to a summed count. The list and the gate flag live under
  one mutex, with a condition variable signalling every state change, so a job's start, the gate
  release, and the check's observations are ordered by the same lock. -/

structure JobTally where
  started : Nat := 0
  completed : Nat := 0
  /-- Whether the gate was open when this job recorded its start, read under the same lock. -/
  startedAfterGate : Bool := false
  deriving Repr

structure MailboxState where
  gateOpen : Bool := false
  jobs : List JobTally := []
  completingTotal : Nat := 0
  deriving Repr

private def listAt? {α : Type} : List α → Nat → Option α
  | [], _ => none
  | x :: _, 0 => some x
  | _ :: rest, n + 1 => listAt? rest n

private def listModifyAt {α : Type} (f : α → α) : List α → Nat → List α
  | [], _ => []
  | x :: rest, 0 => f x :: rest
  | x :: rest, n + 1 => x :: listModifyAt f rest n

private def updateJob (state : MailboxState) (index : Nat)
    (f : JobTally → JobTally) : MailboxState :=
  { state with jobs := listModifyAt f state.jobs index }

private def tallyOf (state : MailboxState) (index : Nat) : JobTally :=
  (listAt? state.jobs index).getD {}

private def describeTally (tally : JobTally) : String :=
  s!"started={tally.started}, completed={tally.completed}, \
    startedAfterGate={tally.startedAfterGate}"

structure Gate where
  state : Std.Mutex MailboxState
  cv : Std.Condvar

def Gate.new (jobCount : Nat) : IO Gate := do
  let state ← Std.Mutex.new
    ({ gateOpen := false, jobs := List.replicate jobCount ({} : JobTally),
       completingTotal := 0 } : MailboxState)
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Gate.release (gate : Gate) : IO Unit :=
  gate.state.atomically do
    let before ← get
    set { before with gateOpen := true }
    gate.cv.notifyAll

def Gate.waitUntil (gate : Gate) (predicate : MailboxState → Bool) : IO Unit :=
  gate.state.atomicallyOnce gate.cv
    (pred := do pure (predicate (← get)))
    (k := pure ())

def Gate.snapshot (gate : Gate) : IO MailboxState :=
  gate.state.atomically do pure (← get)

/-- One job for `index`: record its own start (and whether the gate was open at that instant),
signal, optionally wait for the gate to open, then record its own completion and signal. -/
def runJob (gate : Gate) (index : Nat) (gated : Bool) : IO Unit := do
  gate.state.atomically do
    let before ← get
    let after := updateJob before index fun job =>
      { job with started := job.started + 1, startedAfterGate := before.gateOpen }
    set after
    gate.cv.notifyAll
  if gated then
    gate.waitUntil fun state => state.gateOpen
  gate.state.atomically do
    let before ← get
    let after := updateJob before index fun job =>
      { job with completed := job.completed + 1 }
    set { after with completingTotal := after.completingTotal + 1 }
    gate.cv.notifyAll

def outcomeName : OfferOutcome → String
  | .admitted => "admitted"
  | .withheld => "withheld"

/-! ## Assertions 1 to 3: gated admission, queued and withheld offers, exactly-once drains -/

def gatedLabel1 : String :=
  "C1.1 consumer offer at Mailbox.offer: a gated admitted job occupies the mailbox and does not complete while its gate holds"

def gatedLabel2 : String :=
  "C1.2 consumer offers at Mailbox.offer: with the gated job holding the drain, a queued offer is admitted and a further offer is withheld without starting its job"

def gatedLabel3 : String :=
  "C1.3 consumer job drain: after the gate releases, the gated, queued and withheld jobs each run exactly once and the withheld job starts after the release"

def runGatedPhase (executor : LeanIn.Runtime.Executor 256) : IO Bool := do
  let gate ← Gate.new 3
  let mailbox ← Mailbox.new (IO Unit) executor 1 1
  let jobA := runJob gate 0 true
  let jobB := runJob gate 1 false
  let jobC := runJob gate 2 false
  -- Assertion 1: A is admitted, signals its start, and stays incomplete while the gate holds.
  let outcomeA ← Mailbox.offer mailbox jobA
  let admittedA := outcomeA == .admitted
  if admittedA then
    gate.waitUntil fun state => (tallyOf state 0).started >= 1
  let state1 ← gate.snapshot
  let tallyA1 := tallyOf state1 0
  let ok1 := admittedA && tallyA1.started == 1 && tallyA1.completed == 0
  if ok1 then
    reportPass gatedLabel1
  else
    reportFailure gatedLabel1
      s!"offer A was {outcomeName outcomeA}; after A's start handshake {describeTally tallyA1}"
  -- Assertion 2: with A holding the drain, B is admitted into the empty channel and C is
  -- withheld while B occupies the one slot; C's own started counter is 0 at that return.
  let mut admittedB := false
  let mut withheldC := false
  let mut outcomeBName := "not offered"
  let mut outcomeCName := "not offered"
  if admittedA then
    let outcomeB ← Mailbox.offer mailbox jobB
    admittedB := outcomeB == .admitted
    outcomeBName := outcomeName outcomeB
    let outcomeC ← Mailbox.offer mailbox jobC
    withheldC := outcomeC == .withheld
    outcomeCName := outcomeName outcomeC
  let state2 ← gate.snapshot
  let tallyC2 := tallyOf state2 2
  let ok2 := admittedA && admittedB && withheldC && tallyC2.started == 0
  if ok2 then
    reportPass gatedLabel2
  else
    reportFailure gatedLabel2
      s!"B offered {outcomeBName}; C offered {outcomeCName}; C tally {describeTally tallyC2}"
  -- Assertion 3: release the gate, wait for each of A, B and C to complete, then bind every
  -- job's own counters and C's start observation to the release.
  gate.release
  let readyToWait := admittedA && admittedB && withheldC
  if readyToWait then
    gate.waitUntil fun state =>
      (tallyOf state 0).completed >= 1 && (tallyOf state 1).completed >= 1
        && (tallyOf state 2).completed >= 1
  let state3 ← gate.snapshot
  let tallyA3 := tallyOf state3 0
  let tallyB3 := tallyOf state3 1
  let tallyC3 := tallyOf state3 2
  let everyOnce :=
    tallyA3.started == 1 && tallyA3.completed == 1
      && tallyB3.started == 1 && tallyB3.completed == 1
      && tallyC3.started == 1 && tallyC3.completed == 1
  let ok3 := readyToWait && everyOnce && tallyC3.startedAfterGate
  if ok3 then
    reportPass gatedLabel3
  else
    reportFailure gatedLabel3
      s!"A {describeTally tallyA3}; B {describeTally tallyB3}; C {describeTally tallyC3}"
  pure (ok1 && ok2 && ok3)

/-! ## Assertion 4: repeated offers across two mailboxes and drains -/

def repeatedLabel : String :=
  "C1.4 consumer offers across two mailboxes: ten distinct offered jobs each run exactly once through the drain loops"

def runRepeatedPhase (executor : LeanIn.Runtime.Executor 256) : IO Bool := do
  let gate ← Gate.new 10
  let mailbox ← Mailbox.new (IO Unit) executor 2 4
  let mut admittedOffers := 0
  let mut withheldOffers := 0
  for index in List.range 10 do
    match ← Mailbox.offer mailbox (runJob gate index false) with
    | .admitted => admittedOffers := admittedOffers + 1
    | .withheld => withheldOffers := withheldOffers + 1
  gate.waitUntil fun state => state.completingTotal >= 10
  let snapshot ← gate.snapshot
  let mut everyOnce := snapshot.completingTotal == 10
  let mut detail :=
    s!"offers admitted={admittedOffers}, withheld={withheldOffers}; total completed={snapshot.completingTotal}"
  for index in List.range 10 do
    let tally := tallyOf snapshot index
    let once := tally.started == 1 && tally.completed == 1
    if !once then
      detail := detail ++ s!"; job {index}: {describeTally tally}"
    everyOnce := everyOnce && once
  if everyOnce then
    reportPass repeatedLabel
  else
    reportFailure repeatedLabel detail
  pure everyOnce

/-! ## Assertion 5: named construction refusals -/

def refusalLabel : String :=
  "C1.5 consumer Mailbox.new refusals: a zero capacity and a zero mailbox count are refused, each message naming its offending value"

def checkRefusal (needle : String) (action : IO (Mailbox (IO Unit))) :
    IO (Option String) := do
  try
    let _ ← action
    pure (some "Mailbox.new returned instead of refusing")
  catch error =>
    match error with
    | .userError message =>
        if message.contains needle then
          pure none
        else
          pure (some s!"the refusal message {reprStr message} does not name {reprStr needle}")
    | other =>
        pure (some s!"the refusal was not a userError: {toString other}")

def runRefusals (executor : LeanIn.Runtime.Executor 256) : IO Bool := do
  let zeroCapacity : Nat := 0
  let zeroMailboxes : Nat := 0
  let capacityRefusal ← checkRefusal s!"capacity {zeroCapacity}"
    (Mailbox.new (IO Unit) executor 1 zeroCapacity)
  let mailboxesRefusal ← checkRefusal s!"mailboxes {zeroMailboxes}"
    (Mailbox.new (IO Unit) executor zeroMailboxes 1)
  let ok := capacityRefusal.isNone && mailboxesRefusal.isNone
  if ok then
    reportPass refusalLabel
  else
    let mut details : List String := []
    if let some message := capacityRefusal then
      details := details ++ [message]
    if let some message := mailboxesRefusal then
      details := details ++ [message]
    reportFailure refusalLabel (String.intercalate "; " details)
  pure ok

end C1MailboxContract

open C1MailboxContract

def main : IO UInt32 := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let ok ← LeanIn.Runtime.withCarrierLoop fun _loop => do
    let carriers ← LeanIn.Runtime.startCarriers executor 2
    try
      let gated ← runGatedPhase executor
      let repeated ← runRepeatedPhase executor
      let refusals ← runRefusals executor
      pure (gated && repeated && refusals)
    finally
      executor.stop
      LeanIn.Runtime.Carriers.stop carriers
      LeanIn.Runtime.Carriers.join carriers
  if ok then do
    IO.println "C1 mailbox contract: all assertions passed"
    pure 0
  else do
    IO.println "C1 mailbox contract: at least one assertion failed"
    pure 1

/-
  Behavior contract for the bounded dispatch mailbox pool's offer rotation, withheld FIFO
  re-offer, counts observation, lossless shutdown drain, and close/refusal paths.

  Actor: a package consumer of `HttpServerLeanin.Dispatch` that constructs a pool through public
  `Mailbox.new`, offers gated `MailboxJob (IO Unit)` jobs through `Mailbox.offer`, and observes
  `OfferOutcome`, `MailboxCounts`, `Mailbox.waitFor`, `Mailbox.shutdown`, `Mailbox.closeChannels`,
  and `MailboxCloseReport`. In the shutdown row two dedicated non-check OS threads call
  `Mailbox.shutdown` concurrently while the check thread releases the job gates and later calls
  `Mailbox.shutdown` itself. No HTTP route or socket is involved.

  Boundary: the public dispatch mailbox surface `Mailbox.new`, `Mailbox.offer`, `OfferOutcome`,
  `Mailbox.counts`, `Mailbox.waitFor`, `Mailbox.shutdown`, `Mailbox.closeChannels`,
  `MailboxCounts`, `MailboxCloseReport`, and `MailboxJob (IO Unit)` jobs, plus the caller's own
  job tallies, gates, and event log. No private mailbox representation, queue, channel, lock,
  condition variable, or ref is named or reached.

  Given: check-owned gates and per-job tallies live under one `Std.Mutex` with one `Std.Condvar`
  signalling every state change; the state carries per-job `started` and `completed` counters,
  the set of opened job gates, and an append-only event log of `start <index>` and
  `complete <index>` entries recorded under the same lock. A gated job records its start (and
  event), waits until its own gate index is opened, then records its completion (and event).
  Every wait is a positive state-predicate wait (`Gate.waitUntil` or `Mailbox.waitFor`) with no
  `IO.sleep`, live clock, elapsed-time assertion, socket, or model. Rows 1 to 3 each create a
  fresh executor of two carriers inside `LeanIn.Runtime.withCarrierLoop`. Row 4 creates a fresh
  executor with one worker and starts no carriers.

  When: the consumer drives four independent pool setups at that boundary and prints
  `PASS <row-id>` or `FAIL <row-id>: detail` for each, exiting 0 only when all four rows pass:

    1. `dispatch-mailbox-rotation-withheld-fifo`: two capacity-1 mailboxes receive six gated
       jobs J0..J5. Offers J0..J3 are admitted and J4/J5 withheld; each gate release starts the
       queued job only after the running job's completion event; the oldest withheld job starts
       before the newer withheld job; every job starts and completes exactly once with the
       per-mailbox FIFO and withheld-FIFO event-order relations.
    2. `dispatch-mailbox-counts-waitfor-transitions`: one capacity-1 mailbox with four gated jobs
       A, B, C, D observes exact `MailboxCounts` from `Mailbox.waitFor` across admitted, withheld,
       running, completed transitions, and binds the withheld-to-admitted count transition to
       the oldest withheld job's own start tally.
    3. `dispatch-mailbox-shutdown-lossless-drain`: two capacity-1 mailboxes with queued and
       withheld gated jobs observe exact counts, two concurrent `Mailbox.shutdown` calls and a
       later call return equal reports whose `loopsStopped` equals the mailbox count and whose
       `withheldDrained` equals the observed withheld count, every job drains exactly once, a
       post-shutdown offer throws the exact named refusal, and post-shutdown counts are exact.
    4. `dispatch-mailbox-closechannels-and-refusals`: with no carriers started, a capacity-1
       mailbox's queued job never starts, `Mailbox.closeChannels` returns normally without
       waiting and leaves counts and the job untouched, a later offer throws the exact named
       shutdown refusal, and `Mailbox.new` refuses a zero mailbox count and a zero capacity with
       their exact named messages.

  Why: the dispatch mailbox is the bounded work queue behind mailbox-dispatched serving and its
  offer rotation, withheld FIFO re-offer, counts, shutdown report, and startup-error close are
  observable contract outcomes independent of the queue backing.
-/
import HttpServerLeanin.Dispatch
import LeanIn.Runtime.Basic
import LeanIn.Sched.Executor
import Std.Sync.Mutex

open HttpServerLeanin.Dispatch

namespace MailboxLaneHandoffContract

/-! ## Reporting -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def reportPass (label : String) : IO Unit :=
  IO.println s!"PASS {label}"

/-! ## Check-owned job tallies, gates, and event log -/

inductive GateEvent where
  | start (index : Nat)
  | complete (index : Nat)
  deriving Repr, BEq, DecidableEq

structure GateState where
  started : List Nat := []
  completed : List Nat := []
  openGates : List Nat := []
  events : List GateEvent := []

private def listAt? {α : Type} : List α → Nat → Option α
  | [], _ => none
  | x :: _, 0 => some x
  | _ :: rest, n + 1 => listAt? rest n

private def listModifyAt {α : Type} (f : α → α) : List α → Nat → List α
  | [], _ => []
  | x :: rest, 0 => f x :: rest
  | x :: rest, n + 1 => x :: listModifyAt f rest n

def stateStarted (state : GateState) (index : Nat) : Nat :=
  (listAt? state.started index).getD 0

def stateCompleted (state : GateState) (index : Nat) : Nat :=
  (listAt? state.completed index).getD 0

structure Gate where
  state : Std.Mutex GateState
  cv : Std.Condvar

def Gate.new (jobCount : Nat) : IO Gate := do
  let state ← Std.Mutex.new
    ({ started := List.replicate jobCount 0,
       completed := List.replicate jobCount 0,
       openGates := [], events := [] } : GateState)
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Gate.openGate (gate : Gate) (index : Nat) : IO Unit :=
  gate.state.atomically do
    let before ← get
    if before.openGates.contains index then
      pure ()
    else
      set { before with openGates := before.openGates ++ [index] }
    gate.cv.notifyAll

def Gate.openAll (gate : Gate) (jobCount : Nat) : IO Unit :=
  gate.state.atomically do
    let before ← get
    let mut opened := before.openGates
    for index in List.range jobCount do
      if !opened.contains index then
        opened := opened ++ [index]
    set { before with openGates := opened }
    gate.cv.notifyAll

def Gate.waitUntil (gate : Gate) (predicate : GateState → Bool) : IO Unit :=
  gate.state.atomicallyOnce gate.cv
    (pred := do pure (predicate (← get)))
    (k := pure ())

def Gate.snapshot (gate : Gate) : IO GateState :=
  gate.state.atomically do pure (← get)

/-- One gated job for `index`: record its own start and start event, signal, wait until its own
gate index is opened, then record its own completion and completion event. -/
def runGatedJob (gate : Gate) (index : Nat) : IO Unit := do
  gate.state.atomically do
    let before ← get
    set { before with
      started := listModifyAt (fun count => count + 1) before.started index
      events := before.events ++ [GateEvent.start index] }
    gate.cv.notifyAll
  gate.waitUntil fun state => state.openGates.contains index
  gate.state.atomically do
    let before ← get
    set { before with
      completed := listModifyAt (fun count => count + 1) before.completed index
      events := before.events ++ [GateEvent.complete index] }
    gate.cv.notifyAll

def describeEvent : GateEvent → String
  | .start index => s!"start {index}"
  | .complete index => s!"complete {index}"

def describeEvents (events : List GateEvent) : String :=
  "[" ++ String.intercalate ", " (events.map describeEvent) ++ "]"

def eventPosition (events : List GateEvent) (target : GateEvent) : Option Nat :=
  let rec go : List GateEvent → Nat → Option Nat
    | [], _ => none
    | event :: rest, position =>
        if event == target then some position else go rest (position + 1)
  go events 0

def eventPrecedes (events : List GateEvent) (first second : GateEvent) : Bool :=
  match eventPosition events first, eventPosition events second with
  | some i, some j => i < j
  | _, _ => false

def outcomeName : OfferOutcome → String
  | .admitted => "admitted"
  | .withheld => "withheld"

def describeOutcomes (outcomes : List OfferOutcome) : String :=
  "[" ++ String.intercalate ", " (outcomes.map outcomeName) ++ "]"

def describeCounts (counts : MailboxCounts) : String :=
  s!"admitted={counts.admitted} withheld={counts.withheld} \
    running={counts.running} completed={counts.completed}"

def countsAre (counts : MailboxCounts) (admitted withheld running completed : Nat) : Bool :=
  counts.admitted == admitted && counts.withheld == withheld
    && counts.running == running && counts.completed == completed

def describeReport (report : MailboxCloseReport) : String :=
  s!"loopsStopped={report.loopsStopped} withheldDrained={report.withheldDrained}"

def reportEqual (left right : MailboxCloseReport) : Bool :=
  left.loopsStopped == right.loopsStopped
    && left.withheldDrained == right.withheldDrained

def describeTallies (state : GateState) (indices : List Nat) : String :=
  String.intercalate ", " (indices.map fun index =>
    s!"J{index} started={stateStarted state index} completed={stateCompleted state index}")

def callCatching {α : Type} (action : IO α) : IO (Except IO.Error α) := do
  try
    pure (.ok (← action))
  catch error =>
    pure (.error error)

def mailboxesShutDownMessage : String :=
  "HttpServerLeanin.Dispatch.Mailbox.offer: the mailbox has been shut down"

def zeroMailboxesMessage : String :=
  "HttpServerLeanin.Dispatch.Mailbox.new: mailboxes 0 leaves no mailbox to take an offer, so no job could ever run; a bounded pool needs at least one mailbox"

def zeroCapacityMessage : String :=
  "HttpServerLeanin.Dispatch.Mailbox.new: capacity 0 leaves no room for a job, so no offer could ever be admitted; a rendezvous needs a different shape than a buffer"

private instance : Nonempty (Except IO.Error MailboxCloseReport) :=
  ⟨.ok { loopsStopped := 0, withheldDrained := 0 }⟩

/-! ## Row 1: rotation, admitted/withheld, per-mailbox FIFO, withheld FIFO re-offer -/

def row1Label : String := "dispatch-mailbox-rotation-withheld-fifo"

def runRow1 (executor : LeanIn.Runtime.Executor 256) : IO Bool := do
  let label := row1Label
  let gate ← Gate.new 6
  let mailbox ← Mailbox.new (IO Unit) executor 2 1
  let mut offered : List Nat := []
  let failures ← IO.mkRef (#[] : Array String)
  let recordFail : String → IO Unit := fun detail =>
    failures.modify fun items => items.push detail
  let cleanup : IO Unit := do
    Gate.openAll gate 6
    if !offered.isEmpty then
      gate.waitUntil fun state => offered.all (fun index =>
        stateStarted state index == 1 && stateCompleted state index == 1)
  try
    -- Steps 1 and 2: establish two gated running jobs, two queued jobs, then two withheld jobs.
    let outcome0 ← Mailbox.offer mailbox (runGatedJob gate 0)
    offered := offered ++ [0]
    if outcome0 == .admitted then
      gate.waitUntil fun state => stateStarted state 0 >= 1
    let outcome1 ← Mailbox.offer mailbox (runGatedJob gate 1)
    offered := offered ++ [1]
    if outcome1 == .admitted then
      gate.waitUntil fun state => stateStarted state 1 >= 1
    let outcome2 ← Mailbox.offer mailbox (runGatedJob gate 2)
    offered := offered ++ [2]
    let outcome3 ← Mailbox.offer mailbox (runGatedJob gate 3)
    offered := offered ++ [3]
    let outcome4 ← Mailbox.offer mailbox (runGatedJob gate 4)
    offered := offered ++ [4]
    let outcome5 ← Mailbox.offer mailbox (runGatedJob gate 5)
    offered := offered ++ [5]
    let outcomes : List OfferOutcome :=
      [outcome0, outcome1, outcome2, outcome3, outcome4, outcome5]
    let expectedOutcomes : List OfferOutcome :=
      [.admitted, .admitted, .admitted, .admitted, .withheld, .withheld]
    let stateAfterOffers ← gate.snapshot
    let started4 := stateStarted stateAfterOffers 4
    let started5 := stateStarted stateAfterOffers 5
    if outcomes == expectedOutcomes && started4 == 0 && started5 == 0 then
      pure ()
    else
      recordFail s!"step 2: offer outcomes {describeOutcomes outcomes}, expected \
        {describeOutcomes expectedOutcomes}; J4 started {started4}, J5 started {started5}"
    -- Step 3: complete J0; mailbox 0's queued J2 starts; J4/J5 stay unstarted.
    if (← failures.get).isEmpty then do
      Gate.openGate gate 0
      gate.waitUntil fun state =>
        stateCompleted state 0 >= 1 && stateStarted state 2 >= 1
      let state3 ← gate.snapshot
      let precedes := eventPrecedes state3.events (.complete 0) (.start 2)
      let j1Started := stateStarted state3 1
      let j1Completed := stateCompleted state3 1
      let j4Started := stateStarted state3 4
      let j5Started := stateStarted state3 5
      if precedes && j1Started == 1 && j1Completed == 0
          && j4Started == 0 && j5Started == 0 then
        pure ()
      else
        recordFail s!"step 3: complete 0 precedes start 2 was {precedes}; \
          J1 started {j1Started} completed {j1Completed}; J4 started {j4Started}, \
          J5 started {j5Started}; events {describeEvents state3.events}"
    -- Step 4: complete J1; mailbox 1's queued J3 starts; J4/J5 stay unstarted.
    if (← failures.get).isEmpty then do
      Gate.openGate gate 1
      gate.waitUntil fun state =>
        stateCompleted state 1 >= 1 && stateStarted state 3 >= 1
      let state4 ← gate.snapshot
      let precedes := eventPrecedes state4.events (.complete 1) (.start 3)
      let j4Started := stateStarted state4 4
      let j5Started := stateStarted state4 5
      if precedes && j4Started == 0 && j5Started == 0 then
        pure ()
      else
        recordFail s!"step 4: complete 1 precedes start 3 was {precedes}; \
          J4 started {j4Started}, J5 started {j5Started}; events {describeEvents state4.events}"
    -- Step 5: complete J2; the oldest withheld job J4 starts before J5.
    if (← failures.get).isEmpty then do
      Gate.openGate gate 2
      gate.waitUntil fun state =>
        stateCompleted state 2 >= 1
          && (stateStarted state 4 >= 1 || stateStarted state 5 >= 1)
      let state5 ← gate.snapshot
      let j4Started := stateStarted state5 4
      let j5Started := stateStarted state5 5
      let afterComplete2 := eventPrecedes state5.events (.complete 2) (.start 4)
      let start4BeforeStart5 :=
        j4Started == 1 && (j5Started == 0
          || eventPrecedes state5.events (.start 4) (.start 5))
      if j4Started == 1 && j5Started == 0 && afterComplete2 && start4BeforeStart5 then
        pure ()
      else
        recordFail s!"step 5: J4 started {j4Started} and J5 started {j5Started}, \
          expected J4 started 1 and J5 started 0; complete 2 precedes start 4 was \
          {afterComplete2}; start 4 precedes any start 5 was {start4BeforeStart5}; \
          events {describeEvents state5.events}"
    -- Step 6: complete J3; the second withheld job J5 starts after J4.
    if (← failures.get).isEmpty then do
      Gate.openGate gate 3
      gate.waitUntil fun state =>
        stateCompleted state 3 >= 1 && stateStarted state 5 >= 1
      let state6 ← gate.snapshot
      let afterComplete3 := eventPrecedes state6.events (.complete 3) (.start 5)
      let start4BeforeStart5 := eventPrecedes state6.events (.start 4) (.start 5)
      if afterComplete3 && start4BeforeStart5 then
        pure ()
      else
        recordFail s!"step 6: complete 3 precedes start 5 was {afterComplete3}; \
          start 4 precedes start 5 was {start4BeforeStart5}; \
          events {describeEvents state6.events}"
    -- Step 7: release J4/J5; all six jobs run exactly once with the order relations.
    if (← failures.get).isEmpty then do
      Gate.openGate gate 4
      Gate.openGate gate 5
      gate.waitUntil fun state =>
        [0, 1, 2, 3, 4, 5].all (fun index =>
          stateStarted state index == 1 && stateCompleted state index == 1)
      let state7 ← gate.snapshot
      let indices : List Nat := [0, 1, 2, 3, 4, 5]
      let once := indices.all (fun index =>
        stateStarted state7 index == 1 && stateCompleted state7 index == 1)
      let relations :=
        eventPrecedes state7.events (.complete 0) (.start 2)
          && eventPrecedes state7.events (.complete 2) (.start 4)
          && eventPrecedes state7.events (.complete 1) (.start 3)
          && eventPrecedes state7.events (.complete 3) (.start 5)
          && eventPrecedes state7.events (.start 4) (.start 5)
      if once && relations then
        pure ()
      else
        recordFail s!"step 7: every job once was {once}; order relations were \
          {relations}; tallies [{describeTallies state7 indices}]; \
          events {describeEvents state7.events}"
  catch error =>
    if (← failures.get).isEmpty then
      recordFail s!"the scenario threw: {error}"
  cleanup
  let items ← failures.get
  if items.isEmpty then
    reportPass label
    pure true
  else
    reportFailure label (String.intercalate "; " items.toList)
    pure false

/-! ## Row 2: MailboxCounts and clock-free Mailbox.waitFor transitions -/

def row2Label : String := "dispatch-mailbox-counts-waitfor-transitions"

def runRow2 (executor : LeanIn.Runtime.Executor 256) : IO Bool := do
  let label := row2Label
  let gate ← Gate.new 4
  let mailbox ← Mailbox.new (IO Unit) executor 1 1
  let mut offered : List Nat := []
  let failures ← IO.mkRef (#[] : Array String)
  let recordFail : String → IO Unit := fun detail =>
    failures.modify fun items => items.push detail
  let cleanup : IO Unit := do
    Gate.openAll gate 4
    if !offered.isEmpty then
      gate.waitUntil fun state => offered.all (fun index =>
        stateStarted state index == 1 && stateCompleted state index == 1)
  try
    -- Step 1: A is admitted and running while gated, and waitFor returns {1,0,1,0}.
    let outcomeA ← Mailbox.offer mailbox (runGatedJob gate 0)
    offered := offered ++ [0]
    let counts1 ← Mailbox.waitFor mailbox (fun counts =>
      counts.admitted == 1 && counts.running == 1)
    if outcomeA == .admitted && countsAre counts1 1 0 1 0 then
      pure ()
    else
      recordFail s!"step 1: offer A was {outcomeName outcomeA}; Mailbox.waitFor \
        returned {describeCounts counts1}, expected admitted=1 withheld=0 running=1 completed=0"
    if (← failures.get).isEmpty then do
      gate.waitUntil fun state => stateStarted state 0 >= 1
      -- Step 2: B is admitted into the free slot while A holds the drain.
      let outcomeB ← Mailbox.offer mailbox (runGatedJob gate 1)
      offered := offered ++ [1]
      let counts2 ← Mailbox.waitFor mailbox (fun counts =>
        counts.admitted == 2 && counts.running == 1 && counts.withheld == 0
          && counts.completed == 0)
      if outcomeB == .admitted && countsAre counts2 2 0 1 0 then
        pure ()
      else
        recordFail s!"step 2: offer B was {outcomeName outcomeB}; Mailbox.waitFor \
          returned {describeCounts counts2}, expected admitted=2 withheld=0 running=1 completed=0"
    -- Step 3: C and D are withheld; waitFor returns {2,2,1,0} and C/D have not started.
    if (← failures.get).isEmpty then do
      let outcomeC ← Mailbox.offer mailbox (runGatedJob gate 2)
      offered := offered ++ [2]
      let outcomeD ← Mailbox.offer mailbox (runGatedJob gate 3)
      offered := offered ++ [3]
      if outcomeC == .withheld && outcomeD == .withheld then do
        let counts3 ← Mailbox.waitFor mailbox (fun counts =>
          counts.admitted == 2 && counts.withheld == 2 && counts.running == 1
            && counts.completed == 0)
        let state3 ← gate.snapshot
        let cStarted := stateStarted state3 2
        let dStarted := stateStarted state3 3
        if countsAre counts3 2 2 1 0 && cStarted == 0 && dStarted == 0 then
          pure ()
        else
          recordFail s!"step 3: Mailbox.waitFor returned {describeCounts counts3}, \
            expected admitted=2 withheld=2 running=1 completed=0; C started {cStarted}, \
            D started {dStarted}"
      else
        recordFail s!"step 3: offer C was {outcomeName outcomeC}, offer D was \
          {outcomeName outcomeD}, expected both withheld"
    -- Step 4: completing A moves B into the running slot.
    if (← failures.get).isEmpty then do
      Gate.openGate gate 0
      let counts4 ← Mailbox.waitFor mailbox (fun counts =>
        counts.completed == 1 && counts.running == 1 && counts.admitted == 2
          && counts.withheld == 2)
      if countsAre counts4 2 2 1 1 then
        pure ()
      else
        recordFail s!"step 4: Mailbox.waitFor returned {describeCounts counts4}, \
          expected admitted=2 withheld=2 running=1 completed=1"
      if (← failures.get).isEmpty then do
        gate.waitUntil fun state =>
          stateCompleted state 0 >= 1 && stateStarted state 1 >= 1
        let state4 ← gate.snapshot
        let bStarted := stateStarted state4 1
        let bCompleted := stateCompleted state4 1
        let cStarted := stateStarted state4 2
        let dStarted := stateStarted state4 3
        if bStarted == 1 && bCompleted == 0 && cStarted == 0 && dStarted == 0 then
          pure ()
        else
          recordFail s!"step 4: B started {bStarted} completed {bCompleted}, \
            C started {cStarted}, D started {dStarted}; expected B started 1 completed 0 \
            and C/D started 0"
    -- Step 5: completing B admits and starts the oldest withheld job C, not D.
    if (← failures.get).isEmpty then do
      Gate.openGate gate 1
      let counts5 ← Mailbox.waitFor mailbox (fun counts =>
        counts.completed == 2 && counts.running == 1 && counts.admitted == 3
          && counts.withheld == 1)
      if countsAre counts5 3 1 1 2 then
        pure ()
      else
        recordFail s!"step 5: Mailbox.waitFor returned {describeCounts counts5}, \
          expected admitted=3 withheld=1 running=1 completed=2"
      if (← failures.get).isEmpty then do
        gate.waitUntil fun state =>
          stateStarted state 2 >= 1 || stateStarted state 3 >= 1
        let state5 ← gate.snapshot
        let cStarted := stateStarted state5 2
        let dStarted := stateStarted state5 3
        if cStarted == 1 && dStarted == 0 then
          pure ()
        else
          recordFail s!"step 5: after B completed C started {cStarted}, D started \
            {dStarted}, expected C started 1 and D started 0"
    -- Step 6: completing C admits and starts the last withheld job D.
    if (← failures.get).isEmpty then do
      Gate.openGate gate 2
      let counts6 ← Mailbox.waitFor mailbox (fun counts =>
        counts.completed == 3 && counts.running == 1 && counts.admitted == 4
          && counts.withheld == 0)
      if countsAre counts6 4 0 1 3 then
        pure ()
      else
        recordFail s!"step 6: Mailbox.waitFor returned {describeCounts counts6}, \
          expected admitted=4 withheld=0 running=1 completed=3"
      if (← failures.get).isEmpty then do
        gate.waitUntil fun state => stateStarted state 3 >= 1
        let state6 ← gate.snapshot
        let cCompleted := stateCompleted state6 2
        let dStarted := stateStarted state6 3
        let dCompleted := stateCompleted state6 3
        if dStarted == 1 && dCompleted == 0 && cCompleted == 1 then
          pure ()
        else
          recordFail s!"step 6: C completed {cCompleted}; D started {dStarted} \
            completed {dCompleted}; expected C completed 1 and D started 1 completed 0"
    -- Step 7: completing D leaves all-zero running and exact {4,0,0,4} counts.
    if (← failures.get).isEmpty then do
      Gate.openGate gate 3
      let counts7 ← Mailbox.waitFor mailbox (fun counts =>
        counts.admitted == 4 && counts.withheld == 0 && counts.running == 0
          && counts.completed == 4)
      if countsAre counts7 4 0 0 4 then
        pure ()
      else
        recordFail s!"step 7: Mailbox.waitFor returned {describeCounts counts7}, \
          expected admitted=4 withheld=0 running=0 completed=4"
      if (← failures.get).isEmpty then do
        let stable ← Mailbox.counts mailbox
        if countsAre stable 4 0 0 4 then
          pure ()
        else
          recordFail s!"step 7: Mailbox.counts returned {describeCounts stable}, \
            expected admitted=4 withheld=0 running=0 completed=4"
        let state7 ← gate.snapshot
        let indices : List Nat := [0, 1, 2, 3]
        let once := indices.all (fun index =>
          stateStarted state7 index == 1 && stateCompleted state7 index == 1)
        if once then
          pure ()
        else
          recordFail s!"step 7: every job once was {once}; tallies \
            [{describeTallies state7 indices}]"
  catch error =>
    if (← failures.get).isEmpty then
      recordFail s!"the scenario threw: {error}"
  cleanup
  let items ← failures.get
  if items.isEmpty then
    reportPass label
    pure true
  else
    reportFailure label (String.intercalate "; " items.toList)
    pure false

/-! ## Row 3: shutdown lossless drain, concurrent and later report, refusal, final counts -/

def row3Label : String := "dispatch-mailbox-shutdown-lossless-drain"

def shutdownCallOutcome (joined : Except IO.Error Unit)
    (promise : IO.Promise (Except IO.Error MailboxCloseReport)) :
    IO (Except String MailboxCloseReport) := do
  match joined with
  | .error error => pure (.error s!"the shutdown caller threw {error}")
  | .ok () =>
      match ← IO.wait promise.result? with
      | some (.ok report) => pure (.ok report)
      | some (.error error) => pure (.error s!"the shutdown caller returned {error}")
      | none => pure (.error "the shutdown caller published no report")

def runRow3 (executor : LeanIn.Runtime.Executor 256) : IO Bool := do
  let label := row3Label
  let gate ← Gate.new 7
  let mailbox ← Mailbox.new (IO Unit) executor 2 1
  let mailboxCount : Nat := 2
  let mut offered : List Nat := []
  let failures ← IO.mkRef (#[] : Array String)
  let recordFail : String → IO Unit := fun detail =>
    failures.modify fun items => items.push detail
  let cleanup : IO Unit := do
    Gate.openAll gate 7
    if !offered.isEmpty then
      gate.waitUntil fun state => offered.all (fun index =>
        stateStarted state index == 1 && stateCompleted state index == 1)
  try
    -- Step 1: fill two gated running slots, two queued slots, and two withheld jobs.
    let outcome0 ← Mailbox.offer mailbox (runGatedJob gate 0)
    offered := offered ++ [0]
    if outcome0 == .admitted then
      gate.waitUntil fun state => stateStarted state 0 >= 1
    let outcome1 ← Mailbox.offer mailbox (runGatedJob gate 1)
    offered := offered ++ [1]
    if outcome1 == .admitted then
      gate.waitUntil fun state => stateStarted state 1 >= 1
    let outcome2 ← Mailbox.offer mailbox (runGatedJob gate 2)
    offered := offered ++ [2]
    let outcome3 ← Mailbox.offer mailbox (runGatedJob gate 3)
    offered := offered ++ [3]
    let outcome4 ← Mailbox.offer mailbox (runGatedJob gate 4)
    offered := offered ++ [4]
    let outcome5 ← Mailbox.offer mailbox (runGatedJob gate 5)
    offered := offered ++ [5]
    let outcomes : List OfferOutcome :=
      [outcome0, outcome1, outcome2, outcome3, outcome4, outcome5]
    let expectedOutcomes : List OfferOutcome :=
      [.admitted, .admitted, .admitted, .admitted, .withheld, .withheld]
    if outcomes == expectedOutcomes then
      pure ()
    else
      recordFail s!"step 1: offer outcomes {describeOutcomes outcomes}, expected \
        {describeOutcomes expectedOutcomes}"
    -- Step 2: exact counts snapshot with the observed withheld count bound into the report.
    let mut observedWithheld : Nat := 0
    if (← failures.get).isEmpty then do
      let snapshot ← Mailbox.counts mailbox
      observedWithheld := snapshot.withheld
      if countsAre snapshot 4 2 2 0 then
        pure ()
      else
        recordFail s!"step 2: Mailbox.counts returned {describeCounts snapshot}, \
          expected admitted=4 withheld=2 running=2 completed=0"
    -- Step 3: launch two concurrent shutdown callers while J0/J1 hold the drain.
    if (← failures.get).isEmpty then do
      let promise1 ← (IO.Promise.new : IO (IO.Promise (Except IO.Error MailboxCloseReport)))
      let promise2 ← (IO.Promise.new : IO (IO.Promise (Except IO.Error MailboxCloseReport)))
      let callShutdown (promise : IO.Promise (Except IO.Error MailboxCloseReport)) :
          IO Unit := do
        let outcome : Except IO.Error MailboxCloseReport ←
          try
            pure (.ok (← Mailbox.shutdown mailbox))
          catch error =>
            pure (.error error)
        promise.resolve outcome
      let thread1 ← IO.asTask (callShutdown promise1) _root_.Task.Priority.dedicated
      let thread2 ← IO.asTask (callShutdown promise2) _root_.Task.Priority.dedicated
      -- Step 4: release the drain one job at a time through queued and withheld jobs.
      Gate.openGate gate 0
      gate.waitUntil fun state =>
        stateCompleted state 0 >= 1 && stateStarted state 2 >= 1
      Gate.openGate gate 1
      gate.waitUntil fun state =>
        stateCompleted state 1 >= 1 && stateStarted state 3 >= 1
      Gate.openGate gate 2
      gate.waitUntil fun state =>
        stateCompleted state 2 >= 1
          && (stateStarted state 4 >= 1 || stateStarted state 5 >= 1)
      Gate.openGate gate 3
      gate.waitUntil fun state =>
        stateCompleted state 3 >= 1 && stateStarted state 4 >= 1
          && stateStarted state 5 >= 1
      Gate.openGate gate 4
      Gate.openGate gate 5
      gate.waitUntil fun state =>
        [0, 1, 2, 3, 4, 5].all (fun index =>
          stateStarted state index == 1 && stateCompleted state index == 1)
      -- Step 5: both concurrent shutdown reports agree and bind loops/withheld counts.
      let joined1 ← IO.wait thread1
      let joined2 ← IO.wait thread2
      let outcome1 ← shutdownCallOutcome joined1 promise1
      let outcome2 ← shutdownCallOutcome joined2 promise2
      match outcome1, outcome2 with
      | .ok report1, .ok report2 =>
          let expectedLoops := mailboxCount
          let expectedWithheld := observedWithheld
          let same := reportEqual report1 report2
          let bound := report1.loopsStopped == expectedLoops
            && report1.withheldDrained == expectedWithheld
            && report2.loopsStopped == expectedLoops
            && report2.withheldDrained == expectedWithheld
          if same && bound then do
            -- Step 6: a later shutdown call returns the same report.
            let later ← Mailbox.shutdown mailbox
            let laterSame := reportEqual later report1
            let laterBound := later.loopsStopped == expectedLoops
              && later.withheldDrained == expectedWithheld
            if laterSame && laterBound then
              pure ()
            else
              recordFail s!"step 6: later Mailbox.shutdown returned {describeReport later}, \
                expected {describeReport report1} with loopsStopped={expectedLoops} \
                withheldDrained={expectedWithheld}"
            -- Step 7: post-close offer throws the exact named shutdown message.
            if (← failures.get).isEmpty then do
              let probeOutcome ← callCatching (Mailbox.offer mailbox (runGatedJob gate 6))
              let probeOffered :=
                match probeOutcome with
                | .ok _ => true
                | .error _ => false
              if probeOffered then
                offered := offered ++ [6]
              let state7 ← gate.snapshot
              let probeStarted := stateStarted state7 6
              let refusalOk :=
                match probeOutcome with
                | .error (.userError message) =>
                    message == mailboxesShutDownMessage
                | _ => false
              if refusalOk && probeStarted == 0 then
                pure ()
              else
                let observed :=
                  match probeOutcome with
                  | .error (.userError message) =>
                      s!"userError {reprStr message}"
                  | .error error => s!"{toString error}"
                  | .ok outcome => s!"returned {outcomeName outcome}"
                recordFail s!"step 7: post-close offer {observed}, expected userError \
                  {reprStr mailboxesShutDownMessage}; probe started {probeStarted}"
            -- Step 8: post-shutdown counts and every drained job exactly once.
            if (← failures.get).isEmpty then do
              let finalCounts ← Mailbox.counts mailbox
              let state8 ← gate.snapshot
              let indices : List Nat := [0, 1, 2, 3, 4, 5]
              let once := indices.all (fun index =>
                stateStarted state8 index == 1 && stateCompleted state8 index == 1)
              if countsAre finalCounts 6 0 0 6 && once then
                pure ()
              else
                recordFail s!"step 8: Mailbox.counts returned {describeCounts finalCounts}, \
                  expected admitted=6 withheld=0 running=0 completed=6; every job once was \
                  {once}; tallies [{describeTallies state8 indices}]"
          else
            recordFail s!"step 5: concurrent shutdown reports {describeReport report1} and \
              {describeReport report2}; expected equal reports with \
              loopsStopped={expectedLoops} withheldDrained={expectedWithheld}"
      | .error detail, _ =>
          recordFail s!"step 5: first concurrent shutdown {detail}"
      | _, .error detail =>
          recordFail s!"step 5: second concurrent shutdown {detail}"
  catch error =>
    if (← failures.get).isEmpty then
      recordFail s!"the scenario threw: {error}"
  cleanup
  let items ← failures.get
  if items.isEmpty then
    reportPass label
    pure true
  else
    reportFailure label (String.intercalate "; " items.toList)
    pure false

/-! ## Row 4: closeChannels startup-error close and exact construction refusals -/

def row4Label : String := "dispatch-mailbox-closechannels-and-refusals"

def runRow4 : IO Bool := do
  let label := row4Label
  let gate ← Gate.new 2
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let stopped ← IO.mkRef false
  let stopExecutor : IO Unit := do
    if !(← stopped.get) then
      stopped.set true
      executor.stop
  let failures ← IO.mkRef (#[] : Array String)
  let recordFail : String → IO Unit := fun detail =>
    failures.modify fun items => items.push detail
  -- Phase A: no carriers are started, so the drain loop never runs.
  try
    -- Step 1: one queued job is admitted and stays unstarted.
    let mailbox ← Mailbox.new (IO Unit) executor 1 1
    let outcomeA ← Mailbox.offer mailbox (runGatedJob gate 0)
    let counts1 ← Mailbox.counts mailbox
    let state1 ← gate.snapshot
    let aStarted1 := stateStarted state1 0
    if outcomeA == .admitted && countsAre counts1 1 0 0 0 && aStarted1 == 0 then
      pure ()
    else
      recordFail s!"phase A step 1: offer A was {outcomeName outcomeA}; Mailbox.counts \
        returned {describeCounts counts1}; A started {aStarted1}; expected admitted, \
        admitted=1 withheld=0 running=0 completed=0, A started 0"
    -- Step 2: closeChannels returns normally without waiting and leaves the job untouched.
    if (← failures.get).isEmpty then do
      let closeResult ← callCatching (Mailbox.closeChannels mailbox)
      let counts2 ← Mailbox.counts mailbox
      let state2 ← gate.snapshot
      let aStarted2 := stateStarted state2 0
      match closeResult with
      | .ok () =>
          if countsAre counts2 1 0 0 0 && aStarted2 == 0 then
            pure ()
          else
            recordFail s!"phase A step 2: after closeChannels Mailbox.counts returned \
              {describeCounts counts2}, A started {aStarted2}; expected admitted=1 \
              withheld=0 running=0 completed=0 and A started 0"
      | .error error =>
          recordFail s!"phase A step 2: Mailbox.closeChannels threw {toString error}, \
            expected normal return"
    -- Step 3: a post-close offer throws the exact named shutdown refusal.
    if (← failures.get).isEmpty then do
      let probeOutcome ← callCatching (Mailbox.offer mailbox (runGatedJob gate 1))
      let state3 ← gate.snapshot
      let probeStarted := stateStarted state3 1
      let refusalOk :=
        match probeOutcome with
        | .error (.userError message) => message == mailboxesShutDownMessage
        | _ => false
      if refusalOk && probeStarted == 0 then
        pure ()
      else
        let observed :=
          match probeOutcome with
          | .error (.userError message) => s!"userError {reprStr message}"
          | .error error => s!"{toString error}"
          | .ok outcome => s!"returned {outcomeName outcome}"
        recordFail s!"phase A step 3: post-close offer {observed}, expected userError \
          {reprStr mailboxesShutDownMessage}; probe started {probeStarted}"
  catch error =>
    recordFail s!"phase A: the scenario threw: {error}"
  stopExecutor
  -- Phase B: exact Mailbox.new refusals for zero mailboxes and zero capacity.
  let checkRefusal (step : String) (mailboxes capacity : Nat) (expected : String) :
      IO Unit := do
    let result ← callCatching (Mailbox.new (IO Unit) executor mailboxes capacity)
    match result with
    | .ok _ =>
        recordFail s!"{step}: Mailbox.new returned a mailbox, expected userError \
          {reprStr expected}"
    | .error (.userError message) =>
        if message != expected then
          recordFail s!"{step}: Mailbox.new threw userError {reprStr message}, expected \
            exactly {reprStr expected}"
    | .error error =>
        recordFail s!"{step}: Mailbox.new threw {toString error}, expected userError \
          {reprStr expected}"
  checkRefusal "phase B step 4" 0 1 zeroMailboxesMessage
  checkRefusal "phase B step 5" 1 0 zeroCapacityMessage
  stopExecutor
  let items ← failures.get
  if items.isEmpty then
    reportPass label
    pure true
  else
    reportFailure label (String.intercalate "; " items.toList)
    pure false

/-! ## Driver -/

def runWithCarrierExecutor (body : LeanIn.Runtime.Executor 256 → IO Bool) : IO Bool := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  LeanIn.Runtime.withCarrierLoop fun _loop => do
    let carriers ← LeanIn.Runtime.startCarriers executor 2
    try
      body executor
    finally
      executor.stop
      LeanIn.Runtime.Carriers.stop carriers
      LeanIn.Runtime.Carriers.join carriers

end MailboxLaneHandoffContract

open MailboxLaneHandoffContract

def main : IO UInt32 := do
  let row1 ← runWithCarrierExecutor runRow1
  let row2 ← runWithCarrierExecutor runRow2
  let row3 ← runWithCarrierExecutor runRow3
  let row4 ← runRow4
  if row1 && row2 && row3 && row4 then
    pure 0
  else
    pure 1

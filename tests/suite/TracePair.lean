/-
  The trace-pair oracle for the outbound seam migration.

  A `Trace` records one surface's seam crossings in order: the structured events a migrated
  machine composition and its reference-CPS composition each emit (`spawn`, `awaitOp`,
  `channelOffer`, `channelWake`, `cellResolve`, `stageEnter`, `stageExit`). Each event names its
  originating form (`.machine` or `.reference`), the seam or stage boundary, the participant and
  an optional typed outcome tag. `Trace.projection` drops the form and keeps the paired dimension
  `(kind, seam, subject, outcome)` per event, so the two forms pair event for event.

  `Agrees t u` is the specification relation: same surface and equal paired projections.
  `firstDivergence` is a structural decision procedure that reports the first surface mismatch,
  the first unpaired event with its index, or the first event present on one side only;
  `tracePair t u` is true exactly when `firstDivergence t u` is `none`.

  The kernel-checked form is the full equivalence
  `tracePair_eq_true_iff : tracePair t u = true ↔ Agrees t u`. The paired event type is a
  decidable structural value, so the decision procedure is sound and complete against `Agrees`
  and no scoped-down conjunction is needed. Non-triviality is carried by the witness pair
  `witnessTraceLeft`/`witnessTraceRight`, whose paired projections differ;
  `witness_not_agrees`, `witness_tracePair_false` and `witness_firstDivergence` pin the rejection
  and its first divergence.

  The fixture-fidelity control is the dispatcher lane-park pair: `dispatcherParkMachine` records
  the crossings of the retired migrated machine-await path (the former `parkMachine`/`parkStep`
  and spawned `readChild` in `TransportLeanin/H2/Outbound.lean`, before the `LaneHandoff.Mpsc`
  owner-wake path removed the read cell and `Runtime.select` park), `dispatcherParkReference` is
  the reference shape for the same crossings, and `dispatcherParkDivergent` omits the read-cell
  resolution before the lane resumes. These are constructed records — the sequences follow that
  machine-await path's and the pre-migration race loop's documented crossings — so the oracle is
  demonstrated here on recorded crossings, not on a trace captured from an executing route. A
  trace captured from an executing migrated seam pairs under the same oracle in the per-seam
  contracts that follow this one. The harness case `trace-pair-dispatcher-oracle` shows the
  oracle pairs the control and rejects the divergent trace at the first unpaired event,
  deterministically and without a socket or clock.
-/
import SuiteReport

namespace TracePair

open SuiteReport

/-! ## Trace records -/

/-- The kind of seam crossing a trace event records. -/
inductive EventKind where
  | spawn
  | awaitOp
  | channelOffer
  | channelWake
  | cellResolve
  | stageEnter
  | stageExit
  deriving DecidableEq, BEq, Repr

/-- Which composition emitted an event: the migrated machine form or the reference-CPS form.
The paired projection drops this field. -/
inductive Form where
  | machine
  | reference
  deriving DecidableEq, BEq, Repr

/-- One seam crossing in order. `seam` names the seam or stage boundary, `subject` names the
participant (child, await, channel, cell, stage), and `outcome` carries the typed observable tag
when the crossing has one (empty otherwise). -/
structure Event where
  form : Form
  kind : EventKind
  seam : String
  subject : String
  outcome : String := ""
  deriving DecidableEq, BEq, Repr

/-- The paired dimension of one event: form-independent, so the same crossing emitted by either
composition compares equal. -/
structure PairedEvent where
  kind : EventKind
  seam : String
  subject : String
  outcome : String := ""
  deriving DecidableEq, BEq, Repr

def Event.paired (event : Event) : PairedEvent :=
  { kind := event.kind
    seam := event.seam
    subject := event.subject
    outcome := event.outcome }

/-- One surface's ordered trace record. -/
structure Trace where
  surface : String
  events : List Event
  deriving DecidableEq, BEq, Repr

/-- The paired projection of a trace: its events with the emitting form dropped. -/
def Trace.projection (trace : Trace) : List PairedEvent :=
  trace.events.map Event.paired

/-! ## Specification relation and first-divergence decision procedure -/

/-- The paired projections of `t` and `u` agree event for event on the same surface. -/
def Agrees (t u : Trace) : Prop :=
  t.surface = u.surface ∧ t.projection = u.projection

/-- The paired projections are structural decidable values, so agreement is decidable. -/
instance decidableAgrees (t u : Trace) : Decidable (Agrees t u) := by
  unfold Agrees
  infer_instance

/-- The first divergence between two traces: a surface mismatch, the first unpaired event at its
index, or the first event present on one side only. -/
inductive Divergence where
  | surface (left right : String)
  | event (index : Nat) (left right : PairedEvent)
  | missingRight (index : Nat) (left : PairedEvent)
  | missingLeft (index : Nat) (right : PairedEvent)
  deriving DecidableEq, BEq, Repr

/-- Walk two paired projections from `index`, reporting the first unpaired position. -/
def firstListDivergence (index : Nat) (left right : List PairedEvent) :
    Option Divergence :=
  match left with
  | [] =>
      match right with
      | [] => none
      | rightEvent :: _ => some (.missingLeft index rightEvent)
  | leftEvent :: leftRest =>
      match right with
      | [] => some (.missingRight index leftEvent)
      | rightEvent :: rightRest =>
          if leftEvent = rightEvent then
            firstListDivergence (index + 1) leftRest rightRest
          else
            some (.event index leftEvent rightEvent)

/-- Report the first divergence between two traces, or `none` when their paired projections
agree on the same surface. -/
def firstDivergence (t u : Trace) : Option Divergence :=
  if t.surface = u.surface then
    firstListDivergence 0 t.projection u.projection
  else
    some (.surface t.surface u.surface)

/-- The pairing decision procedure: true exactly when the traces pair event for event. -/
def tracePair (t u : Trace) : Bool :=
  (firstDivergence t u).isNone

theorem firstListDivergence_eq_none_iff (index : Nat) (left right : List PairedEvent) :
    firstListDivergence index left right = none ↔ left = right := by
  induction left generalizing index right with
  | nil =>
      cases right with
      | nil => simp [firstListDivergence]
      | cons rightEvent rightRest => simp [firstListDivergence]
  | cons leftEvent leftRest ih =>
      cases right with
      | nil => simp [firstListDivergence]
      | cons rightEvent rightRest =>
          by_cases same : leftEvent = rightEvent
          · subst same
            simp [firstListDivergence, ih (index + 1) rightRest]
          · simp [firstListDivergence, same]

theorem firstDivergence_eq_none_iff (t u : Trace) :
    firstDivergence t u = none ↔ Agrees t u := by
  unfold firstDivergence Agrees
  by_cases sameSurface : t.surface = u.surface
  · simp [sameSurface, firstListDivergence_eq_none_iff]
  · simp [sameSurface]

/-- Soundness and completeness of the pairing decision procedure against the specification
relation. -/
theorem tracePair_eq_true_iff (t u : Trace) :
    tracePair t u = true ↔ Agrees t u := by
  unfold tracePair
  rw [← firstDivergence_eq_none_iff]
  cases firstDivergence t u <;> simp

/-! ## Non-triviality witness -/

/-- A constructed machine-form trace whose paired projections differ from `witnessTraceRight`. -/
def witnessTraceLeft : Trace :=
  { surface := "oracle.witness"
    events := [
      { form := .machine
        kind := .awaitOp
        seam := "oracle.witness"
        subject := "select(read-cell,wake-cell)" },
      { form := .machine
        kind := .cellResolve
        seam := "oracle.witness"
        subject := "read-cell"
        outcome := "read" } ] }

/-- The reference-form partner of `witnessTraceLeft`: the first event pairs once the form is
dropped, and the second differs. -/
def witnessTraceRight : Trace :=
  { surface := "oracle.witness"
    events := [
      { form := .reference
        kind := .awaitOp
        seam := "oracle.witness"
        subject := "select(read-cell,wake-cell)" },
      { form := .reference
        kind := .channelWake
        seam := "oracle.witness"
        subject := "wake-cell"
        outcome := "wake" } ] }

theorem witness_projections_differ :
    witnessTraceLeft.projection ≠ witnessTraceRight.projection := by decide

theorem witness_not_agrees :
    ¬ Agrees witnessTraceLeft witnessTraceRight := by decide

theorem witness_tracePair_false :
    tracePair witnessTraceLeft witnessTraceRight = false := by decide

theorem witness_firstDivergence :
    firstDivergence witnessTraceLeft witnessTraceRight =
      some (.event 1
        { kind := .cellResolve
          seam := "oracle.witness"
          subject := "read-cell"
          outcome := "read" }
        { kind := .channelWake
          seam := "oracle.witness"
          subject := "wake-cell"
          outcome := "wake" }) := by decide

/-! ## Dispatcher lane-park fixture-fidelity control -/

/-- The outbound dispatcher lane-park trace in the retired migrated machine form. The sequence
follows the former park step in `TransportLeanin/H2/Outbound.lean`: enter the park stage, spawn
the read child when no read is outstanding, await `Runtime.select` over the read cell and the
mailbox wake cell through `parkMachine`'s `awaitOp`, resolve the read cell through the owner push
in `readChild`, and leave the park stage with the read outcome. The current lane waits for owner
work through `LaneHandoff.Mpsc` (`Mpsc.awaitOwner`); the event subjects here remain the
constructed historical labels of that retired fixture. -/
def dispatcherParkMachine : Trace :=
  { surface := "transport-leanin.h2.outbound.dispatcher.park"
    events := [
      { form := .machine
        kind := .stageEnter
        seam := "dispatcher.park"
        subject := "lane" },
      { form := .machine
        kind := .spawn
        seam := "dispatcher.read"
        subject := "read-child" },
      { form := .machine
        kind := .awaitOp
        seam := "dispatcher.park"
        subject := "select(read-cell,wake-cell)" },
      { form := .machine
        kind := .cellResolve
        seam := "dispatcher.read"
        subject := "read-cell"
        outcome := "resolveFirst?" },
      { form := .machine
        kind := .stageExit
        seam := "dispatcher.park"
        subject := "lane"
        outcome := "read" } ] }

/-- The reference-CPS shape of the same lane-park crossings: the same paired events emitted in
the reference form. -/
def dispatcherParkReference : Trace :=
  { surface := "transport-leanin.h2.outbound.dispatcher.park"
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "dispatcher.park"
        subject := "lane" },
      { form := .reference
        kind := .spawn
        seam := "dispatcher.read"
        subject := "read-child" },
      { form := .reference
        kind := .awaitOp
        seam := "dispatcher.park"
        subject := "select(read-cell,wake-cell)" },
      { form := .reference
        kind := .cellResolve
        seam := "dispatcher.read"
        subject := "read-cell"
        outcome := "resolveFirst?" },
      { form := .reference
        kind := .stageExit
        seam := "dispatcher.park"
        subject := "lane"
        outcome := "read" } ] }

/-- A divergent reference shape for the same surface: the lane resumes with the read outcome
without the spawned child resolving the read cell first. -/
def dispatcherParkDivergent : Trace :=
  { surface := "transport-leanin.h2.outbound.dispatcher.park"
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "dispatcher.park"
        subject := "lane" },
      { form := .reference
        kind := .spawn
        seam := "dispatcher.read"
        subject := "read-child" },
      { form := .reference
        kind := .awaitOp
        seam := "dispatcher.park"
        subject := "select(read-cell,wake-cell)" },
      { form := .reference
        kind := .stageExit
        seam := "dispatcher.park"
        subject := "lane"
        outcome := "read" } ] }

theorem dispatcherControl_agrees :
    Agrees dispatcherParkMachine dispatcherParkReference := by decide

theorem dispatcherDivergent_rejected :
    firstDivergence dispatcherParkMachine dispatcherParkDivergent =
      some (.event 3
        { kind := .cellResolve
          seam := "dispatcher.read"
          subject := "read-cell"
          outcome := "resolveFirst?" }
        { kind := .stageExit
          seam := "dispatcher.park"
          subject := "lane"
          outcome := "read" }) := by decide

/-! ## Harness case -/

/-- The fixture-fidelity case: the oracle pairs the dispatcher lane-park machine trace with its
reference shape, and rejects a divergent reference shape at the first unpaired event. Both
records are constructed, following the documented crossings of the retired machine-await park
step; a trace captured from an executing migrated seam pairs under the same oracle in the
per-seam contracts. -/
def run : IO Bool :=
  runCase "trace-pair-dispatcher-oracle" fun failures => do
    let events ← failures.eq
      "trace-pair-dispatcher-oracle: the machine trace records the dispatcher park crossings"
      5 dispatcherParkMachine.events.length
    let machineForm ← failures.that
      "trace-pair-dispatcher-oracle: the control trace is emitted in machine form"
      "an event was not emitted in machine form"
      (dispatcherParkMachine.events.all fun event => event.form == .machine)
    let referenceForm ← failures.that
      "trace-pair-dispatcher-oracle: the reference shape is emitted in reference form"
      "an event was not emitted in reference form"
      (dispatcherParkReference.events.all fun event => event.form == .reference)
    let paired ← failures.eq
      "trace-pair-dispatcher-oracle: the dispatcher machine trace pairs with its reference shape"
      true (tracePair dispatcherParkMachine dispatcherParkReference)
    let noDivergence ← failures.eq
      "trace-pair-dispatcher-oracle: the paired control reports no divergence"
      (none : Option Divergence)
      (firstDivergence dispatcherParkMachine dispatcherParkReference)
    let rejected ← failures.eq
      "trace-pair-dispatcher-oracle: the divergent reference trace is rejected"
      false (tracePair dispatcherParkMachine dispatcherParkDivergent)
    let divergence ← failures.eq
      "trace-pair-dispatcher-oracle: the oracle reports the first unpaired event"
      (some (.event 3
        { kind := .cellResolve
          seam := "dispatcher.read"
          subject := "read-cell"
          outcome := "resolveFirst?" }
        { kind := .stageExit
          seam := "dispatcher.park"
          subject := "lane"
          outcome := "read" }))
      (firstDivergence dispatcherParkMachine dispatcherParkDivergent)
    pure (events && machineForm && referenceForm && paired && noDivergence &&
      rejected && divergence)

#print axioms tracePair_eq_true_iff
#print axioms witness_projections_differ
#print axioms witness_not_agrees
#print axioms witness_tracePair_false
#print axioms witness_firstDivergence
#print axioms dispatcherControl_agrees
#print axioms dispatcherDivergent_rejected

end TracePair

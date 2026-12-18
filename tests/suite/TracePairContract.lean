/-
  The behavior contract for the M1 shape oracle's pairing decision.

  The actor is this contract executable, invoking the oracle's public entries in the `TracePair`
  namespace. The dispatcher lane-park fixture-fidelity control pairs the frozen machine-form
  record against the frozen reference-CPS record — both constructed records, not a trace captured
  from an executing route; the per-seam contracts that follow capture a trace from the executing
  migrated seam and pair it under the same oracle. A constructed divergent pair must be reported
  unpaired at its constructed event; the non-triviality witness pair must be rejected; and the
  kernel theorem `tracePair_eq_true_iff` must be axiom-clean, naming only `propext`.

  Each case prints one PASS/FAIL line and the executable exits nonzero when any case fails.
-/
import TracePair
import SuiteReport

namespace TracePairContract

open SuiteReport

/-- The kernel theorem's statement, referenced by name so the contract fails to elaborate if the
named theorem or its statement moves. -/
private theorem kernelPairingSpecification :
    ∀ (t u : TracePair.Trace),
      TracePair.tracePair t u = true ↔ TracePair.Agrees t u :=
  TracePair.tracePair_eq_true_iff

/--
info: 'TracePair.tracePair_eq_true_iff' depends on axioms: [propext]
-/
#guard_msgs in
#print axioms TracePair.tracePair_eq_true_iff

#print axioms TracePair.tracePair_eq_true_iff

/-- The dispatcher lane-park machine-form record pairs with the frozen reference-CPS record: the
fixture-fidelity control on constructed records following the documented crossings. -/
def dispatcherPairingCase : IO Bool :=
  runCase "trace-pair-dispatcher-park-pairs" fun failures => do
    let nonEmpty ← failures.that
      "trace-pair-dispatcher-park-pairs: the machine-form trace records dispatcher crossings"
      "the machine-form trace has no events"
      (!TracePair.dispatcherParkMachine.events.isEmpty)
    let machineForm ← failures.that
      "trace-pair-dispatcher-park-pairs: the dispatcher trace is emitted in machine form"
      "a dispatcher trace event was not emitted in machine form"
      (TracePair.dispatcherParkMachine.events.all fun event => event.form == .machine)
    let referenceForm ← failures.that
      "trace-pair-dispatcher-park-pairs: the frozen reference trace is emitted in reference form"
      "a reference trace event was not emitted in reference form"
      (TracePair.dispatcherParkReference.events.all fun event => event.form == .reference)
    let projections ← failures.eq
      "trace-pair-dispatcher-park-pairs: machine and reference paired projections agree"
      TracePair.dispatcherParkMachine.projection
      TracePair.dispatcherParkReference.projection
    let paired ← failures.eq
      "trace-pair-dispatcher-park-pairs: tracePair reports the dispatcher pair paired"
      true
      (TracePair.tracePair TracePair.dispatcherParkMachine TracePair.dispatcherParkReference)
    let noDivergence ← failures.eq
      "trace-pair-dispatcher-park-pairs: firstDivergence reports none for the paired control"
      (none : Option TracePair.Divergence)
      (TracePair.firstDivergence TracePair.dispatcherParkMachine TracePair.dispatcherParkReference)
    pure (nonEmpty && machineForm && referenceForm && projections && paired && noDivergence)

/-- The constructed divergent pair is reported unpaired, with the first divergence at the
constructed event. -/
def divergentCase : IO Bool :=
  runCase "trace-pair-divergent-reports-first-event" fun failures => do
    let rejected ← failures.eq
      "trace-pair-divergent-reports-first-event: tracePair reports the divergent pair unpaired"
      false
      (TracePair.tracePair TracePair.dispatcherParkMachine TracePair.dispatcherParkDivergent)
    let divergence ← failures.eq
      "trace-pair-divergent-reports-first-event: firstDivergence names the constructed event"
      (some (TracePair.Divergence.event 3
        { kind := .cellResolve
          seam := "dispatcher.read"
          subject := "read-cell"
          outcome := "resolveFirst?" }
        { kind := .stageExit
          seam := "dispatcher.park"
          subject := "lane"
          outcome := "read" }))
      (TracePair.firstDivergence TracePair.dispatcherParkMachine TracePair.dispatcherParkDivergent)
    pure (rejected && divergence)

/-- The non-triviality witness pair is rejected: its paired projections differ and the oracle
reports the divergence. -/
def witnessCase : IO Bool :=
  runCase "trace-pair-witness-pair-rejected" fun failures => do
    let rejected ← failures.eq
      "trace-pair-witness-pair-rejected: tracePair reports the witness pair unpaired"
      false
      (TracePair.tracePair TracePair.witnessTraceLeft TracePair.witnessTraceRight)
    let divergence ← failures.eq
      "trace-pair-witness-pair-rejected: firstDivergence names the witness divergence"
      (some (TracePair.Divergence.event 1
        { kind := .cellResolve
          seam := "oracle.witness"
          subject := "read-cell"
          outcome := "read" }
        { kind := .channelWake
          seam := "oracle.witness"
          subject := "wake-cell"
          outcome := "wake" }))
      (TracePair.firstDivergence TracePair.witnessTraceLeft TracePair.witnessTraceRight)
    pure (rejected && divergence)

/-- The kernel theorem is axiom-clean: `#print axioms` names only `propext`, and the named
theorem carries the specification-equivalence statement. -/
def kernelAxiomsCase : IO Bool :=
  runCase "trace-pair-theorem-axioms" fun failures => do
    let _ : ∀ (t u : TracePair.Trace),
        TracePair.tracePair t u = true ↔ TracePair.Agrees t u :=
      kernelPairingSpecification
    let consistency ← failures.eq
      "trace-pair-theorem-axioms: tracePair agrees with the decided specification on the dispatcher pair"
      true
      (TracePair.tracePair TracePair.dispatcherParkMachine TracePair.dispatcherParkReference
        == decide (TracePair.Agrees TracePair.dispatcherParkMachine TracePair.dispatcherParkReference))
    pure consistency

/-- Run every contract case and return whether all passed. -/
def run : IO Bool := do
  let pairing ← dispatcherPairingCase
  let divergent ← divergentCase
  let witness ← witnessCase
  let axioms ← kernelAxiomsCase
  pure (pairing && divergent && witness && axioms)

end TracePairContract

def main : IO UInt32 := do
  let ok ← TracePairContract.run
  pure (if ok then 0 else 1)

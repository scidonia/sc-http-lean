/-
  The connect-side resolution-race real-execution trace contract.

  The actor is this contract executable driving the public `TransportLeanin.connect` entry on its
  own carrier loop inside `Runtime.withCarrierLoop`, with a recording `Config.resolver` at the
  lookup boundary and a harness-clock `Controls` per row. The boundary is the connect-side
  resolution race: the resolver's own crossings (request, delivery, child cancellation) and the
  public entry's typed outcome are recorded in the M1 oracle's `EventKind`/`seam`/`subject`/
  `outcome` vocabulary.

  The reference trace is the paired projection recorded from a real execution of the base
  (CPS `Leaf.race`) Exchange bytes with the same fixture bytes; the live trace is recorded from
  the migrated bytes' execution. `tracePair` must report the live trace paired with the frozen
  reference trace, with `firstDivergence = none`, and a deliberately diverged constructed control
  must still be rejected at its constructed event.

  `--emit-trace` runs the same recording fixture and prints both live traces, so the reference
  trace can be captured from an isolated base copy.
-/
import TracePair
import SuiteReport
import TransportLeanin
import Http.Value
import LeanIn.Net.Resolver
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex
import Peer

open Http
open TransportLeanin
open SuiteReport

namespace RaceTraceContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync Error α) :
    IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

/-- The deadline-expiry trace surface. -/
def deadlineSurface : String := "transport-leanin.connect.resolution-race.deadline"

/-- The lookup-win trace surface. -/
def lookupWinSurface : String := "transport-leanin.connect.resolution-race.lookup-win"

/-! ## Recording fixtures at the injected boundaries -/

/-- The recording resolver's ordered crossing log, tagged with the emitting form. -/
structure Recorder where
  log : IO.Ref (Array TracePair.Event)
  form : TracePair.Form

def Recorder.new (form : TracePair.Form) : IO Recorder := do
  let log ← IO.mkRef (#[] : Array TracePair.Event)
  pure { log, form }

def Recorder.emit (recorder : Recorder) (kind : TracePair.EventKind)
    (seam subject outcome : String := "") : IO Unit :=
  recorder.log.modify fun events =>
    events.push { form := recorder.form, kind, seam, subject, outcome }

def Recorder.snapshot (recorder : Recorder) (surface : String) :
    IO TracePair.Trace := do
  let events ← recorder.log.get
  pure { surface, events := events.toList }

/-- One observed resolver crossing in the oracle vocabulary. -/
def recordResolveRequested (recorder : Recorder) : IO Unit :=
  recorder.emit .stageEnter "connect.resolve" "resolution" "requested"

def recordResolutionDelivered (recorder : Recorder) : IO Unit :=
  recorder.emit .stageExit "connect.resolve" "resolution" "delivered"

def recordResolutionFailed (recorder : Recorder) : IO Unit :=
  recorder.emit .stageExit "connect.resolve" "resolution" "failed"

def recordResolutionChildCancelled (recorder : Recorder) : IO Unit :=
  recorder.emit .channelWake "connect.race" "resolution-child" "cancelled"

def recordResolutionChildSettled (recorder : Recorder) : IO Unit :=
  recorder.emit .cellResolve "connect.race" "resolution-child" "settled"

def recordConnectCompleted (recorder : Recorder) (outcome : String) : IO Unit :=
  recorder.emit .stageExit "connect" "connect" outcome

/-- The recording resolver whose lookup records its request and registers its child's
cancellation, then parks forever: only the connect budget can end the race. -/
def recordingParkResolver (recorder : Recorder) : LeanIn.Net.Resolver :=
  { resolve := fun _ _ =>
      ⟨fun _ ctx => do
        recordResolveRequested recorder
        let _ ← LeanIn.Runtime.Leaf.watchCancel ctx.cancel
          (recordResolutionChildCancelled recorder)
        let _ ← LeanIn.Task.Cancel.registerCleanup ctx.cancel fun done => do
          recordResolutionChildSettled recorder
          done (.ok ())
        pure ()⟩ }

/-- The recording resolver that records its request and delivers the configured records. -/
def recordingServingResolver (recorder : Recorder)
    (records : Array LeanIn.Net.Resolved) : LeanIn.Net.Resolver :=
  { resolve := fun _ _ =>
      ⟨fun k ctx => do
        recordResolveRequested recorder
        recordResolutionDelivered recorder
        k (.ok records) ctx⟩ }

def loopbackResolved (port : Nat) : LeanIn.Net.Resolved :=
  LeanIn.Net.Resolved.ofAddress (LeanIn.Runtime.loopback port.toUInt16)

/-- The racing request: the connect entry validates it and opens a carrier; no exchange starts. -/
def raceRequest : Request :=
  { method := .get
    url := { scheme := "http", host := "connect-race.test", port := some 80, path := "/" } }

def harnessControlsOf (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock) :
    IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  Controls.withoutStop hooks clock

/-- The public typed outcome tag recorded on the connect-completed crossing. -/
def connectOutcomeTag : Except Error Connection → String
  | .ok _ => "connected"
  | .error (.connectFailed detail) => s!"connectFailed:{detail}"
  | .error error => s!"failed:{reprStr error}"

/-! ## The two real-execution recording rows -/

/-- Record the deadline-expiry row: a parked resolver raced against a 1 ms budget returns the
typed connect-deadline refusal without opening a socket. -/
def recordDeadlineExpiryRow (e : CheckExecutor) : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let hc ← LeanIn.Runtime.HarnessClock.new
    let controls ← harnessControlsOf e hc
    let config : Config :=
      { clientKind := .pinned
        connectTimeout := Std.Time.Millisecond.Offset.ofNat 1
        resolver := recordingParkResolver recorder }
    let outcome ← runEA lp e (TransportLeanin.connect config raceRequest controls)
    recordConnectCompleted recorder (connectOutcomeTag outcome)
    match outcome with
    | .ok connection => do
        let _ ← runEA lp e (Connection.close connection)
        pure ()
    | .error _ => pure ()
  recorder.snapshot deadlineSurface

/-- Record the lookup-win row: a resolver delivering one loopback peer address completes the
connect with a live pinned connection that closes cleanly. -/
def recordLookupWinRow (e : CheckExecutor) (peerPort : Nat) : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let hc ← LeanIn.Runtime.HarnessClock.new
    let controls ← harnessControlsOf e hc
    let records : Array LeanIn.Net.Resolved := #[loopbackResolved peerPort]
    let config : Config :=
      { clientKind := .pinned
        connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000
        resolver := recordingServingResolver recorder records }
    let outcome ← runEA lp e (TransportLeanin.connect config raceRequest controls)
    recordConnectCompleted recorder (connectOutcomeTag outcome)
    match outcome with
    | .ok connection => do
        let _ ← runEA lp e (Connection.close connection)
        pure ()
    | .error _ => pure ()
  recorder.snapshot lookupWinSurface

/-! ## The frozen reference traces (recorded from the base bytes) -/

/-- The frozen reference-CPS trace of the deadline-expiry row, recorded from the isolated base
bytes at `b6a84f6a` with the same fixture bytes. The event forms are tagged `.reference`; the
paired projection is the recorded crossing order. -/
def deadlineReferenceTrace : TracePair.Trace :=
  { surface := deadlineSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "connect.resolve"
        subject := "resolution"
        outcome := "requested" },
      { form := .reference
        kind := .channelWake
        seam := "connect.race"
        subject := "resolution-child"
        outcome := "cancelled" },
      { form := .reference
        kind := .cellResolve
        seam := "connect.race"
        subject := "resolution-child"
        outcome := "settled" },
      { form := .reference
        kind := .stageExit
        seam := "connect"
        subject := "connect"
        outcome := "connectFailed:connect: the deadline expired" } ] }

/-- The frozen reference-CPS trace of the lookup-win row, recorded from the isolated base bytes
at `b6a84f6a` with the same fixture bytes. -/
def lookupWinReferenceTrace : TracePair.Trace :=
  { surface := lookupWinSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "connect.resolve"
        subject := "resolution"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "connect.resolve"
        subject := "resolution"
        outcome := "delivered" },
      { form := .reference
        kind := .stageExit
        seam := "connect"
        subject := "connect"
        outcome := "connected" } ] }

/-- A constructed divergent control for the lookup-win surface: the final connect-completed
crossing reports the deadline failure instead of a connection. -/
def lookupWinDivergentTrace : TracePair.Trace :=
  { surface := lookupWinSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "connect.resolve"
        subject := "resolution"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "connect.resolve"
        subject := "resolution"
        outcome := "delivered" },
      { form := .reference
        kind := .stageExit
        seam := "connect"
        subject := "connect"
        outcome := "connectFailed:connect: the deadline expired" } ] }

/-! ## Contract cases -/

def traceRowsForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .machine

def referenceForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .reference

/-- The deadline-expiry live trace is non-empty, emitted in machine form, and pairs with the
frozen base-execution reference trace with no divergence. -/
def deadlinePairingCase : IO Bool :=
  runCase "connect-race-trace-deadline-pairs" fun failures => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let live ← recordDeadlineExpiryRow e
    LeanIn.Runtime.Io.stop
    let nonEmpty ← failures.that
      "connect-race-trace-deadline-pairs: the live trace records the resolution-race crossings"
      "the live trace has no events"
      (!live.events.isEmpty)
    let machineForm ← failures.that
      "connect-race-trace-deadline-pairs: the live trace is emitted in machine form"
      "a live trace event was not emitted in machine form"
      (traceRowsForms live)
    let referenceForm ← failures.that
      "connect-race-trace-deadline-pairs: the frozen reference trace is emitted in reference form"
      "a reference trace event was not emitted in reference form"
      (referenceForms deadlineReferenceTrace)
    let projections ← failures.eq
      "connect-race-trace-deadline-pairs: live and reference paired projections agree"
      deadlineReferenceTrace.projection
      live.projection
    let paired ← failures.eq
      "connect-race-trace-deadline-pairs: tracePair reports the deadline pair paired"
      true
      (TracePair.tracePair live deadlineReferenceTrace)
    let noDivergence ← failures.eq
      "connect-race-trace-deadline-pairs: firstDivergence reports none for the deadline pair"
      (none : Option TracePair.Divergence)
      (TracePair.firstDivergence live deadlineReferenceTrace)
    pure (nonEmpty && machineForm && referenceForm && projections && paired && noDivergence)

/-- The lookup-win live trace is non-empty, emitted in machine form, and pairs with the frozen
base-execution reference trace with no divergence. -/
def lookupWinPairingCase : IO Bool :=
  runCase "connect-race-trace-lookup-wins-pairs" fun failures => do
    let fixturesDir ← SuitePeer.locateFixtures
    let peer ← SuitePeer.start fixturesDir
    let result ← SuitePeer.withCleanup (do
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let live ← recordLookupWinRow e peer.port
      LeanIn.Runtime.Io.stop
      let nonEmpty ← failures.that
        "connect-race-trace-lookup-wins-pairs: the live trace records the resolution-race crossings"
        "the live trace has no events"
        (!live.events.isEmpty)
      let machineForm ← failures.that
        "connect-race-trace-lookup-wins-pairs: the live trace is emitted in machine form"
        "a live trace event was not emitted in machine form"
        (traceRowsForms live)
      let referenceForm ← failures.that
        "connect-race-trace-lookup-wins-pairs: the frozen reference trace is emitted in reference form"
        "a reference trace event was not emitted in reference form"
        (referenceForms lookupWinReferenceTrace)
      let projections ← failures.eq
        "connect-race-trace-lookup-wins-pairs: live and reference paired projections agree"
        lookupWinReferenceTrace.projection
        live.projection
      let paired ← failures.eq
        "connect-race-trace-lookup-wins-pairs: tracePair reports the lookup-win pair paired"
        true
        (TracePair.tracePair live lookupWinReferenceTrace)
      let noDivergence ← failures.eq
        "connect-race-trace-lookup-wins-pairs: firstDivergence reports none for the lookup-win pair"
        (none : Option TracePair.Divergence)
        (TracePair.firstDivergence live lookupWinReferenceTrace)
      pure (nonEmpty && machineForm && referenceForm && projections && paired && noDivergence))
      #[("fixture peer", peer.stop)]
    pure result

/-- The constructed divergent lookup-win control is reported unpaired at its constructed
connect-completed event. -/
def divergentControlCase : IO Bool :=
  runCase "connect-race-trace-divergent-rejected" fun failures => do
    let rejected ← failures.eq
      "connect-race-trace-divergent-rejected: tracePair reports the divergent control unpaired"
      false
      (TracePair.tracePair lookupWinReferenceTrace lookupWinDivergentTrace)
    let divergence ← failures.eq
      "connect-race-trace-divergent-rejected: firstDivergence names the constructed event"
      (some (TracePair.Divergence.event 2
        { kind := .stageExit
          seam := "connect"
          subject := "connect"
          outcome := "connected" }
        { kind := .stageExit
          seam := "connect"
          subject := "connect"
          outcome := "connectFailed:connect: the deadline expired" }))
      (TracePair.firstDivergence lookupWinReferenceTrace lookupWinDivergentTrace)
    pure (rejected && divergence)

/-! ## Trace rendering for the isolated base capture -/

def formTag : TracePair.Form → String
  | .machine => "machine"
  | .reference => "reference"

def kindTag : TracePair.EventKind → String
  | .spawn => "spawn"
  | .awaitOp => "awaitOp"
  | .channelOffer => "channelOffer"
  | .channelWake => "channelWake"
  | .cellResolve => "cellResolve"
  | .stageEnter => "stageEnter"
  | .stageExit => "stageExit"

def renderTrace (name : String) (trace : TracePair.Trace) : IO Unit := do
  IO.println s!"TRACE {name} surface={trace.surface} events={trace.events.length}"
  for event in trace.events do
    IO.println s!"  EVENT form={formTag event.form} kind={kindTag event.kind} seam={event.seam} subject={event.subject} outcome={event.outcome}"

def emitTraces : IO UInt32 := do
  let fixturesDir ← SuitePeer.locateFixtures
  let peer ← SuitePeer.start fixturesDir
  let result ← SuitePeer.withCleanup (do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let deadline ← recordDeadlineExpiryRow e
    let lookupWin ← recordLookupWinRow e peer.port
    LeanIn.Runtime.Io.stop
    renderTrace "deadline" deadline
    renderTrace "lookup-win" lookupWin
    let nonEmpty := !deadline.events.isEmpty && !lookupWin.events.isEmpty
    IO.println s!"FIXTURE-WORKS nonEmpty={nonEmpty}"
    pure nonEmpty) #[("fixture peer", peer.stop)]
  pure (if result then 0 else 1)

def runContract : IO UInt32 := do
  let deadline ← deadlinePairingCase
  let lookupWin ← lookupWinPairingCase
  let divergent ← divergentControlCase
  pure (if deadline && lookupWin && divergent then 0 else 1)

end RaceTraceContract

def main (args : List String) : IO UInt32 :=
  match args with
  | ["--emit-trace"] => RaceTraceContract.emitTraces
  | _ => RaceTraceContract.runContract

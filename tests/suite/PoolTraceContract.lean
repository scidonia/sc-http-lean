/-
  The shared-pool real-execution trace contract.

  The actor is this contract executable driving the public `TransportLeanin.sharedPooledPool`
  entry on its own carrier loop inside `Runtime.withCarrierLoop`, with a caller-supplied
  `Config.resolver` whose lookup action is the only injected program and a harness-clock
  `Controls` per row. The boundary is the injected program's own callbacks and the caller's
  observed pool-call outcome: the program is entered, then it either returns its resolved
  addresses or throws a raw `IO.Error`, and the caller records what `Http.Session.Pool.send`
  returns or raises. Internal cell-await crossings are not observed.

  The reference traces are the paired projections recorded from a real execution of the base
  (CPS cell-await wrapper) Pool bytes with the same fixture bytes; the live traces are recorded
  from the migrated bytes' execution. `tracePair` must report each live trace paired with its
  frozen reference trace, with `firstDivergence = none`, and a deliberately diverged constructed
  control must still be rejected at its constructed event.

  `--emit-trace` runs the same recording fixtures and prints both live traces, so the reference
  traces can be captured from an isolated base copy.
-/
import TracePair
import SuiteReport
import TransportLeanin
import TransportLeanin.Pool
import Http.Session.Pool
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

namespace PoolTraceContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

/-- The value-returning pooled call's trace surface. -/
def valueSurface : String := "transport-leanin.pool.shared.resolve-value"

/-- The raw-error pooled call's trace surface. -/
def failureSurface : String := "transport-leanin.pool.shared.resolve-failure"

/-- The fixed message of the injected raw `IO.Error`. -/
def injectedFailureMessage : String :=
  "the injected pool resolver program threw this raw IO.Error"

/-! ## Recording fixtures at the injected program's callbacks -/

/-- The recorder's ordered crossing log, tagged with the emitting form. -/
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

def recordProgramEntered (recorder : Recorder) : IO Unit :=
  recorder.emit .stageEnter "pool.injected" "program" "entered"

def recordProgramValueReturned (recorder : Recorder) : IO Unit :=
  recorder.emit .stageExit "pool.injected" "program" "value"

def recordProgramFailureThrown (recorder : Recorder) : IO Unit :=
  recorder.emit .stageExit "pool.injected" "program" "failure"

def recordPoolCallOutcome (recorder : Recorder) (outcome : String) : IO Unit :=
  recorder.emit .stageExit "pool.call" "send" outcome

def ioErrorTag : IO.Error → String
  | .userError message => "userError:" ++ message
  | error => "other:" ++ toString error

def loopbackResolved (port : Nat) : LeanIn.Net.Resolved :=
  LeanIn.Net.Resolved.ofAddress (LeanIn.Runtime.loopback port.toUInt16)

/-- The injected resolver program that records its entry and returns the configured records. -/
def recordingValueResolver (recorder : Recorder)
    (records : Array LeanIn.Net.Resolved) : LeanIn.Net.Resolver :=
  { resolve := fun _ _ =>
      ⟨fun k ctx => do
        recordProgramEntered recorder
        recordProgramValueReturned recorder
        k (.ok records) ctx⟩ }

/-- The injected resolver program that records its entry and throws the configured raw error. -/
def recordingFailureResolver (recorder : Recorder) (error : IO.Error) : LeanIn.Net.Resolver :=
  { resolve := fun _ _ =>
      ⟨fun _ _ => do
        recordProgramEntered recorder
        recordProgramFailureThrown recorder
        throw error⟩ }

def harnessControlsOf (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock) :
    IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  Controls.withoutStop hooks clock

def poolConfig (now : IO Nat) : Http.Session.Pool.Config Error :=
  { maxIdlePerOrigin := 0, idleTtlMs := 0, now := now }

def poolTraceRequest (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "pool-trace.example", port := some 80, path := path } }

/-- Record the value-returning pooled call's trace: the injected resolver records entry and its
returned value, the pinned connect reaches the tracked loopback fixture peer, and the caller
records the response outcome. -/
def recordValueRow (e : CheckExecutor) (peerPort : Nat) : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let idleSince ← IO.mkRef (0 : Nat)
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let hc ← LeanIn.Runtime.HarnessClock.new
    let controls ← harnessControlsOf e hc
    let resolver := recordingValueResolver recorder #[loopbackResolved peerPort]
    let config : Config :=
      { clientKind := .pinned
        connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000
        resolver := resolver }
    let pool ← sharedPooledPool (poolConfig idleSince.get) config e lp (pure controls)
    let outcome : Except IO.Error (Except Error Response) ←
      try pure (.ok (← Http.Session.Pool.send pool (poolTraceRequest "/fixed")))
      catch error => pure (.error error)
    let tag :=
      match outcome with
      | .ok (.ok response) => s!"response:{response.status.code}"
      | .ok (.error error) => s!"typed:{reprStr error}"
      | .error error => s!"thrown:{ioErrorTag error}"
    recordPoolCallOutcome recorder tag
  recorder.snapshot valueSurface

/-- Record the raw-error pooled call's trace: the injected resolver records entry and its thrown
failure, and the caller records the raised `IO.Error` outcome. -/
def recordFailureRow (e : CheckExecutor) : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let idleSince ← IO.mkRef (0 : Nat)
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let hc ← LeanIn.Runtime.HarnessClock.new
    let controls ← harnessControlsOf e hc
    let injected : IO.Error := IO.userError injectedFailureMessage
    let resolver := recordingFailureResolver recorder injected
    let config : Config :=
      { clientKind := .pinned
        connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000
        resolver := resolver }
    let pool ← sharedPooledPool (poolConfig idleSince.get) config e lp (pure controls)
    let outcome : Except IO.Error (Except Error Response) ←
      try pure (.ok (← Http.Session.Pool.send pool (poolTraceRequest "/raw-error")))
      catch error => pure (.error error)
    let tag :=
      match outcome with
      | .ok (.ok response) => s!"response:{response.status.code}"
      | .ok (.error error) => s!"typed:{reprStr error}"
      | .error error => s!"error:{ioErrorTag error}"
    recordPoolCallOutcome recorder tag
  recorder.snapshot failureSurface

/-! ## The frozen reference traces (recorded from the base bytes) -/

/-- The frozen reference-CPS trace of the value-returning pooled call, recorded from the
isolated base bytes at `41e4807` with the same fixture bytes. The event forms are tagged
`.reference`; the paired projection is the recorded crossing order. -/
def valueReferenceTrace : TracePair.Trace :=
  { surface := valueSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "pool.injected"
        subject := "program"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "pool.injected"
        subject := "program"
        outcome := "value" },
      { form := .reference
        kind := .stageExit
        seam := "pool.call"
        subject := "send"
        outcome := "response:200" } ] }

/-- The frozen reference-CPS trace of the raw-error pooled call, recorded from the isolated
base bytes at `41e4807` with the same fixture bytes. -/
def failureReferenceTrace : TracePair.Trace :=
  { surface := failureSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "pool.injected"
        subject := "program"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "pool.injected"
        subject := "program"
        outcome := "failure" },
      { form := .reference
        kind := .stageExit
        seam := "pool.call"
        subject := "send"
        outcome := "error:userError:the injected pool resolver program threw this raw IO.Error" } ] }

/-- A constructed divergent control for the value-returning surface: the caller-observed
outcome reports status 503 instead of 200. -/
def valueDivergentTrace : TracePair.Trace :=
  { surface := valueSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "pool.injected"
        subject := "program"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "pool.injected"
        subject := "program"
        outcome := "value" },
      { form := .reference
        kind := .stageExit
        seam := "pool.call"
        subject := "send"
        outcome := "response:503" } ] }

/-! ## Contract cases -/

def traceRowsForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .machine

def referenceForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .reference

/-- The value-returning live trace is non-empty, emitted in machine form, and pairs with the
frozen base-execution reference trace with no divergence. -/
def valuePairingCase : IO Bool :=
  runCase "pool-trace-resolve-value-pairs" fun failures => do
    let fixturesDir ← SuitePeer.locateFixtures
    let peer ← SuitePeer.start fixturesDir
    let result ← SuitePeer.withCleanup (do
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let live ← recordValueRow e peer.port
      LeanIn.Runtime.Io.stop
      let nonEmpty ← failures.that
        "pool-trace-resolve-value-pairs: the live trace records the injected program's crossings"
        "the live trace has no events"
        (!live.events.isEmpty)
      let machineForm ← failures.that
        "pool-trace-resolve-value-pairs: the live trace is emitted in machine form"
        "a live trace event was not emitted in machine form"
        (traceRowsForms live)
      let referenceForm ← failures.that
        "pool-trace-resolve-value-pairs: the frozen reference trace is emitted in reference form"
        "a reference trace event was not emitted in reference form"
        (referenceForms valueReferenceTrace)
      let referenceNonEmpty ← failures.that
        "pool-trace-resolve-value-pairs: the frozen reference trace is non-empty"
        "the frozen reference trace has no events"
        (!valueReferenceTrace.events.isEmpty)
      let projections ← failures.eq
        "pool-trace-resolve-value-pairs: live and reference paired projections agree"
        valueReferenceTrace.projection
        live.projection
      let paired ← failures.eq
        "pool-trace-resolve-value-pairs: tracePair reports the value pair paired"
        true
        (TracePair.tracePair live valueReferenceTrace)
      let noDivergence ← failures.eq
        "pool-trace-resolve-value-pairs: firstDivergence reports none for the value pair"
        (none : Option TracePair.Divergence)
        (TracePair.firstDivergence live valueReferenceTrace)
      pure (nonEmpty && machineForm && referenceForm && referenceNonEmpty && projections
        && paired && noDivergence))
      #[("fixture peer", peer.stop)]
    pure result

/-- The raw-error live trace is non-empty, emitted in machine form, and pairs with the frozen
base-execution reference trace with no divergence. -/
def failurePairingCase : IO Bool :=
  runCase "pool-trace-resolve-failure-pairs" fun failures => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let live ← recordFailureRow e
    LeanIn.Runtime.Io.stop
    let nonEmpty ← failures.that
      "pool-trace-resolve-failure-pairs: the live trace records the injected program's crossings"
      "the live trace has no events"
      (!live.events.isEmpty)
    let machineForm ← failures.that
      "pool-trace-resolve-failure-pairs: the live trace is emitted in machine form"
      "a live trace event was not emitted in machine form"
      (traceRowsForms live)
    let referenceForm ← failures.that
      "pool-trace-resolve-failure-pairs: the frozen reference trace is emitted in reference form"
      "a reference trace event was not emitted in reference form"
      (referenceForms failureReferenceTrace)
    let referenceNonEmpty ← failures.that
      "pool-trace-resolve-failure-pairs: the frozen reference trace is non-empty"
      "the frozen reference trace has no events"
      (!failureReferenceTrace.events.isEmpty)
    let projections ← failures.eq
      "pool-trace-resolve-failure-pairs: live and reference paired projections agree"
      failureReferenceTrace.projection
      live.projection
    let paired ← failures.eq
      "pool-trace-resolve-failure-pairs: tracePair reports the failure pair paired"
      true
      (TracePair.tracePair live failureReferenceTrace)
    let noDivergence ← failures.eq
      "pool-trace-resolve-failure-pairs: firstDivergence reports none for the failure pair"
      (none : Option TracePair.Divergence)
      (TracePair.firstDivergence live failureReferenceTrace)
    pure (nonEmpty && machineForm && referenceForm && referenceNonEmpty && projections
      && paired && noDivergence)

/-- The constructed divergent value-returning control is reported unpaired at its constructed
outcome event. -/
def divergentControlCase : IO Bool :=
  runCase "pool-trace-divergent-rejected" fun failures => do
    let rejected ← failures.eq
      "pool-trace-divergent-rejected: tracePair reports the divergent control unpaired"
      false
      (TracePair.tracePair valueReferenceTrace valueDivergentTrace)
    let divergence ← failures.eq
      "pool-trace-divergent-rejected: firstDivergence names the constructed event"
      (some (TracePair.Divergence.event 2
        { kind := .stageExit
          seam := "pool.call"
          subject := "send"
          outcome := "response:200" }
        { kind := .stageExit
          seam := "pool.call"
          subject := "send"
          outcome := "response:503" }))
      (TracePair.firstDivergence valueReferenceTrace valueDivergentTrace)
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
    let value ← recordValueRow e peer.port
    let failure ← recordFailureRow e
    LeanIn.Runtime.Io.stop
    renderTrace "pool-resolve-value" value
    renderTrace "pool-resolve-failure" failure
    let nonEmpty := !value.events.isEmpty && !failure.events.isEmpty
    IO.println s!"FIXTURE-WORKS nonEmpty={nonEmpty}"
    pure nonEmpty) #[("fixture peer", peer.stop)]
  pure (if result then 0 else 1)

def runContract : IO UInt32 := do
  let value ← valuePairingCase
  let failure ← failurePairingCase
  let divergent ← divergentControlCase
  pure (if value && failure && divergent then 0 else 1)

end PoolTraceContract

def main (args : List String) : IO UInt32 :=
  match args with
  | ["--emit-trace"] => PoolTraceContract.emitTraces
  | _ => PoolTraceContract.runContract

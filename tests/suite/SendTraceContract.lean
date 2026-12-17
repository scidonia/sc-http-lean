/-
  The send-side admission real-execution trace contract.

  The actor is this contract executable driving the public `openExchange` and
  `Exchange.nextEventWhileSending` entries on its own carrier loop inside
  `Runtime.withCarrierLoop`, with a caller-supplied gated `Http.BodySource` whose callbacks are
  the only doubles and a harness-clock `Controls` per row. The boundary is the send pump's source
  crossing order at those callbacks and the public exchange outcome: the step is requested, the
  callback is entered, the piece is supplied, the next source pull is requested, the response side
  crosses with the final head, and the exchange completes. The crossings are recorded in the M1
  oracle's `EventKind`/`seam`/`subject`/`outcome` vocabulary; no admission-signal internals are
  observed.

  The reference trace is the paired projection recorded from a real execution of the base
  (CPS `Leaf.awaitPromiseE`) Exchange bytes with the same fixture bytes; the live trace is
  recorded from the migrated bytes' execution. `tracePair` must report the live trace paired with
  the frozen reference trace, with `firstDivergence = none`, and a deliberately diverged
  constructed control must still be rejected at its constructed event.

  `--emit-trace` runs the same recording fixture and prints the live trace, so the reference
  trace can be captured from an isolated base copy.
-/
import TracePair
import SuiteReport
import TransportLeanin
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex
import Peer

open Http
open TransportLeanin
open SuiteReport

namespace SendTraceContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync Error α) :
    IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def utf8 (text : String) : ByteArray := text.toUTF8

/-- The send-side admission trace surface. -/
def sendSurface : String := "transport-leanin.exchange.send-admission"

/-! ## Recording fixtures at the gated source callbacks -/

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

def recordOpenStepRequested (recorder : Recorder) : IO Unit :=
  recorder.emit .stageEnter "send.source" "open-step" "requested"

def recordOpenStepOpened (recorder : Recorder) : IO Unit :=
  recorder.emit .stageExit "send.source" "open-step" "opened"

def recordCallbackEntered (recorder : Recorder) (subject : String) : IO Unit :=
  recorder.emit .stageEnter "send.callback" subject "entered"

def recordPieceSupplied (recorder : Recorder) (subject : String) : IO Unit :=
  recorder.emit .stageExit "send.callback" subject "piece"

def recordNextRequested (recorder : Recorder) (subject : String) : IO Unit :=
  recorder.emit .stageEnter "send.callback" subject "requested"

def recordResponseHead (recorder : Recorder) (status : Nat) : IO Unit :=
  recorder.emit .stageExit "send.response" "head" (toString status)

def recordExchangeCompleted (recorder : Recorder) (outcome : String) : IO Unit :=
  recorder.emit .stageExit "send" "exchange" outcome

/-- A gated two-piece source whose callbacks record the source-crossing order. The first piece is
four bytes; the second callback announces its entry and blocks until the scenario releases it,
while the peer answers after reading the first four bytes. -/
structure RecordingGatedSource where
  source : BodySource
  pulls : IO.Ref Nat
  secondEntered : IO.Promise Unit
  secondReturned : IO.Promise Unit
  ended : IO.Promise Unit
  release : IO.Promise Unit

def recordingGatedSource (recorder : Recorder) (firstPiece restPiece : ByteArray) :
    IO RecordingGatedSource := do
  let pulls ← IO.mkRef (0 : Nat)
  let secondEntered ← (IO.Promise.new : IO (IO.Promise Unit))
  let secondReturned ← (IO.Promise.new : IO (IO.Promise Unit))
  let ended ← (IO.Promise.new : IO (IO.Promise Unit))
  let release ← (IO.Promise.new : IO (IO.Promise Unit))
  let source : BodySource :=
    { length := some (firstPiece.size + restPiece.size)
      openReader := do
        recordOpenStepRequested recorder
        let cursor ← IO.mkRef (0 : Nat)
        recordOpenStepOpened recorder
        pure {
          next := do
            let index ← cursor.get
            cursor.set (index + 1)
            pulls.modify (· + 1)
            if index == 0 then do
              recordCallbackEntered recorder "piece-1"
              recordPieceSupplied recorder "piece-1"
              pure (.piece firstPiece)
            else if index == 1 then do
              recordNextRequested recorder "piece-2"
              secondEntered.resolve ()
              let _ ← IO.wait release.result?
              recordPieceSupplied recorder "piece-2"
              secondReturned.resolve ()
              pure (.piece restPiece)
            else do
              ended.resolve ()
              pure .end } }
  pure { source, pulls, secondEntered, secondReturned, ended, release }

def harnessControlsOf (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock) :
    IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  Controls.withoutStop hooks clock

def sendConfig : Config :=
  { clientKind := .pinned
    connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000 }

def sendRequest (peerPort : Nat) (source : BodySource) : Request :=
  { method := .post
    url := { scheme := "http", host := "127.0.0.1", port := some peerPort, path := "/prefix-response" }
    bodySource := some source }

partial def drainSendResponse (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (exchange : Exchange) (fuel : Nat) : IO Unit := do
  if fuel == 0 then
    throw (IO.userError "the response drain exhausted its fuel")
  else
    match ← runEA lp e (Exchange.nextEventWhileSending exchange) with
    | .ok none => pure ()
    | .ok (some _) => drainSendResponse lp e exchange (fuel - 1)
    | .error error =>
        throw (IO.userError s!"draining the response failed: {error}")

/-- Record the send-side source-crossing trace from a real execution: the two-piece gated source
stages the second pull while the peer answers after its four-byte prefix, the public route
delivers the 200 head while that callback is gated, the callback is released, and the response
drains to completion. -/
def recordSendAdmissionRow (e : CheckExecutor) (peerPort : Nat) : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let source ← recordingGatedSource recorder (utf8 "abcd") (utf8 "efgh")
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let controls ← harnessControlsOf e (← LeanIn.Runtime.HarnessClock.new)
    let request := sendRequest peerPort source.source
    match ← runEA lp e (openExchange sendConfig request controls) with
    | .error error => throw (IO.userError s!"openExchange failed: {error}")
    | .ok exchange => do
        let reporter ← IO.asTask (do
          let _ ← IO.wait source.secondEntered.result?
          let _ ← SuitePeer.reportPrefix peerPort "/prefix-response"
          pure ()) _root_.Task.Priority.dedicated
        let headOutcome ← runEA lp e (Exchange.nextEventWhileSending exchange)
        match headOutcome with
        | .ok (some (.head head)) =>
            recordResponseHead recorder head.status.code
        | .error error =>
            throw (IO.userError s!"nextEventWhileSending failed: {error}")
        | _ =>
            throw (IO.userError
              "the response head did not arrive while the second source callback was gated")
        IO.Promise.resolve () source.release
        let _ ← IO.wait source.secondReturned.result?
        let _ ← IO.wait reporter
        drainSendResponse lp e exchange 16
        recordExchangeCompleted recorder "completed"
        match ← runEA lp e (Exchange.close exchange) with
        | .ok _ => pure ()
        | .error error => throw (IO.userError s!"closing the exchange failed: {error}")
        pure ()
  recorder.snapshot sendSurface

/-! ## The frozen reference trace (recorded from the base bytes) -/

/-- The frozen reference-CPS trace of the send-admission row, recorded from the isolated base
bytes at `488b0b0` with the same fixture bytes. The event forms are tagged `.reference`; the
paired projection is the recorded crossing order. -/
def sendAdmissionReferenceTrace : TracePair.Trace :=
  { surface := sendSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "send.source"
        subject := "open-step"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "send.source"
        subject := "open-step"
        outcome := "opened" },
      { form := .reference
        kind := .stageEnter
        seam := "send.callback"
        subject := "piece-1"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "send.callback"
        subject := "piece-1"
        outcome := "piece" },
      { form := .reference
        kind := .stageEnter
        seam := "send.callback"
        subject := "piece-2"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "send.response"
        subject := "head"
        outcome := "200" },
      { form := .reference
        kind := .stageExit
        seam := "send.callback"
        subject := "piece-2"
        outcome := "piece" },
      { form := .reference
        kind := .stageExit
        seam := "send"
        subject := "exchange"
        outcome := "completed" } ] }

/-- A constructed divergent control: the response head reports status 503 instead of 200. -/
def sendAdmissionDivergentTrace : TracePair.Trace :=
  { surface := sendSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "send.source"
        subject := "open-step"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "send.source"
        subject := "open-step"
        outcome := "opened" },
      { form := .reference
        kind := .stageEnter
        seam := "send.callback"
        subject := "piece-1"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "send.callback"
        subject := "piece-1"
        outcome := "piece" },
      { form := .reference
        kind := .stageEnter
        seam := "send.callback"
        subject := "piece-2"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "send.response"
        subject := "head"
        outcome := "503" },
      { form := .reference
        kind := .stageExit
        seam := "send.callback"
        subject := "piece-2"
        outcome := "piece" },
      { form := .reference
        kind := .stageExit
        seam := "send"
        subject := "exchange"
        outcome := "completed" } ] }

/-! ## Contract cases -/

def traceRowsForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .machine

def referenceForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .reference

/-- The migrated bytes' send-side source-crossing trace is non-empty, emitted in machine form, and
pairs with the frozen base-execution reference trace with no divergence. -/
def pairingCase : IO Bool :=
  runCase "send-trace-admission-pairs" fun failures => do
    let fixturesDir ← SuitePeer.locateFixtures
    let peer ← SuitePeer.start fixturesDir
    let result ← SuitePeer.withCleanup (do
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let live ← recordSendAdmissionRow e peer.port
      LeanIn.Runtime.Io.stop
      let nonEmpty ← failures.that
        "send-trace-admission-pairs: the live trace records the send-side source crossings"
        "the live trace has no events"
        (!live.events.isEmpty)
      let machineForm ← failures.that
        "send-trace-admission-pairs: the live trace is emitted in machine form"
        "a live trace event was not emitted in machine form"
        (traceRowsForms live)
      let referenceForm ← failures.that
        "send-trace-admission-pairs: the frozen reference trace is emitted in reference form"
        "a reference trace event was not emitted in reference form"
        (referenceForms sendAdmissionReferenceTrace)
      let referenceNonEmpty ← failures.that
        "send-trace-admission-pairs: the frozen reference trace is non-empty"
        "the frozen reference trace has no events"
        (!sendAdmissionReferenceTrace.events.isEmpty)
      let projections ← failures.eq
        "send-trace-admission-pairs: live and reference paired projections agree"
        sendAdmissionReferenceTrace.projection
        live.projection
      let paired ← failures.eq
        "send-trace-admission-pairs: tracePair reports the send-side pair paired"
        true
        (TracePair.tracePair live sendAdmissionReferenceTrace)
      let noDivergence ← failures.eq
        "send-trace-admission-pairs: firstDivergence reports none for the send-side pair"
        (none : Option TracePair.Divergence)
        (TracePair.firstDivergence live sendAdmissionReferenceTrace)
      pure (nonEmpty && machineForm && referenceForm && referenceNonEmpty && projections
        && paired && noDivergence))
      #[("fixture peer", peer.stop)]
    pure result

/-- The constructed divergent send-side control is reported unpaired at its constructed event. -/
def divergentControlCase : IO Bool :=
  runCase "send-trace-divergent-rejected" fun failures => do
    let rejected ← failures.eq
      "send-trace-divergent-rejected: tracePair reports the divergent control unpaired"
      false
      (TracePair.tracePair sendAdmissionReferenceTrace sendAdmissionDivergentTrace)
    let divergence ← failures.eq
      "send-trace-divergent-rejected: firstDivergence names the constructed event"
      (some (TracePair.Divergence.event 5
        { kind := .stageExit
          seam := "send.response"
          subject := "head"
          outcome := "200" }
        { kind := .stageExit
          seam := "send.response"
          subject := "head"
          outcome := "503" }))
      (TracePair.firstDivergence sendAdmissionReferenceTrace sendAdmissionDivergentTrace)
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
    let trace ← recordSendAdmissionRow e peer.port
    LeanIn.Runtime.Io.stop
    renderTrace "send-admission" trace
    let nonEmpty := !trace.events.isEmpty
    IO.println s!"FIXTURE-WORKS nonEmpty={nonEmpty}"
    pure nonEmpty) #[("fixture peer", peer.stop)]
  pure (if result then 0 else 1)

def runContract : IO UInt32 := do
  let pairing ← pairingCase
  let divergent ← divergentControlCase
  pure (if pairing && divergent then 0 else 1)

end SendTraceContract

def main (args : List String) : IO UInt32 :=
  match args with
  | ["--emit-trace"] => SendTraceContract.emitTraces
  | _ => SendTraceContract.runContract

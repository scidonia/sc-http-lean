/-
  The Exchange spawn-shell real-execution trace contract.

  The actor is this contract executable driving the public `openExchange`,
  `Exchange.nextEventWhileSending` and `Exchange.close` entries on its own carrier loop inside
  `Runtime.withCarrierLoop`, with caller-supplied gated `Http.BodySource` fixtures, a check-owned
  controllable `Controls.stop` task, a harness clock, and the tracked suite fixture peer over
  loopback, plus one check-owned loopback listener for the source-refusal row. The boundary is the
  public exchange outcomes and the check-owned fixture callbacks and caller-stop resolution: the
  source `openReader`/`next` callbacks, the stop task's token and cell resolution, and the public
  pull results. No production trace hook and no private state are observed.

  Each row records the ordered crossings at those boundaries: the gated send admission and head
  arrival, the source refusal mapping, the before-body caller stop with its late resolution and
  terminal pull, and the caller stop during an in-flight sending step. The frozen reference traces
  are the paired projections recorded from a real execution of the base (CPS spawn-shell) Exchange
  bytes with the same fixture bytes; the live traces are recorded from the migrated bytes'
  execution. `tracePair` must report every live trace paired with its frozen reference trace with
  `firstDivergence = none`, and a constructed divergent control must be rejected at its constructed
  event.

  `--emit-trace` runs the same recording fixtures and prints the live traces, so the reference
  traces can be captured from an isolated base copy.
-/
import TracePair
import SuiteReport
import TransportLeanin
import Http.Value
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

namespace SpawnShellTraceContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync Error α) :
    IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def utf8 (text : String) : ByteArray := text.toUTF8

/-- The Exchange spawn-shells trace surface. -/
def spawnShellSurface : String := "transport-leanin.exchange.spawn-shells"

/-! ## Recording fixtures at the gated source callbacks and controls -/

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

def recordPullRequested (recorder : Recorder) : IO Unit :=
  recorder.emit .stageEnter "send.source" "pull" "requested"

def recordPullRefused (recorder : Recorder) : IO Unit :=
  recorder.emit .stageExit "send.source" "pull" "refused"

def recordCallbackEntered (recorder : Recorder) (subject : String) : IO Unit :=
  recorder.emit .stageEnter "send.callback" subject "entered"

def recordPieceSupplied (recorder : Recorder) (subject : String) : IO Unit :=
  recorder.emit .stageExit "send.callback" subject "piece"

def recordNextRequested (recorder : Recorder) (subject : String) : IO Unit :=
  recorder.emit .stageEnter "send.callback" subject "requested"

def recordResponseHead (recorder : Recorder) (status : Nat) : IO Unit :=
  recorder.emit .stageExit "send.response" "head" (toString status)

def recordCallerStopSignalled (recorder : Recorder) : IO Unit :=
  recorder.emit .stageEnter "send.control" "caller-stop" "signalled"

def recordLateStopResolved (recorder : Recorder) : IO Unit :=
  recorder.emit .stageExit "send.control" "late-stop" "resolved"

def recordExchangeOutcome (recorder : Recorder) (outcome : String) : IO Unit :=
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

/-- Harness controls with a controllable caller-stop task, so the check can set the stop token,
resolve the stop cell late, and observe the public exchange outcome. -/
def controllableControlsOf (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock) :
    IO (Controls × LeanIn.Task.Join Unit × LeanIn.Task.Cancel) := do
  let base ← harnessControlsOf e hc
  let stopCell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let stopToken ← LeanIn.Task.Cancel.new
  let stop : LeanIn.Task.Task Unit := { cell := stopCell, token := stopToken }
  pure ({ base with stop := stop }, stopCell, stopToken)

def sendConfig : Config :=
  { clientKind := .pinned
    connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000 }

def postRequest (port : Nat) (path : String) (source : BodySource) : Request :=
  { method := .post
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path }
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

/-! ## Row recorders -/

/-- Record the gated send row: a two-piece source whose second pull is gated while the peer is
asked for its prefix report, so the 200 head arrives while that callback is still gated; the gate
is then released and the response drains to completion. -/
def recordGatedSendRow (e : CheckExecutor) (peerPort : Nat) : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let source ← recordingGatedSource recorder (utf8 "abcd") (utf8 "efgh")
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let controls ← harnessControlsOf e (← LeanIn.Runtime.HarnessClock.new)
    let request := postRequest peerPort "/prefix-response" source.source
    match ← runEA lp e (openExchange sendConfig request controls) with
    | .error error => throw (IO.userError s!"openExchange failed: {error}")
    | .ok exchange => do
        let reportRef ← IO.mkRef (none : Option (String × Nat))
        let reporter ← IO.asTask (do
          let _ ← IO.wait source.secondEntered.result?
          let report ← SuitePeer.reportPrefix peerPort "/prefix-response"
          reportRef.set (some report)) _root_.Task.Priority.dedicated
        let headOutcome ←
          try
            runEA lp e (Exchange.nextEventWhileSending exchange)
          catch error =>
            IO.Promise.resolve () source.release
            throw error
        match headOutcome with
        | .ok (some (.head head)) =>
            recordResponseHead recorder head.status.code
            if head.status.code != 200 then
              IO.Promise.resolve () source.release
              throw (IO.userError
                s!"the response head reported {head.status.code} instead of 200")
        | .error error =>
            IO.Promise.resolve () source.release
            throw (IO.userError s!"nextEventWhileSending failed: {error}")
        | _ =>
            IO.Promise.resolve () source.release
            throw (IO.userError
              "the response head did not arrive while the second source callback was gated")
        if ← source.secondReturned.isResolved then
          IO.Promise.resolve () source.release
          throw (IO.userError
            "the second source callback returned before the response head arrived")
        IO.Promise.resolve () source.release
        let _ ← IO.wait source.secondReturned.result?
        match ← IO.wait reporter with
        | .ok () => pure ()
        | .error error => throw (IO.userError s!"the prefix report failed: {error}")
        match ← reportRef.get with
        | some report =>
            if report != ("/prefix-response", 4) then
              throw (IO.userError
                s!"the prefix report returned {repr report} instead of 4 bytes")
        | none => throw (IO.userError "the prefix report returned no result")
        drainSendResponse lp e exchange 32
        recordExchangeOutcome recorder "completed"
        match ← runEA lp e (Exchange.close exchange) with
        | .ok (.ok ()) => pure ()
        | .ok (.error error) =>
            throw (IO.userError s!"closing the exchange failed: {reprStr error}")
        | .error error =>
            throw (IO.userError s!"closing the exchange failed: {error}")
        pure ()
  recorder.snapshot spawnShellSurface

/-- Record the source-refusal row: a check-owned loopback listener is never accepted, the source
reader refuses its first pull with a fixed detail, and the public pull maps that refusal to the
typed send failure. -/
def recordSourceRefusalRow (e : CheckExecutor) : IO TracePair.Trace := do
  let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
  try
    let address ← LeanIn.Runtime.Listener.sockName listener
    let port : Nat :=
      match address with
      | .v4 a => a.port.toNat
      | .v6 a => a.port.toNat
    let recorder ← Recorder.new .machine
    LeanIn.Runtime.withCarrierLoop fun lp => do
      let controls ← harnessControlsOf e (← LeanIn.Runtime.HarnessClock.new)
      let refusalDetail := "the fixture source refused this step"
      let source : BodySource :=
        { length := some 4
          openReader := do
            recordOpenStepOpened recorder
            pure { next := do
              recordPullRequested recorder
              recordPullRefused recorder
              pure (.error refusalDetail) } }
      let request := postRequest port "/send-source-refusal" source
      match ← runEA lp e (openExchange sendConfig request controls) with
      | .error error => throw (IO.userError s!"openExchange failed: {error}")
      | .ok exchange => do
          let outcome ← runEA lp e (Exchange.nextEventWhileSending exchange)
          match outcome with
          | .error (.sendFailed detail) =>
              recordExchangeOutcome recorder "sendFailed"
              let expected := s!"the request body source failed: {refusalDetail}"
              if detail != expected then
                throw (IO.userError
                  s!"the source refusal detail was {repr detail} instead of {repr expected}")
          | .error error =>
              throw (IO.userError
                s!"the source refusal surfaced as {reprStr error} instead of .sendFailed")
          | .ok _ =>
              throw (IO.userError
                "the public pull returned an event instead of the source refusal")
          let _ ← runEA lp e (Exchange.close exchange)
          pure ()
    LeanIn.Runtime.Listener.close listener
    recorder.snapshot spawnShellSurface
  catch error =>
    try LeanIn.Runtime.Listener.close listener catch _ => pure ()
    throw error

/-- Record the caller-stop-before-body row: the stop token is set before the first sending pull,
which returns the typed cancellation without opening or pulling the source; the peer reports its
own path and zero body bytes; the stop cell is then resolved late and the second pull is terminal
with no event. -/
def recordCallerStopRow (e : CheckExecutor) (peerPort : Nat) : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let opened ← (IO.Promise.new : IO (IO.Promise Unit))
  let firstPulled ← (IO.Promise.new : IO (IO.Promise Unit))
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let (controls, stopCell, stopToken) ←
      controllableControlsOf e (← LeanIn.Runtime.HarnessClock.new)
    let request := postRequest peerPort "/stop-before-body"
      (SuitePeer.sourceEffectBodySource opened firstPulled)
    match ← runEA lp e (openExchange sendConfig request controls) with
    | .error error => throw (IO.userError s!"openExchange failed: {error}")
    | .ok exchange => do
        recordCallerStopSignalled recorder
        (LeanIn.Task.Cancel.set stopToken : IO Unit)
        let outcome ← runEA lp e (Exchange.nextEventWhileSending exchange)
        match outcome with
        | .error (.protocolFailed .cancelled) =>
            recordExchangeOutcome recorder "cancelled"
        | .error error =>
            throw (IO.userError
              s!"the stopped pull surfaced as {reprStr error} instead of cancellation")
        | .ok _ =>
            throw (IO.userError "the stopped pull returned an event instead of cancellation")
        if ← opened.isResolved then
          throw (IO.userError "the stopped pull opened the source reader")
        if ← firstPulled.isResolved then
          throw (IO.userError "the stopped pull pulled the source reader")
        let (reported, bytes, _) ← SuitePeer.reportBody peerPort "/stop-before-body"
        if reported != "/stop-before-body" then
          throw (IO.userError
            s!"the peer body report named {repr reported} instead of /stop-before-body")
        if bytes != 0 then
          throw (IO.userError
            s!"the peer counted {bytes} request body bytes instead of 0")
        LeanIn.Task.Join.resolveFirst stopCell (LeanIn.Runtime.sharedPush e) ()
        recordLateStopResolved recorder
        match ← runEA lp e (Exchange.nextEventWhileSending exchange) with
        | .ok none => recordExchangeOutcome recorder "none"
        | .error error =>
            throw (IO.userError
              s!"the post-stop pull failed with {error} instead of being terminal")
        | .ok (some _) => throw (IO.userError "the post-stop pull returned an event")
        match ← runEA lp e (Exchange.close exchange) with
        | .ok (.ok ()) => pure ()
        | .ok (.error error) =>
            throw (IO.userError s!"closing the exchange failed: {reprStr error}")
        | .error error =>
            throw (IO.userError s!"closing the exchange failed: {error}")
        match ← runEA lp e (Exchange.close exchange) with
        | .ok (.ok ()) => pure ()
        | .ok (.error error) =>
            throw (IO.userError
              s!"the idempotent close failed: {reprStr error}")
        | .error error =>
            throw (IO.userError s!"the idempotent close failed: {error}")
        pure ()
  recorder.snapshot spawnShellSurface

/-- Record the caller-stop-during-send row: the second source callback is gated while a sending
step is in flight, a dedicated task signals the caller stop with the token and cell, the public
pull returns the typed cancellation, and the source gate is then released before closing. -/
def recordStopDuringSendRow (e : CheckExecutor) (peerPort : Nat) : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let source ← recordingGatedSource recorder (utf8 "abcd") (utf8 "efgh")
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let (controls, stopCell, stopToken) ←
      controllableControlsOf e (← LeanIn.Runtime.HarnessClock.new)
    let request := postRequest peerPort "/prefix-response" source.source
    match ← runEA lp e (openExchange sendConfig request controls) with
    | .error error => throw (IO.userError s!"openExchange failed: {error}")
    | .ok exchange => do
        let signaler ← IO.asTask (do
          let _ ← IO.wait source.secondEntered.result?
          recordCallerStopSignalled recorder
          (LeanIn.Task.Cancel.set stopToken : IO Unit)
          LeanIn.Task.Join.resolveFirst stopCell (LeanIn.Runtime.sharedPush e) ())
          _root_.Task.Priority.dedicated
        let outcome ←
          try
            runEA lp e (Exchange.nextEventWhileSending exchange)
          catch error =>
            IO.Promise.resolve () source.release
            throw error
        match outcome with
        | .error (.protocolFailed .cancelled) =>
            recordExchangeOutcome recorder "cancelled"
        | .error error =>
            IO.Promise.resolve () source.release
            throw (IO.userError
              s!"the stopped sending pull surfaced as {reprStr error} instead of cancellation")
        | .ok _ =>
            IO.Promise.resolve () source.release
            throw (IO.userError
              "the stopped sending pull returned an event instead of cancellation")
        match ← IO.wait signaler with
        | .ok () => pure ()
        | .error error =>
            IO.Promise.resolve () source.release
            throw (IO.userError s!"signalling the caller stop failed: {error}")
        let trace ← recorder.snapshot spawnShellSurface
        IO.Promise.resolve () source.release
        let _ ← IO.wait source.secondReturned.result?
        match ← runEA lp e (Exchange.close exchange) with
        | .ok (.ok ()) => pure ()
        | .ok (.error error) =>
            throw (IO.userError s!"closing the exchange failed: {reprStr error}")
        | .error error =>
            throw (IO.userError s!"closing the exchange failed: {error}")
        pure trace

/-! ## The frozen reference traces (recorded from the base bytes) -/

/-- The frozen reference trace of the gated send row, recorded from the base (CPS spawn-shell)
bytes with the same fixture bytes. -/
def gatedSendReferenceTrace : TracePair.Trace :=
  { surface := spawnShellSurface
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

/-- The frozen reference trace of the source-refusal row. -/
def sourceRefusalReferenceTrace : TracePair.Trace :=
  { surface := spawnShellSurface
    events := [
      { form := .reference
        kind := .stageExit
        seam := "send.source"
        subject := "open-step"
        outcome := "opened" },
      { form := .reference
        kind := .stageEnter
        seam := "send.source"
        subject := "pull"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "send.source"
        subject := "pull"
        outcome := "refused" },
      { form := .reference
        kind := .stageExit
        seam := "send"
        subject := "exchange"
        outcome := "sendFailed" } ] }

/-- The frozen reference trace of the caller-stop-before-body row. -/
def callerStopReferenceTrace : TracePair.Trace :=
  { surface := spawnShellSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "send.control"
        subject := "caller-stop"
        outcome := "signalled" },
      { form := .reference
        kind := .stageExit
        seam := "send"
        subject := "exchange"
        outcome := "cancelled" },
      { form := .reference
        kind := .stageExit
        seam := "send.control"
        subject := "late-stop"
        outcome := "resolved" },
      { form := .reference
        kind := .stageExit
        seam := "send"
        subject := "exchange"
        outcome := "none" } ] }

/-- The frozen reference trace of the caller-stop-during-send row. -/
def stopDuringSendReferenceTrace : TracePair.Trace :=
  { surface := spawnShellSurface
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
        kind := .stageEnter
        seam := "send.control"
        subject := "caller-stop"
        outcome := "signalled" },
      { form := .reference
        kind := .stageExit
        seam := "send"
        subject := "exchange"
        outcome := "cancelled" } ] }

/-- A constructed divergent control built from the caller-stop reference trace with the
`late-stop resolved` event removed. -/
def callerStopDivergentTrace : TracePair.Trace :=
  { surface := spawnShellSurface
    events := callerStopReferenceTrace.events.filter fun event =>
      !(event.seam == "send.control" && event.subject == "late-stop") }

/-! ## Contract cases -/

def traceRowsForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .machine

def referenceForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .reference

def pairingCase (name : String) (expectedEvents : Nat)
    (recordRow : IO TracePair.Trace) (reference : TracePair.Trace) : IO Bool :=
  runCase name fun failures => do
    let live ← recordRow
    let nonEmpty ← failures.that
      s!"{name}: the live trace records the spawn-shell crossings"
      "the live trace has no events"
      (!live.events.isEmpty)
    let machineForm ← failures.that
      s!"{name}: the live trace is emitted in machine form"
      "a live trace event was not emitted in machine form"
      (traceRowsForms live)
    let liveCount ← failures.eq
      s!"{name}: the live trace has the expected event count"
      expectedEvents live.events.length
    let referenceForm ← failures.that
      s!"{name}: the frozen reference trace is emitted in reference form"
      "a reference trace event was not emitted in reference form"
      (referenceForms reference)
    let referenceNonEmpty ← failures.that
      s!"{name}: the frozen reference trace is non-empty"
      "the frozen reference trace has no events"
      (!reference.events.isEmpty)
    let referenceCount ← failures.eq
      s!"{name}: the frozen reference trace has the expected event count"
      expectedEvents reference.events.length
    let sameSurface ← failures.eq
      s!"{name}: live and reference traces name the same surface"
      spawnShellSurface live.surface
    let projections ← failures.eq
      s!"{name}: live and reference paired projections agree"
      reference.projection live.projection
    let paired ← failures.eq
      s!"{name}: tracePair reports the live pair paired"
      true
      (TracePair.tracePair live reference)
    let noDivergence ← failures.eq
      s!"{name}: firstDivergence reports none for the live pair"
      (none : Option TracePair.Divergence)
      (TracePair.firstDivergence live reference)
    pure (nonEmpty && machineForm && liveCount && referenceForm && referenceNonEmpty
      && referenceCount && sameSurface && projections && paired && noDivergence)

def gatedSendPairingCase : IO Bool :=
  runCase "spawn-shell-gated-send-pairs" fun failures => do
    let fixturesDir ← SuitePeer.locateFixtures
    let peer ← SuitePeer.start fixturesDir
    let result ← SuitePeer.withCleanup (do
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let live ← recordGatedSendRow e peer.port
      LeanIn.Runtime.Io.stop
      let nonEmpty ← failures.that
        "spawn-shell-gated-send-pairs: the live trace records the gated send crossings"
        "the live trace has no events"
        (!live.events.isEmpty)
      let machineForm ← failures.that
        "spawn-shell-gated-send-pairs: the live trace is emitted in machine form"
        "a live trace event was not emitted in machine form"
        (traceRowsForms live)
      let liveCount ← failures.eq
        "spawn-shell-gated-send-pairs: the live trace has the expected event count"
        8 live.events.length
      let referenceForm ← failures.that
        "spawn-shell-gated-send-pairs: the frozen reference trace is emitted in reference form"
        "a reference trace event was not emitted in reference form"
        (referenceForms gatedSendReferenceTrace)
      let referenceNonEmpty ← failures.that
        "spawn-shell-gated-send-pairs: the frozen reference trace is non-empty"
        "the frozen reference trace has no events"
        (!gatedSendReferenceTrace.events.isEmpty)
      let referenceCount ← failures.eq
        "spawn-shell-gated-send-pairs: the frozen reference trace has the expected event count"
        8 gatedSendReferenceTrace.events.length
      let sameSurface ← failures.eq
        "spawn-shell-gated-send-pairs: live and reference traces name the same surface"
        spawnShellSurface live.surface
      let projections ← failures.eq
        "spawn-shell-gated-send-pairs: live and reference paired projections agree"
        gatedSendReferenceTrace.projection live.projection
      let paired ← failures.eq
        "spawn-shell-gated-send-pairs: tracePair reports the gated send pair paired"
        true (TracePair.tracePair live gatedSendReferenceTrace)
      let noDivergence ← failures.eq
        "spawn-shell-gated-send-pairs: firstDivergence reports none for the gated send pair"
        (none : Option TracePair.Divergence)
        (TracePair.firstDivergence live gatedSendReferenceTrace)
      pure (nonEmpty && machineForm && liveCount && referenceForm && referenceNonEmpty
        && referenceCount && sameSurface && projections && paired && noDivergence))
      #[("fixture peer", peer.stop)]
    pure result

def sourceRefusalPairingCase : IO Bool :=
  pairingCase "spawn-shell-source-refusal-pairs" 4
    (do
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let live ← recordSourceRefusalRow e
      LeanIn.Runtime.Io.stop
      pure live)
    sourceRefusalReferenceTrace

def callerStopPairingCase : IO Bool :=
  runCase "spawn-shell-caller-stop-pairs" fun failures => do
    let fixturesDir ← SuitePeer.locateFixtures
    let peer ← SuitePeer.start fixturesDir
    let result ← SuitePeer.withCleanup (do
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let live ← recordCallerStopRow e peer.port
      LeanIn.Runtime.Io.stop
      let nonEmpty ← failures.that
        "spawn-shell-caller-stop-pairs: the live trace records the caller-stop crossings"
        "the live trace has no events"
        (!live.events.isEmpty)
      let machineForm ← failures.that
        "spawn-shell-caller-stop-pairs: the live trace is emitted in machine form"
        "a live trace event was not emitted in machine form"
        (traceRowsForms live)
      let liveCount ← failures.eq
        "spawn-shell-caller-stop-pairs: the live trace has the expected event count"
        4 live.events.length
      let referenceForm ← failures.that
        "spawn-shell-caller-stop-pairs: the frozen reference trace is emitted in reference form"
        "a reference trace event was not emitted in reference form"
        (referenceForms callerStopReferenceTrace)
      let referenceNonEmpty ← failures.that
        "spawn-shell-caller-stop-pairs: the frozen reference trace is non-empty"
        "the frozen reference trace has no events"
        (!callerStopReferenceTrace.events.isEmpty)
      let referenceCount ← failures.eq
        "spawn-shell-caller-stop-pairs: the frozen reference trace has the expected event count"
        4 callerStopReferenceTrace.events.length
      let sameSurface ← failures.eq
        "spawn-shell-caller-stop-pairs: live and reference traces name the same surface"
        spawnShellSurface live.surface
      let projections ← failures.eq
        "spawn-shell-caller-stop-pairs: live and reference paired projections agree"
        callerStopReferenceTrace.projection live.projection
      let paired ← failures.eq
        "spawn-shell-caller-stop-pairs: tracePair reports the caller-stop pair paired"
        true (TracePair.tracePair live callerStopReferenceTrace)
      let noDivergence ← failures.eq
        "spawn-shell-caller-stop-pairs: firstDivergence reports none for the caller-stop pair"
        (none : Option TracePair.Divergence)
        (TracePair.firstDivergence live callerStopReferenceTrace)
      pure (nonEmpty && machineForm && liveCount && referenceForm && referenceNonEmpty
        && referenceCount && sameSurface && projections && paired && noDivergence))
      #[("fixture peer", peer.stop)]
    pure result

def stopDuringSendPairingCase : IO Bool :=
  runCase "spawn-shell-stop-during-send-pairs" fun failures => do
    let fixturesDir ← SuitePeer.locateFixtures
    let peer ← SuitePeer.start fixturesDir
    let result ← SuitePeer.withCleanup (do
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let live ← recordStopDuringSendRow e peer.port
      LeanIn.Runtime.Io.stop
      let nonEmpty ← failures.that
        "spawn-shell-stop-during-send-pairs: the live trace records the sending stop crossings"
        "the live trace has no events"
        (!live.events.isEmpty)
      let machineForm ← failures.that
        "spawn-shell-stop-during-send-pairs: the live trace is emitted in machine form"
        "a live trace event was not emitted in machine form"
        (traceRowsForms live)
      let liveCount ← failures.eq
        "spawn-shell-stop-during-send-pairs: the live trace has the expected event count"
        7 live.events.length
      let referenceForm ← failures.that
        "spawn-shell-stop-during-send-pairs: the frozen reference trace is emitted in reference form"
        "a reference trace event was not emitted in reference form"
        (referenceForms stopDuringSendReferenceTrace)
      let referenceNonEmpty ← failures.that
        "spawn-shell-stop-during-send-pairs: the frozen reference trace is non-empty"
        "the frozen reference trace has no events"
        (!stopDuringSendReferenceTrace.events.isEmpty)
      let referenceCount ← failures.eq
        "spawn-shell-stop-during-send-pairs: the frozen reference trace has the expected event count"
        7 stopDuringSendReferenceTrace.events.length
      let sameSurface ← failures.eq
        "spawn-shell-stop-during-send-pairs: live and reference traces name the same surface"
        spawnShellSurface live.surface
      let projections ← failures.eq
        "spawn-shell-stop-during-send-pairs: live and reference paired projections agree"
        stopDuringSendReferenceTrace.projection live.projection
      let paired ← failures.eq
        "spawn-shell-stop-during-send-pairs: tracePair reports the sending stop pair paired"
        true (TracePair.tracePair live stopDuringSendReferenceTrace)
      let noDivergence ← failures.eq
        "spawn-shell-stop-during-send-pairs: firstDivergence reports none for the sending stop pair"
        (none : Option TracePair.Divergence)
        (TracePair.firstDivergence live stopDuringSendReferenceTrace)
      pure (nonEmpty && machineForm && liveCount && referenceForm && referenceNonEmpty
        && referenceCount && sameSurface && projections && paired && noDivergence))
      #[("fixture peer", peer.stop)]
    pure result

/-- The constructed divergent control with the `late-stop resolved` event removed is reported
unpaired at its constructed event. -/
def divergentControlCase : IO Bool :=
  runCase "spawn-shell-divergent-rejected" fun failures => do
    let rejected ← failures.eq
      "spawn-shell-divergent-rejected: tracePair reports the divergent control unpaired"
      false
      (TracePair.tracePair callerStopReferenceTrace callerStopDivergentTrace)
    let divergence ← failures.eq
      "spawn-shell-divergent-rejected: firstDivergence names the constructed event"
      (some (TracePair.Divergence.event 2
        { kind := .stageExit
          seam := "send.control"
          subject := "late-stop"
          outcome := "resolved" }
        { kind := .stageExit
          seam := "send"
          subject := "exchange"
          outcome := "none" }))
      (TracePair.firstDivergence callerStopReferenceTrace callerStopDivergentTrace)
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
    let gated ← recordGatedSendRow e peer.port
    let refusal ← recordSourceRefusalRow e
    let callerStop ← recordCallerStopRow e peer.port
    let stopDuring ← recordStopDuringSendRow e peer.port
    LeanIn.Runtime.Io.stop
    renderTrace "spawn-shell-gated-send" gated
    renderTrace "spawn-shell-source-refusal" refusal
    renderTrace "spawn-shell-caller-stop" callerStop
    renderTrace "spawn-shell-stop-during-send" stopDuring
    let nonEmpty := !gated.events.isEmpty && !refusal.events.isEmpty
      && !callerStop.events.isEmpty && !stopDuring.events.isEmpty
    let selfPairs := TracePair.tracePair gated gated && TracePair.tracePair refusal refusal
      && TracePair.tracePair callerStop callerStop
      && TracePair.tracePair stopDuring stopDuring
    let divergent :=
      { callerStop with
        events := callerStop.events.filter fun event =>
          !(event.seam == "send.control" && event.subject == "late-stop") }
    let divergentRejected := !(TracePair.tracePair callerStop divergent)
    let divergenceExact := TracePair.firstDivergence callerStop divergent ==
      some (TracePair.Divergence.event 2
        { kind := .stageExit
          seam := "send.control"
          subject := "late-stop"
          outcome := "resolved" }
        { kind := .stageExit
          seam := "send"
          subject := "exchange"
          outcome := "none" })
    IO.println s!"DETECTOR-CONTROL selfPairs={selfPairs} divergentRejected={divergentRejected} divergenceExact={divergenceExact}"
    IO.println s!"FIXTURE-WORKS nonEmpty={nonEmpty}"
    pure (nonEmpty && selfPairs && divergentRejected && divergenceExact))
    #[("fixture peer", peer.stop)]
  pure (if result then 0 else 1)

def runContract : IO UInt32 := do
  let gated ← gatedSendPairingCase
  let refusal ← sourceRefusalPairingCase
  let callerStop ← callerStopPairingCase
  let stopDuring ← stopDuringSendPairingCase
  let divergent ← divergentControlCase
  pure (if gated && refusal && callerStop && stopDuring && divergent then 0 else 1)

end SpawnShellTraceContract

def main (args : List String) : IO UInt32 :=
  match args with
  | ["--emit-trace"] => SpawnShellTraceContract.emitTraces
  | _ => SpawnShellTraceContract.runContract

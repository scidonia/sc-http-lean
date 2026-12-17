/-
  The WebSocket error-mapping real-execution trace contract.

  The actor is this contract executable driving the public `WebSocketLeanin.Socket.read?`
  entry over one real client session built through the check-owned scripted carrier and
  takeover idiom (`TransportLeanin.InternalTesting.connectionWithLink` and
  `WebSocketLeanin.InternalTesting.clientFromTakeover`), under a harness clock. The only
  double is the scripted carrier `Link`; the boundary is its scripted read/write/close
  callbacks and the caller's observed `Socket.read?` outcomes. No lift-internal crossing is
  observed.

  One session performs a successful receive of a scripted text frame through the client's
  transport lift and the socket view's error mapping, then a second receive whose scripted
  carrier read fails with a typed `TransportLeanin.Error.receiveFailed`, which the same
  session's view reports as the mapped `StreamError.transport` failure. The paired dimension
  is the client-call crossing order and its mapped outcomes in the M1 oracle's vocabulary.

  The reference trace is the paired projection recorded from a real execution of the base
  (CPS constructor) WebSocket bytes with the same fixture bytes; the live trace is recorded
  from the migrated bytes' execution. `tracePair` must report the live trace paired with the
  frozen reference trace, with `firstDivergence = none`, and a deliberately diverged
  constructed control must still be rejected at its constructed event.

  `--emit-trace` runs the same recording fixture and prints the live trace, so the reference
  trace can be captured from an isolated base copy.
-/
import TracePair
import SuiteReport
import TransportLeanin
import WebSocketLeanin
import Http.Value
import Http.WebSocket.Frame
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex

open Http
open WebSocketLeanin
open SuiteReport

namespace WsTraceContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runStreamEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync StreamError α) : IO (Except StreamError α) :=
  LeanIn.Runtime.runOn lp e program

def runTransportEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : TransportLeanin.EA α) : IO (Except TransportLeanin.Error α) :=
  LeanIn.Runtime.runOn lp e program

/-- Lift one `IO` action into the transport channel so the scripted `Link` can record its
crossings and count its calls. -/
def transportIO {α : Type} (action : IO α) : TransportLeanin.EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

def utf8 (text : String) : ByteArray := text.toUTF8

/-- The socket-view trace surface. -/
def wsSurface : String := "websocket-leanin.socket.read"

/-- The fixed detail of the scripted carrier read failure. -/
def scriptedReadFailureDetail : String := "scripted transport read failure"

/-! ## Recording fixtures at the check-owned scripted carrier boundary -/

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

def recordReadRequested (recorder : Recorder) (subject : String) : IO Unit :=
  recorder.emit .stageEnter "ws.transport" subject "requested"

def recordReadData (recorder : Recorder) (subject : String) : IO Unit :=
  recorder.emit .stageExit "ws.transport" subject "data"

def recordReadFailure (recorder : Recorder) (subject detail : String) : IO Unit :=
  recorder.emit .stageExit "ws.transport" subject ("failure:" ++ detail)

def recordClientReadOutcome (recorder : Recorder) (subject outcome : String) : IO Unit :=
  recorder.emit .stageExit "ws.client" subject outcome

def streamOutcomeTag : Except StreamError (Option ByteArray) → String
  | .ok (some bytes) => s!"bytes:{bytes.size}"
  | .ok none => "end"
  | .error error => "error:" ++ StreamError.toString error

/-! ## Scripted carrier and client session -/

/-- The fixed `HTTP/1.1 101` head the scripted carrier answers with; no frame bytes are
prefetched, so each view receive crosses the scripted read callback. -/
def switchingHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

def upgradeRequest (url : Http.Url) : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .ok header => .ok { method := .get, url, headers := #[header] }
  | .error error => .error (reprStr error)

def serverFrame (frame : Http.WebSocket.Frame) : Except String ByteArray :=
  match Http.WebSocket.encodeServer frame with
  | .ok bytes => .ok bytes
  | .error error => .error (reprStr error)

/-- The scripted carrier `Link`: its first read answers the upgrade head, its second read
returns the scripted frame bytes, its third read records and throws the scripted transport
failure, and later reads report a clean end of input. Writes and close succeed silently. -/
def scriptedLink (recorder : Recorder) (head frameBytes : ByteArray) :
    IO TransportLeanin.Link := do
  let reads ← IO.mkRef (0 : Nat)
  pure {
    read := fun _ () => do
      let n ← transportIO (reads.modifyGet fun n => (n, n + 1))
      if n == 0 then
        pure (.data head)
      else if n == 1 then do
        transportIO (recordReadRequested recorder "read-1")
        transportIO (recordReadData recorder "read-1")
        pure (.data frameBytes)
      else if n == 2 then do
        transportIO (recordReadRequested recorder "read-2")
        transportIO (recordReadFailure recorder "read-2" scriptedReadFailureDetail)
        throw (TransportLeanin.Error.receiveFailed scriptedReadFailureDetail)
      else
        pure (.eof : TransportLeanin.RawRead)
    write := fun _ _ => pure ()
    close := fun () => pure none }

/-- Build one real client session over the scripted carrier and take over the upgraded
connection under a harness clock. -/
def buildScriptedSession (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (recorder : Recorder) (head frameBytes : ByteArray) :
    IO (Except String Socket) := do
  let url : Http.Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/ws-trace" }
  match upgradeRequest url with
  | .error message => pure (.error message)
  | .ok request => do
      let link ← scriptedLink recorder head frameBytes
      let hooks ← LeanIn.Runtime.Hooks.new
      let hc ← LeanIn.Runtime.HarnessClock.new
      let clock := LeanIn.Runtime.HarnessClock.clock hc
      let controls ← TransportLeanin.Controls.withoutStop hooks clock
      match ← runTransportEA lp e
          (TransportLeanin.InternalTesting.connectionWithLink
            ({} : TransportLeanin.Config) request link) with
      | .error error => pure (.error (toString error))
      | .ok connection =>
          match ← runTransportEA lp e
              (TransportLeanin.Connection.start connection request controls .keepAlive) with
          | .error error => pure (.error (toString error))
          | .ok (.error error) => pure (.error (reprStr error))
          | .ok (.ok stream) =>
              match ← runTransportEA lp e (TransportLeanin.Stream.takeover? stream) with
              | .error error => pure (.error (toString error))
              | .ok none => pure (.error "the 101 response did not hand over its carrier")
              | .ok (some takeover) =>
                  match ← LeanIn.Runtime.runOn lp e
                      (WebSocketLeanin.InternalTesting.clientFromTakeover takeover
                        ({} : WebSocketLeanin.Config)) with
                  | .error error =>
                      pure (.error (WebSocketLeanin.Error.toString error))
                  | .ok client => do
                      let sock ← BaseIO.toIO (Socket.over client)
                      pure (.ok sock)

/-- Record the client-call crossing trace from one real session: a successful receive of the
scripted frame, then a receive whose scripted carrier read fails with the mapped transport
outcome. -/
def recordSocketReadRow (e : CheckExecutor) : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let frame? := serverFrame { fin := true, opcode := .text, payload := utf8 "ws-trace" }
  match frame? with
  | .error message => throw (IO.userError s!"the scripted server frame did not encode: {message}")
  | .ok frameBytes => do
      let head := utf8 switchingHead
      LeanIn.Runtime.withCarrierLoop fun lp => do
        match ← buildScriptedSession lp e recorder head frameBytes with
        | .error message => throw (IO.userError s!"the scripted session did not build: {message}")
        | .ok sock => do
            let first ← runStreamEA lp e (Socket.read? sock 65536)
            recordClientReadOutcome recorder "read-1" (streamOutcomeTag first)
            let second ← runStreamEA lp e (Socket.read? sock 65536)
            recordClientReadOutcome recorder "read-2" (streamOutcomeTag second)
            pure ()
      recorder.snapshot wsSurface

/-! ## The frozen reference trace (recorded from the base bytes) -/

/-- The frozen reference-CPS trace of the socket-read row, recorded from the isolated base
bytes at `41e4807` with the same fixture bytes. The event forms are tagged `.reference`; the
paired projection is the recorded crossing order. -/
def socketReadReferenceTrace : TracePair.Trace :=
  { surface := wsSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "ws.transport"
        subject := "read-1"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "ws.transport"
        subject := "read-1"
        outcome := "data" },
      { form := .reference
        kind := .stageExit
        seam := "ws.client"
        subject := "read-1"
        outcome := "bytes:8" },
      { form := .reference
        kind := .stageEnter
        seam := "ws.transport"
        subject := "read-2"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "ws.transport"
        subject := "read-2"
        outcome := "failure:scripted transport read failure" },
      { form := .reference
        kind := .stageExit
        seam := "ws.client"
        subject := "read-2"
        outcome := "error:transport: carrier read failed: scripted transport read failure" } ] }

/-- A constructed divergent control: the second client-call outcome is the mapped deadline
rather than the mapped transport cause. -/
def socketReadDivergentTrace : TracePair.Trace :=
  { surface := wsSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "ws.transport"
        subject := "read-1"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "ws.transport"
        subject := "read-1"
        outcome := "data" },
      { form := .reference
        kind := .stageExit
        seam := "ws.client"
        subject := "read-1"
        outcome := "bytes:8" },
      { form := .reference
        kind := .stageEnter
        seam := "ws.transport"
        subject := "read-2"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "ws.transport"
        subject := "read-2"
        outcome := "failure:scripted transport read failure" },
      { form := .reference
        kind := .stageExit
        seam := "ws.client"
        subject := "read-2"
        outcome := "error:deadline: the operation's deadline expired" } ] }

/-! ## Contract cases -/

def traceRowsForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .machine

def referenceForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .reference

/-- The live socket-read trace is non-empty, emitted in machine form, and pairs with the
frozen base-execution reference trace with no divergence. -/
def pairingCase : IO Bool :=
  runCase "ws-trace-socket-read-pairs" fun failures => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let live ← recordSocketReadRow e
    LeanIn.Runtime.Io.stop
    let nonEmpty ← failures.that
      "ws-trace-socket-read-pairs: the live trace records the scripted-transport crossings"
      "the live trace has no events"
      (!live.events.isEmpty)
    let machineForm ← failures.that
      "ws-trace-socket-read-pairs: the live trace is emitted in machine form"
      "a live trace event was not emitted in machine form"
      (traceRowsForms live)
    let referenceForm ← failures.that
      "ws-trace-socket-read-pairs: the frozen reference trace is emitted in reference form"
      "a reference trace event was not emitted in reference form"
      (referenceForms socketReadReferenceTrace)
    let referenceNonEmpty ← failures.that
      "ws-trace-socket-read-pairs: the frozen reference trace is non-empty"
      "the frozen reference trace has no events"
      (!socketReadReferenceTrace.events.isEmpty)
    let projections ← failures.eq
      "ws-trace-socket-read-pairs: live and reference paired projections agree"
      socketReadReferenceTrace.projection
      live.projection
    let paired ← failures.eq
      "ws-trace-socket-read-pairs: tracePair reports the socket-read pair paired"
      true
      (TracePair.tracePair live socketReadReferenceTrace)
    let noDivergence ← failures.eq
      "ws-trace-socket-read-pairs: firstDivergence reports none for the socket-read pair"
      (none : Option TracePair.Divergence)
      (TracePair.firstDivergence live socketReadReferenceTrace)
    pure (nonEmpty && machineForm && referenceForm && referenceNonEmpty && projections
      && paired && noDivergence)

/-- The constructed divergent socket-read control is reported unpaired at its constructed
mapped-outcome event. -/
def divergentControlCase : IO Bool :=
  runCase "ws-trace-divergent-rejected" fun failures => do
    let rejected ← failures.eq
      "ws-trace-divergent-rejected: tracePair reports the divergent control unpaired"
      false
      (TracePair.tracePair socketReadReferenceTrace socketReadDivergentTrace)
    let divergence ← failures.eq
      "ws-trace-divergent-rejected: firstDivergence names the constructed event"
      (some (TracePair.Divergence.event 5
        { kind := .stageExit
          seam := "ws.client"
          subject := "read-2"
          outcome := "error:transport: carrier read failed: scripted transport read failure" }
        { kind := .stageExit
          seam := "ws.client"
          subject := "read-2"
          outcome := "error:deadline: the operation's deadline expired" }))
      (TracePair.firstDivergence socketReadReferenceTrace socketReadDivergentTrace)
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
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let trace ← recordSocketReadRow e
  LeanIn.Runtime.Io.stop
  renderTrace "socket-read" trace
  let nonEmpty := !trace.events.isEmpty
  IO.println s!"FIXTURE-WORKS nonEmpty={nonEmpty}"
  pure (if nonEmpty then 0 else 1)

def runContract : IO UInt32 := do
  let pairing ← pairingCase
  let divergent ← divergentControlCase
  pure (if pairing && divergent then 0 else 1)

end WsTraceContract

def main (args : List String) : IO UInt32 :=
  match args with
  | ["--emit-trace"] => WsTraceContract.emitTraces
  | _ => WsTraceContract.runContract

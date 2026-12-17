/-
  The H1 machine-seam real-execution trace contract.

  The actor is this contract executable driving the public `HttpServerLeanin.H1.serveConn`
  route on a caller-owned loop with a non-swept harness clock and a caller-supplied streaming
  handler over check-owned loopback sockets, and driving the public
  `HttpServerLeanin.serveShared` route with a scripted throwing response body source. The
  recorded boundaries are the harness clock's arm and fire, the client's send/read outcomes,
  the handler's entry, and the response source's `openReader`/`next` callbacks together with
  the route's `onBodyFailure` callback. Close-refusal internals and the uncaught-VM-raise path
  are private-only and not observed.

  The reference traces are the paired projections recorded from a real execution of the base
  (hand-CPS) H1 and Server bytes at `e471845` with the same fixture bytes; the live traces are
  recorded from the migrated bytes' execution. `tracePair` must report each live trace paired
  with its frozen reference trace, with `firstDivergence = none`, and a deliberately diverged
  constructed control must still be rejected at its constructed event.

  `--emit-trace` runs the same recording fixtures and prints the live traces, so the
  reference traces can be captured from an isolated base copy.
-/
import TracePair
import SuiteReport
import Http.H1
import Http.Server
import Http.Session.Pool
import Http.Wire
import HttpServerLeanin
import HttpServerLeanin.H1
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Runtime.VM
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Async.TCP
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Pool

open Http
open Http.Server
open LeanIn.Runtime
open SuiteReport

namespace H1TraceContract

/-! ## Recording fixtures -/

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

def errorTag : IO.Error → String
  | .userError message => "userError:" ++ message
  | error => "other:" ++ toString error

structure Gate where
  state : Std.Mutex Bool
  cv : Std.Condvar

def Gate.new : IO Gate := do
  let state ← Std.Mutex.new false
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Gate.signal (gate : Gate) : IO Unit :=
  gate.state.atomically do
    set true
    gate.cv.notifyAll

def Gate.wait (gate : Gate) : IO Unit :=
  gate.state.atomicallyOnce gate.cv
    (pred := do return (← get))
    (k := do return ())

/-- A non-swept harness clock wrapped to record its arm and its fire at the injection
boundary. The `swept` field stays `false` from the harness clock. -/
def recordingClock (base : LeanIn.Runtime.Clock) (recorder : Recorder) (armed : Gate) :
    LeanIn.Runtime.Clock :=
  { base with
    schedule := fun delay cancel fire => do
      recorder.emit .stageEnter "h1.clock" "stall-deadline" "armed"
      base.schedule delay cancel (do
        recorder.emit .stageExit "h1.clock" "stall-deadline" "fired"
        fire)
      armed.signal }

/-! ## Loopback client helpers -/

def readToEnd (client : Std.Async.TCP.Socket.Client) : IO ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 65536) with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

def connectLoopback (port : Nat) : IO Std.Async.TCP.Socket.Client := do
  let client ← Std.Async.TCP.Socket.Client.mk
  Std.Async.Async.block
    (Std.Async.TCP.Socket.Client.connect client (LeanIn.Runtime.loopback port.toUInt16))
  pure client

structure ParsedResponse where
  statusCode : Nat
  body : ByteArray

def parseWireResponse (wire : ByteArray) : Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor .post
  match Http.Wire.Decoder.step {} start wire with
  | .error error => throw s!"the served response does not parse: {repr error}"
  | .needMore _ => throw "the served response ended inside its head or body framing"
  | .terminal _ => throw "the served response ended without a parsed status line"
  | .data body next =>
    match next.head? with
    | none => throw "the served response did not deliver a parsed head"
    | some head =>
      match Http.Wire.Decoder.endOfInput next with
      | .terminal _ => pure { statusCode := head.status.code, body := body }
      | .error error =>
        throw s!"the served response body does not complete: {repr error}"
      | _ => throw "the served response body did not reach its terminal state"

def readOutcomeTag (wire : ByteArray) : String :=
  if wire.isEmpty then "eof"
  else
    match parseWireResponse wire with
    | .ok parsed => s!"response:{parsed.statusCode}:{parsed.body.size}"
    | .error _ => s!"unparsed:{wire.size}"

/-! ## Scheduled-branch surfaces -/

def expirySurface : String := "http-server-leanin.h1.scheduled.expiry"

def bytesSurface : String := "http-server-leanin.h1.scheduled.bytes"

def eofSurface : String := "http-server-leanin.h1.scheduled.eof"

def liftioSurface : String := "http-server-leanin.server.liftio.source-throw"

inductive ScheduledRow where
  | expiry
  | bytes
  | eof

def scheduledRequest : ByteArray :=
  "GET /h1-scheduled HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

def scheduledResponseBody : ByteArray :=
  "H1-scheduled-bytes-delivered-0123456789".toUTF8

def scheduledResponseStatus : Nat := 200

def scheduledHandler (recorder : Recorder) :
    HttpServerLeanin.H1.StreamHandler :=
  fun _head _reader writer => do
    (monadLift (recorder.emit .stageEnter "h1.handler" "exchange" "entered" : IO Unit) : VM Unit)
    HttpServerLeanin.H1.respond writer { status := scheduledResponseStatus, reason := "OK" }
      scheduledResponseBody

def serveOneConn (listener : LeanIn.Runtime.Listener) (hooks : LeanIn.Runtime.Hooks)
    (config : HttpServerLeanin.H1.Config) (clock : LeanIn.Runtime.Clock)
    (handler : HttpServerLeanin.H1.StreamHandler) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let conn ← LeanIn.Runtime.Listener.accept listener hooks
  HttpServerLeanin.H1.serveConn config clock conn handler

def listenPort (listener : LeanIn.Runtime.Listener) : IO Nat := do
  let address ← LeanIn.Runtime.Listener.sockName listener
  match address with
  | .v4 bound => pure bound.port.toNat
  | .v6 bound => pure bound.port.toNat

/-- Record the live trace of one scheduled-branch row from a real execution. -/
def recordScheduledRow (row : ScheduledRow) : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let serverExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let armed ← Gate.new
  let baseClock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush serverExecutor)
  let clock := recordingClock baseClock recorder armed
  let config : HttpServerLeanin.H1.Config :=
    { stallTimeout := Std.Time.Millisecond.Offset.ofNat 50 }
  let handler := scheduledHandler recorder
  let wireRef ← IO.mkRef (ByteArray.empty : ByteArray)
  let clientErrorRef ← IO.mkRef (none : Option String)
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
    let port ← listenPort listener
    let clientTask ← IO.asTask (do
        try
          let client ← connectLoopback port
          Gate.wait armed
          match row with
          | .expiry =>
              let _ ← LeanIn.Runtime.HarnessClock.advance hc
              pure ()
          | .bytes =>
              recorder.emit .stageEnter "h1.client" "send" "request"
              Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client scheduledRequest)
          | .eof =>
              recorder.emit .stageEnter "h1.client" "shutdown" "write"
              Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown client)
          let wire ← readToEnd client
          wireRef.set wire
        catch error =>
          clientErrorRef.set (some (toString error))) _root_.Task.Priority.dedicated
    let _ ← LeanIn.Runtime.runOn loop serverExecutor
      (serveOneConn listener hooks config clock handler)
    match ← IO.wait clientTask with
    | .ok () => pure ()
    | .error error => clientErrorRef.set (some (toString error))
  let wire ← wireRef.get
  match ← clientErrorRef.get with
  | some message => throw (IO.userError s!"the check client failed: {message}")
  | none => pure ()
  recorder.emit .stageExit "h1.client" "read" (readOutcomeTag wire)
  match row with
  | .expiry => recorder.snapshot expirySurface
  | .bytes => recorder.snapshot bytesSurface
  | .eof => recorder.snapshot eofSurface

/-! ## IO-throw capture surface -/

def controlTarget : String := "/h1-capture-control"

def throwTarget : String := "/h1-capture-throw"

def controlBody : ByteArray :=
  "H1-capture-control-body-0123456789".toUTF8

def throwErrorMessage : String :=
  "the scripted response body source threw this raw IO error"

def controlRequest : ByteArray :=
  ("GET " ++ controlTarget ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

def throwRequest : ByteArray :=
  ("GET " ++ throwTarget ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

def throwingSource (recorder : Recorder) (error : IO.Error) : BodySource :=
  { length := none, openReader := do
      recorder.emit .stageEnter "h1.source" "openReader" "entered"
      pure { next := do
        recorder.emit .stageEnter "h1.source" "next" "entered"
        recorder.emit .stageExit "h1.source" "next" "threw"
        throw error } }

def captureHandler (controlSource throwingBodySource : BodySource) :
    HttpServerLeanin.SharedHandler (HttpServerLeanin.ServerContext 256) :=
  fun _context request => do
    if request.head.target == controlTarget then
      pure { status := { code := 200 }, body := some controlSource }
    else if request.head.target == throwTarget then
      pure { status := { code := 200 }, body := some throwingBodySource }
    else
      pure { status := { code := 404 } }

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

def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
        return (Except.error (.userError "the route startup wait woke without a state")))

def socketPort (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

def exchangeStd (recorder : Recorder) (port : Nat) (request : ByteArray)
    (sendEvent : Option String) : IO ByteArray := do
  let client ← connectLoopback port
  match sendEvent with
  | some subject => recorder.emit .stageEnter "h1.client" "send" subject
  | none => pure ()
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client request)
  readToEnd client

/-- Record the live trace of the IO-throw capture row from a real execution. -/
def recordCaptureRow : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let thrownError : IO.Error := IO.userError throwErrorMessage
  let controlSource : BodySource :=
    { length := some controlBody.size, openReader := onePieceReader controlBody }
  let throwingBodySource := throwingSource recorder thrownError
  let handler := captureHandler controlSource throwingBodySource
  let announce ← Announce.new
  let clientErrorRef ← IO.mkRef (none : Option String)
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock :=
      LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    let clientTask ← IO.asTask (do
        try
          match ← Announce.wait announce with
          | .error error => throw error
          | .ok address => do
              let port := socketPort address
              let controlWire ← exchangeStd recorder port controlRequest none
              recorder.emit .stageExit "h1.client" "read" (readOutcomeTag controlWire)
              let throwWire ← exchangeStd recorder port throwRequest (some "throw-request")
              recorder.emit .stageExit "h1.client" "read" (readOutcomeTag throwWire)
        catch error =>
          clientErrorRef.set (some (toString error))) _root_.Task.Priority.dedicated
    let served : Except IO.Error Unit ← try
        HttpServerLeanin.serveShared context (LeanIn.Runtime.loopback 0) (some 2)
          (fun address _ => Announce.publish announce address) handler {}
          (fun error => recorder.emit .stageExit "h1.route" "onBodyFailure" (errorTag error))
      catch error => pure (.error error)
    match served with
    | .error error => Announce.fail announce error
    | .ok () => pure ()
    match ← IO.wait clientTask with
    | .ok () => pure ()
    | .error error => clientErrorRef.set (some (toString error))
    executor.stop
  match ← clientErrorRef.get with
  | some message => throw (IO.userError s!"the check client failed: {message}")
  | none => pure ()
  recorder.snapshot liftioSurface

/-! ## The frozen reference traces (recorded from the base bytes) -/

/-- The frozen reference-CPS trace of the scheduled expiry row, recorded from the isolated
base bytes at `e471845` with the same fixture bytes. The event forms are tagged `.reference`;
the paired projection is the recorded crossing order. -/
def expiryReferenceTrace : TracePair.Trace :=
  { surface := expirySurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "h1.clock"
        subject := "stall-deadline"
        outcome := "armed" },
      { form := .reference
        kind := .stageExit
        seam := "h1.clock"
        subject := "stall-deadline"
        outcome := "fired" },
      { form := .reference
        kind := .stageExit
        seam := "h1.client"
        subject := "read"
        outcome := "eof" } ] }

/-- The frozen reference-CPS trace of the scheduled bytes row, recorded from the isolated base
bytes at `e471845` with the same fixture bytes. -/
def bytesReferenceTrace : TracePair.Trace :=
  { surface := bytesSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "h1.clock"
        subject := "stall-deadline"
        outcome := "armed" },
      { form := .reference
        kind := .stageEnter
        seam := "h1.client"
        subject := "send"
        outcome := "request" },
      { form := .reference
        kind := .stageEnter
        seam := "h1.handler"
        subject := "exchange"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "h1.client"
        subject := "read"
        outcome := "response:200:39" } ] }

/-- The frozen reference-CPS trace of the scheduled eof row, recorded from the isolated base
bytes at `e471845` with the same fixture bytes. -/
def eofReferenceTrace : TracePair.Trace :=
  { surface := eofSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "h1.clock"
        subject := "stall-deadline"
        outcome := "armed" },
      { form := .reference
        kind := .stageEnter
        seam := "h1.client"
        subject := "shutdown"
        outcome := "write" },
      { form := .reference
        kind := .stageExit
        seam := "h1.client"
        subject := "read"
        outcome := "eof" } ] }

/-- The frozen reference-CPS trace of the IO-throw capture surface, recorded from the
isolated base bytes at `e471845` with the same fixture bytes. -/
def liftioReferenceTrace : TracePair.Trace :=
  { surface := liftioSurface
    events := [
      { form := .reference
        kind := .stageExit
        seam := "h1.client"
        subject := "read"
        outcome := "response:200:34" },
      { form := .reference
        kind := .stageEnter
        seam := "h1.client"
        subject := "send"
        outcome := "throw-request" },
      { form := .reference
        kind := .stageEnter
        seam := "h1.source"
        subject := "openReader"
        outcome := "entered" },
      { form := .reference
        kind := .stageEnter
        seam := "h1.source"
        subject := "next"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "h1.source"
        subject := "next"
        outcome := "threw" },
      { form := .reference
        kind := .stageExit
        seam := "h1.route"
        subject := "onBodyFailure"
        outcome := "userError:the scripted response body source threw this raw IO error" },
      { form := .reference
        kind := .stageExit
        seam := "h1.client"
        subject := "read"
        outcome := "eof" } ] }

/-- A constructed divergent control for the scheduled bytes surface: the client read outcome
reports status 503 and an empty body instead of the observed response. -/
def bytesDivergentTrace : TracePair.Trace :=
  { surface := bytesSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "h1.clock"
        subject := "stall-deadline"
        outcome := "armed" },
      { form := .reference
        kind := .stageEnter
        seam := "h1.client"
        subject := "send"
        outcome := "request" },
      { form := .reference
        kind := .stageEnter
        seam := "h1.handler"
        subject := "exchange"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "h1.client"
        subject := "read"
        outcome := "response:503:0" } ] }

/-! ## Contract cases -/

def traceRowsForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .machine

def referenceForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .reference

def pairingCase (name : String) (surface : String)
    (recordRow : IO TracePair.Trace) (reference : TracePair.Trace) : IO Bool :=
  runCase name fun failures => do
    let live ← recordRow
    let nonEmpty ← failures.that
      s!"{name}: the live trace records the migrated boundaries' crossings"
      "the live trace has no events"
      (!live.events.isEmpty)
    let machineForm ← failures.that
      s!"{name}: the live trace is emitted in machine form"
      "a live trace event was not emitted in machine form"
      (traceRowsForms live)
    let referenceForm ← failures.that
      s!"{name}: the frozen reference trace is emitted in reference form"
      "a reference trace event was not emitted in reference form"
      (referenceForms reference)
    let referenceNonEmpty ← failures.that
      s!"{name}: the frozen reference trace is non-empty"
      "the frozen reference trace has no events"
      (!reference.events.isEmpty)
    let sameSurface ← failures.eq
      s!"{name}: live and reference traces name the same surface"
      surface live.surface
    let projections ← failures.eq
      s!"{name}: live and reference paired projections agree"
      reference.projection live.projection
    let paired ← failures.eq
      s!"{name}: tracePair reports the live pair paired"
      true (TracePair.tracePair live reference)
    let noDivergence ← failures.eq
      s!"{name}: firstDivergence reports none for the live pair"
      (none : Option TracePair.Divergence)
      (TracePair.firstDivergence live reference)
    pure (nonEmpty && machineForm && referenceForm && referenceNonEmpty && sameSurface
      && projections && paired && noDivergence)

def expiryPairingCase : IO Bool :=
  pairingCase "h1-trace-scheduled-expiry-pairs" expirySurface
    (recordScheduledRow .expiry) expiryReferenceTrace

def bytesPairingCase : IO Bool :=
  pairingCase "h1-trace-scheduled-bytes-pairs" bytesSurface
    (recordScheduledRow .bytes) bytesReferenceTrace

def eofPairingCase : IO Bool :=
  pairingCase "h1-trace-scheduled-eof-pairs" eofSurface
    (recordScheduledRow .eof) eofReferenceTrace

def liftioPairingCase : IO Bool :=
  pairingCase "h1-trace-liftio-throw-pairs" liftioSurface
    recordCaptureRow liftioReferenceTrace

/-- The constructed divergent scheduled-bytes control is reported unpaired at its constructed
read-outcome event. -/
def divergentControlCase : IO Bool :=
  runCase "h1-trace-divergent-rejected" fun failures => do
    let rejected ← failures.eq
      "h1-trace-divergent-rejected: tracePair reports the divergent control unpaired"
      false (TracePair.tracePair bytesReferenceTrace bytesDivergentTrace)
    let divergence ← failures.eq
      "h1-trace-divergent-rejected: firstDivergence names the constructed event"
      (some (TracePair.Divergence.event 3
        { kind := .stageExit
          seam := "h1.client"
          subject := "read"
          outcome := s!"response:200:{scheduledResponseBody.size}" }
        { kind := .stageExit
          seam := "h1.client"
          subject := "read"
          outcome := "response:503:0" }))
      (TracePair.firstDivergence bytesReferenceTrace bytesDivergentTrace)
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
  let expiry ← recordScheduledRow .expiry
  let bytes ← recordScheduledRow .bytes
  let eof ← recordScheduledRow .eof
  let liftio ← recordCaptureRow
  LeanIn.Runtime.Io.stop
  renderTrace "scheduled-expiry" expiry
  renderTrace "scheduled-bytes" bytes
  renderTrace "scheduled-eof" eof
  renderTrace "liftio-throw" liftio
  let nonEmpty := !expiry.events.isEmpty && !bytes.events.isEmpty && !eof.events.isEmpty
    && !liftio.events.isEmpty
  IO.println s!"FIXTURE-WORKS nonEmpty={nonEmpty}"
  pure (if nonEmpty then 0 else 1)

def runContract : IO UInt32 := do
  let expiry ← expiryPairingCase
  let bytes ← bytesPairingCase
  let eof ← eofPairingCase
  let liftio ← liftioPairingCase
  let divergent ← divergentControlCase
  pure (if expiry && bytes && eof && liftio && divergent then 0 else 1)

end H1TraceContract

def main (args : List String) : IO UInt32 :=
  match args with
  | ["--emit-trace"] => H1TraceContract.emitTraces
  | _ => H1TraceContract.runContract

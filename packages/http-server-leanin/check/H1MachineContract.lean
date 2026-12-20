/-
  Machine-seam contract: the scheduled `recvTimed` branch at the public H1 route over
  check-owned loopback sockets under a non-swept harness clock, and the `Server.liftIO`
  IO-exception capture at the public buffered server route.

  Actor: a Lean caller driving the public `HttpServerLeanin.H1.serveConn` route on a
  caller-owned loop with a non-swept `HarnessClock` and a caller-supplied `StreamHandler`, and
  a Lean caller driving the public `HttpServerLeanin.serveH1SinglePinnedBuffered` route with a scripted
  throwing response body source.

  Boundary: the scheduled-branch outcomes at the public H1 route — deadline expiry closes the
  connection with no response, bytes deliver the handler's response, and end of stream closes
  the connection — read by a check-owned loopback client; and the response body source's
  `openReader`/`next` callbacks at the public buffered route, whose thrown `IO.Error` becomes
  the route's contained per-connection failure with the peer observing the close and no
  exception escaping the carrier.

  Given: one executor and carrier loop for the server, a check-owned loopback client, a
  harness clock (swept := false) wrapped to record its arm and fire, and for the capture row
  a control source followed by a source whose `next` throws a fixed `IO.Error`.

  When: the scheduled rows each accept one loopback connection through
  `HttpServerLeanin.H1.serveConn`: the expiry row lets the harness clock advance to the
  stall deadline with no request bytes; the bytes row sends one complete request after the
  deadline is armed; the eof row shuts down the client's write side after the deadline is
  armed. The capture row sends a control request and then the throwing request on two
  connections through `HttpServerLeanin.serveH1SinglePinnedBuffered`.

  Then: expiry leaves zero response bytes and one clock fire; bytes yield the handler's
  returned status and body; eof leaves zero response bytes; the capture row's control
  response carries the control source's bytes, the throwing connection carries zero response
  bytes, the route result stays `.ok ()`, and `onBodyFailure` received exactly the thrown
  `IO.Error`.

  Why: this contract pins the scheduled-branch parity and the IO-exception-to-error-value
  capture on the machine composition. Close-refusal typed texts and the uncaught-VM-raise
  path are private-only and are not pinned here.

  Run from the package directory:
    lake build http-server-leanin-h1-machine-contract &&
    lake exe http-server-leanin-h1-machine-contract
-/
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

namespace H1MachineContract

/-! ## Reporting -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEq (label : String) (expected actual : Nat) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {expected}, got {actual}"
    pure false

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

def checkThat (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label detail
    pure false

/-- A `userError` and its text, or a rendered non-user error. -/
def sameError (expected actual : IO.Error) : Bool :=
  match expected, actual with
  | .userError wanted, .userError got => wanted == got
  | _, _ => false

def errorTag : IO.Error → String
  | .userError message => "userError:" ++ message
  | error => "other:" ++ toString error

def describeRouteOutcome : Except IO.Error Unit → String
  | .ok () => "ok"
  | .error error => "error:" ++ errorTag error

/-! ## Shared loopback client helpers -/

/-- Read every byte the server sends until the connection ends. -/
def readToEnd (client : Std.Async.TCP.Socket.Client) : IO ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 65536) with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-- Connect one loopback client to the announced port. -/
def connectLoopback (port : Nat) : IO Std.Async.TCP.Socket.Client := do
  let client ← Std.Async.TCP.Socket.Client.mk
  Std.Async.Async.block
    (Std.Async.TCP.Socket.Client.connect client (LeanIn.Runtime.loopback port.toUInt16))
  pure client

/-- Parse the wire response with the shared decoder. -/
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

/-! ## Recording fixtures -/

/-- The ordered crossing log at the check-owned boundaries. -/
abbrev Log := IO.Ref (Array String)

def record (log : Log) (tag : String) : IO Unit :=
  log.modify fun tags => tags.push tag

/-- A one-shot signal from the server's clock arm to the client task. -/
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
def recordingClock (base : LeanIn.Runtime.Clock) (log : Log) (armed : Gate) :
    LeanIn.Runtime.Clock :=
  { base with
    schedule := fun delay cancel fire => do
      record log "clock-armed"
      base.schedule delay cancel (do
        record log "clock-fired"
        fire)
      armed.signal }

/-! ## Scheduled-branch rows at the public H1 route -/

inductive ScheduledRow where
  | expiry
  | bytes
  | eof

def scheduledRequest : ByteArray :=
  "GET /h1-scheduled HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

def scheduledResponseBody : ByteArray :=
  "H1-scheduled-bytes-delivered-0123456789".toUTF8

def scheduledResponseStatus : Nat := 200

/-- The caller-supplied streaming handler: records its invocation and answers with the fixed
status and body. -/
def scheduledHandler (invocations : Log) :
    HttpServerLeanin.H1.StreamHandler :=
  fun head _reader writer => do
    (monadLift (record invocations head.targetString : IO Unit) : VM Unit)
    HttpServerLeanin.H1.respond writer { status := scheduledResponseStatus, reason := "OK" }
      scheduledResponseBody

/-- Accept one connection on the listener and run the public H1 route over it. -/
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

/-- Run one scheduled-branch row: the server accepts one connection and runs the public H1
route with the recording non-swept harness clock while a dedicated loopback client drives the
request side. -/
def runScheduledRow (row : ScheduledRow) :
    IO (Except IO.Error Unit × ByteArray × Array String × Array String) := do
  let serverExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let log ← IO.mkRef (#[] : Array String)
  let armed ← Gate.new
  let invocations ← IO.mkRef (#[] : Array String)
  let baseClock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush serverExecutor)
  let clock := recordingClock baseClock log armed
  let config : HttpServerLeanin.H1.Config :=
    { stallTimeout := Std.Time.Millisecond.Offset.ofNat 50 }
  let handler := scheduledHandler invocations
  let resultRef ← IO.mkRef (Except.ok () : Except IO.Error Unit)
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
              record log "client-send-request"
              Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client scheduledRequest)
          | .eof =>
              record log "client-shutdown"
              Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown client)
          let wire ← readToEnd client
          wireRef.set wire
        catch error =>
          clientErrorRef.set (some (toString error))) _root_.Task.Priority.dedicated
    let served ← LeanIn.Runtime.runOn loop serverExecutor
      (serveOneConn listener hooks config clock handler)
    resultRef.set served
    match ← IO.wait clientTask with
    | .ok () => pure ()
    | .error error => clientErrorRef.set (some (toString error))
  let wire ← wireRef.get
  let invocationsSeen ← invocations.get
  let tags ← log.get
  let clientError ← clientErrorRef.get
  let outcome := ← resultRef.get
  match clientError with
  | some message =>
      pure (.error (.userError s!"the check client failed: {message}"), wire, invocationsSeen, tags)
  | none => pure (outcome, wire, invocationsSeen, tags)

/-- The scheduled expiry row: the harness clock's fire wins the stall read; the route closes
the connection with no response and the client reads end of stream. -/
def expiryRow : IO Bool := do
  let (served, wire, invocations, tags) ← runScheduledRow .expiry
  let serverOk ← checkThat
    "h1-machine-expiry: the public H1 route completes its connection normally"
    s!"the route failed: {describeRouteOutcome served}"
    (match served with | .ok () => true | .error _ => false)
  let noResponse ← checkEqBytes
    "h1-machine-expiry: the deadline expiry closes the connection with no response bytes"
    ByteArray.empty wire
  let fired ← checkEq
    "h1-machine-expiry: the harness clock fired its stall deadline once"
    1 (tags.count "clock-fired")
  let noHandler ← checkEq
    "h1-machine-expiry: the handler ran no request on the expired connection"
    0 invocations.size
  pure (serverOk && noResponse && fired && noHandler)

/-- The scheduled bytes row: a complete request read through the scheduled branch delivers
the handler's returned status and body; the deadline never fires. -/
def bytesRow : IO Bool := do
  let (served, wire, invocations, tags) ← runScheduledRow .bytes
  let serverOk ← checkThat
    "h1-machine-bytes: the public H1 route completes its connection normally"
    s!"the route failed: {describeRouteOutcome served}"
    (match served with | .ok () => true | .error _ => false)
  let handlerOk ← checkEq
    "h1-machine-bytes: the handler ran once for the request"
    1 invocations.size
  let targetOk ← checkThat
    "h1-machine-bytes: the handler ran for the client's request target"
    s!"the handler ran for {reprStr invocations}"
    (invocations == #["/h1-scheduled"])
  let fired ← checkEq
    "h1-machine-bytes: the read completing with bytes left the stall deadline unfired"
    0 (tags.count "clock-fired")
  match parseWireResponse wire with
  | .error detail => do
      reportFailure "h1-machine-bytes: the served response parses" detail
      pure false
  | .ok parsed => do
      let statusOk ← checkEq
        "h1-machine-bytes: the parsed status is the status the handler returned"
        scheduledResponseStatus parsed.statusCode
      let bodyOk ← checkEqBytes
        "h1-machine-bytes: the parsed body is the bytes the handler returned"
        scheduledResponseBody parsed.body
      pure (serverOk && handlerOk && targetOk && fired && statusOk && bodyOk)

/-- The scheduled eof row: the peer's write-side shutdown is end of stream on an incomplete
head; the route closes the connection with no response and runs no handler. -/
def eofRow : IO Bool := do
  let (served, wire, invocations, tags) ← runScheduledRow .eof
  let serverOk ← checkThat
    "h1-machine-eof: the public H1 route completes its connection normally"
    s!"the route failed: {describeRouteOutcome served}"
    (match served with | .ok () => true | .error _ => false)
  let noResponse ← checkEqBytes
    "h1-machine-eof: end of stream closes the connection with no response bytes"
    ByteArray.empty wire
  let fired ← checkEq
    "h1-machine-eof: the end-of-stream read left the stall deadline unfired"
    0 (tags.count "clock-fired")
  let noHandler ← checkEq
    "h1-machine-eof: the handler ran no request on the closed connection"
    0 invocations.size
  pure (serverOk && noResponse && fired && noHandler)

/-! ## IO-throw capture row at the public buffered server route -/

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

/-- A finite one-piece source whose reader yields the bytes once and then reports the end. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

/-- A response body source whose `next` records its callback entry and throws a fixed
`IO.Error`. -/
def throwingSource (log : Log) (error : IO.Error) : BodySource :=
  { length := none, openReader := do
      record log "source-open-entered"
      pure { next := do
        record log "source-next-entered"
        record log "source-next-threw"
        throw error } }

/-- The buffered route's handler: the control target answers with the finite control source;
the throw target answers with the throwing source. -/
def captureHandler (controlSource throwingBodySource : BodySource) :
    HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
  fun _context request => do
    if request.head.target == controlTarget then
      pure { status := { code := 200 }, body := some controlSource }
    else if request.head.target == throwTarget then
      pure { status := { code := 200 }, body := some throwingBodySource }
    else
      pure { status := { code := 404 } }

/-- The announced route address, or the route's own failure before it announced. -/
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

/-- One connection and one request that ends the connection: connect, send, read to EOF. -/
def exchangeStd (port : Nat) (request : ByteArray) : IO ByteArray := do
  let client ← connectLoopback port
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client request)
  readToEnd client

def runCaptureRow :
    IO (Except IO.Error Unit × ByteArray × ByteArray × Array IO.Error × Array String) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let log ← IO.mkRef (#[] : Array String)
  let bodyFailures ← IO.mkRef (#[] : Array IO.Error)
  let thrownError : IO.Error := IO.userError throwErrorMessage
  let controlSource : BodySource :=
    { length := some controlBody.size, openReader := onePieceReader controlBody }
  let throwingBodySource := throwingSource log thrownError
  let handler := captureHandler controlSource throwingBodySource
  let announce ← Announce.new
  let controlWireRef ← IO.mkRef ByteArray.empty
  let throwWireRef ← IO.mkRef ByteArray.empty
  let clientErrorRef ← IO.mkRef (none : Option String)
  let servedRef ← IO.mkRef (Except.ok () : Except IO.Error Unit)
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
              let controlWire ← exchangeStd port controlRequest
              record log (s!"client-read-control:{controlWire.size}")
              controlWireRef.set controlWire
              let throwWire ← exchangeStd port throwRequest
              throwWireRef.set throwWire
              record log "client-read-throw-eof"
        catch error =>
          clientErrorRef.set (some (toString error))) _root_.Task.Priority.dedicated
    let served : Except IO.Error Unit ← try
        HttpServerLeanin.serveH1SinglePinnedBuffered context (LeanIn.Runtime.loopback 0) (some 2)
          (fun address _ => Announce.publish announce address) handler {}
          (fun error => do
            record log ("route-onBodyFailure:" ++ errorTag error)
            bodyFailures.modify fun errors => errors.push error)
      catch error => pure (.error error)
    servedRef.set served
    match served with
    | .error error => Announce.fail announce error
    | .ok () => pure ()
    match ← IO.wait clientTask with
    | .ok () => pure ()
    | .error error => clientErrorRef.set (some (toString error))
    executor.stop
  let served ← servedRef.get
  let controlWire ← controlWireRef.get
  let throwWire ← throwWireRef.get
  let failures ← bodyFailures.get
  let tags ← log.get
  match ← clientErrorRef.get with
  | some message =>
      pure (.error (.userError s!"the check client failed: {message}"), controlWire, throwWire,
        failures, tags)
  | none => pure (served, controlWire, throwWire, failures, tags)

def captureRow : IO Bool := do
  let (served, controlWire, throwWire, failures, _tags) ← runCaptureRow
  let routeOk ← checkThat
    "h1-machine-capture: the buffered route contains the IO throw and returns normally"
    s!"the route failed: {describeRouteOutcome served}"
    (match served with | .ok () => true | .error _ => false)
  match parseWireResponse controlWire with
  | .error detail => do
      reportFailure "h1-machine-capture: the control response parses" detail
      pure false
  | .ok parsed => do
      let controlStatusOk ← checkEq
        "h1-machine-capture: the control response status is the control handler's status"
        200 parsed.statusCode
      let controlBodyOk ← checkEqBytes
        "h1-machine-capture: the control response body is the control source's bytes"
        controlBody parsed.body
      let noResponse ← checkEqBytes
        "h1-machine-capture: the throwing connection closes with no response bytes"
        ByteArray.empty throwWire
      let failureCount ← checkEq
        "h1-machine-capture: the route reported exactly one contained connection failure"
        1 failures.size
      let failureValue ← checkThat
        "h1-machine-capture: the contained failure is the exact IO.Error the source threw"
        (match failures.toList with
         | [] => "the route reported no failure"
         | [error] =>
             if sameError (IO.userError throwErrorMessage) error then
               "the contained failure differs from the thrown IO.Error"
             else
               s!"the route reported {errorTag error}"
         | error :: _ =>
             s!"the route reported {failures.size} failures, first {errorTag error}")
        (match failures.toList with
         | [error] => sameError (IO.userError throwErrorMessage) error
         | _ => false)
      pure (routeOk && controlStatusOk && controlBodyOk && noResponse && failureCount
        && failureValue)

/-! ## Entry -/

def run : IO UInt32 := do
  let mut ok := true
  ok := (← expiryRow) && ok
  ok := (← bytesRow) && ok
  ok := (← eofRow) && ok
  ok := (← captureRow) && ok
  LeanIn.Runtime.Io.stop
  if ok then do
    IO.println "http-server-leanin H1 machine contract: all assertions passed"
    pure 0
  else do
    IO.println "http-server-leanin H1 machine contract: at least one assertion failed"
    pure 1

end H1MachineContract

def main : IO UInt32 := H1MachineContract.run

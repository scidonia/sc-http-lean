/-
  The server-shell real-execution trace contract.

  The actor is this contract executable on a caller-owned carrier loop with its own executor
  and `ServerContext`, driving the public `HttpServerLeanin.serveShared` route with a
  check-owned loopback TCP client, a check-owned scripted `SharedHandler`, and an
  `onBodyFailure` register; and driving the public `HttpServerLeanin.serveDispatchedWithReport`
  route with `DispatchSelection.mailbox`, public `RequestMailbox`, `DispatchOptions` and
  `DispatchReport`, and a check-owned scripted `MailboxHandler` with check-owned gates and an
  `onHandlerFailure` register.

  The boundary is the public wire bytes, parsed responses and read-to-end EOF seen by the
  check-owned loopback client; the public route results and reports; and the check-owned handler
  and failure-callback registers. No internal adapter call, private request state, external
  network, peer process, or live clock is involved.

  Each row records the ordered crossings at those boundaries and pairs the live trace with the
  frozen reference trace recorded from the base bytes with the same fixture bytes under
  `TracePair.tracePair`, with `firstDivergence = none`. A constructed divergent control removing
  one event from a frozen reference trace is rejected at its exact index and operands.

  `--emit-trace` runs the same recording fixtures and prints the live traces, so the reference
  traces can be captured from an isolated base copy.
-/
import TracePair
import SuiteReport
import Http.H1
import Http.Server
import Http.Session.Pool
import Http.Wire
import HttpServerLeanin
import HttpServerLeanin.Dispatch
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import TransportLeanin.Config
import TransportLeanin.Pool
import Std.Sync.Mutex

open Http
open Http.Server
open HttpServerLeanin
open HttpServerLeanin.Dispatch
open SuiteReport

namespace ServerShellTraceContract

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

/-- The server-shells trace surface. -/
def serverShellSurface : String := "http-server-leanin.server.shells"

def errorMessage : IO.Error → String
  | .userError message => message
  | other => toString other

def bodyText (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => text
  | none => describeBytes bytes

/-! ## Check-owned state and gates -/

structure CheckState where
  entries : List String := []
  completed : List String := []
  handlerFailures : List String := []
  bodyFailureCallbacks : List String := []
  handlerFailureCallbacks : List String := []
  cancelObserved : Bool := false
  deriving Repr

structure CheckSync where
  state : Std.Mutex CheckState
  cv : Std.Condvar

def CheckSync.new : IO CheckSync := do
  let state ← Std.Mutex.new ({} : CheckState)
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def CheckSync.update (sync : CheckSync) (change : CheckState → CheckState) : IO Unit := do
  sync.state.atomically do
    set (change (← get))
    sync.cv.notifyAll

def CheckSync.recordEntry (sync : CheckSync) (target : String) : IO Unit :=
  sync.update fun state => { state with entries := state.entries ++ [target] }

def CheckSync.recordCompleted (sync : CheckSync) (target : String) : IO Unit :=
  sync.update fun state => { state with completed := state.completed ++ [target] }

def CheckSync.recordHandlerFailure (sync : CheckSync) (message : String) : IO Unit :=
  sync.update fun state =>
    { state with handlerFailures := state.handlerFailures ++ [message] }

def CheckSync.recordBodyFailureCallback (sync : CheckSync) (message : String) : IO Unit :=
  sync.update fun state =>
    { state with bodyFailureCallbacks := state.bodyFailureCallbacks ++ [message] }

def CheckSync.recordHandlerFailureCallback (sync : CheckSync) (message : String) : IO Unit :=
  sync.update fun state =>
    { state with handlerFailureCallbacks := state.handlerFailureCallbacks ++ [message] }

def CheckSync.recordCancelObserved (sync : CheckSync) : IO Unit :=
  sync.update fun state => { state with cancelObserved := true }

def CheckSync.waitUntil (sync : CheckSync) (predicate : CheckState → Bool) : IO Unit :=
  sync.state.atomicallyOnce sync.cv
    (pred := do return (predicate (← get)))
    (k := do return ())

def CheckSync.waitEntry (sync : CheckSync) (target : String) : IO Unit :=
  sync.waitUntil fun state => state.entries.any fun entry => entry == target

def CheckSync.snapshot (sync : CheckSync) : IO CheckState :=
  sync.state.atomically do pure (← get)

/-! ## In-memory bodies and EAsync lifts -/

/-- A finite, in-memory body source: its reader yields the one piece and then reports the end.
Each `openReader` starts a fresh cursor, so opening the source does not consume the body. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

def liftCheck {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  monadLift action

/-! ## Fixture bytes, paths and scripted responses -/

def sharedFailTarget : String := "/shared/fail"
def sharedOkTarget : String := "/shared/ok"
def mailboxCancelTarget : String := "/mailbox/cancel"
def mailboxFailTarget : String := "/mailbox/fail"
def mailboxOkTarget : String := "/mailbox/ok"

def sharedHandlerFailureMessage : String := "shared handler failed"
def sharedCallbackFailureMessage : String := "shared callback failed"
def mailboxHandlerFailureMessage : String := "mailbox handler failed"

def sharedOkBody : ByteArray := "shared-ok".toUTF8
def mailboxOkBody : ByteArray := "mailbox-ok".toUTF8

def okResponse (body : ByteArray) : Http.Server.Response :=
  { status := { code := 200 }, headers := #[], body := some (finiteSource body) }

/-! ## Wire responses and the loopback client -/

structure ParsedResponse where
  statusCode : Nat
  headers : Array Header
  body : ByteArray

/-- Parse one whole response wire, as read to connection close. -/
def parseWireResponse (wire : ByteArray) : Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor .get
  match Http.Wire.Decoder.step {} start wire with
  | .error error => throw s!"the served response does not parse: {repr error}"
  | .needMore _ => throw "the served response ended inside its head or body framing"
  | .terminal _ => throw "the served response ended without a parsed status line"
  | .data body next =>
    match next.head? with
    | none => throw "the served response did not deliver a parsed head"
    | some head =>
      match Http.Wire.Decoder.endOfInput next with
      | .terminal _ =>
        pure { statusCode := head.status.code, headers := head.headers, body := body }
      | .error error =>
        throw s!"the served response body does not complete: {repr error}"
      | _ => throw "the served response body did not reach its terminal state"

/-- Send one request and read exactly one framed response from an open connection, stopping at
its decoder-reported end so the next request is never written over a half-parsed response. -/
partial def readResponseLoop (client : LeanIn.Net.Tcp.Client)
    (state : Http.Wire.DecoderState) (body : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Except String ParsedResponse) := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      pure (.ok (← LeanIn.Net.Tcp.recv client 65536))
    catch error => pure (.error error)
  match incoming with
  | .error error =>
      pure (.error s!"the receive failed before a complete response: {error}")
  | .ok none =>
      pure (.error "the peer closed before a complete response arrived")
  | .ok (some bytes) =>
    match Http.Wire.Decoder.step {} state bytes with
    | .error error =>
        pure (.error s!"the served response does not parse: {repr error}")
    | .terminal _ =>
        pure (.error "the decoder reached a terminal state before a response completed")
    | .needMore next =>
        readResponseLoop client next body
    | .data chunk next =>
        let body := body ++ chunk
        match next.phase with
        | .complete =>
            match next.head? with
            | none => pure (.error "the served response did not deliver a parsed head")
            | some head =>
                pure (.ok
                  { statusCode := head.status.code
                    headers := head.headers
                    body := body })
        | _ =>
            readResponseLoop client next body

/-- Read a connection to its end, returning every byte the peer wrote. -/
partial def readUntilEnd (client : LeanIn.Net.Tcp.Client) (acc : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Except String ByteArray) := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      pure (.ok (← LeanIn.Net.Tcp.recv client 65536))
    catch error => pure (.error error)
  match incoming with
  | .error error =>
      pure (.error s!"the receive failed before end of stream: {error}")
  | .ok none => pure (.ok acc)
  | .ok (some bytes) => readUntilEnd client (acc ++ bytes)

def getRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

def closeRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

def liftNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

def connectPort (port : Nat) : LeanIn.Task.EAsync IO.Error LeanIn.Net.Tcp.Client := do
  liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))

def sendRequest (client : LeanIn.Net.Tcp.Client) (requestBytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  LeanIn.Net.Tcp.send client requestBytes

def sendThenRead (client : LeanIn.Net.Tcp.Client) (method : Http.Method)
    (requestBytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Except String ParsedResponse) := do
  sendRequest client requestBytes
  readResponseLoop client (Http.Wire.DecoderState.initialFor method) ByteArray.empty

def closeClientQuietly (client : LeanIn.Net.Tcp.Client) : LeanIn.Task.EAsync IO.Error Unit := do
  let closed : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.close client
      pure (.ok ())
    catch _ => pure (.ok ())
  match closed with
  | .ok () => pure ()
  | .error error => throw error

/-- Read every byte the server sends until the connection ends. -/
def readToEnd (client : LeanIn.Net.Tcp.Client) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-- One connection and one request: connect, send the request, and read until close. -/
def exchangeClose (port : Nat) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send client request
  readToEnd client

/-! ## Route startup and drivers -/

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

def Announce.earlyCompletionMessage : String :=
  "the route terminated before publishing its bound address"

def Announce.earlyCompletionError : IO.Error := .userError Announce.earlyCompletionMessage

def Announce.watch (announce : Announce)
    (server : _root_.Task (Except IO.Error Unit)) : IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait server with
      | .ok () => Announce.fail announce Announce.earlyCompletionError
      | .error error => Announce.fail announce error)
    _root_.Task.Priority.dedicated
  pure ()

def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
        return (Except.error (.userError "the route startup wait woke without a state")))

def portOfAddress (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

structure CarrierRunner where
  run : ∀ {α : Type}, LeanIn.Task.EAsync IO.Error α → IO (Except IO.Error α)
  push : LeanIn.Task.Item → BaseIO Unit

def CarrierRunner.runOrThrow {α : Type} (runner : CarrierRunner)
    (action : LeanIn.Task.EAsync IO.Error α) : IO α := do
  match ← runner.run action with
  | .ok value => pure value
  | .error error => throw error

/-- What one dispatched route run returned: the check driver's outcome, the route's own serving
result and its observational teardown report. -/
structure RouteRunResult (α : Type) where
  client : Except IO.Error α
  served : Except IO.Error Unit
  report : Option DispatchReport

def readServed (servedRef : IO.Ref (Option (Except IO.Error Unit))) :
    IO (Except IO.Error Unit) := do
  match ← servedRef.get with
  | some outcome => pure outcome
  | none => pure (.error (.userError "the dispatch route returned no serving result"))

/-- Serve `handler` through `serveShared` on a caller-owned loop and drive `drive` against the
announced address on a separate carrier loop. Both outcomes are returned. -/
def withServedSharedRoute {α : Type} (connections : Nat)
    (handler : SharedHandler (ServerContext 256))
    (onBodyFailure : IO.Error → IO Unit)
    (drive : Nat → CarrierRunner → IO α) :
    IO (Except IO.Error α × Except IO.Error Unit) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
      (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    let clientTask ← IO.asTask (do
        match ← Announce.wait announce with
        | .error error => throw error
        | .ok address => do
            let port := portOfAddress address
            LeanIn.Runtime.withCarrierLoop fun clientLoop => do
              let runner : CarrierRunner :=
                { run := fun action => LeanIn.Runtime.runOn clientLoop clientExecutor action
                  push := LeanIn.Runtime.sharedPush executor }
              let result : Except IO.Error α ← try
                  pure (.ok (← drive port runner))
                catch error => pure (.error error)
              clientExecutor.stop
              match result with
              | .ok value => pure value
              | .error error => do
                  let retire : LeanIn.Task.EAsync IO.Error Unit := do
                    for _ in List.range connections do
                      let attempt : LeanIn.Task.EAsync IO.Error Unit := do
                        let probe ← liftNet
                          (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
                        LeanIn.Net.Tcp.close probe
                      let _ : Except IO.Error Unit ← try
                          attempt
                          pure (.ok ())
                        catch error => pure (.error error)
                      pure ()
                  try
                    let _ ← LeanIn.Runtime.runOn clientLoop clientExecutor retire
                    pure ()
                  catch _ => pure ()
                  throw error)
      _root_.Task.Priority.dedicated
    let served : Except IO.Error Unit ← try
        HttpServerLeanin.serveShared context (LeanIn.Runtime.loopback 0) (some connections)
          (fun address _ => Announce.publish announce address) handler {} onBodyFailure
      catch error => pure (.error error)
    match served with
    | .error error => Announce.fail announce error
    | .ok () => pure ()
    let outcome : Except IO.Error α ← match ← IO.wait clientTask with
      | .ok value => pure (.ok value)
      | .error error => pure (.error error)
    executor.stop
    pure (outcome, served)

/-- Serve `selection` through `serveDispatchedWithReport` on `executor` with the given options
and connection bound, and drive `drive` against its published address on the check's own carrier
loop and client executor. -/
def withReportRoute {α : Type} (executor : LeanIn.Runtime.Executor 256)
    (p connections : Nat) (selection : DispatchSelection Unit) (options : DispatchOptions)
    (drive : Nat → CarrierRunner → IO α) : IO (RouteRunResult α) := do
  let announce ← Announce.new
  let servedRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let reportRef ← IO.mkRef (none : Option DispatchReport)
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome, report) ←
        HttpServerLeanin.serveDispatchedWithReport executor () p
          (LeanIn.Runtime.loopback 0) selection (options := options)
          (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
      reportRef.set (some report)
      servedRef.set (some outcome)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error =>
      pure { client := .error error, served := .error error, report := none }
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun clientLoop => do
        let runner : CarrierRunner :=
          { run := fun action => LeanIn.Runtime.runOn clientLoop clientExecutor action
            push := LeanIn.Runtime.sharedPush executor }
        let result : Except IO.Error α ← try
            let value ← drive port runner
            pure (.ok value)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      match outcome with
      | .error error => do
          executor.stop
          let _ ← IO.wait server
          let finished ← IO.hasFinished server
          let report ← reportRef.get
          if finished then do
            let served ← readServed servedRef
            LeanIn.Runtime.Io.stop
            pure { client := .error error, served := served, report := report }
          else
            pure { client := .error error,
                   served := .error
                     (.userError "the dispatch route task had not finished after the client error"),
                   report := report }
      | .ok value => do
          let served ← match ← IO.wait server with
            | .ok () => readServed servedRef
            | .error error => pure (.error error)
          let report ← reportRef.get
          LeanIn.Runtime.Io.stop
          pure { client := .ok value, served := served, report := report }

/-! ## Outcome descriptions for trace events -/

def servedOutcomeTag : Except IO.Error Unit → String
  | .ok () => "ok"
  | .error error => s!"error:{errorMessage error}"

def stepTag : TeardownStep → String
  | .stopAccepting => "stopAccepting"
  | .drainHandlers => "drainHandlers"
  | .closeMailboxes => "closeMailboxes"
  | .closeBlockingPool => "closeBlockingPool"
  | .waitConnections => "waitConnections"

def closeOutcomeTag : CloseOutcome → String
  | .closed => "closed"
  | .handlerFailed error => s!"handlerFailed:{errorMessage error}"
  | .timedOut => "timedOut"
  | .aborted => "aborted"
  | .stepFailed step error => s!"stepFailed:{stepTag step}:{errorMessage error}"

def handlerCountsTag (counts : HandlerCounts) : String :=
  s!"completed={counts.completed}:failed={counts.failed}:\
cancelledBeforeStart={counts.cancelledBeforeStart}:\
cancelledRunning={counts.cancelledRunning}:refused={counts.refused}"

def reportOutcomeTag : Option DispatchReport → String
  | none => "none"
  | some report =>
      s!"outcome={closeOutcomeTag report.outcome}:\
handlers={handlerCountsTag report.handlerOutcomes}:\
accepted={report.group.accepted}:settled={report.group.settled}"

/-! ## Row 1: contained serveShared failure and continued service -/

structure SharedContainedClient where
  failEof : ByteArray
  okResponse : Except String ParsedResponse

structure SharedContainedObservation where
  trace : TracePair.Trace
  entries : List String
  completed : List String
  handlerFailures : List String
  bodyFailureCallbacks : List String
  failEof : ByteArray
  okResponse : Except String ParsedResponse
  served : Except IO.Error Unit

def recordSharedContainedRow : IO SharedContainedObservation := do
  let recorder ← Recorder.new .machine
  let sync ← CheckSync.new
  let failureGate ← (IO.Promise.new : IO (IO.Promise Unit))
  let handler : SharedHandler (ServerContext 256) := fun _ request =>
    let target := request.head.target
    if target == sharedFailTarget then do
      liftCheck (recorder.emit .stageEnter "shared.handler" "fail" "entered")
      liftCheck (sync.recordEntry target)
      liftCheck (recorder.emit .stageExit "shared.handler" "fail" "failed")
      liftCheck (sync.recordHandlerFailure sharedHandlerFailureMessage)
      throw (.userError sharedHandlerFailureMessage)
    else if target == sharedOkTarget then do
      liftCheck (recorder.emit .stageEnter "shared.handler" "ok" "entered")
      liftCheck (sync.recordEntry target)
      liftCheck (sync.recordCompleted target)
      liftCheck (recorder.emit .stageExit "shared.handler" "ok" "completed")
      pure (okResponse sharedOkBody)
    else
      throw (.userError s!"unexpected shared target {target}")
  let onBodyFailure (error : IO.Error) : IO Unit := do
    recorder.emit .stageEnter "shared.callback" "onBodyFailure" (errorMessage error)
    sync.recordBodyFailureCallback (errorMessage error)
    IO.Promise.resolve () failureGate
  let drive (port : Nat) (runner : CarrierRunner) : IO SharedContainedClient := do
    let failEof ← runner.runOrThrow
      (exchangeClose port (closeRequest sharedFailTarget))
    let _ ← IO.wait failureGate.result?
    let failTag := if failEof.isEmpty then "empty" else s!"bytes:{failEof.size}"
    recorder.emit .stageExit "shared.client" "fail-eof" failTag
    let okWire ← runner.runOrThrow
      (exchangeClose port (closeRequest sharedOkTarget))
    let okResponse := parseWireResponse okWire
    let okTag := match okResponse with
      | .ok parsed => s!"status={parsed.statusCode}:body={bodyText parsed.body}"
      | .error _ => "parse-error"
    recorder.emit .stageExit "shared.client" "ok" okTag
    pure { failEof := failEof, okResponse := okResponse }
  let result ← withServedSharedRoute 2 handler onBodyFailure drive
  match result.1 with
  | .error error =>
      throw (IO.userError s!"the serveShared contained-failure client failed: {error}")
  | .ok clientObs => do
      recorder.emit .stageExit "shared.route" "serveShared" (servedOutcomeTag result.2)
      let trace ← recorder.snapshot serverShellSurface
      let state ← sync.snapshot
      pure { trace := trace
             entries := state.entries
             completed := state.completed
             handlerFailures := state.handlerFailures
             bodyFailureCallbacks := state.bodyFailureCallbacks
             failEof := clientObs.failEof
             okResponse := clientObs.okResponse
             served := result.2 }

/-! ## Row 2: a serveShared callback failure is the route error -/

structure SharedCallbackObservation where
  trace : TracePair.Trace
  entries : List String
  completed : List String
  handlerFailures : List String
  bodyFailureCallbacks : List String
  eof : ByteArray
  served : Except IO.Error Unit

def recordSharedCallbackRow : IO SharedCallbackObservation := do
  let recorder ← Recorder.new .machine
  let sync ← CheckSync.new
  let callbackGate ← (IO.Promise.new : IO (IO.Promise Unit))
  let handler : SharedHandler (ServerContext 256) := fun _ request =>
    let target := request.head.target
    if target == sharedFailTarget then do
      liftCheck (recorder.emit .stageEnter "shared.handler" "fail" "entered")
      liftCheck (sync.recordEntry target)
      liftCheck (recorder.emit .stageExit "shared.handler" "fail" "failed")
      liftCheck (sync.recordHandlerFailure sharedHandlerFailureMessage)
      throw (.userError sharedHandlerFailureMessage)
    else
      throw (.userError s!"unexpected shared target {target}")
  let onBodyFailure (error : IO.Error) : IO Unit := do
    recorder.emit .stageEnter "shared.callback" "onBodyFailure" (errorMessage error)
    sync.recordBodyFailureCallback (errorMessage error)
    IO.Promise.resolve () callbackGate
    throw (.userError sharedCallbackFailureMessage)
  let drive (port : Nat) (runner : CarrierRunner) : IO ByteArray := do
    let eof ← runner.runOrThrow (exchangeClose port (closeRequest sharedFailTarget))
    let _ ← IO.wait callbackGate.result?
    let eofTag := if eof.isEmpty then "empty" else s!"bytes:{eof.size}"
    recorder.emit .stageExit "shared.client" "fail-eof" eofTag
    pure eof
  let result ← withServedSharedRoute 1 handler onBodyFailure drive
  match result.1 with
  | .error error =>
      throw (IO.userError s!"the serveShared callback-error client failed: {error}")
  | .ok eof => do
      recorder.emit .stageExit "shared.route" "serveShared" (servedOutcomeTag result.2)
      let trace ← recorder.snapshot serverShellSurface
      let state ← sync.snapshot
      pure { trace := trace
             entries := state.entries
             completed := state.completed
             handlerFailures := state.handlerFailures
             bodyFailureCallbacks := state.bodyFailureCallbacks
             eof := eof
             served := result.2 }

/-! ## Row 3: a cancelled running mailbox handler delivers cancelledRunning -/

def cancelParkMailboxHandler (sync : CheckSync) (recorder : Recorder)
    (watchedTarget : String) (parkChannel : LeanIn.Task.Sync.Channel Unit) :
    MailboxHandler Unit :=
  fun _ request => do
    let target := request.head.target
    if target == watchedTarget then
      match request.cancel? with
      | none =>
          throw (.userError s!"{watchedTarget}: the request carried no cancellation token")
      | some cancel =>
          let _ ← liftCheck (LeanIn.Task.Cancel.watch cancel sync.recordCancelObserved)
          liftCheck (recorder.emit .stageEnter "mailbox.handler" "cancel" "entered")
          liftCheck (sync.recordEntry target)
          let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv parkChannel)
          liftCheck (sync.recordCompleted target)
          pure (okResponse sharedOkBody)
    else
      liftCheck (recorder.emit .stageEnter "mailbox.handler" "unexpected" "entered")
      liftCheck (sync.recordEntry target)
      liftCheck (sync.recordCompleted target)
      liftCheck (recorder.emit .stageExit "mailbox.handler" "unexpected" "completed")
      pure (okResponse sharedOkBody)

structure MailboxCancelObservation where
  trace : TracePair.Trace
  entries : List String
  completed : List String
  handlerFailures : List String
  handlerFailureCallbacks : List String
  clientEof : Except String ByteArray
  served : Except IO.Error Unit
  report : Option DispatchReport

def recordMailboxCancelRow : IO MailboxCancelObservation := do
  let recorder ← Recorder.new .machine
  let sync ← CheckSync.new
  let parkChannel ← LeanIn.Task.Sync.Channel.new Unit 1
  let stopToken ← LeanIn.Task.Cancel.new
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let handler := cancelParkMailboxHandler sync recorder mailboxCancelTarget parkChannel
  let onFailure (error : IO.Error) : IO Unit := do
    recorder.emit .stageEnter "mailbox.callback" "onHandlerFailure" (errorMessage error)
    sync.recordHandlerFailureCallback (errorMessage error)
  let mailbox ← RequestMailbox.new Unit executor handler onFailure 1 1
  let result ← withReportRoute executor 1 1 (.mailbox mailbox)
    ({ teardown := .abort, stop? := some stopToken } : DispatchOptions)
    (fun port runner => do
      let client ← runner.runOrThrow (connectPort port)
      runner.runOrThrow (sendRequest client (getRequest mailboxCancelTarget))
      sync.waitEntry mailboxCancelTarget
      recorder.emit .stageEnter "mailbox.control" "stop-token" "signalled"
      LeanIn.Task.Cancel.cancel stopToken
      let eofResult ← runner.runOrThrow (readUntilEnd client ByteArray.empty)
      runner.runOrThrow (closeClientQuietly client)
      let eofTag := match eofResult with
        | .ok bytes => if bytes.isEmpty then "empty" else s!"bytes:{bytes.size}"
        | .error _ => "read-error"
      recorder.emit .stageExit "mailbox.client" "cancel" eofTag
      pure eofResult)
  match result.client with
  | .error error =>
      throw (IO.userError s!"the mailbox cancel client failed: {error}")
  | .ok eofResult => do
      recorder.emit .stageExit "mailbox.report" "cancel" (reportOutcomeTag result.report)
      let trace ← recorder.snapshot serverShellSurface
      let state ← sync.snapshot
      pure { trace := trace
             entries := state.entries
             completed := state.completed
             handlerFailures := state.handlerFailures
             handlerFailureCallbacks := state.handlerFailureCallbacks
             clientEof := eofResult
             served := result.served
             report := result.report }

/-! ## Row 4: a failing mailbox handler is contained and service continues -/

def failureContainMailboxHandler (sync : CheckSync) (recorder : Recorder) :
    MailboxHandler Unit :=
  fun _ request => do
    let target := request.head.target
    if target == mailboxFailTarget then do
      liftCheck (recorder.emit .stageEnter "mailbox.handler" "fail" "entered")
      liftCheck (sync.recordEntry target)
      liftCheck (recorder.emit .stageExit "mailbox.handler" "fail" "failed")
      liftCheck (sync.recordHandlerFailure mailboxHandlerFailureMessage)
      throw (.userError mailboxHandlerFailureMessage)
    else if target == mailboxOkTarget then do
      liftCheck (recorder.emit .stageEnter "mailbox.handler" "ok" "entered")
      liftCheck (sync.recordEntry target)
      liftCheck (sync.recordCompleted target)
      liftCheck (recorder.emit .stageExit "mailbox.handler" "ok" "completed")
      pure (okResponse mailboxOkBody)
    else
      liftCheck (recorder.emit .stageEnter "mailbox.handler" "unexpected" "entered")
      liftCheck (sync.recordEntry target)
      throw (.userError s!"unexpected mailbox target {target}")

structure MailboxFailureClient where
  failEof : Except String ByteArray
  okResponse : Except String ParsedResponse

structure MailboxFailureObservation where
  trace : TracePair.Trace
  entries : List String
  completed : List String
  handlerFailures : List String
  handlerFailureCallbacks : List String
  failEof : Except String ByteArray
  okResponse : Except String ParsedResponse
  served : Except IO.Error Unit
  report : Option DispatchReport

def recordMailboxFailureRow : IO MailboxFailureObservation := do
  let recorder ← Recorder.new .machine
  let sync ← CheckSync.new
  let failureGate ← (IO.Promise.new : IO (IO.Promise Unit))
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let handler := failureContainMailboxHandler sync recorder
  let onFailure (error : IO.Error) : IO Unit := do
    recorder.emit .stageEnter "mailbox.callback" "onHandlerFailure" (errorMessage error)
    sync.recordHandlerFailureCallback (errorMessage error)
    IO.Promise.resolve () failureGate
  let mailbox ← RequestMailbox.new Unit executor handler onFailure 1 1
  let result : RouteRunResult MailboxFailureClient ←
    withReportRoute executor 1 2 (.mailbox mailbox) ({} : DispatchOptions)
    (fun port runner => do
      let client1 ← runner.runOrThrow (connectPort port)
      runner.runOrThrow (sendRequest client1 (getRequest mailboxFailTarget))
      let _ ← IO.wait failureGate.result?
      let failEof ← runner.runOrThrow (readUntilEnd client1 ByteArray.empty)
      runner.runOrThrow (closeClientQuietly client1)
      let failTag := match failEof with
        | .ok bytes => if bytes.isEmpty then "empty" else s!"bytes:{bytes.size}"
        | .error _ => "read-error"
      recorder.emit .stageExit "mailbox.client" "fail-eof" failTag
      let client2 ← runner.runOrThrow (connectPort port)
      let okResponse ←
        runner.runOrThrow (sendThenRead client2 .get (getRequest mailboxOkTarget))
      runner.runOrThrow (closeClientQuietly client2)
      let okTag := match okResponse with
        | .ok parsed => s!"status={parsed.statusCode}:body={bodyText parsed.body}"
        | .error _ => "parse-error"
      recorder.emit .stageExit "mailbox.client" "ok" okTag
      pure ({ failEof := failEof, okResponse := okResponse } : MailboxFailureClient))
  match result.client with
  | .error error =>
      throw (IO.userError s!"the mailbox failure client failed: {error}")
  | .ok clientObs => do
      recorder.emit .stageExit "mailbox.report" "failure" (reportOutcomeTag result.report)
      let trace ← recorder.snapshot serverShellSurface
      let state ← sync.snapshot
      pure { trace := trace
             entries := state.entries
             completed := state.completed
             handlerFailures := state.handlerFailures
             handlerFailureCallbacks := state.handlerFailureCallbacks
             failEof := clientObs.failEof
             okResponse := clientObs.okResponse
             served := result.served
             report := result.report }

/-! ## The frozen reference traces (recorded from the base bytes) -/

/-- The frozen reference trace of the serveShared contained-failure row, recorded from the
isolated base bytes with the same fixture bytes. -/
def servedSharedContainedReferenceTrace : TracePair.Trace :=
  { surface := serverShellSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "shared.handler"
        subject := "fail"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "shared.handler"
        subject := "fail"
        outcome := "failed" },
      { form := .reference
        kind := .stageEnter
        seam := "shared.callback"
        subject := "onBodyFailure"
        outcome := "shared handler failed" },
      { form := .reference
        kind := .stageExit
        seam := "shared.client"
        subject := "fail-eof"
        outcome := "empty" },
      { form := .reference
        kind := .stageEnter
        seam := "shared.handler"
        subject := "ok"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "shared.handler"
        subject := "ok"
        outcome := "completed" },
      { form := .reference
        kind := .stageExit
        seam := "shared.client"
        subject := "ok"
        outcome := "status=200:body=shared-ok" },
      { form := .reference
        kind := .stageExit
        seam := "shared.route"
        subject := "serveShared"
        outcome := "ok" } ] }

/-- The frozen reference trace of the serveShared callback-error row, recorded from the
isolated base bytes with the same fixture bytes. -/
def servedSharedCallbackReferenceTrace : TracePair.Trace :=
  { surface := serverShellSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "shared.handler"
        subject := "fail"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "shared.handler"
        subject := "fail"
        outcome := "failed" },
      { form := .reference
        kind := .stageEnter
        seam := "shared.callback"
        subject := "onBodyFailure"
        outcome := "shared handler failed" },
      { form := .reference
        kind := .stageExit
        seam := "shared.client"
        subject := "fail-eof"
        outcome := "empty" },
      { form := .reference
        kind := .stageExit
        seam := "shared.route"
        subject := "serveShared"
        outcome := "error:shared callback failed" } ] }

/-- The frozen reference trace of the mailbox handler cancel row, recorded from the isolated
base bytes with the same fixture bytes. -/
def mailboxHandlerCancelReferenceTrace : TracePair.Trace :=
  { surface := serverShellSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "mailbox.handler"
        subject := "cancel"
        outcome := "entered" },
      { form := .reference
        kind := .stageEnter
        seam := "mailbox.control"
        subject := "stop-token"
        outcome := "signalled" },
      { form := .reference
        kind := .stageExit
        seam := "mailbox.client"
        subject := "cancel"
        outcome := "empty" },
      { form := .reference
        kind := .stageExit
        seam := "mailbox.report"
        subject := "cancel"
        outcome := "outcome=aborted:handlers=completed=0:failed=0:cancelledBeforeStart=0:cancelledRunning=1:refused=0:accepted=1:settled=1" } ] }

/-- The frozen reference trace of the mailbox handler failure row, recorded from the isolated
base bytes with the same fixture bytes. -/
def mailboxHandlerFailureReferenceTrace : TracePair.Trace :=
  { surface := serverShellSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "mailbox.handler"
        subject := "fail"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "mailbox.handler"
        subject := "fail"
        outcome := "failed" },
      { form := .reference
        kind := .stageEnter
        seam := "mailbox.callback"
        subject := "onHandlerFailure"
        outcome := "mailbox handler failed" },
      { form := .reference
        kind := .stageExit
        seam := "mailbox.client"
        subject := "fail-eof"
        outcome := "empty" },
      { form := .reference
        kind := .stageEnter
        seam := "mailbox.handler"
        subject := "ok"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "mailbox.handler"
        subject := "ok"
        outcome := "completed" },
      { form := .reference
        kind := .stageExit
        seam := "mailbox.client"
        subject := "ok"
        outcome := "status=200:body=mailbox-ok" },
      { form := .reference
        kind := .stageExit
        seam := "mailbox.report"
        subject := "failure"
        outcome := "outcome=closed:handlers=completed=1:failed=1:cancelledBeforeStart=0:cancelledRunning=0:refused=0:accepted=2:settled=2" } ] }

def servedSharedContainedDivergentTrace : TracePair.Trace :=
  { servedSharedContainedReferenceTrace with
      events := servedSharedContainedReferenceTrace.events.filter fun event =>
        !(event.seam == "shared.callback" && event.subject == "onBodyFailure") }

/-! ## Contract cases -/

def traceRowsForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .machine

def referenceForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .reference

def checkTracePairing (name : String) (failures : Failures) (live reference : TracePair.Trace) :
    IO Bool := do
  let nonEmpty ← failures.that
    s!"{name}: the live trace records the route boundaries' crossings"
    "the live trace has no events"
    (!live.events.isEmpty)
  let machineForm ← failures.that
    s!"{name}: the live trace is emitted in machine form"
    "a live trace event was not emitted in machine form"
    (traceRowsForms live)
  let referenceNonEmpty ← failures.that
    s!"{name}: the frozen reference trace is non-empty"
    "the frozen reference trace has no events"
    (!reference.events.isEmpty)
  let referenceForm ← failures.that
    s!"{name}: the frozen reference trace is emitted in reference form"
    "a reference trace event was not emitted in reference form"
    (referenceForms reference)
  let sameSurface ← failures.eq
    s!"{name}: live and reference traces name the same surface"
    serverShellSurface live.surface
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
  pure (nonEmpty && machineForm && referenceNonEmpty && referenceForm && sameSurface
    && projections && paired && noDivergence)

def checkParsed (label : String) (failures : Failures) (expectedStatus : Nat)
    (expectedBody : ByteArray) (response : Except String ParsedResponse) : IO Bool := do
  match response with
  | .error detail => do
      failures.add label detail
      pure false
  | .ok parsed => do
      let statusOk ← failures.eq s!"{label}: the status is {expectedStatus}"
        expectedStatus parsed.statusCode
      let bodyOk ← failures.eqBytes s!"{label}: the body is the fixture source's bytes"
        expectedBody parsed.body
      pure (statusOk && bodyOk)

def checkEmptyEof (label : String) (failures : Failures) (eof : ByteArray) : IO Bool :=
  failures.eqBytes label ByteArray.empty eof

def checkEmptyEofResult (label : String) (failures : Failures)
    (eof : Except String ByteArray) : IO Bool :=
  match eof with
  | .ok bytes => checkEmptyEof label failures bytes
  | .error detail => do
      failures.add label detail
      pure false

def checkServedOk (label : String) (failures : Failures)
    (served : Except IO.Error Unit) : IO Bool :=
  match served with
  | .ok () => pure true
  | .error error => do
      failures.add label (toString error)
      pure false

def servedSharedContainedFailureCase : IO Bool :=
  runCase "serve-shared-contained-failure-pairs" fun failures => do
    let obs ← recordSharedContainedRow
    let traceOk ← checkTracePairing "serve-shared-contained-failure-pairs" failures
      obs.trace servedSharedContainedReferenceTrace
    let entriesOk ← failures.eq
      "serve-shared-contained-failure-pairs: both handlers entered, fail then ok"
      [sharedFailTarget, sharedOkTarget] obs.entries
    let completedOk ← failures.eq
      "serve-shared-contained-failure-pairs: only the ok handler completed"
      [sharedOkTarget] obs.completed
    let failuresOk ← failures.eq
      "serve-shared-contained-failure-pairs: the fail handler recorded its failure"
      [sharedHandlerFailureMessage] obs.handlerFailures
    let callbacksOk ← failures.eq
      "serve-shared-contained-failure-pairs: onBodyFailure received the exact error once"
      [sharedHandlerFailureMessage] obs.bodyFailureCallbacks
    let eofOk ← checkEmptyEof
      "serve-shared-contained-failure-pairs: connection 1 read empty EOF" failures obs.failEof
    let okRespOk ← checkParsed
      "serve-shared-contained-failure-pairs: connection 2 response" failures 200
      sharedOkBody obs.okResponse
    let servedOk ← checkServedOk
      "serve-shared-contained-failure-pairs: the route result stays .ok" failures obs.served
    pure (traceOk && entriesOk && completedOk && failuresOk && callbacksOk && eofOk
      && okRespOk && servedOk)

def servedSharedCallbackErrorCase : IO Bool :=
  runCase "serve-shared-callback-error-pairs" fun failures => do
    let obs ← recordSharedCallbackRow
    let traceOk ← checkTracePairing "serve-shared-callback-error-pairs" failures
      obs.trace servedSharedCallbackReferenceTrace
    let entriesOk ← failures.eq
      "serve-shared-callback-error-pairs: the fail handler entered once"
      [sharedFailTarget] obs.entries
    let completedOk ← failures.eq
      "serve-shared-callback-error-pairs: no handler completed"
      ([] : List String) obs.completed
    let handlerFailuresOk ← failures.eq
      "serve-shared-callback-error-pairs: the fail handler recorded its failure"
      [sharedHandlerFailureMessage] obs.handlerFailures
    let callbacksOk ← failures.eq
      "serve-shared-callback-error-pairs: onBodyFailure received the handler error once"
      [sharedHandlerFailureMessage] obs.bodyFailureCallbacks
    let eofOk ← checkEmptyEof
      "serve-shared-callback-error-pairs: the client read empty EOF" failures obs.eof
    let servedOk ← match obs.served with
      | .error (.userError message) =>
          failures.eq
            "serve-shared-callback-error-pairs: the route reports the exact callback error"
            sharedCallbackFailureMessage message
      | other => do
          failures.add
            "serve-shared-callback-error-pairs: the route reports the exact callback error"
            (match other with
              | .ok () => "the route returned .ok"
              | .error error => s!"the route returned error {error}")
          pure false
    pure (traceOk && entriesOk && completedOk && handlerFailuresOk && callbacksOk && eofOk
      && servedOk)

def mailboxHandlerCancelCase : IO Bool :=
  runCase "mailbox-handler-cancel-pairs" fun failures => do
    let obs ← recordMailboxCancelRow
    let traceOk ← checkTracePairing "mailbox-handler-cancel-pairs" failures
      obs.trace mailboxHandlerCancelReferenceTrace
    let entriesOk ← failures.eq
      "mailbox-handler-cancel-pairs: the handler entered once"
      [mailboxCancelTarget] obs.entries
    let completedOk ← failures.eq
      "mailbox-handler-cancel-pairs: the cancelled handler did not complete"
      ([] : List String) obs.completed
    let callbacksOk ← failures.eq
      "mailbox-handler-cancel-pairs: onHandlerFailure was not called"
      ([] : List String) obs.handlerFailureCallbacks
    let eofOk ← checkEmptyEofResult
      "mailbox-handler-cancel-pairs: the client read empty EOF" failures obs.clientEof
    let servedOk ← checkServedOk
      "mailbox-handler-cancel-pairs: the route result stays .ok" failures obs.served
    let reportOk ← match obs.report with
      | none => do
          failures.add "mailbox-handler-cancel-pairs: the route returned a report"
            "no report was returned"
          pure false
      | some report => do
          let counts := report.handlerOutcomes
          let cancelledOk ← failures.eq
            "mailbox-handler-cancel-pairs: cancelledRunning is 1" 1 counts.cancelledRunning
          let beforeOk ← failures.eq
            "mailbox-handler-cancel-pairs: cancelledBeforeStart is 0" 0
            counts.cancelledBeforeStart
          let completedCountOk ← failures.eq
            "mailbox-handler-cancel-pairs: completed is 0" 0 counts.completed
          let failedOk ← failures.eq
            "mailbox-handler-cancel-pairs: failed is 0" 0 counts.failed
          let refusedOk ← failures.eq
            "mailbox-handler-cancel-pairs: refused is 0" 0 counts.refused
          pure (cancelledOk && beforeOk && completedCountOk && failedOk && refusedOk)
    pure (traceOk && entriesOk && completedOk && callbacksOk && eofOk && servedOk && reportOk)

def mailboxHandlerFailureCase : IO Bool :=
  runCase "mailbox-handler-failure-pairs" fun failures => do
    let obs ← recordMailboxFailureRow
    let traceOk ← checkTracePairing "mailbox-handler-failure-pairs" failures
      obs.trace mailboxHandlerFailureReferenceTrace
    let entriesOk ← failures.eq
      "mailbox-handler-failure-pairs: both handlers entered, fail then ok"
      [mailboxFailTarget, mailboxOkTarget] obs.entries
    let completedOk ← failures.eq
      "mailbox-handler-failure-pairs: only the ok handler completed"
      [mailboxOkTarget] obs.completed
    let handlerFailuresOk ← failures.eq
      "mailbox-handler-failure-pairs: the fail handler recorded its failure"
      [mailboxHandlerFailureMessage] obs.handlerFailures
    let callbacksOk ← failures.eq
      "mailbox-handler-failure-pairs: onHandlerFailure received the exact error once"
      [mailboxHandlerFailureMessage] obs.handlerFailureCallbacks
    let eofOk ← checkEmptyEofResult
      "mailbox-handler-failure-pairs: connection 1 read empty EOF" failures obs.failEof
    let okRespOk ← checkParsed
      "mailbox-handler-failure-pairs: connection 2 response" failures 200
      mailboxOkBody obs.okResponse
    let servedOk ← checkServedOk
      "mailbox-handler-failure-pairs: the route result stays .ok" failures obs.served
    let reportOk ← match obs.report with
      | none => do
          failures.add "mailbox-handler-failure-pairs: the route returned a report"
            "no report was returned"
          pure false
      | some report => do
          let outcomeOk ← match report.outcome with
            | .closed => pure true
            | other => do
                failures.add
                  "mailbox-handler-failure-pairs: the report outcome is closed"
                  (closeOutcomeTag other)
                pure false
          let counts := report.handlerOutcomes
          let failedOk ← failures.eq
            "mailbox-handler-failure-pairs: exactly one handler outcome failed" 1
            counts.failed
          let completedCountOk ← failures.eq
            "mailbox-handler-failure-pairs: exactly one handler outcome completed" 1
            counts.completed
          let beforeOk ← failures.eq
            "mailbox-handler-failure-pairs: cancelledBeforeStart is 0" 0
            counts.cancelledBeforeStart
          let runningOk ← failures.eq
            "mailbox-handler-failure-pairs: cancelledRunning is 0" 0
            counts.cancelledRunning
          let refusedOk ← failures.eq
            "mailbox-handler-failure-pairs: refused is 0" 0 counts.refused
          pure (outcomeOk && failedOk && completedCountOk && beforeOk && runningOk
            && refusedOk)
    pure (traceOk && entriesOk && completedOk && handlerFailuresOk && callbacksOk
      && eofOk && okRespOk && servedOk && reportOk)

def divergentControlCase : IO Bool :=
  runCase "server-shell-divergent-rejected" fun failures => do
    let rejected ← failures.eq
      "server-shell-divergent-rejected: tracePair reports the divergent control unpaired"
      false
      (TracePair.tracePair servedSharedContainedReferenceTrace
        servedSharedContainedDivergentTrace)
    let divergence ← failures.eq
      "server-shell-divergent-rejected: firstDivergence names the constructed event"
      (some (TracePair.Divergence.event 2
        { kind := .stageEnter
          seam := "shared.callback"
          subject := "onBodyFailure"
          outcome := sharedHandlerFailureMessage }
        { kind := .stageExit
          seam := "shared.client"
          subject := "fail-eof"
          outcome := "empty" }))
      (TracePair.firstDivergence servedSharedContainedReferenceTrace
        servedSharedContainedDivergentTrace)
    pure (rejected && divergence)

def runContract : IO UInt32 := do
  let contained ← servedSharedContainedFailureCase
  let callbackCase ← servedSharedCallbackErrorCase
  let cancel ← mailboxHandlerCancelCase
  let failure ← mailboxHandlerFailureCase
  let divergent ← divergentControlCase
  pure (if contained && callbackCase && cancel && failure && divergent then 0 else 1)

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
  let contained ← recordSharedContainedRow
  let callbackRow ← recordSharedCallbackRow
  let cancel ← recordMailboxCancelRow
  let failure ← recordMailboxFailureRow
  renderTrace "serve-shared-contained-failure" contained.trace
  renderTrace "serve-shared-callback-error" callbackRow.trace
  renderTrace "mailbox-handler-cancel" cancel.trace
  renderTrace "mailbox-handler-failure" failure.trace
  let nonEmpty := !contained.trace.events.isEmpty && !callbackRow.trace.events.isEmpty
    && !cancel.trace.events.isEmpty && !failure.trace.events.isEmpty
  let selfPairs := TracePair.tracePair contained.trace contained.trace
    && TracePair.tracePair callbackRow.trace callbackRow.trace
    && TracePair.tracePair cancel.trace cancel.trace
    && TracePair.tracePair failure.trace failure.trace
  let divergent :=
    { contained.trace with
        events := contained.trace.events.filter fun event =>
          !(event.seam == "shared.callback" && event.subject == "onBodyFailure") }
  let divergentRejected := !(TracePair.tracePair contained.trace divergent)
  let divergenceExact := TracePair.firstDivergence contained.trace divergent ==
    some (TracePair.Divergence.event 2
      { kind := .stageEnter
        seam := "shared.callback"
        subject := "onBodyFailure"
        outcome := sharedHandlerFailureMessage }
      { kind := .stageExit
        seam := "shared.client"
        subject := "fail-eof"
        outcome := "empty" })
  IO.println s!"DETECTOR-CONTROL selfPairs={selfPairs} divergentRejected={divergentRejected} divergenceExact={divergenceExact}"
  IO.println s!"FIXTURE-WORKS nonEmpty={nonEmpty}"
  pure (if nonEmpty && selfPairs && divergentRejected && divergenceExact then 0 else 1)

end ServerShellTraceContract

def main (args : List String) : IO UInt32 :=
  match args with
  | ["--emit-trace"] => ServerShellTraceContract.emitTraces
  | _ => ServerShellTraceContract.runContract
